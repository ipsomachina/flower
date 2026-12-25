# Delivery logical format, version 1

A file contains one selected domain, encoded as UTF-8 JSON Lines. An independent database needs a JSON parser, SHA-256, two keyed tables and durable transactions. The [portable reader](connector/src/logical.rs) imports the file using libpq without contacting Flower. A file can be a complete snapshot or one committed PostgreSQL planning transaction. Snapshot replacement and incremental application use different record types. Values and key comparison never pass through floating point.

## Envelope and boundaries

The first line is an object containing exactly these fields.

| Field | Meaning |
| --- | --- |
| `format`, `version` | `"flower.delivery"`, integer `1` |
| `kind` | `"snapshot"` or `"plan_tx"` |
| `schema` | The literal descriptor below. Reject an unknown descriptor or version. |
| `boundary.source` | Opaque nonempty source history string, up to 4096 UTF-8 bytes. The PostgreSQL producer encodes the cluster system identifier, timeline, database name/OID and relation OID in it. Compare the string exactly. |
| `boundary.generation` | Opaque snapshot generation. The producer allocates a fresh UUID on rebuild. |
| `boundary.snapshot` | Slot's consistent point for the generation's original exported snapshot. |
| `boundary.position` | Inclusive end LSN of the last applied transaction in that generation, or the original consistent point. |
| `serial` (snapshot) | Unsigned 32-bit decision serial. The snapshot contains every accepted command through this serial, including commands seeded during adoption. |
| `previous` (plan_tx) | Exact predecessor LSN in this planning stream. Applying the file advances only the planning coordinate. |

PostgreSQL 17's exported slot snapshot supplies the consistent starting image. The connector requests pgoutput protocol version 1 and transactional logical messages. A reconciliation reader takes an ACCESS SHARE lock on its source before releasing the short marker lock so that table rewrites and TRUNCATE cannot invalidate its MVCC view. [Logical decoding and exported snapshots](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html) · [pgoutput protocol](https://www.postgresql.org/docs/17/protocol-logical-replication.html) · [DDL restrictions](https://www.postgresql.org/docs/17/logical-replication-restrictions.html) · [MVCC caveats](https://www.postgresql.org/docs/17/mvcc-caveats.html)

LSNs have two uppercase hexadecimal halves separated by a slash, each at most eight digits, without leading zeroes except the single digit zero. Compare their 64-bit values. The position must be at least the snapshot LSN. A planning transaction strictly advances its previous LSN. Comparing LSNs across source identities or generations has no meaning.

```json
{"plans":[["id","text:key"],["route","nullable:text"],["stops","int64:string"]],"receipts":[["command_id","text:key"],["id","text"],["version","positive:int32"]]}
```

Subsequent lines each hold exactly one record. The final line is `{"commit":{"records":N,"sha256":"..."}}`. The checksum is the lowercase hexadecimal SHA-256 of the **original bytes**, from the first byte through the LF just before the commit record. The count excludes the header and commit. Every record, including the last, ends with LF. Reject duplicate JSON member names, unknown members, checksum or count mismatches, missing LF, and any trailing record. The writer emits compact, sorted-key JSON. Readers hash bytes as received. The digest detects corruption. Validate the artifact's provenance through the same trusted channel used to establish the transfer.

## Snapshot records

```json
{"row":{"id":"parcel-B","route":null,"stops":"9007199254740993","command_id":"arrived-B","version":1}}
{"receipt":{"command_id":"arrived-B","id":"parcel-B","version":1}}
```

Start with empty plan and receipt tables. Each row or receipt inserts one unique key. For each delivery key, receipts contain exactly versions 1 through its highest version, and a command identity occurs once in the entire domain. Receipt history survives deletion of a plan. The decision for any live plan is the highest-version receipt for its id. An undecided plan has `command_id:null,version:0`. Verify every supplied projection against the reconstructed ledger and the total receipt count against the serial. Keys missing from the complete snapshot are deleted plans. Neither the order of records nor the operator's export page size conveys transaction ordering. The whole snapshot is a single publication boundary.

The Flower exporter supplies the same generation, position and serial on every page request, including the first receipts page. A boundary change aborts the export. Its private staging file is atomically renamed after the commit record is durable. The POSIX writer uses a private `.flower-partial-exports/` directory beside the output. It locks one file with the same basename as the destination, including when the filesystem treats different spellings as the same name. Distinct filenames can be exported concurrently. If the writer is killed, retry the same destination to reuse its partial file. The previously published file stays readable. A successful rename flushes both directories and leaves the staging directory available for the next export. Keep it on the same filesystem with the same filename comparison rules as its parent. After permanently abandoning an export, remove its partial file once all writers have stopped. When upgrading an earlier writer, stop its processes and clear their abandoned `.flower-partial-<sha256>` files. The handback fence fixes both coordinates for the duration of a paged export.

## Committed planning transactions

After loading a snapshot, apply files in the exact `previous` chain for its source, generation and original snapshot. Each file corresponds to one pgoutput Begin/Commit pair. A transaction can have zero operations (for example an ordered checkpoint marker). Within a file, process changes in record order. The examples below show each operation independently.

```json
{"change":{"op":"put","id":"A","route":null,"stops":"-9223372036854775808"}}
{"change":{"op":"patch","id":"A","stops":"2"}}
{"change":{"op":"move","old_id":"A","id":"B","route":null}}
{"change":{"op":"delete","id":"B"}}
```

* `put` inserts an absent plan key. Supply all planning fields.
* `patch` requires an existing key. Omitting `route` or `stops` retains that field. Explicit null clears a nullable route. PostgreSQL's unchanged-TOAST marker becomes an omitted field.
* `move` requires an existing old key and a distinct, absent new key. Move planning values, retaining omitted values. Resolve decision history using the **new** key. Old-key receipts persist.
* `delete` requires an existing key. Remove its plan and keep receipts. Reusing the key later denotes the same permanent business delivery and recovers its decision history.

An incremental archive follows **planning only**. A reader advances its PostgreSQL coordinate while its decision serial stays fixed at the snapshot's serial. Get a fresh complete snapshot to acquire newer Flower decisions. Receipt records are never accepted in `plan_tx` files. The portable reader updates plans and the checkpoint in a single PostgreSQL transaction after validating its commit footer. A retry of the latest file must match its stored digest. An obsolete predecessor, missing file, or different source/generation requires supplying the missing chain or importing a fresh snapshot.

## Types and limits

| Field or mapping | Support |
| --- | --- |
| Plan id | PostgreSQL `text COLLATE "C"` primary key, 1–100 UTF-8 bytes. Independent storage compares keys byte for byte. No case folding or Unicode normalization. |
| Route | Nullable PostgreSQL text, 0–16,384 UTF-8 bytes. The empty string differs from null. PostgreSQL text excludes NUL. |
| Stops | Non-null PostgreSQL `bigint`, mapped to a canonical base-10 JSON **string** in the full signed 64-bit range. No plus sign, leading zero, exponent or negative zero. |
| Command identity | 1–256 UTF-8 bytes, excludes NUL. Never use a lease token as an event id. |
| Version | Positive signed 32-bit integer. The undecided projection alone uses zero. |
| Other data types and persisted missing values | Unsupported. This profile rejects different column types, numeric or compound keys, arbitrary decimals, floats, timestamps, arrays and external schemas. A missing field has meaning only in a patch/move. |
| Transactions and files | At most 64 planning operations per input transaction. The live decoder additionally limits source DML messages to 96 KiB per transaction. A portable line is at most 128 KiB including LF. The default artifact storage budget is 1 GiB per file. Set a positive byte limit in `DELIVERY_MAX_FILE_BYTES` for the producer and reader when provisioning larger transfers. |
| PostgreSQL DDL and TRUNCATE | DDL is outside pgoutput. Validate the catalog and relation signature, including the publication and replica identity, and stop on incompatibility. TRUNCATE requires a new snapshot generation. |

## Independent reconstruction and retry

```sh
# PG_DSN may refer to a different PostgreSQL database with no Flower integration.
delivery-connector outbound import frozen-deliveries.jsonl
delivery-connector outbound import archive/GENERATION-END_LSN.jsonl
psql "$PG_DSN" -c 'SELECT boundary,serial,digest FROM delivery_stage.control WHERE ready'
psql "$PG_DSN" -c 'SELECT p.* FROM delivery_stage.plans p,delivery_stage.control s WHERE s.ready ORDER BY p.id'
```

The importer owns its three private staging tables. It checks column types, key collations, uniqueness and table behavior before loading or accepting a replay. Altering the stage, installing triggers or writing its rows outside the importer invalidates the stored proof. If the private schema is incompatible, import the complete snapshot into a fresh database. Use the application tables for application changes.

Readers that issue multiple SQL queries must use one repeatable-read transaction for a consistent view of `ready`, progress and rows. An exact retry of a seekable snapshot at the current boundary rehashes the bytes and checks the footer against the ready generation. Its data and readiness remain visible throughout the retry. For a different encoding or a nonseekable stream at that same boundary and decision serial, compare every typed plan and receipt with the published tables, including receipts for deleted keys. The reader records each matched key in a session-local PostgreSQL temporary index, rejects duplicates, and checks that every stored record was present. A conflict leaves the published data and digest intact. A matching file can update the digest without rewriting a plan or receipt. This comparison requires the database TEMPORARY privilege, granted to PUBLIC by default, and temporary space proportional to the keys. [PostgreSQL 17 database privileges](https://www.postgresql.org/docs/17/ddl-priv.html)

A complete snapshot at a different boundary or decision serial starts a replacement. The reader revokes staging readiness before replacing any row, validates batches of at most 64 records, and publishes readiness only after the checksum, receipt history and projections match. Restart an interrupted snapshot from byte zero. A partial stage is private and cannot become the live PostgreSQL application. The readiness update and deletion of the previous plans and receipts share one transaction. A reader whose snapshot observed the old ready flag can still read every old row, even if its first data query runs after an identical or different file has finished loading. Ordinary MVCC deletes generate WAL and leave dead tuples and index entries until vacuum can reclaim them. Long-lived readers delay reuse. Budget staging space for old versions alongside the new data and allow autovacuum to keep up with repeated full imports.

The PostgreSQL reader and transfer operator use explicit READ COMMITTED transactions with synchronous local WAL durability. A separate repeatable-read connection holds each independent planning snapshot. A final merge needs a fresh snapshot after it obtains the planning write lock, including commits made while it prepared the exit tables. PostgreSQL must have `fsync=on`, `full_page_writes=on` and storage that honors flushes. The command and recipient functions upgrade an asynchronous caller to synchronous commit for the enclosing transaction. The caller must commit it successfully before reporting acceptance and preserve that setting through commit. Existing synchronous standby policies continue to apply.

If a fenced export or import hits its storage budget, provision disk for both the artifact and PostgreSQL staging, raise `DELIVERY_MAX_FILE_BYTES` and repeat cutover. The durable fence fixes the boundary across retries. The line and transaction limits continue to apply.

A partial incremental transaction rolls back. The reader keeps the digest of the latest accepted file at its boundary. After loading a full snapshot at the same planning coordinate, the snapshot digest is current. An earlier transaction file can then report a conflicting replay. Verify the installed boundary and snapshot digest before continuing with its successor. To keep subsequent incremental files, set `DELIVERY_ARCHIVE_DIR` before running the live catch-up. The operator owns that archive and its storage quota. The source path includes the generation and commit-end LSN.

The verified handback installs the independently read data into `delivery_exit`. It also compares all plan keys and values against PostgreSQL at the captured source marker, compares full ledgers and effects, and folds in later PostgreSQL planning activity before opening the writer. To reproduce its planning hash, visit rows in C-collation id order and feed SHA-256 one compact UTF-8 JSON array `[id,route,stops_decimal_string]` followed by LF per row. The encoder in `logical.record` preserves non-ASCII characters. Compare the digest and number of rows to the cutover proof. Standalone replay of a file has no authority-changing side effect.

```sh
# Runs against a private PostgreSQL 17.12 instance. No Flower process required.
cargo test --locked --manifest-path connector/Cargo.toml --test logical
```
