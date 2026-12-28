# PostgreSQL to Flower

The connector imports one UTF-8 planning table from PostgreSQL 17. The rehearsal pins PostgreSQL 17.12 and protocol version 1 of the built-in `pgoutput` plugin. Each committed source transaction becomes one Flower mutation. Delivery decisions and receipts have separate keys and survive planning updates, deletes and rebuilds. See the [portable format](FORMAT.md) and [operator runbook](README.md).

## Source and privileges

Use one primary endpoint for all SQL and replication connections. The profile requires `wal_level=logical`, an available replication slot and WAL sender, and finite `max_slot_wal_keep_size`. The rehearsal uses 64 MB. PostgreSQL enforces this WAL retention setting at checkpoints. Files can occupy more space between checkpoints and retained bytes include unrelated activity in the same cluster. The status command exposes the slot's `wal_status`, `safe_wal_bytes` and distance from `restart_lsn`. [PostgreSQL 17 replication configuration](https://www.postgresql.org/docs/17/runtime-config-replication.html)

Keep `fsync=on` and `full_page_writes=on` throughout the transfer, using storage that honors flush requests. Preflight checks both settings before copy, catch-up and authority transitions. A marker transaction inherited with `synchronous_commit=off` requests a synchronous commit locally to that transaction. Its flushed commit covers earlier WAL as well. A planner that requires crash durability for its own immediate acknowledgment must use synchronous commits for those commands. After a period with `fsync=off`, restore a verified durable PostgreSQL history and follow PostgreSQL’s storage synchronization procedure before rebuilding. [PostgreSQL 17 WAL durability settings](https://www.postgresql.org/docs/17/runtime-config-wal.html)

Install the profile with `delivery-connector outbound setup` as a PostgreSQL administrator. It installs schema event triggers, which require superuser privileges in PostgreSQL 17. For inbound runtime use a separate login. The installer and cutover login have additional privileges described in the operator runbook. The following grants assume default PostgreSQL function privileges and a database named `deliveries`. Configure its credential and database access in `pg_hba.conf` separately. [PostgreSQL 17 logical replication security](https://www.postgresql.org/docs/17/logical-replication-security.html)

```sql
CREATE ROLE flower_plan_reader LOGIN REPLICATION;
GRANT CONNECT ON DATABASE deliveries TO flower_plan_reader;
GRANT USAGE ON SCHEMA public, delivery_bridge TO flower_plan_reader;
GRANT SELECT ON public.route_plan, delivery_bridge.plan_schema_epoch TO flower_plan_reader;
GRANT SELECT (singleton, phase, adoption) ON delivery_bridge.control TO flower_plan_reader;
GRANT EXECUTE ON FUNCTION delivery_bridge.supported_plan_publication() TO flower_plan_reader;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean,text,text,boolean)
    TO flower_plan_reader;
```

Reserve the slot name `flower_delivery_v1_<database OID>`, logical message prefixes `flower.domain.v1` and `flower.domain.ddl.v1`, and the selected publication for this installation. A replication login has cluster-level powers over replication slots. Restrict its use to the connector. Ordinary planner, recipient and delivery logins have separate grants in the runbook. Only the trusted administrator controls the publication, source schema and DDL guards. Replacing the epoch table, disabling event triggers, cloning or rewinding a primary behind the same endpoint requires a new deployment or an operator-led history review.

## Consistent copy and catch-up

Stop the follower and wait for its process to exit before starting another operator command. PostgreSQL releases the operator lock and WAL sender in separate sessions, so one can outlive the other. The connector waits briefly for the lock and again for the slot before streaming. Each wait allows eight checks with 981 ms of total backoff, plus the time spent in SQL. An SQL error stops that attempt immediately. If a reader remains active, check the operator and `pg_replication_slots.active_pid` on the source. Stop the previous reader normally and retry `inbound resume`. A busy reader alone leaves the generation intact. Never drop a slot to force a handoff.

1. The operator acquires a session-level advisory lock on the source database. This lock serializes connector and handoff processes. Planning writes never acquire it. A rebuild first revokes the old plan's readable status. A fresh bootstrap refuses an occupied reserved slot. Before using `rebuild` to reclaim an orphan, verify the installation is the intended owner. Once adoption has started, PostgreSQL’s recorded adoption must match Flower’s ledger before the connector may use or replace the slot. On an interrupted older installation whose ledger was never bound, only the original adopting generation may resume. A rebuild binds that generation’s identity before replacing it.
2. Issue `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT 'export')` without holding a table lock. PostgreSQL may have to wait for an older transaction to commit. That transaction must remain free to acquire its own locks. Import the **returned snapshot name** into a separate `REPEATABLE READ READ ONLY` transaction before reading anything. The copy transaction acquires `ACCESS SHARE` on the source, then the connector closes the exporting connection. A truncate or rewrite in this short interval can affect a PostgreSQL snapshot that has not yet accessed the relation. Its WAL truncate or DDL marker makes catch-up refuse the hidden generation before publication. Record the **returned consistent point** as the generation's starting LSN. [PostgreSQL MVCC caveats](https://www.postgresql.org/docs/17/mvcc-caveats.html), [exported snapshots](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html) and [replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)
3. The snapshot contains the transactions visible at the consistent point. A transaction still running at that boundary and committed later appears in logical decoding. Changes committed during the scan and after the scan follow the same stream. A server-side cursor reads the exported snapshot in bytewise key order. Flower holds the new generation in `pruning`, `copy`, then `catchup`. Bounded prune calls reclaim the previous planning namespace. Decisions and command receipts use independent storage. A failed copy restarts with a **new slot, snapshot and generation**, even if many rows were previously copied.
4. Send a uniquely identified, transactional `pg_logical_emit_message` marker. Consume `pgoutput` with `proto_version=1`, `messages=true` and the selected publication. Validate each relation message. Buffer at most one supported source transaction. At `Commit`, send its ordered changes, expected previous checkpoint, generation and commit end LSN in one Flower `apply`. PostgreSQL starts logical streaming at the greater of the requested and confirmed LSNs. The connector rechecks the confirmation after taking the slot, before applying or acknowledging data. This catches a slot advanced by another reader during acquisition. A process crash after commit and before feedback replays an already durable prefix. Compare each commit end against the target position under the operator lock and skip that prefix. An advancing apply must match the guest's previous position. Send write/flush/apply feedback only through the durable commit. [Replication start positions](https://www.postgresql.org/docs/17/protocol-replication.html), [logical replication flow](https://www.postgresql.org/docs/17/protocol-logical-replication.html) and [message layouts](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html)
5. The final marker mutation applies its source effects, advances the checkpoint and publishes the completed generation in one Flower commit. Send feedback for the marker after that commit. Each subsequent `resume` also stops exactly at its own committed marker, including when there was no business DML. A concurrent operator gets a busy response. The reconciler can supply its own marker from the same source transaction that fixes its independent reference snapshot. The final state is described by the source history, generation, planning commit LSN and Flower decision serial.

`current` means the complete generation at its recorded checkpoint. The source may already have later commits. `lag_bytes` measures physical WAL distance, including unrelated changes. Use `delivery-connector inbound resume` to catch up through an explicit marker. If a pending marker sees no replication payload for 60 seconds, the command returns a retryable timeout.

Run `delivery-connector inbound follow` for ongoing service. The follower holds the operator lock, one SQL connection and one replication sender. It applies each committed planning transaction as it arrives and rechecks the catalog and slot once per second. When at least 64 KiB of WAL separates the insert position from its checkpoint, it requests a marker, with at most one outstanding. This lets a quiet domain release WAL generated elsewhere in the cluster. While idle it only exchanges keepalives and checks. SIGINT or SIGTERM returns the last durable checkpoint and releases the slot. The next `follow` or `resume` replays any unread tail. Stop the follower before reconciliation, rebuild, adoption or cutover.

The Rust connector uses [libpq CopyBoth](connector/src/replication.rs) for the replication sender. Each status reply reports the last durably confirmed commit, including when PostgreSQL requests an immediate keepalive reply. The WAL end advertised in a keepalive can include unrelated changes. While sending feedback, the connector drains incoming data and respects a ten-second deadline. [PostgreSQL 17 replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)

## Source history, DDL and recovery

The SQL session reads its cluster identity with `pg_control_system()` and its current WAL timeline. The connector checks the replication sender’s `IDENTIFY_SYSTEM` result against that SQL identity before creating or reading the slot. The checkpoint binds the PostgreSQL system identifier, timeline, database name/OID and planning relation OID to the generation. The generation also records the source schema epoch. This profile rejects timeline changes and relation replacement, even if an operator reuses their names. Rebuilds can attach the original source history to existing decisions; attaching a different history requires explicit domain migration. Keep the primary endpoint and owner permissions within this trust boundary.

PostgreSQL does not send DDL as logical table changes. The installer tracks the selected relation and publication through local event triggers and a transactionally incremented epoch. Both guards run with `ENABLE ALWAYS`, including in sessions using `session_replication_role=replica`. Selected relation and publication DDL emits a transactional logical marker. Upgrading origin-only or missing guards with `delivery-connector outbound setup` advances the epoch, since their earlier coverage cannot be verified. Rebuild once after the upgrade. Editing a description with `COMMENT` preserves the generation. A running consumer stops at that marker. A restarted consumer checks the stored epoch before streaming, so removing a publication member, performing a write and restoring membership cannot silently omit the write. The catalog check validates the exact ordinary relation, primary key, column types, byte-limit constraints, collation, replica identity and unfiltered full publication. The schema must follow `setup.sql`. Row security, inheritance, deferred primary keys, column/filter publications and publication-wide membership are outside this profile. [PostgreSQL 17 restrictions](https://www.postgresql.org/docs/17/logical-replication-restrictions.html) and [event trigger matrix](https://www.postgresql.org/docs/17/event-trigger-matrix.html) and [event trigger firing modes](https://www.postgresql.org/docs/17/sql-altereventtrigger.html)

| Observation from `delivery-connector inbound status` | Operator action |
| --- | --- |
| `unconfigured` | Install the PostgreSQL profile with `delivery-connector outbound setup`. |
| `empty` | Run `delivery-connector inbound bootstrap`. |
| `orphan_slot` | A slot exists before Flower has recorded a generation. Verify both endpoints and ownership. If it is the interrupted installation’s slot, run `delivery-connector inbound rebuild`. |
| `busy` | Monitor `source_observation` during the operation. A running `follow` process holds this lock continuously. Stop it and resample for a verified checkpoint. It reports the matching source slot, confirmation, WAL head, retained bytes and physical bytes from confirmation to head. These measurements can span a generation change. The probe keeps `current=false` and reports a null observation when it cannot identify and sample the matching source and slot. |
| `copy` or `pruning` after the copy process exited | Run `delivery-connector inbound rebuild`. The old snapshot session is gone. |
| `catchup` or `current` following a disconnect | Restore connectivity and run `delivery-connector inbound resume`. |
| `HistoryLost` with a missing or invalidated slot, or source confirmation ahead of the target | Verify the primary and target identities, then run `delivery-connector inbound rebuild` on the original history. |
| `UnsafeSource` | Restore and verify durable PostgreSQL storage with both required WAL settings, then run `delivery-connector inbound rebuild`. |
| `DifferentSource` | Reconnect the matching primary and Flower deployment. This refusal leaves the target generation intact. |
| `SchemaMismatch` or a changed epoch | Inspect the DDL. Restore the supported schema/publication and run `delivery-connector inbound rebuild`. |
| `invalid` after TRUNCATE or a transaction over the CDC limit | Inspect the reported reason, constrain future writes, then run `delivery-connector inbound rebuild`. |
| `fenced` | Resume the frozen handoff with `delivery-connector outbound cutover handback.jsonl`. |
| `retired` | Finish the handoff runbook. `delivery-connector inbound cleanup` idempotently releases the reserved slot once PostgreSQL has installed the matching generation and checkpoint. |

A failed `resume` on broken history or incompatible DDL marks the guest generation invalid. A status probe also computes recoverability from the live slot and catalogs. A source outage cannot certify freshness. While a generation is being replaced, Flower refuses new deliveries and plan reads. The durable decision ledger still identifies previously accepted commands.

### Native PostgreSQL planning after handback

As long as planners use `public.route_plan`, PostgreSQL mirrors its selected fields into `delivery_exit.route_plan`. A table rewrite or a fast-default column replacement can change those fields without firing any row trigger. After a selected source table alteration, the database obtains a local planning write lock and merges the complete projected key/value set in the same transaction. Use `READ COMMITTED` for these migrations so a planner that commits before the lock is visible. The merge scans both tables, writes only changed rows, and preserves all delivery receipts, including those for removed keys. Extra planning columns are local to the planner. Keep the v1 mirrored types, the ordinary logged table and its bytewise, immediate primary key. Migrations on unrelated tables proceed independently. Rerunning the current installer on a completed handback refreshes stale plan values left by an earlier release. [PostgreSQL 17 DDL events](https://www.postgresql.org/docs/17/event-trigger-definition.html)

To retire the original planning endpoint, first confirm `postgres_exit` and slot cleanup. Prepare the planner to use `delivery_exit.route_plan`. On the supplied role layout, the database owner can switch both write grants in one native PostgreSQL transaction. Remove any additional planning grants made outside the example as part of the same switch.

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
LOCK TABLE public.route_plan, delivery_exit.route_plan IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM delivery_bridge.control WHERE singleton
                   AND phase='postgres_exit' AND slot_released) THEN
        RAISE EXCEPTION 'Finish handback and release the slot before moving planning';
    END IF;
    PERFORM delivery_bridge.refresh_exit_after_ddl();
END $$;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.route_plan FROM delivery_planner;
DROP TRIGGER delivery_plan_mirror ON public.route_plan;
DROP TRIGGER delivery_plan_truncate ON public.route_plan;
GRANT USAGE ON SCHEMA delivery_exit TO delivery_planner;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON delivery_exit.route_plan TO delivery_planner;
COMMIT;
```

Activate the new planner endpoint and retire the old transfer setup and periodic jobs. Repeating the current installer after retirement refuses to recreate the mirror or reopen the original planning grants. Keep the exit receipts and effects for command replay. The database owner now manages planning schema changes directly on the exit table, including corresponding changes to the native delivery function if its input contract changes.

## Limits and resource accounting

- The stable delivery ID is 1–100 UTF-8 bytes under PostgreSQL's `C` collation. `route` is nullable text up to 16,384 UTF-8 bytes. `stops` uses the full signed bigint range as canonical decimal text. The snapshot cursor fetches 32 rows at a time (under 529 KiB of field data). Each outgoing copy batch is limited to 32 rows and 96 KiB of source field bytes. JSON framing and escaping add wire bytes. Each CDC transaction contains at most 64 changes and 96 KiB of DML payload. Oversized source transactions and TRUNCATE require rebuilding from a fresh snapshot. The source transaction commits normally.
- SQL copy and replication sessions request UTF-8 from libpq. PostgreSQL origin metadata on a forwarded source transaction does not change planning authority. The local commit LSN orders that update along with local source writes.
- A PostgreSQL UPDATE with a changed primary key carries the old identity and the new tuple. The guest moves the plan under the new key in the same commit, retaining any omitted unchanged TOAST field from the old row. The original delivery identity keeps its own decision history. Explicit NULL clears the nullable route. SQL DELETE removes the plan and keeps its command audit. These rules also apply when multiple changes touch one row in the same source transaction.
- One active or partial plan occupies at most one complete planning namespace. Copy and CDC client buffers are bounded independently of domain size. PostgreSQL can spill large source transactions to disk during decoding; configure `logical_decoding_work_mem` and provision WAL/disk accordingly. Libpq receives a complete protocol frame at a time. Avoid unbounded unrelated logical messages on this database when configuring memory. The rehearsal reports peak buffered payload, total staged logical planning field bytes, WAL distance and observed process RSS. Physical storage includes metadata, indexes, logs and checkpoints.
- Set `DELIVERY_ARCHIVE_DIR` to an existing directory to archive each committed planning transaction and its marker before applying and acknowledging it. Use a storage quota for this operator-owned archive and move verified files out according to the replay window. Space exhaustion stops progress at a recoverable boundary. A completed file contains the source commit even if the Flower apply has not happened yet. Its name combines generation and LSN. Import transactions in **numeric LSN order** following a matching complete snapshot. A snapshot of the decision ledger is required for a new decision boundary. See [format and replay rules](FORMAT.md).

After building the host and guest with the rehearsal script, run the focused source checks from this directory. They exercise a truncate between snapshot export and the copy lock, a receiver using a different PostgreSQL system, an origin-tagged update containing non-ASCII text, a replica-session table rewrite, an upgrade from origin-only DDL guards, concurrent slot advancement at acquisition, and a rebuild after an interrupted legacy adoption.

```sh
cargo test --locked --manifest-path connector/Cargo.toml --test pgoutput --test inbound
```
