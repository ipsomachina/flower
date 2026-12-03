# Entity write preconditions

## Architecture decision

Use the last logical write to one canonical storage key as the unit of comparison.
A save resolves the key in the application handler. Both the edit and its
accounting effects belong to a single Flower mutation. The serialization point
is the state-machine write transaction that accepts its patch (the writer
transaction for an embedded engine). A speculative read alone cannot establish
that the save committed. Two entries in one Raft batch still have an order.

Consider a leader that commits a parcel edit and its charge, then loses the HTTP
connection. Repeating the guard against the edited parcel would reject the
caller's own successful save. Authenticate and authorize the call again, then
look for a receipt under its original scoped identity and fingerprint. Only a
new command may evaluate the preconditions. If the receipt has been released,
a later rejection cannot identify the original decision.

The design borrows key-scoped comparison and shared commit revisions from
[etcd transactions](https://etcd.io/docs/v3.6/learning/api/). Flower exposes an
opaque string and keeps no edit history solely for this feature. Exact equality
has the lost-update semantics of [HTTP If-Match, RFC 9110 §13.1.1](https://datatracker.ietf.org/doc/html/rfc9110#section-13.1.1).
The token identifies a stored row, including when a query shows only an
authorized projection. It is not a cache validator for a complete HTTP response.
Recording a result with its effects follows [RIFL §3](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf).
Flower's existing principal scope and finite receipt retention bound recovery.

The feature builds on the published ranked SQL pagination change (#26,
`1bea5092bf45c5b29252075c587f88bc8359ad2a`). The compatibility drill uses
its preceding implementation commit `ee75f256c5c075308a8d1c9d6f7db52384a08eb1`;
only documentation changed between those two commits. Its parent stack includes
the exact numeric SQL contract (#17, `978a5045a5da6bf218e42e1293faeace8bbc689b`),
set writes (#5, `3b3087d8`), offline actions (#8, `4d36b859`), client
consistency (#9, `a3881706`) and coordinated restore (#11, `7b1e93d9`).
The merge base of #5 and #9 is upstream main at `5d36f1dde0d599d875c77dbecb558f7f3f9554a7`.

## Storage and cutover

Track every declared collection in an activated logical database. An application
cannot opt a particular writer out. Value format 11 packs the last committed
revision into the record itself. For revisions 1–56, one control byte selects
raw or LZ4 and gives the revision. Larger revisions take one to eight additional
bytes in minimal little-endian width. The control selects a reversible byte
bias of 0x80 or 0x7f. If the usual spelling could be a historical LZ4 size,
the encoder tries the complementary spelling at the same width. Raw JSON
gets its length from redb. A compressed block adds the original length as
canonical unsigned LEB128. The writer compares the exact lengths of raw and
compressed frames, including a four-byte escape only when a prefix could also
denote a legacy frame. It reuses the 16-byte fixed compressed header from
formats 8 and 9 when that is smaller. An incompressible value can therefore
avoid both the old size prefix and LZ4 literal overhead. A supported historical
frame can coexist with compact rows until its next ordinary logical write.
The [release benchmarks](crates/flower-bench/entity/README.md) include frame
widths, redb page boundaries, hot-key contention and SQL workloads.

A versioned read authorizes a point read in the query snapshot and a lookup of
the database secret. The same canonical key buffer addresses the record and
binds its MAC. A redb or overlay point lookup borrows the stored bytes until
decoding completes. The authoritative compare needs only a bounded header.
Opening an edit registers no server state. Deletion frees the entire row.

The validator is a domain-separated HMAC-SHA-256 over the binary database name,
interned collection ID, canonical storage key and committed revision, using a
random 256-bit database secret. The result is a prefixed string throughout the
SDKs, JSON and local journals. Treat it as an uninterpreted equality token.
Replicas receive the secret in the activation patch. Only trusted full-data
replicas and backup operators may access raw snapshots and Raft entries.
For a first successful guest mutation racing another activation, the writer
installs the secret only if absent. All appliers allocate the stamp from the
actual committed database revision, including within a batch.

A write of identical data advances the version. Several accepted writes to the
same key in one mutation publish one final version. Different commits that
write that key have different revisions, including separate items at one log
position. Delete drops the live row and stamp. Recreating the same value,
returning to old bytes, or dropping and recreating a collection cannot recover
an issued version. Rollback, a refused mutation and a purely physical index
build publish no new version. An unrelated key does not change this validator.
The MAC does not disclose either revision or key and cannot authorize a read.

Key identity follows Flower's canonical typed storage address. Equivalent
spellings of the same binary64 key name one entity. The storage addresses for
positive and negative zero are distinct where Flower preserves their signs.
A SQL equality plan that matches both updates both validators. Versions of
different collections, module namespaces and databases are not interchangeable.

Stop every member before upgrading the group. Live sync and joining members
require the combined value format 11. The database, snapshot and log contracts
distinguish the following upgrade paths.

| Source | Opening a stopped store or restoring a backup |
| --- | --- |
| #17, `state22293-snapshot1-value7` | Read existing LZ4 records with stamp zero. Normalize the exceptional maximum-length record in the transaction that claims the file. |
| Ranked SQL #26, `state22295-snapshot1-value8` | Preserve counted index pages, the durable backfill cursor and unstamped records. A partially completed deployment can resume. |
| Guarded previews, `state22295-snapshot1-value9` and `state22295-snapshot1-value10` | Preserve the stored record stamps, activation key and receipts. |
| Shared preview marker `state22294-snapshot1-value8`, or a snapshot tagged 8 | Both preview branches issued 8. Normal rows retain their meaning. If an exceptionally large frame has two possible interpretations even after inspecting database metadata, import fails before installation. Restore the original image with its producer, advance to that line's unambiguous **file** marker, open the stopped store with the combined executable, then export a format-11 backup. |
| Combined store, `state22296-snapshot1-value11` | Use matching members. Snapshot import supports value formats 7 through 11. Retain the original files for rollback. |

An unstamped LZ4 record declaring exactly 4,294,967,295 output bytes begins
with the same four bytes as the fixed stamped envelope. A stopped format-7 or
ranked #26 file below 16,777,220 allocated bytes cannot contain such a record.
For larger files the upgrade inspects row headers and rewrites only the
exceptional rows. Their LZ4 blocks and zero stamps survive. Partition movement
verifies the seal of an existing transfer using the original spelling. New
nonempty transfer pages mark the first table tag with its high bit and copy
physical values verbatim. Ordinary guest calls cannot create a 4 GiB record.
A guarded preview that already claimed a format-7 file containing that
exceptional row without normalizing it may have lost its provenance. Use the
original format-7 backup for that case.

Before the first successful ordinary guest
mutation on an old database, a versioned read of a visible legacy row returns
`entity_versions_inactive`. A successful no-op mutation can perform activation.
An unstamped row then starts at revision zero. Every later logical write carries
a positive revision. Deleting a legacy row and recreating it cannot recreate
its zero marker. New formats fence an old executable from reopening the files.

Partition copies carry both row frames and the database secret. Edits opened
before a move remain usable if their rows stay untouched. Disaster recovery
replays the archived history before ending it. At that boundary the previous
key is suspended. The leader proposes an independent random 256-bit salt in the
same Raft entry that establishes its new numeric history. Every applier derives
the new key from the suspended key, incarnation and salt. Two recoveries from
the same backup stay distinct even if their numeric incarnations and revisions
coincide. A restored database that predates activation retains this history
binding until its first proposed secret arrives. Unsalted entries from earlier
journals keep their original interpretation during archival replay. Raft wire 9 and state machine `0x5718` preserve both salted histories and
the original meaning of regular and bounded ranked-backfill log entries. Value
format 11 fences incompatible live replicas and sync clients before a row
crosses the connection.
After a restored group establishes its history, re-read even if the row and
the numerical database revision are exactly the same as before the restore.
A newly created database generates its own secret.

## Author, application and transport contract

Use an application query returning `Option<Versioned<T>>`. The author calls
`Collection::get_versioned(ctx, &key)` in a committed query. The host applies
the collection's visibility and field rules. A hidden or absent row returns
`None`. A joined query may include other information, but this token guards
only the identified row. Revalidate cross-entity invariants in the existing
transaction. An operation that depends on the entire database may keep using
`expected_revision`.

Call `Collection::require_version(ctx, &key)?` in the outer mutation before
staging any writes, then edit that same key. A Rust helper receiving its
`MutationCtx` may perform the binding. Nested Flower methods may stage work
afterward. Attempting to bind the guard inside a nested Flower method aborts
the invocation, even inside a recoverable savepoint. This keeps the receipt's
target in the method whose admission is checked on replay. All extra effects,
including an accounting increment, share the decision. A supplied token requires
the handler to bind its guard and actually write the target. An omitted token cannot execute a method that
requires one. No client-supplied collection or guard key is accepted. A token
from B presented for a handler editing A cannot pass.

A retained guard receipt records the bound target and an opaque digest of its
field restrictions. Replay rechecks invocation authorization, present row
visibility and those field permissions before returning the original result.
A duplicate first discovered by the raw patch applier carries no result body.
Only the caller with credentials may publish the answer. The node recovers the
receipt on a current leader view without submitting any mutation. A missing
receipt at that point leaves the outcome unavailable. The same check applies
to a replay that was staged before the receipt received its commit position.
An ordinary single-row save adds no consensus round trip.

The target proof identifies the outer binding independently of the public
request fingerprint. Receipts from the development build `833c388` did not
record whether a nested call bound the target. Reopening one after upgrade
returns `outcome_unavailable` without executing the command again. Archived
patches from that build remain readable during recovery. Existing unguarded
receipts, offline command bytes and entity tokens retain their formats.

An item on a paginated SQL screen can open an edit by calling the authorized
versioned point query for its key. A rank, page number or continuation cursor
cannot serve as a row version. Saving a row can move it to a different page
while another open row remains editable. Keep the original value/version pair
with the draft when the live window moves. A paginated export separately checks
the opening database revision to preserve its whole ordered result.
[SQL pagination and its consistency guarantees](SQL.md#page-a-declared-select)

The MAC covers one row. If a method returns sensitive data from **another
entity**, its method access rule must authorize those data on every invocation,
including replay. Reading the other row in the mutation body alone cannot
reauthorize an old result because duplicate delivery skips that body. A simple
save can return an acknowledgement and let a new authorized query read the
current joined view. The parcel example applies its assignment check in the
method access rule and returns unit.

The Rust protocol has separate `MutationRequest` and `EntityMutationRequest`
DTOs. The ordinary DTO keeps its existing fields. Rust code constructing an
exhaustive client or engine `MutationOptions` literal can add
`expected_entity_version: None` or use `..Default::default()`. Existing
builder calls retain their behavior. A guarded client sends
`POST /v1/mutate-entity` with `expected_entity_version`.
Unsupported servers refuse the path. Relays preserve the path and clients must
never fall back to `/v1/mutate`. Combining the two guards returns
`incompatible_preconditions` before execution. The ordinary route in this
build also refuses an entity token. On the multi-database transaction endpoint,
a non-null caller guard on the request or any step is rejected before execution.
Transaction participants still validate their prepared revisions. Keep the
original value/version pair until explicit reload. Treat live activity as a
prompt to review.

| Result on the protected route | Meaning for the original edit |
| --- | --- |
| HTTP 200 | Success. A duplicate with a retained receipt recovers its recorded result. |
| HTTP 422, `stale_entity` | This guard did not match. The conflict contains no row, replacement token, revision, or position. After an uncertain attempt, only a replay of its recorded decision proves the earlier outcome. |
| HTTP 400, `identity_conflict` | Scoped identity reused for different content. This response does not establish the previous decision. |
| HTTP 403 | Current access denied. Clear the unauthorized view. |
| Lost reply, released receipt, retired epoch, wrong history | Recover using the original scoped identity while its receipt is available. If evidence is unavailable, reconcile explicitly. |

Commands persist the original token together with their arguments and identity.
A Rust prepared command shares delivery state with its clones. Concurrent
deliveries of one handle serialize, and deserializing a guarded command treats
an earlier delivery as possible. The durable outbox can identify a command it
has never submitted. Transferring a possibly delivered identity into another
Rust journal preserves that evidence. A fresh success requires a positive commit position.
A replayed refusal requires the server's explicit durable-receipt proof.
The fingerprint of an ordinary command retains its previous encoding. For a
guarded scoped command it also covers the token. Plain idempotency keys retain
their owner-scoped, time-limited contract. A new user choice after resolving a
conflict gets a fresh identity. Retrying an uncertain save automatically under
a new identity could charge twice. The scoped identity continues to carry Flower's
64-bit incarnation. The additional restore salt belongs to entity validators.
If two independent histories collide on the old incarnation and an authorized,
matching receipt exists at their shared backup cut, replay can still recover
that recorded decision. A pre-fork validator cannot authorize a fresh guarded
write in either restored history.

The [Rust client example](crates/flower-client/examples/edit_parcel.rs) opens
the same parcel as the [browser editor](sdk/typescript/src/entity-editor.ts).
From the repository root, run `npm ci --prefix sdk/typescript` and
`npm run --prefix sdk/typescript example:entity-editor`. The terminal prints
session links for A and B. Use the same parcel in two tabs, or the Rust example
with the environment variables described in the [client guide](crates/flower-client/README.md).

## Writer coverage and repeatable checks

The comparison precedes the first durable application write. Guest code may
stage writes speculatively. The author guard must run before staging its first
write and the bound key must appear in the successful journal. Stale speculative
preparation cannot commit over a newer stamp. Data, stamp and scoped receipt
share the same redb transaction on every member.

| Writer or boundary | Where the stamp is decided or preserved | Regression coverage |
| --- | --- | --- |
| Rust and Wasm mutation | The host binds the author's canonical key. Embedded commits use `lane::commit_mutation` and `apply_slice`. Replicated mutations carry `EntityPatch` to `patch::apply_journal`. Both store through `apply_record` and `put_record_at`. | Engine `batch_rechecks_prepared_competitors_and_preserves_receipts_on_a_second_member` and real Wasm `entity-editor.test.mjs` |
| Direct storage record edits | On an active database, public `WriteTxn::put_record`, `delete_record` and `delete_record_prefix` advance one revision per affected database and transaction. A physical purge of staging data uses the internal unstamped path. | `direct_record_edits_assign_one_revision_per_database_and_commit`, `direct_storage_deletion_invalidates_a_cached_versioned_query` |
| Named point and set SQL, foreign keys, deletion hooks and triggers | The SQL host stages ordinary record operations. Each round of `lane::rounds` contributes to the same committed journal. Statement or enclosing mutation rollback discards those effects. | `point_and_set_sql_writes_advance_only_affected_entity_versions`, `restrict_is_deferred_and_committed_cascades_and_hooks_do_not_inflate_the_count` and the signed-zero test in `sql_numeric_keys.rs` |
| Ranked SQL and open forms | Ranked SQL writes update record stamps and counted index entries in the same commit. A rejected stale save leaves the ranked order intact. | `guarded_sql_edit_updates_the_ranked_page_and_keeps_other_drafts_valid` compares the live-page certificate, order, exact count, authorized projection and both row validators. |
| Transaction with multiple participants | Each participant's prepared patch uses its own database revision. `Engine::commit_multi` applies the journals inside the existing atomic decision. | Engine `multi_invoke_commits_both_databases` checks two validators, statement rollback and two same-value participant writes. Cluster tests exercise distributed commit and abort. |
| Timers and scheduled tasks | `Engine::prepare_timer_fire` and `Engine::prepare_task_run` execute the handler. Changes to user rows follow the same journal as foreground calls. | `an_equal_value_written_by_a_timer_invalidates_an_open_edit`, `many_units_run_together_once_each` |
| Speculation, Raft replay and receipts | Writer admission reauthorizes before disclosing a receipt. The writer validates speculative reads. The applier checks for duplicates, compares a new guard and stamps at the assigned revision. A follower applies the proposed activation material. | Engine generated model with interleaved preparations, cluster `guarded_race_and_lost_reply_survive_election_and_receipt_expiry` |
| Live query, same-value write and backfill | Versioned point reads observe the record stamp. A same-value write invalidates the versioned query. Rebuilding an index changes index entries only. | Browser version-only watch test and engine `index_backfill_preserves_the_token_and_a_readded_collection_rejects_it` |
| Partition copy, snapshot and recovery | `movement::apply_changes` and `snapshot::apply_snapshot` copy stored frames. End-of-history suspends the database secret. The new replicated incarnation rotates it. | Cluster `a_write_prepared_before_the_freeze_is_refused_after_cutover` and `pitr_recovers_new_cluster_to_target` |

### Issue #20 acceptance

1. **Independent edits and one winner.** The real-node test “independent keys save” counts charges on both parcels. The three-member cluster test releases two saves at a barrier and checks both decisions after election.
2. **All writers and key reuse.** The browser test “recreation, returning to the same value” edits an identical replacement and presents a neighbor's token. The writer tests above cover the native paths. The generated engine model compares accepted generations, identities, decisions, row values and applied charges after each wave.
3. **Lost response and durable replay.** The browser proxy waits for the real server to commit and then drops the response. A fresh browser with the original profile replays the same IndexedDB command. Further runs revoke access or retire the receipt epoch before replay. The cluster test repeats replay on a successor leader.
4. **Form and authorization.** “Two browser sessions preserve a draft” compares the typed conflict, the unchanged draft, explicit reload and current row authorization. `protected_replay_rechecks_row_membership_without_a_method_hook` exercises current row policy on the server.

From the repository root with Rust 1.99.1 and the Wasm target installed:

```sh
cargo test --locked --workspace --features flower-client/replica,flower-client/conformance,flower-backup/s3
cargo test --locked -p flower-engine --test entity_model --test sql_pagination
npm ci --prefix sdk/typescript
npm run --prefix sdk/typescript test:entity-editor
npm run --prefix sdk/typescript example:entity-editor
```
