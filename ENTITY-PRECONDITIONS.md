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

## Storage and cutover

Track every declared collection in an activated logical database. An application
cannot opt a particular writer out. Value format 27 packs the last committed
revision into the record itself. For revisions 1–56, one control byte selects
raw or LZ4 and gives the revision. Larger revisions take one to eight additional
bytes in minimal little-endian width. The control selects a reversible byte
bias of 0x80 or 0x7f. If the usual spelling could be a historical LZ4 size,
the encoder tries the complementary spelling at the same width. Raw JSON
gets its length from redb. A compressed block adds the original length as
canonical unsigned LEB128. The writer compares the exact lengths of raw and
compressed frames, including a four-byte escape only when a prefix could also
denote a legacy frame. A fixed compressed header is used when smaller. An incompressible value can therefore
avoid both the old size prefix and LZ4 literal overhead. A supported historical
frame can coexist with compact rows until its next ordinary logical write.
The [release benchmarks](crates/flower-bench/entity/README.md) include frame
widths, redb page boundaries, hot-key contention and 32-row Rust mutations.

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
Tokens from different collections, modules or databases are not interchangeable.

Entity preconditions change the [storage and sync contract](SQL.md#compatibility-and-deployment).
It carries a replicated salt when a replacement history starts. A move of the
same database retains its validator key. A restore rotates the key even when
two histories happen to receive the same incarnation. Replicas check the live
sync version and snapshot payload tag before applying rows.

With ranked pages, use a logical export and import. Otherwise, to upgrade
from state 17, finish any archive replay with the matching old
build, quiesce writes, take full backups and stop all members. Restore the
complete backups into fresh directories. Verify the source build from the
backup inventory first. The old payload tag alone cannot prove state-17
provenance. The offline importer accepts the old tag-1 LZ4 images in an
unmarked version-1 manifest. Write new backups to a separate, empty location.
New manifests and archive segments carry the state machine version. The
importer refuses to replay an unmarked archive on the new
state machine. Keep the source files isolated, verify the restored data and
rebuild replicas. Reconcile outstanding commands before opening the new
history for writes. An imported row acquires its first version when the
database activates through a successful mutation. Reopen old drafts.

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

A retained guard receipt records the bound target and an opaque digest of
the fields that stayed hidden throughout the mutation. A field revealed by
any authorized projection of that target, even on an intermediate row or
inside a rolled-back call, is excluded from that digest. Replay rechecks
invocation authorization and current row visibility. It returns the saved
result only with full field access or a matching digest of currently hidden
fields. A different mask yields `ACCESS_DENIED` without executing the edit
again. A historical or staged read before binding can make the original
projection ambiguous, so bind before such reads to allow masked replay.
Earlier receipts that hashed only the initial mask require full field access.
A duplicate first discovered by the raw patch applier carries no result body.
Only the caller with credentials may publish the answer. The node recovers the
receipt on a current leader view without submitting any mutation. A missing
receipt at that point leaves the outcome unavailable. The same check applies
to a replay that was staged before the receipt received its commit position.
An ordinary single-row save adds no consensus round trip.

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
From the repository root, run `pnpm --dir sdk/typescript install --frozen-lockfile` and
`pnpm --dir sdk/typescript run example:entity-editor`. The terminal prints
session links for A and B. Use the same parcel in two tabs, or the Rust example
with the environment variables described in the [client guide](crates/flower-client/README.md).

## Verification

Run the replication suite for prepared races and retained identities, the
generated model for transaction ordering, and the access suite for replay
after a permission change. The cluster cases include a lost reply across an
election, a database move, restored history and background mutations.

```sh
cargo test --locked -p flower-engine --test replication --test entity_model --test access --test timer --test multi
cargo test --locked -p flower-cluster --test cluster --test moves --test pitr --test tasks
cargo test --locked -p flower-client -p flower-protocol
```
