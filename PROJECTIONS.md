# Resumable projections v1

A projection is an ordered map for one authorized equality bucket. A phone
can download a route in pages, commit it locally, then ask another member for
just the changes. Run the [two-account test guest](examples/offline-projections)
with `RUSTUP_TOOLCHAIN=1.99.1 node examples/offline-projections/serve.mjs`.

## Deployment

Give every member the same dedicated random 32-byte secret in
`FLOWER_PROJECTION_KEY` (64 lowercase hex characters, generated **once**,
for example with `openssl rand -hex 32`). Store it separately from browser
credentials. The CLI rejects malformed keys. Without a key the endpoint is
disabled. Embedded servers set `AppState.projections` to an
`Arc<projection::Service>`. Rotate the key across members together.
Rotation invalidates outstanding cursors. Use TLS outside loopback.

**Preview storage contract.** This branch uses state machine `0x5937`
(22839) for manifest validation, atomic membership tracking and device sync. Never mix
these members or stores with state 17 or earlier preview builds using
18, 0x5737 or 0x5837. Agree on
a new contract number before integrating with another state-machine change.
Stop writes, take a final full backup of each group with its original build
and restore into fresh directories. Rebuild device replicas and reconcile
pending commands under the new history. Never carry a projection cursor
over a restore. The snapshot and value formats are unchanged.

A declaration activates history on every member at apply. Databases without
declarations write no projection metadata.

Add this component beside the collection, query and authorization component
in `App::new`. The [compiled module](examples/offline-projections/src/lib.rs)
includes the dispatcher, driver login, list and separate detail query.

```rust
&flower_sdk::app::Projection {
    name: "route",
    version: 1,
    collection: "parcels",
    index: "by_driver",
    fields: &["label", "note"],
}
```

* The identically named public query supplies its argument contract and
  access hook. **Its body does not run.** Put all access restrictions in
  the hook and collection policies. The declaration authorizes direct reads
  of the selected fields under those rules. A public query without access
  checks on an unrestricted collection publishes that slice publicly.
* Deploy checks a positive version, a local object collection with string
  primary key, 1–64 unique selected fields and a real index. Each of its
  1–8 fields must be a required string and have exactly one corresponding
  required string argument. Bind all components by name. V1 excludes joins,
  callback filters, computed fields, numeric keys and custom sorts.
* Order by byte length of the canonical JSON primary key, then by its
  unsigned UTF-8 bytes, matching Flower's length-prefixed index. Clients
  needing index order sort after applying keyed replacements. Moving between filters is
  a deletion on one route and an insertion on the other.
* Row access and read rules for index fields must be decidable for the
  whole bucket using its equality fields, the principal and literals.
  The server checks these rules before looking up candidates. Denial
  returns 403 even for an empty bucket, so page lengths, counters and
  wakeups cannot disclose hidden membership. Other field masks can also
  depend on the row and its key. Deployment rejects ambiguous fields,
  clock reads and external lookups in these rules. Put time deadlines
  and external permission checks in the authorization hook. Expose changing
  field entitlements through principal claims referenced by the field rules.

## Browser contract

Run `cargo flower contract typescript` with the deployed manifest to
generate the projection name, version, query arguments and selected row
type. A read mask makes its field optional in the generated type. Treat
an omitted field as a withdrawal when replacing an older row.

Require `GET /v1/protocol` version 1 and capability `projection_v1`.
Send a query body to `POST /v1/projection` with `Content-Type: application/json`.
The two versions select the wire format and the module declaration independently.

```json
{"version":1,"projection_version":1,"db":"demo","module":"routes","name":"route","args":{"driver":"Alice"},"credentials":"alice-demo-token","limit":128,"live":false}
```

Omit `cursor` or send null to bootstrap. Otherwise echo the previous
opaque cursor exactly. The limit bounds candidates per page (1–256,
default 128), so an empty page can still require continuation. The request
body is limited to 32 KiB including the cursor. Reserve 8 KiB for the
cursor value and space for its JSON field when sizing a request.
Only a trusted gateway can assert a principal.
All reads use the member's clock and a fresh cluster read barrier.

With `live:false` (default), read one JSON page and repeat until complete.
With `live:true`, POST directly to a member hosting the group and incrementally
read SSE events named `projection` containing the same JSON. The first
event confirms the starting point even when nothing changed. Subscribe
with a streaming fetch. Cross-group unary forwarding cannot relay SSE.
A terminal `error` event carries the equivalent HTTP status, for example
`{"version":1,"status":403}`. Apply the same rules as for HTTP below.
After transport loss, reconnect using the last committed cursor. Never use
an SSE event ID for recovery.

```json
{"version":1,"kind":"delta","base":"A","cursor":"B","history":{"group":"east","incarnation":"7"},"revision":"98","complete":true,"changes":[["P01",null],["P02",{"label":"Oak Road","note":null}]],"examined":2}
```

Pull and live bootstrap pages automatically group identical replacements.
When a page has at least two keys and all authorized replacement objects
are byte-identical and at most 1,024 UTF-8 bytes each, the page carries `"keys":["P01","P02"],"shared":{"label":"Oak Road"}` in place
of `changes`. Apply the shared object as a whole replacement for each key
in order. Reject a mixed or incomplete encoding. Page limits and cursor
rules stay the same. Accept ordinary
`changes` on every page, including pages with removals or differing masks.
Delta pages always use `changes`.

1. Check version, kind (`bootstrap` or `delta`) and `base` against the
   pending cursor, initially null or the durable cursor. Require the same
   watch history and a nondecreasing revision on continuation. Reject a gap,
   stale response or duplicate before mutating local data. Use one writer
   per account and slice. Cursor strings are randomized, including on retry.
2. Stage bootstrap into an empty map. Stage deltas over the committed
   map. Each pair is a stable string key and a **whole replacement**
   object or null for removal. Discard missing fields, including previously
   visible ones. An explicit null field remains present. `examined` counts
   authorized candidate keys evaluated, including unchanged candidates.
3. On `complete:false`, keep changes private and chain the returned cursor.
   Repairs can revisit keys. An interrupted client can resume with the
   matching staging state or discard it and retry from its durable cut.
4. Only on `complete:true` publish the staged rows and cursor in one
   local transaction. The result then matches the authorized projection
   at `revision`, a decimal u64 string. Empty deltas also advance coverage.
   Large changes can span many events. Use an on-disk overlay for staging
   large batches. A cursor alone cannot recover lost client rows.

| Response | Client action |
| --- | --- |
| `{"version":1,"kind":"reset","reason":"expired"}` | Coverage unavailable, incomplete or ahead of this history. Erase the slice and bootstrap. |
| Reset with `invalid` or `scope` | Corrupt/rotated token, wrong history, ownership, declaration, parameters or visibility. Purge and rediscover before bootstrapping. |
| Reset with `retry` | Concurrent writes fragmented the cursor or a key update overlapped authorization. Discard staging and retry from the complete cut after backoff. |
| HTTP 400 / unsupported version | Correct the request or upgrade the client. Never interpret an unknown format as success. |
| HTTP 403 or SSE status 403 | Purge local rows, staging and cursor, including during bootstrap. Do not retry under a different account. |
| HTTP 404 or 422 | Stop using the slice and check the deployment, schema and row limits. |
| HTTP 503 / transport loss | Observe retry advice, reconnect to a hosting member and resume from a complete cut. Treat unverifiable access as unavailable. |

[Encoder fixtures](crates/flower-protocol/fixtures/projection-v1.json)
use symbolic cursors. They include maximum u64, partial pages, replay,
a gap, resets and a fresh bootstrap after expiry. Regenerate with
`UPDATE_FIXTURES=1 cargo test -p flower-protocol --test projection`.
The [shared DTOs](crates/flower-protocol/src/projection.rs) define the wire fields.
Run the [three-member replay tests](crates/flower-bench/tests/faults/projections.rs)
with `cargo test --release --locked -p flower-bench --test faults projections`.

## Coverage and resource bounds

Each successful replicated patch in a participating database writes one
revision slot in the **same redb transaction** as the records and revision.
This includes each patch in a batch or distributed commit. Failed patches,
duplicates and scratch preparation never advance coverage. The index journal
names both sides of a reassignment and includes an entry for a field-only
edit. Each affected declared index bucket contributes a SHA-256 routing
digest, final membership flag, primary key and pre-write canonical row.
On reassignment, the destination bucket records an absent prior row.
Only the source bucket needs the old value.
Declarations sharing an index share the entry. Preimages are sensitive
database data and follow the same backup and disk protections as source records.

* The ring holds the last **256 database revisions**, at most 64 KiB each
  before compression (16 MiB per database plus storage overhead). Three-byte
  metadata names keep slots outside staging scans. Slots over 256 bytes use
  LZ4 when it saves space. The reader bounds expansion before decoding. Large
  commits that exceed one slot invalidate coverage through that revision
  without rejecting the business write. No reader holds a retention lease.
  A projection deployment change or removal clears the old history. A quiet
  database ages by commits, not elapsed time.
* Each read checks every required slot's exact revision. For each changed
  key, the earliest preimage after its covered revision determines previous
  membership and selected fields. Compare with the **current** row under
  current authorization. If the last change removed the key from the
  bucket, skip the new owner's row entirely. Emit only net differences. Transient
  assignments invisible at both ends send nothing.
  The server never returns preimages. It walks at most the bounded interval
  per page and keeps only the smallest page of keys plus one lookahead.
* Bootstrap seeks the next index keys after the scanned prefix. The cursor
  records the revision reached through each prefix boundary. Before advancing,
  apply changes since those revisions to the scanned portion. Unscanned keys
  come from the current index. Delta paging uses the same rule with the
  previous complete cut covering the suffix. This maintains a precise revision
  per staged range even if new edits consume an entire page of repairs.
  The final page covers **all** ranges at one read revision. Later writes
  follow from that cursor. Sustained churn can outrun repair or retention.
* Canonical keys are limited to 1 KiB and source rows to 64 KiB. A page
  budgets 512 KiB for current rows and keys and 512 KiB for retained
  preimages, plus a working slot, framing, cursors and lookahead. Rows
  outside the supported size fail the read. A cursor is capped at 8 KiB.
  Reads run under query admission. Live streams share one coalescing signal
  per bucket and default to 128 per process across groups. Set
  `--projection-max-streams` or `FLOWER_PROJECTION_MAX_STREAMS` (1–65535)
  after sizing for active pages and transport buffers as well as idle streams.
  Embedded servers pass the cap to `projection::Service::new`. Pulls use
  a separate 128 permits held until the response bytes are released.
  Initial calls account for decoded inputs under query admission. Subsequent
  pages on a stream use the refresh budget shared with watches.
  HTTP demand drives evaluation. If a socket stalls during a read, at most
  one requested page can finish and wait for delivery. It holds no read
  transaction or worker while waiting. Cancellation releases the permit.
  An idle stream checks access and advances progress every 15 seconds
  when writable.
  Even a connected stream can expire after more than 256 other database writes
  between checks. Resume or bootstrap using the same reset rules.
* The encrypted, authenticated cursor binds the group, database, history
  incarnation, placement, code era, projection, index components, subject,
  tenant and claim inputs to read rules. Every page authorizes the query
  again on its own view. A renewed token with the same visibility works.
  A cursor never grants access. A revoked device can retain what it already
  downloaded while offline. The protocol cannot remotely erase a disconnected device.
* Normal restart, Raft log compaction and snapshot installation preserve
  coverage through replicated database metadata. Restore changes history.
  Ownership changes and code activation conservatively invalidate cursors.
  Missing evidence always requires reset. Live routing uses the in-memory
  change journal only to wake affected buckets. A code change or missing
  journal entry wakes that database's subscribers. Losing commit notices
  refreshes the group. The durable slots decide what is safe to send.

## When to use it

Existing watches share evaluation and filter wakeups. JSON Patch can reduce
wire bytes, but a reconnect still starts with a snapshot. Versioned page
downloads are a good fit when rereading a complete application view is cheap.
Native sync carries replication data under infrastructure credentials.

Use a declaration when an application needs sparse catch-up across outages
and can afford the bounded journal. Unlike per-subscriber history, one
journal covers every client and survives leader changes. Unlike a raw Raft
tail, it records prior membership explicitly and can outlive log compaction.
[Measure the trade-off](crates/flower-bench/projections) on the intended
workload before enabling it.
