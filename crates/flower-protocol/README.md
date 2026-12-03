# Flower protocol contracts

This crate contains the shared versioned DTOs, causal tokens, value conversion
and validators used by the client and server. `Capability` is the typed
vocabulary; unknown advertised names remain forward-compatible extensions.

[schema/v1.schema.json](schema/v1.schema.json) is a JSON Schema 2020-12 artifact.
Its root validates a call envelope. Select a named `$defs` schema for a read
token, query/mutation/watch/transaction request, mutation envelope, problem,
discovery response, watch frame, sync batch,
or local `PreparedCommandV2` snapshot. Root discovery remains inspectable when
its advertised protocol version is newer. Accepting that version is a separate
compatibility decision.

Full-width token counters use canonical decimal strings. Their schema pattern
checks the complete `u64` range, including the upper bound, without depending on
the JSON consumer's number precision. Legacy numeric ordering fields still
require an integer-safe JSON implementation. Runtime validators also enforce
relationships JSON Schema does not express: sync coverage, history continuity,
causal bounds and the current operation's contract fingerprints.

[fixtures/v1.json](fixtures/v1.json) contains named valid and invalid golden
cases, with the applicable `kind` and any coverage context. The Rust tests run
these cases through the shared DTO validators. They include explicit null versus
missing request fields, typed request parameters, mutation ordering metadata, maximum-width counters, unknown
versions, malformed histories and empty sync batches.

The optional boolean `deltas` defaults to false. With `deltas: true`, the server may
send `add`, `remove` and `replace` operations against the last delivered frame.
The browser and native SDKs request `watch_envelope: 2` on each open, including
snapshot-only retries. A supporting server acknowledges version 2 with
`Content-Type: text/event-stream; flower-envelope=2`. Each version 2 snapshot
carries `revision`, `id`, `history` and `value`. An uninitialized database has
a null history. Terminal errors carry `ok: false`, `code`, `message` and the
originating `problem`. Patches inherit history from their snapshot.

Without the acknowledgement, a snapshot-only browser watch accepts older v1
frames with optional ID and history and a terminal code/message refusal. Delta
requests retain their strict frame checks, including on earlier delta peers.

The native watch reader decodes application values from their original JSON
tokens, including both signs of zero and the 309-digit rendering of the largest
finite binary64 value. Frame IDs and revisions retain their full unsigned
64-bit range. The node reports `value_format: 8` for counted SQL indexes and typed numeric keys.

The same files are served from the documentation site's `assets/protocol/`:

```text
cargo run -p flower-protocol --example export
cargo run -p flower-protocol --example export -- --check
node web/docs/tools/check-protocol.mjs
```

The exporter writes local static assets; it does not deploy the website. CI can
use `--check` to prevent source and published artifacts from drifting.

Custom native transports can enable `flower-client/conformance` and run the
reusable loopback `ProbeServer` suite. It verifies headers and credentials at the
receiver, response metadata and retry advice, streaming before EOF, and release
of the server response after the body is dropped. It supports HTTP/1.1 and h2c.

## SQL pages

Discovery advertises `sql_pagination`. Both page endpoints accept `db`,
`module`, the HTTP query alias `name`, `args` and the usual credentials.
The alias opts in by calling `SqlQuery::page`. Each read first proves that the
member has applied the serving group's read fence, then authorizes and reads
the page in one short-lived view. An uninitialized database history cannot
serve a page. The wire schemas are `SqlPageRequest`, `SqlPageWatchRequest`,
`SqlPageReply` and `SqlWindow`. [Version 1 schema](schema/v1.schema.json)

| Request | Position | Successful response |
| --- | --- | --- |
| `POST /v1/page`, `mode: "moving"` | Omit `cursor` to open, then pass the returned token to read strictly after the previous total key. | Ordered `rows`, `history`, `revision`, `done` and `cursor`. Rows that move between reads may repeat or be missed. |
| `POST /v1/page`, `mode: "export"` | Use a separate cursor for each attempt. | The same fields. Only `done: true` with `cursor: null` validates the complete attempt against its opening result. |
| `POST /v1/page`, `mode: "numbered"` | Send a one-based `page` from 1 through 9007199254740991. | `rows`, `total`, `page_count`, effective `page`, `page_size`, `has_previous`, `has_next`, `history` and `revision`. |
| `POST /v1/watch-page`, `mode: "numbered"` | Send the target `page`, `page_size` and the watch options. | An SSE snapshot with the entire numbered window in `value`, followed by authorized changes. |

Every request needs a `page_size` from 1 through 256. The total counts the
authorized result after its global SQL limit. An empty window has `rows: []`,
`total: 0`, `page_count: 0`, `page: 1` and both navigation flags false.
`history` identifies the serving group and database incarnation. Revisions and
watch frame IDs are unsigned 64-bit JSON integers. The incarnation is a
decimal string. A page response carries no causal log position. Both endpoints
reject an explicit `x-flower-at-least` header with HTTP 400 `bad_request`,
origin `protocol` and `retryable: false`.

**Numbered watches.** The SDKs request `watch_envelope: 2` and `deltas: true`.
Apply a patch atomically to the window whose frame `id` matches its `base`.
A missing base requires a new subscription and a full snapshot. The displayed
revision identifies the read that opened or visibly changed the window. An
off-screen change to the authorized total can produce a frame with identical
rows. Unrelated commits can advance the database revision silently.

Keep the displayed number on a reorder. On contraction the server sends the
last effective page as a full snapshot and closes the stream at handoff.
Reopen on that effective number to retain it through later growth. A navigation
gesture sends the absolute target from the displayed window. The SDKs retire
previous navigation intentions and restart at page one on a size change.

Every delivery uses a fresh access decision for its subscriber. A revoked
session, a principal change or a failed authority fence can end an idle stream.
The hub checks authority about once a second while page streams are open.
A terminal refusal takes precedence over frames still queued in the process,
including a pending initial or clamped snapshot. At transport handoff, a queued
page whose access validity elapsed before renewal yields `page_resync`. A
clock-polled grant renews at the earliest of its next reauthorization check,
the expiry returned by its authenticator and the next change declared by its
access policy. A change of database history also retires that queue and
requires a fresh snapshot. A live page whose
decision or query read a managed key needs a settled key catalog spanning its
read. A concurrent key publication that invalidates this proof yields
`page_resync` before the host releases rows or guest error details. Bytes
handed to the transport were authorized on the view that produced them.

**Exports.** Each page, including the final one, rechecks the opening revision,
history, deployed plan and current authorization. An unrelated database commit
can require a new attempt. Guest clock reads, reads of stored derived values
and dependencies without a stable proof can prevent export. Replay a lost
response from the same input and staging offset. Publish only after a validated
end, discard an invalidated attempt before starting again, and bound retries.
Continuous writes may prevent completion. A successful export describes
the ordered result at opening and makes no promise beyond final validation.

**Failures.** Before streaming, the status is the HTTP status. After streaming
starts, an SSE `error` carries the status in `problem.status`. Use the explicit
`problem.origin`, `code`, `execution` and `retryable` fields to choose recovery.

| Status and origin | Code or condition | Client action |
| --- | --- | --- |
| 422, `host` | `page_budget` or `page_unsupported` | Reduce the work or projection for a budget refusal. Select an admissible plan or mode when the requested guarantee cannot be proved. The error carries no partial page. |
| 409 or 410, `host` | `cursor_restart` (409) or `cursor_expired` (410) | Discard the provisional export and restart within the retry budget. |
| 401 or 403, `authorization` | Access refused, including `cursor_scope` (403) for another principal | Clear the screen and discard the attempt. |
| 503, `host` | `page_resync` | Repeat the read or reopen the watch. The relevant key catalog, history, opening access decision or pending clamped window changed during delivery. |
| 503, `host` | `watch_scope_changed` | Clear the old screen. Open a new subscription with the current principal and deployed page plan. |
| 503, `host` | `page_group_unavailable`, `page_history_unavailable` or a failed read fence | Show a synchronizing or offline state. Connect a watch to a member hosting the serving group. The bounded peer RPC supports unary page requests. |
| 422, `application` | Guest business failure, including a code such as `overloaded` or `cursor_restart` | Return the decided business error and its bounded details. |

**Wire limits.** The complete unary reply and each numbered SSE data frame
fit in 256 KiB. Live windows reserve space for the largest snapshot envelope.
A full delivery queue ends the slow subscription and requires a fresh snapshot.
The serving member and a forwarding gateway retain the unary reply's admission
charge until the transport releases the buffer. At capacity, admission can
return retryable 503 `overloaded`.

An authenticated, encrypted cursor fits in 16 KiB and expires ten minutes
after the attempt opened. A correct token's principal scope, request and
history are checked before its expiry is reported. The binding includes mode,
page size, plan and index generation, remaining limit and exclusive position.
The default key belongs to one serving process. Configure the same dedicated
32-byte binary key with `--sql-cursor-key-file FILE` or
`FLOWER_SQL_CURSOR_KEY_FILE` for retries across compatible members and
restarts. Rotating the key requires new traversals.

Admin-authenticated unary requests may set `x-flower-page-explain: 1`.
The optional `diagnostics` object reports `plan`, `exact_numbered`,
`candidates_examined`, `nodes_read` and `node_bytes_read`. Ordinary tenant
responses omit these counters.

The HTTP capability uses protocol version 1. Ranked indexes require Raft wire
8, state machine `0x5717` and value format 8. The local store upgrade and backup
restore sequence is documented in [SQL compatibility](../../SQL.md#compatibility-and-deployment).
