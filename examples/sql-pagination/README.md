# A live route and a validated inventory

Run these commands from the workspace root with rustup, Node 24 or later
and npm installed. The release measurements use the same Rust version as CI.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --target wasm32-unknown-unknown
cargo build --locked --release -p cargo-flower
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript
node examples/sql-pagination/serve.mjs
```

Open the printed loopback address in two tabs. Submit the route form as `Alice`
in one tab and `Karim` in the other, using organization `north`, page size `25`
and the corresponding credential printed by the dispatch terminal.
Each page request authenticates the courier and checks the requested organization
and driver against the authenticated account. The terminal holds the dispatcher
credential. It accepts the following commands while both tabs are open.

| Action | Alice's screen | Karim's screen |
| --- | --- | --- |
| Select page 9 | One parcel, P000201, out of 201 | Empty |
| Type `move` | Page 8 of 8, 25 parcels, Next disabled | P000201 |
| Type `insert` | Same page and rows, 201 total, Next enabled | Same parcel |
| Type `reorder` | A parcel moves ahead of page 8 and shifts the visible rows | Same parcel |
| Type `edit` | P000195 shows its new label at the same rank | Same parcel |
| Type `revoke` | Access lost, rows and totals cleared | Same parcel |

Select another page directly, use the four navigation buttons, or change page
size to restart at page one. After `insert`, Alice stays on 8 of 9 until she
navigates again. A live revision dates the rows and controls on screen. Silent
commits leave that label unchanged. The screen clears its rows and counters
while reconnecting or after access loss. A retryable `page_resync` opens a
fresh watch automatically. Type `quit` to release the temporary database.

Navigate away and press Back in a browser that admits the document to its
back/forward cache. On `pagehide` the example closes the connection and clears
the screen. On a persisted `pageshow` it reopens the saved page only if the
organization, driver, credential and size still match the form. It waits for a
new authorized model, including any reassignment made while away. A full reload
starts with the route form. [Browser lifecycle handlers](dispatch.ts)

## Stream an export

```sh
node examples/sql-pagination/export.mjs inventory.ndjson
```

This command seeds a fresh Flower member, exports Alice’s 201 rows in
`(priority, id)` order, and stops the member. Use a new destination in a private directory on a filesystem that supports hard links,
file locking and atomic rename. The example writes one JSON row per line,
syncs staged bytes before recording a continuation and publishes only after
the final response validates the attempt.

For a recoverable export, keep the dispatch terminal running. In a second
shell copy its printed `export FLOWER_ENDPOINT=... FLOWER_CREDENTIALS=...`
line. The credential environment variable contains a JSON string. Start with
a fresh destination. After an interruption, repeat the same command against
the same running member, using the same destination, arguments and credential.

```sh
export FLOWER_DB=dispatch FLOWER_MODULE=parcels FLOWER_QUERY=route
export FLOWER_ARGS='{"org":"north","driver":"Alice"}' FLOWER_PAGE_SIZE=25
cargo run --locked --release -p flower-client --example inventory_export -- resumable-inventory.ndjson
```

A successful attempt contains exactly the ordered rows visible at its opening.
Any database revision change can force a new attempt. A busy database can
exhaust the bounded retry limit. If a response was lost, replay its input
continuation before advancing the checkpoint. Each staged attempt owns its
own bytes. Partial data never appears at the destination path. A later commit
can change the inventory immediately after successful validation.

See the [SQL contract](../../SQL.md), [implementation decision](ARCHITECTURE.md)
and [release measurements](../../crates/flower-bench/pagination/README.md).

## Issue 22 acceptance

| Criterion | Delivered guarantee | Reproduction |
| --- | --- | --- |
| Concurrent edits and exact ordered export | Moving continuation may repeat a parcel moved back or miss one moved ahead. Every occurrence in a completed export equals the ordered opening result. A conflicting attempt restarts and can starve. | The Chrome/SQLite test inserts, deletes, reassigns, changes tied keys and checks complete exports. The Rust test checks ordinary SQL on the deployed Wasm module. |
| Scope, authorization and lifetime | Each page checks its principal, declared call and history before disclosing rows or metadata. Tokens authenticate the position, remaining global limit and original expiry. A restore invalidates the opening history. | Shared Rust/TypeScript wire fixtures, server token tests, the follower test and the live backup/restore test. |
| Deep seek, evidence and resource bounds | Counted child intervals support rank, selection and strict key seeks. Diagnostics expose actual examined candidates to a trusted operator. Inactive cursors retain no server entries. Oversized pages fail explicitly. | The depth benchmark, randomized same-view SQL properties, slow-stream and fan-out experiments. |
| Typed client continuation and recovery | Both client SDKs preserve the ordinary bounded SQL entry point. Cursor APIs expose validated final pages, expiry, retry and access errors. The native exporter survives a killed process with excess staged bytes. | Shared fixtures for ties, expiry and moves, client unit tests and the killed-process export exercise. |
| Additional numbered subscription | Page N, its exact authorized total, navigation and visible fields change atomically. A contraction sticks to the effective page. Reconnection replaces a lost baseline. An obsolete gesture cannot replace the current screen. | The Alice/Karim scenario in headless Chrome, the native test, a three-voter isolation and recovery, and a five-voter minority with its previous leader still reachable. |

Run these after the builds in this guide. `FLOWER_TEST_CLI` may point to a
release binary outside the current target directory. `FLOWER_TEST_EXPORTER` can point to the native
export binary when running debug builds. The browser integration needs Chrome
or Chromium. Set `CHROME_BIN` to an installed executable, or run the pinned
downloader from the repository root before starting the test.

```sh
# Skip this download when CHROME_BIN points to a local browser.
node sdk/typescript/node_modules/playwright-core/cli.js install chromium
cargo build --release --locked -p flower-client --example inventory_export
node --test sdk/typescript/integration/pagination-node.test.mjs
node examples/sql-pagination/native-test.mjs
node examples/sql-pagination/export-crash.test.mjs
node examples/sql-pagination/storage-test.mjs
cargo test --locked -p flower-server --test reads page_follower
cargo test --locked -p flower-engine --lib storage::rank
cargo test --locked -p flower-engine --test sql_pagination
```

The storage exercise seeds an ordinary index, backfills the ranked version
while the dispatcher writes, kills the member after a partial advance and
checks that the remaining scan resumes at the durable position. Deleting the
last scanned row between steps still leaves a one-record step bounded to one. It verifies
that the plan becomes available only at activation, crosses a gap in the
volatile journal, takes a backup and checks the restored rank and history.
To exercise an existing PR 17 store, set `FLOWER_BASE_CLI` to that version's
release CLI and `FLOWER_UNRANKED_WASM` to the unranked fixture. The published ranked release at `ee75f256c5c075308a8d1c9d6f7db52384a08eb1`
supplies `FLOWER_STAGING_CLI` and the matching `FLOWER_RANKED_WASM`. It can
start the backfill on the seeded data and persist its first bounded step.
Set `FLOWER_TEST_CLI` to the current executable to resume that same staged
deployment, verify the durable cursor and complete the backup/restore drill. The browser uses declarations generated from the same guest
manifest. The storage test regenerates them and verifies the checked-in types.
