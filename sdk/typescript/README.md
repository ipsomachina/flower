# Flower browser client

Use the public HTTP aliases and wire types from your deployed Rust module in a browser or another Fetch runtime. The ESM package has no runtime dependencies.

## Install and generate a contract

Install the Flower CLI with `cargo install cargo-flower` if needed. In your application, install the SDK and generate the TypeScript contract from the manifest you deployed.

```sh
npm install @ipsomachina/flower-browser
cargo flower contract typescript --manifest goblin-pizza.manifest.json --out goblin-pizza.ts
```

Import the ESM package through your bundler or browser import map. Use TypeScript 5.4 or newer with `strict` and `exactOptionalPropertyTypes`. This example uses the generated `goblin-pizza` contract and a `userToken(): string` function from the application's sign-in flow.

```ts
import { createClient } from "@ipsomachina/flower-browser";
import type { Queries, Mutations } from "./goblin-pizza.js";

const app = createClient<Queries, Mutations>({
  endpoint: location.origin,
  db: "sdk",
  module: "pizza",
  credentials: () => ({ bearer: userToken() }),
});
const shop: [string, string] = ["garden", "store-0"];
const current = await app.query("pizza.shop", shop);
if (current.ok) console.log(current.value.tips);

const tip = app.prepareMutation("pizza.tip", { shop, amount: 3 });
const receipt = await tip.send();
if (receipt.ok) console.log(receipt.value, receipt.revision, receipt.duplicate);
```

The provider synchronously returns the module's current JSON credentials. The SDK reads it when starting a call or watch and checks it again on watch reconnect and prepared mutation delivery. Omit the provider for public methods. Use an absolute HTTP(S) endpoint on the application's origin because Flower does not send CORS headers. A reverse proxy mounted at `https://example.test/flower` receives requests at `/flower/v1/…`. The endpoint accepts a base path and rejects user info, queries and fragments. Pass an optional `{ signal }` to cancel a query or mutation delivery.

## Read after a write

Pass the receipt’s read token to a query that must see that write. Flower checks the database history and the replica’s progress before serving the result. A new database can return a receipt without a token.

```ts
if (receipt.ok && receipt.readToken) {
  const updated = await app.query("pizza.shop", shop, { atLeast: receipt.readToken });
  if (updated.ok) console.log(updated.value.tips);
}
```

The SDK checks the returned token before exposing a successful result. A missing or mismatched acknowledgment, an older revision, or a lower position in the same group produces an `invalid-response` error. A lagging replica can return HTTP 503. Retry with the same token to keep the bound. A restored database can return HTTP 409 with `wrong_history`. To accept the restored history, explicitly issue a new query without that token. When serving across origins, configure the proxy to allow `x-flower-at-least` on requests and expose both `x-flower-at-least` and `x-flower-read-token` on responses.

Queries with foreign-key joins use the same generated aliases as other queries. Use `watch` or `watchOffline` to receive the full result when a dependency changes. Regenerate the contract when the deployed module’s API changes.

## Watch a query

```ts
const subscription = app.watch("pizza.shop", shop, {
  onSnapshot({ value, reset }) {
    console.log(reset ? "Current snapshot" : "Update", value.tips);
  },
  onError(error, reconnecting) {
    console.log(error.message, reconnecting);
  },
});
const latest = subscription.latest; // undefined until the first snapshot
// When leaving this view:
subscription.cancel();
```

Flower delivers full snapshots. The first snapshot on each connection has `reset: true`, so a view can replace its state after missed updates. Reconnects use increasing, cancellable delays and honor the server's retry hint. If the server reports a leader transition as `forward` with `retryable: false`, reopen the subscription after election.

Set `maxWatchEventBytes` in `createClient` to a positive safe integer to change the 16 MiB buffer limit for each event or HTTP refusal on a watch. The limit covers UTF-8 bytes including field names and comments. Both `watch` and `watchOffline` keep it across reconnects. An oversized event stops the stream with `invalid-response`.

An access refusal stops the subscription and clears its in-memory snapshot. Call `app.invalidateIdentity()` synchronously when switching accounts or signing out, then open a watch for the new account. A credential change observed on another call or reconnect clears watches from the old context and calls `onError` with `client_identity_changed` and `reconnecting: false`. If reading the credentials throws, active watches clear their cached values and report `client_credentials_unavailable` once. Pass a `signal` or call `cancel()` to end a watch.

## Keep a personal view offline

Opt in with `app.watchOffline` for each query the user should be able to reopen on this device. The sign-in flow supplies stable, nonempty local IDs for the account and, if applicable, the organization. Use opaque IDs that remain the same when transport credentials rotate. Here `panel` displays the leaderboard and `storageNotice` reports persistence problems.

```ts
const scope = { account: session.localAccountId, organization: session.localOrganizationId };
const board = app.watchOffline("pizza.leaderboard", session.tenant, {
  scope,
  version: "leaderboard-v1",
  onState(state) {
    if (state.kind === "empty") {
      panel.textContent = "No leaderboard available.";
      return;
    }
    const names = state.snapshot.value.map((shop) => shop.name).join(", ") || "No shops";
    const when = new Date(state.confirmedAt).toLocaleString();
    panel.textContent = state.kind === "cached" ? `${names} · Last confirmed ${when}` : names;
  },
  onError(error) {
    if (error.code === "client_offline_view_changed") {
      panel.textContent = "Reopen the leaderboard for the current account.";
    }
  },
  onStorageError() {
    storageNotice.textContent = "This leaderboard may be unavailable on your next visit.";
  },
});

async function leaveAccount() {
  app.invalidateIdentity();
  await app.invalidateOfflineScope(scope);
}
```

### Display the result

| `onState` / `board.latest` | What it means                                                                                                                                                              |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `empty`                    | No usable result for this view. This includes a first visit and a view cleared after an access refusal.                                                                    |
| `cached`                   | A full result restored from this device or retained after the stream disconnected. Show its last confirmation time.                                                        |
| `confirmed`                | Flower returned a complete result for this subscription. Replace the displayed value, including any removed rows or fields. An empty array and a valid `null` are results. |

Both populated states carry `snapshot` and `confirmedAt`. The timestamp is the device time when the SDK received the snapshot, in milliseconds since the Unix epoch. Restoring it preserves that timestamp and the exact `bigint` protocol counters. During a network outage the saved result reflects the permissions in force when Flower last returned it. Flower applies current permissions when it delivers the next result. A slow disk read cannot overwrite a fresh result.

`board.latest` is `undefined` before the first state and after `board.cancel()`. The callback and `latest` share the same object. Treat the snapshot as read-only, including nested values. For example, copy an array before sorting it for display.

### Identify the view

The SDK keys each view by API origin and base path, database, module, account, optional organization, contract version, query alias and JSON arguments as sent. Mounts `/a` and `/a/` share a view. Mount `/b` on the same origin has its own. Object member order is immaterial. Array order and exact numeric tokens are significant.

Choose arguments and result fields that your application can retain on the device. The SDK stores the arguments and full results. Transport credentials and headers stay outside the cache. When a token rotates for the same account, reopen with the same scope and version to reuse the saved result. Supply a nonempty `version` and change it when the result shape or its meaning changes. The SDK checks the stored snapshot envelope and relies on your application's version for the payload inside it. Use `watchOffline` to open a saved result. Ordinary `query` calls and mutations require a connection, even with previously used arguments.

### Close the view or change accounts

Call `board.cancel()` when leaving the component. This stops callbacks immediately and keeps the saved view for a future visit. While the page remains open, a snapshot already received can finish saving under its original account.

On sign-out or an account or organization switch, run `leaveAccount()` above **before opening the next account's views**. `invalidateIdentity()` synchronously retires this client's active requests and subscriptions. `await app.invalidateOfflineScope(scope)` removes every saved query and version for that scope in this deployment, database and module. If deletion rejects, retry it before switching. IndexedDB deletes the records and revokes older writers in one transaction. Other tabs check the revocation before delivering a delayed snapshot or error. BroadcastChannel and storage events prompt idle tabs to clear their screens. A tab that misses those notifications rechecks on its next delivery or when it returns from the browser's back/forward cache.

### Handle refusals and interrupted watches

| Event                                                        | Watch behavior and application action                                                                                                                                                        |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Network interruption                                         | A displayed result becomes `cached`. Use `onError(error, reconnecting)` to show whether the transport will retry.                                                                            |
| HTTP 401 or 403, or an authorization refusal in the stream   | The SDK clears the view and starts erasing its saved result. HTTP headers trigger this immediately. A delayed error body can be discarded if the original account can no longer be verified. |
| Flower reports `watch_scope_changed` for a changed principal | The watch stops and invalidates the whole old scope. Open a new subscription for the signed-in principal.                                                                                    |
| Credentials become unavailable on an active watch            | The watch clears the screen and reports `client_credentials_unavailable` once. When credentials recover, the same account can reopen its saved view.                                         |
| Startup reports `client_offline_view_changed`                | The SDK emitted `empty` and stopped because it could not rule out a concurrent invalidation. Verify the current identity and open a fresh watch.                                             |

The initial `watchOffline(...)` call throws synchronously if the credentials provider fails before a subscription exists.

When Web Locks and Web Storage are available, the SDK can distinguish unrelated logouts using a history of 64 coordinated erasures. A gap in that history, a previously unseen erasure, or two tabs initializing a fresh browser profile can require a fresh watch.

### Storage limits and outages

IndexedDB holds up to **64 complete results per application origin**. Saving a new result at capacity evicts the oldest other result by confirmation time. Up to **512 distinct view keys** can reserve space across scopes, including keys whose results were evicted. Invalidating an unused scope frees its slots.

While a write is in flight, the SDK keeps the latest complete snapshot waiting to be saved. Within the same group and incarnation, even a reset must reach the last saved revision. A reset can establish a lower revision when the history changes. Ordinary frames from a different history cannot replace it. Two explicit resets from different histories have incomparable revisions, so the last committed reset supplies the saved baseline. Revisions from two streams without history identifiers are also incomparable.

Use `onStorageError` to report a quota failure or inaccessible storage. A server-confirmed result can still be displayed if saving it fails. A new watch that cannot open IndexedDB or read the deletion journal skips the disk cache and starts online. If a previously accessible database goes away, a watch can continue showing live results while its Web Storage revocation stamp remains unchanged. If it has an earlier database generation but no usable stamp, it can wait to display further updates until the database can verify them. With both stores unavailable from startup, a watch relies on its in-memory identity and available cross-tab notifications. If no notification or storage change reaches it, it cannot observe another tab's logout.

A failed server-triggered erase calls `onStorageError`. When Web Storage and Web Locks are available, the SDK can queue up to 64 pending deletions and retries matching ones before reopening a saved view. An explicit scope invalidation resolves only after the records have been deleted.

### Upgrading existing installations

The browser stores the journal and saved views in separate object stores in `flower.offline-actions`. Version 4 actions, request IDs and dispatch leases stay in place. The first offline watch freezes the older `flower.offline-views` database, copies one view at a time and clears the old records after the copy commits. An interrupted upgrade resumes on the next open. An old tab can delay the upgrade, and copying can temporarily require as much additional disk space as the old cache. Close old tabs and free space if needed. Keep both databases intact during recovery.

Use `queue.forget(alias, id, { coveredBy: subscription })` with the active offline watch for a confirmed action whose receipt protects that view. The SDK checks the displayed revision, the saved payload, the history and the current view generation in the transaction that removes the receipt. A missing, evicted or replaced view leaves the receipt in the journal. The application still chooses which view establishes the outcome. Use the two-argument form only when the entry can be discarded unconditionally.

## Coordinate tabs with a SharedWorker

Set `sharedWorker: true` on `createClient` and `createActionQueue`, or once on `mountDeliveryScreen` to coordinate both and run the Rust model in the worker. The tasks demo enables it. Without this option, clients and queues run locally. The asynchronous `loadWorkerModel` loader uses the worker by default. Serve the installed ESM files together, including `shared-worker.js`, or pass a same-origin URL for your worker module. Bundlers can use `@ipsomachina/flower-browser/shared-worker.js` as a separate module entry point. Include the worker and its imports in your offline shell.

- The worker opens one event stream for watches with the same scope, URL, event byte limit and serialized request, including credentials and page arguments. Tabs with a custom event limit open a local stream if the running worker predates that setting. A joining tab receives the latest full result as a reset. Each tab checks its login again on reconnect, follows its own cursors and applies its own download budget. Cancelling one watch leaves other subscribers connected. If a delivery proof is newer than the displayed route, the delivery screen opens a separate stream to get a fresh revision from Flower.
- If a route watch opens before Flower establishes its history, the tab retries directly after the usual delay. When an offline watch lags a saved revision or an earlier stream in the same history, the tab gives the stream one retry interval to catch up before opening a fresh stream. This also applies to paged routes and evicted views. Other tabs keep their shared connection.
- For each scope and contract the worker selects one signed-in tab for automatic dispatch. Other tabs can enqueue and wake it. The selected tab reads its credential provider immediately before sending. A pause releases the turn, and another tab can take over after six seconds without a renewal. Explicit resume and credential renewal can request a turn immediately. IndexedDB dispatch claims and the original request IDs also protect recovery when two senders overlap.
- If the worker cannot start, the SDK runs locally. If a running worker loses its connection to the tab, the affected watch reconnects locally after the usual delay and credential check. Other watches can still use the worker. Providing a custom `fetch` keeps that client or queue local. Work resumes from IndexedDB when the application reopens. Closing every tab stops background processing.

## Resume a declared projection

An application with large routes and sparse edits can download just the
keys it missed. The hosting member must advertise `projection_v1`. Use
ordinary offline watches for queries without a declaration. As with other
offline views, IndexedDB is the default. Choose `storage: "memory"`
explicitly if the device should keep new rows in this tab only.

On a fresh download the server automatically groups identical authorized
rows into one replacement object and its keys. Mixed pages and deltas
use key/value pairs. The SDK charges the
full expanded size against `maxBytes` and publishes only a complete view.

The delivery screen checks the driver on saved routes, peer updates and
live pages. Those pages carry a route generation. A declared
projection uses a separate saved view and must first obtain its own cursor.
Both can feed the same `flower-offline` Wasm model with authorized stops
and the current driver's pending actions.

```ts
import type { OfflineModel } from "@ipsomachina/flower-browser";
import { createProjections } from "@ipsomachina/flower-browser/projections";

// In an application import Projections from the generated contract.
interface Projections {
  route: { version: 1; args: { driver: string }; row: { label: string; note?: string | null } };
}
type Action = { driver: string; parcel: string; intent: string };
type Route = { driver: string; parcels: string[]; complete: boolean };
type Preview = { remaining: string[]; pending: string[]; complete: boolean };

declare const model: OfflineModel<Route, Action, { prefix: string }, Preview>;
declare const session: AbortController;
declare function credentials(): string;
declare function pendingForThisRoute(): readonly Action[];
declare function render(preview?: Preview): void;

const routes = createProjections<Projections>({
  endpoint: location.origin,
  db: "demo",
  module: "routes",
  credentials,
});
const driver = "Alice";
const route = routes.watch(
  "route",
  { driver },
  {
    version: 1,
    scope: { account: driver },
    visibility: "driver",
    storage: "indexeddb",
    signal: session.signal,
    onState(view) {
      if (view.kind === "empty") return render();
      const stops = view.snapshot.value;
      const page = stops.read({
        search: { field: "label", text: "oak" },
        orderBy: "label",
        limit: 50,
      });
      const parcels = page.map(([key]) => key);
      const snapshot = { driver, parcels, complete: parcels.length === stops.count };
      render(
        model.evaluate({
          snapshot,
          actions: pendingForThisRoute(),
          query: { prefix: "" },
        }),
      );
    },
  },
);
route.cancel(); // When leaving the screen

// For an explicit refresh, await confirmation and ignore any old cached count.
async function refreshCount(): Promise<number> {
  const done = new AbortController();
  const signal = done.signal;
  const cancel = () => done.abort(session.signal.reason);
  session.signal.throwIfAborted();
  session.signal.addEventListener("abort", cancel, { once: true });
  const timeout = setTimeout(() => done.abort(new Error("Refresh timed out")), 30_000);
  try {
    return await new Promise<number>((resolve, reject) => {
      signal.throwIfAborted();
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      routes.watch(
        "route",
        { driver },
        {
          version: 1,
          scope: { account: driver },
          visibility: "driver",
          mode: "once",
          signal,
          onState(view) {
            if (view.kind === "confirmed") resolve(view.snapshot.value.count);
          },
          onError(error, reconnecting) {
            if (!reconnecting) reject(error);
          },
          onStorageError: reject,
        },
      );
    });
  } finally {
    clearTimeout(timeout);
    session.signal.removeEventListener("abort", cancel);
    done.abort();
  }
}
```

Use the application's existing action queue and Rust model. Check
`row.compatible` before using a listed action in the preview. Include only
eligible pending actions for the same driver, scope and history. Recompute
when either the view or the queue changes. A route update never acknowledges
a command. Remove old rendered details when a field or key disappears.
Abort the session and invalidate the old offline scope before changing
accounts or entitlements. Choose a stable, non-secret visibility ID.

An interrupted stream retries from the last complete cursor, using the
regular watch backoff and respecting `Retry-After`. A successful complete
cut resets the delay. Partial pages do not reset it.

The default mode follows a live stream. Set `mode: "once"` for one complete
refresh or `mode: "cached"` to open the saved view without a network request.
The default IndexedDB mode stores both arguments and rows. Use
`watchProjection<Row>` for a declaration supplied at runtime.
The tab running the download can report incomplete pages through
`onProgress({ phase, examined })`. The count is cumulative within a batch,
resets on a retry and reveals neither rows nor a resumable cursor.

Use `storage: "memory"` to keep new rows in this tab only. A complete
memory refresh retires the saved copy of that projection before publishing
a possibly narrower field mask. A late response cannot replace a newer
saved revision. Prefer IndexedDB when several tabs need the same slice.
To stop a subscription and remove only its saved view, call
`await route.purge()` while it is active. Ordinary `cancel()` keeps the
saved view. On logout still invalidate the entire account scope.

`get(key)` looks up an immutable row. `read()` orders by canonical JSON key
length and then unsigned UTF-8 bytes. Specify scalar `where` filters,
case-insensitive substring `search`, `orderBy`, `direction`, `offset` and
`limit` to page locally. A missing field differs from null. Ties use key
order. An ordered download can stop once a page in key order is full.
Other bounded reads scan the slice but keep at most twice the requested prefix. Accessing `rows` materializes the entire slice in storage order.

Tabs with Web Locks and BroadcastChannel share a live stream for the same
view generation. Peers read changed buckets from IndexedDB and reload the
view if they miss a commit. Other contexts open separate streams. A
disconnected tab can show the last complete view as `cached`. A partial
batch stays private. Reconnection retries from the last complete cursor.
A locally signed-in screen without transport credentials can use cache-only
mode. An action queue projection poll can refresh that screen from a newer
saved cut in the same history, even if it missed a tab notification. Reopen
in live mode after authenticating. No poll starts on behalf of this observer.
A cold restart reads that cursor and its rows in one transaction. Refusal
or an invalid, out-of-scope or expired cursor clears the saved view and
stops the stream. Check the credentials and scope before reopening.
Use `onError` for terminal failures and `onStorageError` for failed saves.

Projection views use version 6 of the journal, or version 8 with guarded edits. Version 8 preserves v6 blocks and v7 commands in place. Both layouts accept versions 4 and 5.
It adds a store for blocks and indexes for staging and row budgets. The
existing migration still copies legacy version 1 views. Reload older tabs
before upgrading. A version 5 client cannot open the upgraded database.
Settle pending actions on an incompatible preview before switching builds.

A projection shares the ordinary view lease, eviction and erasure
rules. New multi-page downloads group ordered keys into blocks of 48 rows.
Inserting into a full range splits it above 96 rows. Single-page downloads
use hash buckets. A scalar edit or insertion writes
one keyed row alongside the packed copy and advances the cursor in the
same transaction. A removal, omitted field, type change or nested replacement
rewrites that block and clears its keyed edits so the withdrawn data is gone.

Only a fresh download can store complete blocks ahead of the last page.
These rows have no saved view or resume cursor. The final transaction checks
the lease, budgets and staged block count before publishing. Cancellation,
revocation and failed saves discard unfinished work. A new reader of that
view reclaims interrupted work immediately. Other abandoned prefixes expire
after one minute and are swept when another download starts staging blocks. The origin allows
up to four such downloads, each limited to its row budget and at most
16 MiB. A download that cannot stage falls back to one atomic save.

The default scalar update can leave the earlier value in its packed bucket.
If a substitution such as a redacted string must also remove the original,
set `scrubReplacements: true` on all writers from the first download.
On an existing view, stop the other writers and run a single refresh with
this option to repack all saved rows. Later updates repack only the changed
buckets. The saved view retains that preference across tabs and restarts.
To return to keyed edits, purge the view and download it again.

A different block layout, saved cursor or coalesced save can require replacing every
bucket. If a replacement fails, the SDK stops and invalidates the saved view
to avoid restoring an omitted field or key.

The default budgets per view are 10,000 rows and 16 MiB of UTF-8 encoded
row pairs. The shared store retains at most 64 views across the origin and
evicts older confirmations first. On the client, `budget.scopeRows` defaults
to 200,000 committed projection rows per offline scope and `budget.totalRows`
to 500,000 across this origin. Use the same limits in all tabs. A growing
view that would exceed either limit fails to save. Ordinary offline query
results and pending actions do not count as projected rows. Browser storage
can run out sooner, including while saving keyed edits.
Set `maxRows`, `maxBytes` and the page `limit` (1–256, default 256) for your application.
An over-budget update stops without publishing a prefix. A saved view
exceeding the current limits is ignored.

## Query saved data with a Rust model

The delivery example lets a driver search for a prefix they have never tried before, even after restarting offline. The screen watches the first `route_page` for the authenticated driver and follows cursors to the end of the route. IndexedDB stores the assembled route and keeps pending deliveries in a separate journal. A small Wasm module combines the two in memory for each search. The server uses the same Rust functions for `search_route` and `mark_delivered`.

Build the browser module separately from the server guest. Run this from the checkout root and serve `target/wasm32-unknown-unknown/release/flower_route_model.wasm` at `/sdk/route-model.wasm` alongside the application. The npm package supplies the loader. The application supplies the model.

```sh
cargo build --locked -p flower-route-model --features browser --lib --release --target wasm32-unknown-unknown
```

Use the generated contract for the routes guest. Create one instance per login. Pass the value from a cached or confirmed watch, the pending action arguments in submission order and the current search text.

Use `loadWorkerModel` to fetch, compile and run the Rust model in the SharedWorker. Pass the login's abort signal and await each evaluation. The worker shares simultaneous downloads and compiled code across tabs, but gives each login its own instance, byte budget and memory. It caches up to four compiled models of at most 2 MiB each and checks the fetched bytes on every load. The delivery screen keeps the route in the worker across searches and ignores results superseded by a new prefix, route or journal.

```ts
import { loadWorkerModel } from "@ipsomachina/flower-browser";
import type { Queries, Mutations } from "./routes.js";

type Route = Queries["route_snapshot"]["result"];
type Action = Mutations["mark_delivered"]["args"];
type Search = Queries["search_route"];

export async function openRouteSearch(signal: AbortSignal) {
  const model = await loadWorkerModel<Route, Action, Search["args"], Search["result"]>(
    new URL("/sdk/route-model.wasm", location.origin),
    { signal },
  );
  return (snapshot: Route, actions: readonly Action[], prefix: string) =>
    model.evaluate({ snapshot, actions, query: { prefix } });
}
```

- Only include actions from the same account, deployment, contract, driver and database history. The delivery screen observes the first outstanding action per parcel independently of the visible journal page. Copy the driver from the saved route into the delivery and pass the watch snapshot’s decimal `history.incarnation` as `expectedIncarnation`. This pins even the first offline gesture to that driver and history, before the queue has obtained a retry identity.
- Show `remaining` and `pending` separately. Search covers every downloaded stop, including those outside the visible page. When `complete` is false, zero matches means no matches **in the saved portion**. Clear the view when the watch becomes empty. Recompute it when the journal or confirmed snapshot changes. Only Flower can authorize a delivery and issue its receipt.
- Cache the model and application assets together for offline starts. If the model is unavailable, the delivery screen shows the unfiltered route and retries the preview when the browser comes back online. Abort the signal and discard the instance on sign-out. Version the saved view whenever its schema or meaning changes.

For another application, put the pure rules in a shared Rust crate. Export a function of type `fn(Input) -> Option<Output>` with `flower_offline::export!(evaluate)` in its browser build. Deserialize `{ snapshot, actions, query }` with Serde, validate the inputs and return `None` if they cannot be evaluated. Keep authorization, storage and side effects in the server guest. See the [route model](https://github.com/ipsomachina/flower/tree/main/sdk/typescript/integration/route-model) and [browser adapter](https://github.com/ipsomachina/flower/tree/main/crates/flower-offline).

Use trusted application code. With a same-origin URL, `loadWorkerModel` starts a module worker and sends plain data through a message port. Its `worker` property reports whether it is running there. If the worker cannot start or is interrupted, the SDK evaluates locally. Passing a precompiled `WebAssembly.Module` or setting `sharedWorker: false` also selects local execution. Aborting the login rejects pending work and releases the worker instance.

Use `loadOfflineModel` for synchronous evaluations in the calling context. A local model built with the current `flower_offline::export!` also supplies revision ordering and dispatch decisions. Pass `transitions: () => model?.transitions` to an offline watch and its action queue to use those rules. The SDK has equivalent TypeScript rules for synchronous decisions when the model lives in another context or lacks these exports.

Both loaders require a module with no host imports. Pass `{ maxBytes }` to set the UTF-8 byte budget for each JSON request and response. It defaults to `defaultOfflineModelBytes` (1 MiB). Use the optional `decode` callback to validate the result at runtime. Show the saved view with a warning if the model is unavailable.

## Mutation outcomes and recovery

For a conditional write, pass `{ expectedRevision: snapshot.revision }` to `mutate` or `prepareMutation` using the revision from a watch snapshot. A mutation receipt also carries a revision. The value is a `bigint` for the whole database. An intervening write can cause Flower to return `stale_revision`. Refresh the data before deciding whether to submit a new intent. A prepared mutation retains the original revision on every send.

For a single delivery, `await app.mutate("pizza.tip", { shop, amount: 3 })` includes the generated `idempotencyKey` in its result. To retain the intent before making a request, call `prepareMutation` as above. Pass `{ idempotencyKey: savedKey }` to use your own key. Each send rechecks the credential context before sending the captured arguments, credentials and key. If reading a request option triggers an account switch, the SDK stops the old call before dispatch. A mutation keeps its idempotency key. Call `app.invalidateIdentity()` at sign-out or account switch. This releases saved mutation payloads, cancels pending requests and discards late responses from the previous identity. A write interrupted after dispatch returns its key with `execution: "unknown"`. Reconcile that write under its original account. Retrying an old handle then returns `client_identity_changed` with `execution: "not_started"` without sending it. If credentials rotate for the same account, prepare the original arguments with the original key after confirming that identity. Each delivery through a prepared handle is explicit.

After an interrupted write, `!receipt.ok && receipt.error.execution === "unknown"` means the application can show **Confirmation pending**. Certainty describes each attempt. A later authorization refusal or an abort before dispatch leaves the first outcome pending until a receipt or reconciliation establishes what happened. Retain the prepared intent. Within the database's retry window, call `await tip.send()` to retrieve its recorded outcome. Use the optional durable queue below for automatic recovery across reloads. A prepared handle lives in memory and belongs to its original credential context. Flower can replay the outcome, including a recorded business failure, with `duplicate: true`.

A plain key identifies one intent. The server accepts different content under that key and returns the first receipt. The default `cargo flower serve` window is 24 hours (collection normally occurs within 24–27 hours). Operators can change retention. After collection, resending a plain key can execute a second write. Reconcile with application state when the window is over. See [Flower's receipt semantics](https://github.com/ipsomachina/flower/blob/main/web/docs/concepts/retries.html).

## Record a mutation offline

Import the optional action queue in the part of the application that handles offline writes. Use the generated mutation contract from the deployed manifest. Creating a queue activates its journal, scheduler, retention requests and inter-tab notifications. Importing the ordinary client or using its existing methods leaves these facilities inactive.

```ts
import { createActionQueue, type ActionSession } from "@ipsomachina/flower-browser/actions";
import type { Mutations } from "./routes.js";

// The sign-in flow owns both the provider and the signal for this login.
declare const readSession: () => ActionSession | undefined;
declare const login: AbortController;
declare const parcel: string;
// Both values come from the route that the driver is looking at.
declare const driver: string;
declare const incarnation: string;
const queue = createActionQueue<Mutations>({
  endpoint: new URL("/flower/", location.origin),
  db: "sdk",
  module: "routes",
  contract: "routes-delivery-v2",
  session: readSession,
  signal: login.signal,
});

const intent = crypto.randomUUID(); // One ID per user gesture.
const saved = await queue.enqueue(
  "mark_delivered",
  { parcel, intent, driver },
  {
    intentId: intent,
    orderKey: parcel,
    expectedIncarnation: incarnation,
  },
);
// Show the pending state only after the IndexedDB write commits.
const stop = queue.observe("mark_delivered", saved.id, (row) => {
  if (row?.receipt?.state === "confirmed") showDelivery(row.receipt.value);
  if (row?.receipt?.state === "rejected") {
    const refusal = row.receipt.refusal.declared("PARCEL_REASSIGNED");
    showReason(refusal?.message ?? row.receipt.refusal.code);
  }
  if (row?.status === "verify" || row?.status === "blocked") showReason(row.reason);
  if (row && ["queued", "sending", "retry", "auth"].includes(row.status)) {
    showPending("Awaiting confirmation");
  }
});
```

Here `showDelivery`, `showReason` and `showPending` are application UI callbacks. `observe` starts with the current durable state, including after reload. Call `stop()` when the screen closes. `get(alias, id)` retrieves one action in the active scope. `page({limit, after})` and `observePage({limit, after}, callback)` traverse actions in local insertion order. Pass a page’s `next` as `after`. The default limit is 32 and you can request up to the journal capacity of 4,096 entries. Use `observeHead(orderKey, callback)` to show the earliest unfinished action next to its parcel even when the history screen displays another page. Use `observeHeads(orderKeys, callback, batchSize)` to read all requested keys in one IndexedDB transaction. The optional batch size defaults to 100 concurrent lookups. It returns a map to the callback with `undefined` for each key that has no outstanding action. Each action in a page or single-action snapshot carries a generation, a machine-readable reason, the attempted delivery count and any next scheduled time (Unix milliseconds).

Use `observeProjection(orderKeys, revision, callback, batchSize)` to combine a saved view with its journal. The callback receives the head map and an array of confirmed actions for those keys whose receipt or proof query is newer than the view's revision. Both come from one IndexedDB transaction, even when the confirmation falls outside the visible journal page. Match each action to the view's history and application identity before using it. Subscribe again when the view changes. Keep the confirmation until the saved view catches up.

Each gesture gets a random local `id`. An optional application `intentId` allows two callers recording the same gesture to recover the existing action. Keep the argument content, alias, contract, order key and precondition stable. Reordered object members can recover the same action and its original wire bytes. Incompatible reuse rejects. Explicit `null` travels as JSON null. An optional `expectedRevision: bigint` pins a u64 precondition. Getters and `toJSON` run when the user records the action. Later edits to the argument object cannot change delivery.

### A delivery decision

| Status                   | Meaning and UI action                                                                                                       |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------- |
| `queued`                 | Saved locally, never sent. `awaiting-retry-identity` is possible on first use offline. Show the pending intention.          |
| `sending`                | An ongoing or interrupted dispatch has a durable key and lease. Its effect is already uncertain.                            |
| `auth` / `retry`         | Wait for the session or the next eligible attempt. The `certainty` field preserves any uncertainty from an earlier attempt. |
| `confirmed` / `rejected` | A recorded decision. Read the typed receipt. `proof` identifies an explicit business reconciliation.                        |
| `verify`                 | Automatic delivery has stopped. Consult an authorized business record for this exact gesture.                               |
| `blocked`                | Inspect `reason` and `certainty`. A changed contract, invalid envelope or exhausted retry budget needs attention.           |
| `cancelled` / `retired`  | The user closed a never-sent gesture, or explicitly retired a blocked action whose nonexecution was established.            |

`certainty` distinguishes `never-sent`, `not-executed`, `unknown` and `decided`. A transport failure can leave `retry` with `unknown` certainty. A later receipt can resolve it. A later “not started” or access refusal leaves a prior possible execution outstanding. A log position on an admission refusal does not establish a business outcome. A zero-position response can establish an outcome only when Flower identifies a replayed receipt. A committed receipt includes the server's available revision, position, per-group positions, per-database revisions, read token and duplicate flag, including for a business rejection. Counter fields retain their full u64 precision as `bigint`. Optional per-alias `decoders` validate successful application payloads when presented. A decoder exception leaves the durable confirmation and metadata available with reason `application_decode_failed`. Restore a compatible decoder to read the result.

The queue obtains the current database retry identity from `GET /v1/retry?db=…`. A fresh, offline-only installation can save a gesture before discovering an initialized identity with a nonzero incarnation. Before each dispatch the worker atomically claims a generation and records its possible execution and `f1` key. The key binds the history, epoch and SHA-256 digest of the local intention. Flower checks the command contents and principal when it receives that key. The queue retains the same key, arguments and precondition across timeouts, browser restarts and token rotation.

After a lost response, identical redelivery can retrieve the receipt. Flower can accept a predecessor incarnation after a partition move. A restored history or retired epoch can refuse the old key. `GET /v1/retry` reports retention policy and identity. The mutation response establishes whether its receipt can still be recovered. Changing the device clock can change when a local deadline wakes the worker. Flower checks the original key against the current history and retention floor on every submission. After a lost reply, HTTP 401 leaves the action in `auth` with `unknown` certainty. Call `credentialsChanged()` after the same account signs in again to replay the original key. HTTP 403, a key collision or an unavailable receipt after an uncertain dispatch require verification. Application proof may also be unavailable. Leave the action visible in that case.

When redelivery recovers a scoped business refusal, Flower returns its original revision and position with `duplicate: true`. If Flower reports `outcome_unavailable`, the queue enters `verify`. Resolve it with authorized business evidence. New f1 receipts are bound to the authenticated subject and tenant across credential rotation. Upgrade all serving members before relying on this protection. A stored f1 receipt from an older node contains no owner proof. The upgraded node returns `outcome_unavailable` for matching legacy content. Keep the original key and reconcile with authorized business evidence.

A guest can also return an error code that Flower uses for routing or admission. A current node identifies a durably recorded refusal with `receipt_recorded: true` and its commit coordinates. The queue can then display the business refusal and its details on the first response as well as on replay. Without this evidence or a matching duplicate receipt, reserved codes retain their conservative recovery semantics.

If a mutation reply is unreadable, the queue can retry HTTP 200, 429, 502, 503 and 504 with the original request ID. HTTP 401 still allows credential renewal. A terminal HTTP refusal with an unreadable body or an unsupported Flower protocol version leaves the action in `verify` for reconciliation. Neither supplies a receipt.

```ts
const checked = await app.query("delivery_evidence", { intent });
const pending = await queue.get("mark_delivered", saved.id);
const history =
  checked.ok && checked.readToken
    ? BigInt(checked.readToken.incarnation).toString(16).padStart(16, "0")
    : undefined;
if (
  checked.ok &&
  checked.value?.parcel === parcel &&
  checked.value.intent === intent &&
  checked.value.driver === driver &&
  checked.readToken &&
  pending?.intentId === intent &&
  pending.certainty === "unknown" &&
  history &&
  pending.requestId?.startsWith(`f1:${history}:`)
) {
  await queue.reconcile("mark_delivered", saved.id, {
    actionId: saved.id,
    state: "confirmed",
    value: checked.value,
    readToken: checked.readToken,
    source: `routes.delivery_evidence/${intent}`,
  });
}
```

In this snippet `app` is a routes client using the same login. Flower authenticates the query. The application checks the parcel and intention, then matches the proof query’s read token to the database incarnation in the action’s durable key. This prevents a different history served at the same URL from supplying evidence for this gesture. Reconciliation writes the outcome locally. A rejected outcome takes `{ actionId, state: "rejected", refusal, source }`. A new gesture after a user's decision receives a fresh action and business intention ID. For example, after a first dispatch under an obsolete history returns `wrong_history` with `not-executed` certainty, let the user dismiss it with `retire(alias, id)`. Retirement releases its order key. If the user still wants delivery under the new history, enqueue a new intention. An earlier possible execution instead requires evidence.

### Scheduling, sessions and storage

If a tab has no credentials or cannot encode them before dispatch, only that worker reports an `auth` wait. Both omitted credentials and JSON `null` count as absent. A signed-in tab can immediately send the same pending action. A server-imposed wait still applies across the scope. A confirmed reconciliation can include the proof query's `readToken`. The queue checks the database and incarnation and retains it as `proofToken` so projections can use the proof even after a restart.

Give dependent actions the same `orderKey`, for example the parcel ID. Calls to the same queue with that order key retain their invocation order, including when an argument getter enqueues another gesture. Across tabs, the journal’s committed insertion order establishes the sequence. The earliest unfinished action holds it until resolved. A blocked or uncertain parcel can coexist with deliveries for other parcels. Each worker considers up to 16 eligible actions per batch and submits sequentially. A scope shares four active dispatch leases across its tabs. A stalled lease can expire after eight seconds. Another tab can send the identical request while an old reply is in flight. IndexedDB generation checks fence late owners. Flower's scoped receipt protects the business effect.

A queue resumes on creation, network and foreground events and periodic polling while open. A closed browser resumes when the application reopens and identifies the account. `resume()` asks the worker to process eligible records. `pause()` stops this queue instance until an explicit `resume()`, including across credential renewals. Other open tabs can own work. Use `waiting()` or `observeWaiting(callback)` to inspect a wait shared by the scope, for example `retry_identity_uninitialized`, `authorization_wait` or `retry_after`. The gate reports its `nextAt` and consecutive `failures`. When a longer local authorization wait overlaps a shorter server deadline, `retryAfterUntil` records the server deadline. Credential renewal can release the local wait once the server deadline passes. An absent gate leaves individual action deadlines in force. Retry deadlines, backoff with jitter and server wait hints survive reload. Five consecutive unsuccessful mutation submissions exhaust the budget. An action in `auth` keeps waiting for a login beyond that, and `credentialsChanged()` restores its full budget. A local credential failure before fetch preserves the previous certainty and attempt count. An HTTP Retry-After survives a truncated response body and credential renewal. A late authorization refusal for a retired token leaves the renewed login eligible once any server deadline passes. A lower epoch or retention floor for the same known history produces a visible `retry_identity_regressed` wait. After investigating `attempt_budget_exhausted`, call `retry(alias, id)` to allow another bounded set with the original key.

Return account ID, organization ID and fresh JSON credentials from one synchronous `session()` snapshot. Use stable opaque local IDs. A locally identified user can enqueue while credentials are unavailable. Provide credentials when authorized and call `credentialsChanged()` after renewal. Broadcast sign-in state changes through your application's normal session mechanism to every tab. Abort the old login's signal or call `queue.lock()` synchronously at logout, organization change or deployment switch, then clear the screen. Create a fresh queue for the next login. An old instance stays locked. The same account can reopen its journal. The scope includes the normalized API origin and proxy path, database and module.

Transport credentials belong only in the provider. Keep tokens out of scope IDs, arguments, intent labels, proof strings and business results, all of which may be retained. IndexedDB is shared by scripts with access to the browser profile and application origin. The SDK's scope checks isolate application sessions through its API. Inter-tab notifications carry an invalidation signal; recipients read state from their own scope.

IndexedDB keeps independent references for the action list, intention IDs and ordered lanes. A stored decision whose receipt fails validation appears as a blocked, unreadable record. `enqueue` rejects a new action if it would put the journal over 4,096 entries or 32 MiB per scope. This budget includes a 1 KiB reserve per action for claim and status metadata. Larger receipts can push the journal over budget. The queue retains the full receipts and continues processing existing actions. The browser may enforce a smaller origin quota. `forget(alias, id)` frees a terminal record and its application intent ID. `cancel(alias, id)` accepts a gesture known never to have been dispatched. Pending and uncertain actions require an explicit user decision to remove. A full `purge()` pauses the instance and erases its scope, including uncertain actions. Recording operations already bound to the erased scope generation reject if their digest finishes later. Obtain the user's decision while the original session still owns the queue. An issued request may still commit. Losing its key can also lose the ability to recover a receipt. Keep the queue locked on ordinary logout. Separately call `app.invalidateIdentity()` and await `app.invalidateOfflineScope(oldScope)` to clear personal views.

Handle a rejected `enqueue` before displaying local confirmation. Failed reads and background writes surface through the returned promises or `onError("action_storage_unavailable")`. A transaction which fails to save a server receipt leaves the earlier claim recoverable. Observers see terminal outcomes after successful storage. A committed IndexedDB transaction survives the normal close/reopen cycle. Site-data clearing, browser eviction, private-profile deletion or device loss can remove the journal. Deploy the application on HTTPS or loopback with IndexedDB and Web Crypto.

Supply a new `contract` version whenever wire shape **or meaning** changes. Each worker dispatches only actions from its own contract. It shows unfinished actions from other contracts as `blocked` with reason `contract_changed`, leaving their stored state intact. A tab with the matching contract can still send eligible actions. An unfinished action holds its `orderKey` across versions. Keep the server compatible with outstanding commands and lock obsolete workers before retiring a contract.

Pages, head observers and projections return `ListedAction<M>` entries. Check `row.compatible` before using `row.alias` to select a handler from the current contract. Entries from another contract and unreadable entries have `compatible: false`, a string alias that may be empty and no typed receipt.

Inspect the old version under its own contract, cancel a never-sent action or reconcile an unknown effect before replacing it. Restore the matching decoders to read decided outcomes. Unknown or invalid journal formats are exposed for inspection under an opaque ID. A migration must preserve content, scope, possible execution and key. Changing any of these requires an explicit new gesture.

### Run the delivery screen

The package includes the compiled UI for the `routes` example module. Pass its address and the same login provider used for the queue.

```ts
import { mountDeliveryScreen } from "@ipsomachina/flower-browser/examples/mark-delivered";

const screen = mountDeliveryScreen(document.getElementById("routes")!, {
  endpoint: new URL("/flower/", location.origin),
  model: new URL("/sdk/route-model.wasm", location.origin),
  sharedWorker: true,
  pageSize: 250,
  maxRouteBytes: 4 * 1024 * 1024,
  db: "sdk",
  module: "routes",
  session: readSession,
  signal: login.signal,
});
```

[Build and serve the model](#query-saved-data-with-a-rust-model) for local search and preview counts. The first page carries a per-driver version. Assignments, reassignments and deliveries update the affected drivers’ versions in the same transaction. This wakes a watch even if only a later page changes.

The browser sends the saved driver when opening or reconnecting a watch and the first page’s driver with each cursor. It checks the database history, driver and version of each response. If the server is still establishing its history, the browser keeps the saved route and retries the watch, even for a single page. If the guest reports `DRIVER_CHANGED`, or a first page or a route saved by another tab names a different driver, the screen clears the old account’s saved views immediately. A newer first page cancels the previous download. Only a finished traversal or an explicitly byte-limited result replaces the saved view. An access refusal clears it.

When a tab downloads fewer stops, Flower keeps the wider saved route if the database history, driver and route version still match. An unrelated write can advance the database revision without changing that route. Each tab still applies its own byte budget when it opens the saved route.

The example exports `deliveryDefaults` and `deliverySettings(overrides)`. Pass any of these positive integer settings to `mountDeliveryScreen`.

| Option               |    Default | Meaning                                                                                                                              |
| -------------------- | ---------: | ------------------------------------------------------------------------------------------------------------------------------------ |
| `pageSize`           |        100 | Stops per server request, IndexedDB read batch and display page. The engine allows up to 10,000 rows per scan.                       |
| `journalPageSize`    |         32 | Entries per visible action page, up to 4,096.                                                                                        |
| `maxRouteBytes`      |  1,048,576 | UTF-8 bytes for the JSON array of parcel IDs, including brackets and separators. A budget of at least two bytes fits an empty array. |
| `maxModelBytes`      |  1,048,576 | UTF-8 bytes per Wasm request and per response.                                                                                       |
| `maxWatchEventBytes` | 16,777,216 | Bytes buffered per event or HTTP refusal on the route watch.                                                                         |
| `pageTimeoutMs`      |     20,000 | Deadline for each continuation, including its response body.                                                                         |
| `retryDelayMs`       |        250 | Initial delay before reconnecting the route watch or restarting an interrupted traversal.                                            |
| `maxRetryDelayMs`    |      5,000 | Backoff ceiling. The initial delay and server retry advice take precedence.                                                          |

Changing the page size preserves the saved view. A smaller route budget also applies to previously saved data. When the next stop would exceed the budget the screen marks the route **Partial route**. The model can evaluate independent stops in smaller groups and reassemble them in order. If even one stop and its action cannot fit, the screen shows the unfiltered saved route with a warning.

The action list displays local gestures and “Awaiting confirmation” beside a pending parcel. A parcel can leave a route through reassignment or delivery. Only the server decision or an authorized `delivery_proof` for the gesture establishes the outcome. The guest checks that the original driver matches both the current principal and the current assignment. A reassignment displays “Rejected · parcel reassigned”. If the same credential now identifies another driver, the guest returns `DRIVER_CHANGED`. After five unsuccessful submissions, “Retry delivery” starts another bounded set of attempts with the original request ID.

If the receipt arrives before the route refresh, the screen hides the confirmed parcel even on an offline restart. A later assignment can put it back on the route. Use “Close without delivery” to release a blocked parcel when the gesture was never sent or Flower established that it did not execute. “Remove from journal” frees space by deleting a selected settled entry after confirmation. For successful deliveries, the screen checks that the displayed and saved routes cover the receipt’s revision in the same database history. A restore starts a new history, so receipts from the previous history stay protected. If a tab misses both a confirmation and its removal, the next journal poll checks for a newer saved route in the same history. If the cache has evicted that route, the tab hides its older copy. It remembers the saved revision across reloads and can display the route again when a tab or the server supplies that revision or a newer one. The poll also checks the history in IndexedDB even if this tab failed to save its first route. When a peer saves a new history after a partition move, the tab clears the old route until its watch receives a fresh snapshot. Pending and uncertain actions remain protected.

Deploy the routes guest, screen and browser model together. To resolve an uncertain delivery, sign in and look up its proof. The screen checks the driver, parcel, intent and database history before accepting the proof.

The `delivery_evidence` query reads the original proof and the current assignment in one snapshot. Its read token gives the revision at lookup time. If the dispatcher already assigned the parcel back to this driver, `assigned_here` is true. The screen saves that flag with the proof and keeps the stop visible on the saved route, even after an offline restart. The original `delivery_proof` query remains available for callers that only need the delivery record.

A locally signed-in tab without credentials can reopen the saved route without making anonymous watch or proof requests. It follows updates saved by another tab even when the route has no parcels. Call `screen.credentialsChanged()` when credentials become available or change. Await `screen.logout()` on the active screen before aborting the login or switching account. This locks the journal, clears the personal view and detaches the DOM. Closing an ordinary screen retains its cache for the next visit.

If the browser cannot erase the cached route, `screen.logout()` rejects. The screen is already blank and its queue is locked. Retry `screen.logout()` after storage recovers, while the original login is still active. A successful retry completes the physical erase.

For a cold start offline the application shell must also be available. The integration harness installs a service worker while online and caches the shell and installed ESM modules. API traffic, credentials and the connectivity probe use the network. The browser tests reopen the same Chromium profile with network access disabled, recover the queued gesture and then reconnect. The harness's drop-after-commit proxy and dispatcher's independent effect counter distinguish a missing reply from a missing write. Run `pnpm run test:integration` with the prerequisites below to reproduce these cases.

## Contracts and diagnostics

The SDK checks the protocol envelope. Flower checks method arguments on the server. The client trusts the deployed module to produce the result and declared error shapes in its manifest. Generated TypeScript types provide editor completion and compile-time checks. Keep the generated contract aligned with the deployment. Pass JSON values for arguments and credentials. Convert containers such as JavaScript maps and sets to the shape your module expects before calling the SDK. Omit optional fields or send explicit `null` where allowed. A successful response must contain `value`, even when its value is `null`.

A failed call returns `error.kind` (`authorization`, `business`, `server`, `transport` or `invalid-response`), `execution` and `retryable`. When reported, status, headers, code, message, details, ordering, read token and retry delay remain available. On a successful mutation, `revision` and `position` are both present. For conflicting receipt or retry advice, `reportedExecution` and `reportedRetryAfterMs` preserve the server’s values. Local configuration and JSON serialization errors reject the call promise. Invalid inputs to `prepareMutation` throw synchronously. On a business failure, `error.declared("TASK_DONE")` matches a code declared by a typed Rust method and returns its generated error shape or `undefined`. Host or validation codes can also occur. Direct calls trust method-specific payloads. The optional action queue also supports application-supplied result decoders.

Numeric protocol counters (including revision and position) are `bigint`. Decimal strings in read tokens and application wire types stay strings. The decoder reads numeric protocol counters from the original JSON text and preserves the full u64 range. Application values use ordinary JSON number semantics.

## Development

The SDK development checks run on Node.js 24 in CI.

Use `nix develop` at the repository root for the pinned pnpm and Node.js tools. In `sdk/typescript`, run `pnpm install --frozen-lockfile`, `pnpm test`, `pnpm run check` and `pnpm run test:pack`. The packaging test installs the archive in an empty consumer, compiles the examples from the packaged README and `test/example.ts`, checks strict consumer types with both the minimum and development TypeScript versions under NodeNext and Bundler resolution, and imports the ESM client.

Run `pnpm pack` to build a local SDK archive. You can install it with `npm install /path/to/archive.tgz` or set `FLOWER_TEST_ARCHIVE` to its path for `pnpm run test:pack`, `pnpm run test:integration` and `pnpm run test:browsers` to test those exact bytes.

For `pnpm run test:integration`, use `nix develop` or install Process Compose, the workspace Rust build tools and the `wasm32-unknown-unknown` target. Set `CHROME_BIN` to an installed Chrome executable or run `pnpm exec playwright-core install chromium` first. The harness installs the tarball in a fresh consumer, builds Flower and the example modules, checks the generated contracts and runs temporary local nodes under Process Compose. Browser pages import the installed ESM and exercise live updates, reconnection, cancellation, offline reloads, reassignment, access refusal and cross-tab account changes through a same-origin proxy. Playwright is a development dependency used only to drive the browser.

Run `bash integration/run.sh --sql` from `sdk/typescript` to test the SQL joins example on its own. The harness compiles a consumer against the generated `sql-queries` contract and runs it in Chrome against the installed package. The browser checks row and field visibility through INNER and LEFT JOIN, then reconnects a live watch after switching the same URL to a database with a different history. This scenario also runs in `pnpm run test:integration`.

### Desktop and mobile browser checks

`pnpm run test:browsers` runs the reassignment, lost response and expired receipt scenarios against the installed package and a live Flower node. Choose drivers with `FLOWER_MATRIX_TARGETS`, a comma-separated list. For desktop and emulated mobile coverage of online calls and watches, pass the same portable targets to `pnpm run test:integration`. Install the pinned Firefox and WebKit builds with `pnpm exec playwright-core install firefox webkit`. For example, on macOS with Safari WebDriver and an Xcode iPhone simulator available:

```sh
FLOWER_MATRIX_TARGETS=chrome,firefox,safari,safari-ios,chrome-android-emulated,firefox-android-emulated pnpm run test:browsers
```

The portable targets are `chrome`, `firefox`, `webkit`, `chrome-android-emulated`, `firefox-android-emulated` and `webkit-ios-emulated`. The emulated profiles exercise phone dimensions and touch input on desktop engines. The Safari iOS target terminates and relaunches Mobile Safari on a disposable iPhone simulator. On macOS, Safari WebDriver closes all application tabs and opens fresh ones in the same isolated session so IndexedDB survives. Chrome and Firefox restart with the same temporary profile. Set `CHROME_BIN` or `FIREFOX_BIN` to select an installed executable. The test output reports the browser identity and the independent server counters for each target.
