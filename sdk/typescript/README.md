# Flower browser client

Use the public HTTP aliases and wire types from your deployed Rust module in a browser or another Fetch runtime. The ESM package has no runtime dependencies. The development package name is `@flower-local/browser`.

## Install and generate a contract

In a Flower checkout, run `npm ci && npm pack` in `sdk/typescript` to build the SDK archive. Install the Flower CLI with `cargo install --path crates/cargo-flower` from the repository root if needed. In your application, install the archive and generate the TypeScript contract from the manifest you deployed.

```sh
npm install /path/to/flower-local-browser-0.3.0.tgz
cargo flower contract typescript --manifest goblin-pizza.manifest.json --out goblin-pizza.ts
```

Import the ESM package through your bundler or browser import map. Use TypeScript 5.4 or newer with `strict` and `exactOptionalPropertyTypes`. This example uses the generated `goblin-pizza` contract and a `userToken(): string` function from the application's sign-in flow.

```ts
import { createClient } from "@flower-local/browser";
import type { Queries, Mutations } from "./goblin-pizza.js";

const app = createClient<Queries, Mutations>({
  endpoint: location.origin, db: "sdk", module: "pizza",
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

Flower delivers full snapshots. The first snapshot on each connection has `reset: true`, so a view can replace its state after missed updates. Reconnects use increasing, cancellable delays and honor the server's retry hint. The server on this branch reports a leader transition as retryable. Older v1 servers can report `forward` with `retryable: false`. Reopen that subscription after election.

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

| `onState` / `board.latest` | What it means |
| --- | --- |
| `empty` | No usable result for this view. This includes a first visit and a view cleared after an access refusal. |
| `cached` | A full result restored from this device or retained after the stream disconnected. Show its last confirmation time. |
| `confirmed` | Flower returned a complete result for this subscription. Replace the displayed value, including any removed rows or fields. An empty array and a valid `null` are results. |

Both populated states carry `snapshot` and `confirmedAt`. The timestamp is the device time when the SDK received the snapshot, in milliseconds since the Unix epoch. Restoring it preserves that timestamp and the exact `bigint` protocol counters. During a network outage the saved result reflects the permissions in force when Flower last returned it. Flower applies current permissions when it delivers the next result. A slow disk read cannot overwrite a fresh result.

`board.latest` is `undefined` before the first state and after `board.cancel()`. The callback and `latest` share the same object. Treat the snapshot as read-only, including nested values. For example, copy an array before sorting it for display.

### Identify the view

The SDK keys each view by API origin and base path, database, module, account, optional organization, contract version, query alias and JSON arguments as sent. Mounts `/a` and `/a/` share a view. Mount `/b` on the same origin has its own. Object member order is immaterial. Array order and exact numeric tokens are significant.

Choose arguments and result fields that your application can retain on the device. The SDK stores the arguments and full results. Transport credentials and headers stay outside the cache. When a token rotates for the same account, reopen with the same scope and version to reuse the saved result. Supply a nonempty `version` and change it when the result shape or its meaning changes. The SDK checks the stored snapshot envelope and relies on your application's version for the payload inside it. Use `watchOffline` to open a saved result. Ordinary `query` calls and mutations require a connection, even with previously used arguments.

### Close the view or change accounts

Call `board.cancel()` when leaving the component. This stops callbacks immediately and keeps the saved view for a future visit. While the page remains open, a snapshot already received can finish saving under its original account.

On sign-out or an account or organization switch, run `leaveAccount()` above **before opening the next account's views**. `invalidateIdentity()` synchronously retires this client's active requests and subscriptions. `await app.invalidateOfflineScope(scope)` removes every saved query and version for that scope in this deployment, database and module. If deletion rejects, retry it before switching. IndexedDB deletes the records and revokes older writers in one transaction. Other tabs check the revocation before delivering a delayed snapshot or error. BroadcastChannel and storage events prompt idle tabs to clear their screens. A tab that misses those notifications rechecks on its next delivery or when it returns from the browser's back/forward cache.

### Handle refusals and interrupted watches

| Event | Watch behavior and application action |
| --- | --- |
| Network interruption | A displayed result becomes `cached`. Use `onError(error, reconnecting)` to show whether the transport will retry. |
| HTTP 401 or 403, or an authorization refusal in the stream | The SDK clears the view and starts erasing its saved result. HTTP headers trigger this immediately. A delayed error body can be discarded if the original account can no longer be verified. |
| Flower reports `watch_scope_changed` for a changed principal | The watch stops and invalidates the whole old scope. Open a new subscription for the signed-in principal. |
| Credentials become unavailable on an active watch | The watch clears the screen and reports `client_credentials_unavailable` once. When credentials recover, the same account can reopen its saved view. |
| Startup reports `client_offline_view_changed` | The SDK emitted `empty` and stopped because it could not rule out a concurrent invalidation. Verify the current identity and open a fresh watch. |

The initial `watchOffline(...)` call throws synchronously if the credentials provider fails before a subscription exists.

When Web Locks and Web Storage are available, the SDK can distinguish unrelated logouts using a history of 64 coordinated erasures. A gap in that history, a previously unseen erasure, or two tabs initializing a fresh browser profile can require a fresh watch.

### Storage limits, outages and upgrades

IndexedDB holds up to **64 complete results per application origin**. Saving a new result at capacity evicts the oldest other result by confirmation time. Up to **512 distinct view keys** can reserve space across scopes, including keys whose results were evicted. Invalidating an unused scope frees its slots.

While a write is in flight, the SDK keeps the latest complete snapshot waiting to be saved. Within the same group and incarnation, even a reset must reach the last saved revision. A reset can establish a lower revision when the history changes. Ordinary frames from a different history cannot replace it. Two explicit resets from different histories have incomparable revisions, so the last committed reset supplies the saved baseline. Revisions from two streams without history identifiers are also incomparable.

Use `onStorageError` to report a quota failure or inaccessible storage. A server-confirmed result can still be displayed if saving it fails. A new watch that cannot open IndexedDB or read the deletion journal skips the disk cache and starts online. If a previously accessible database goes away, a watch can continue showing live results while its Web Storage revocation stamp remains unchanged. If it has an earlier database generation but no usable stamp, it can wait to display further updates until the database can verify them. With both stores unavailable from startup, a watch relies on its in-memory identity and available cross-tab notifications. If no notification or storage change reaches it, it cannot observe another tab's logout.

A failed server-triggered erase calls `onStorageError`. When Web Storage and Web Locks are available, the SDK can queue up to 64 pending deletions and retries matching ones before reopening a saved view. An explicit scope invalidation resolves only after the records have been deleted.

Upgrades preserve compatible, unambiguous records. IndexedDB schema v3 views remain available in v4. Upgrading from v1 or v2 discards origin-only keys, whose API mount path is unknown. The old numeric key format could have rounded raw JSON numbers, so the upgrade also drops all keys from those schemas whose arguments contain a number. The affected views need one online confirmation to repopulate them. A pending deletion from an older SDK without generation information clears its recorded target when a matching storage operation replays it.

## Mutation outcomes and recovery

For a single delivery, `await app.mutate("pizza.tip", { shop, amount: 3 })` includes the generated `idempotencyKey` in its result. To retain the intent before making a request, call `prepareMutation` as above. Pass `{ idempotencyKey: savedKey }` to use your own key. Each send rechecks the credential context before sending the captured arguments, credentials and key. If reading a request option triggers an account switch, the SDK stops the old call before dispatch. A mutation keeps its idempotency key. Call `app.invalidateIdentity()` at sign-out or account switch. This releases saved mutation payloads, cancels pending requests and discards late responses from the previous identity. A write interrupted after dispatch returns its key with `execution: "unknown"`. Reconcile that write under its original account. Retrying an old handle then returns `client_identity_changed` with `execution: "not_started"` without sending it. If credentials rotate for the same account, prepare the original arguments with the original key after confirming that identity. Every delivery is explicit.

After an interrupted write, `!receipt.ok && receipt.error.execution === "unknown"` means the application can show **Confirmation pending**. Certainty describes each attempt. A later authorization refusal or an abort before dispatch leaves the first outcome pending until a receipt or reconciliation establishes what happened. Retain the prepared intent. Within the database's retry window, call `await tip.send()` to retrieve its recorded outcome. For recovery across reloads, retain the original key, module, database and arguments under the same signed-in identity. Flower can replay the outcome, including a recorded business failure, with `duplicate: true`.

A plain key identifies one intent. The server accepts different content under that key and returns the first receipt. The default `cargo flower serve` window is 24 hours (collection normally occurs within 24–27 hours). Operators can change retention. After collection, resending a plain key can execute a second write. Reconcile with application state when the window is over. See [Flower's receipt semantics](https://github.com/ipsomachina/flower/blob/main/web/docs/concepts/retries.html).

## Contracts and diagnostics

The SDK checks the protocol envelope. Flower checks method arguments on the server. The client trusts the deployed module to produce the result and declared error shapes in its manifest. Generated TypeScript types provide editor completion and compile-time checks. Keep the generated contract aligned with the deployment. Pass JSON values for arguments and credentials. Convert containers such as JavaScript maps and sets to the shape your module expects before calling the SDK. Omit optional fields or send explicit `null` where allowed. A successful response must contain `value`, even when its value is `null`.

A failed call returns `error.kind` (`authorization`, `business`, `server`, `transport` or `invalid-response`), `execution` and `retryable`. When reported, status, headers, code, message, details, ordering, read token and retry delay remain available. On a successful mutation, `revision` and `position` are both present. For conflicting receipt or retry advice, `reportedExecution` and `reportedRetryAfterMs` preserve the server’s values. Local configuration and JSON serialization errors reject the call promise. Invalid inputs to `prepareMutation` throw synchronously. On a business failure, `error.declared("TASK_DONE")` matches a code declared by a typed Rust method and returns its generated error shape or `undefined`. Host or validation codes can also occur. The SDK performs no runtime validation of method-specific payloads.

Numeric protocol counters (including revision and position) are `bigint`. Decimal strings in read tokens and application wire types stay strings. The decoder reads numeric protocol counters from the original JSON text and preserves the full u64 range. Application values use ordinary JSON number semantics.

## Development

The SDK development checks run on Node.js 24 in CI.

Run `npm ci`, `npm test`, `npm run check` and `npm run test:pack`. The packaging test installs the archive in an empty consumer, compiles the examples from the packaged README and `test/example.ts`, checks strict consumer types with both the minimum and development TypeScript versions under NodeNext and Bundler resolution, and imports the ESM client.

For `npm run test:integration`, install the workspace Rust build tools and the `wasm32-unknown-unknown` target. Set `CHROME_BIN` to an installed Chrome executable or run `npx playwright-core install chromium` first. The harness installs the tarball in a fresh consumer, builds Flower and the example modules, checks the generated contracts and starts temporary local nodes. Browser pages import the installed ESM and exercise live updates, reconnection, cancellation, offline reloads, reassignment, access refusal and cross-tab account changes through a same-origin proxy. Playwright is a development dependency used only to drive the browser.
