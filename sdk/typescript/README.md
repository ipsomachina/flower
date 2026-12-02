# Flower browser client

Use the public HTTP aliases and wire types from your deployed Rust module in a browser or another Fetch runtime. The ESM package has no runtime dependencies. The development package name is `@flower-local/browser`.

## Install and generate a contract

From this directory, run `npm ci && npm pack`. In your TypeScript application, install the resulting archive and generate the types from the manifest used for deployment:

```sh
npm install /path/to/flower-local-browser-0.2.2.tgz
cargo flower contract typescript --manifest goblin-pizza.manifest.json --out goblin-pizza.ts
```

With a bundler or browser import map, import the package as ESM. Use TypeScript 5.4 or newer with `strict` and `exactOptionalPropertyTypes`. For the authenticated `goblin-pizza` example:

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

`userToken()` comes from your application's sign-in flow. The provider synchronously returns the module's JSON credentials on each query and when preparing a mutation. Omit the provider for public methods. Use an absolute HTTP(S) endpoint on the application's origin. Flower does not send CORS headers. A reverse proxy mounted at `https://example.test/flower` receives requests at `/flower/v1/…`. Supply user credentials through the provider. `query`, `mutate` and `send` accept an optional `{ signal }`.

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

An access refusal stops the subscription and clears its cached value. Call `app.invalidateIdentity()` synchronously when switching accounts or signing out, then open a watch for the new account. A credential change observed on another call or reconnect clears watches from the old context and calls `onError` with `client_identity_changed` and `reconnecting: false`. If reading the credentials throws, active watches clear their cached values and report `client_credentials_unavailable` once. Pass a `signal` or call `cancel()` to end a watch.

## Mutation outcomes and recovery

For a single delivery, `await app.mutate("pizza.tip", { shop, amount: 3 })` includes the generated `idempotencyKey` in its result. To retain the intent before making a request, call `prepareMutation` as above. Pass `{ idempotencyKey: savedKey }` to use your own key. Each send rechecks the credential context before sending the captured arguments, credentials and key. Call `app.invalidateIdentity()` at sign-out or account switch. This releases saved mutation payloads, cancels pending requests and discards late responses from the previous identity. A write interrupted after dispatch returns its key with `execution: "unknown"`. Reconcile that write under its original account. Retrying an old handle then returns `client_identity_changed` with `execution: "not_started"` without sending it. If credentials rotate for the same account, prepare the original arguments with the original key after confirming that identity. Every delivery is explicit.

After an interrupted write, `!receipt.ok && receipt.error.execution === "unknown"` means the application can show **Confirmation pending**. Certainty describes each attempt. A later authorization refusal or an abort before dispatch leaves the first outcome pending until a receipt or reconciliation establishes what happened. Retain the prepared intent. Within the database's retry window, call `await tip.send()` to retrieve its recorded outcome. For recovery across reloads, retain the original key, module, database and arguments under the same signed-in identity. Flower can replay the outcome, including a recorded business failure, with `duplicate: true`.

A plain key identifies one intent. The server accepts different content under that key and returns the first receipt. The default `cargo flower serve` window is 24 hours (collection normally occurs within 24–27 hours). Operators can change retention. After collection, resending a plain key can execute a second write. Reconcile with application state when the window is over. See [Flower's receipt semantics](https://github.com/ipsomachina/flower/blob/main/web/docs/concepts/retries.html).

## Contracts and diagnostics

The SDK checks the protocol envelope. Flower checks method arguments on the server. The client trusts the deployed module to produce the result and declared error shapes in its manifest. Generated TypeScript types provide editor completion and compile-time checks. Keep the generated contract aligned with the deployment. Pass JSON values for arguments and credentials. Convert containers such as JavaScript maps and sets to the shape your module expects before calling the SDK. Omit optional fields or send explicit `null` where allowed. A successful response must contain `value`, even when its value is `null`.

A failed call returns `error.kind` (`authorization`, `business`, `server`, `transport` or `invalid-response`), `execution` and `retryable`. When reported, status, headers, code, message, details, ordering, read token and retry delay remain available. On a successful mutation, `revision` and `position` are both present. For conflicting receipt or retry advice, `reportedExecution` and `reportedRetryAfterMs` preserve the server’s values. Local configuration and JSON serialization errors reject the call promise. Invalid inputs to `prepareMutation` throw synchronously. On a business failure, `error.declared("TASK_DONE")` matches a code declared by a typed Rust method and returns its generated error shape or `undefined`. Host or validation codes can also occur. The SDK performs no runtime validation of method-specific payloads.

Numeric protocol counters (including revision and position) are `bigint`. Decimal strings in read tokens and application wire types stay strings. The decoder reads numeric protocol counters from the original JSON text and preserves the full u64 range. Application values use ordinary JSON number semantics.

## Development

The SDK development checks run on Node.js 24 in CI.

Run `npm ci`, `npm test`, `npm run check` and `npm run test:pack`. The latter installs the archive in an empty consumer, compiles the repository example in `sdk/typescript/test/example.ts` with both the minimum and development TypeScript versions under NodeNext and Bundler resolution, and checks its ESM import. For `npm run test:integration`, install the workspace Rust build tools and the `wasm32-unknown-unknown` target. Set `CHROME_BIN` to an installed Chrome executable or run `npx playwright-core install chromium` first. The harness installs the tarball in a fresh consumer, builds Flower and the example modules, checks the generated contracts and starts a temporary local node. Two browser pages import the installed ESM and exercise live updates, reconnection, cancellation and authorization through a same-origin proxy. Playwright is a development dependency used only to drive the browser.
