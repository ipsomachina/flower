# Flower tasks demo

## Build and run

On Linux or macOS, enter `nix develop` at the repository root or install [Process Compose](https://github.com/F1bonacc1/process-compose),
[Caddy](https://caddyserver.com/) 2.11 or newer, Bash, Node.js 24 with npm,
a C compiler and Rust with the `wasm32-unknown-unknown` target.
Run these commands from a Flower checkout. The build creates a new directory
with two server modules, the browser SDK, a WebAssembly route model and the demo pages.

```sh
cargo install --locked --path crates/cargo-flower
npm ci --prefix sdk/typescript
bash scripts/build-tasks-demo.sh ../flower-tasks-demo
cd ../flower-tasks-demo
process-compose up --no-server
```

The flag disables the Process Compose HTTP API, which otherwise uses port 8080. Process Compose waits for Flower to become ready, deploys both modules and starts Caddy. Both services listen on loopback. Set `FLOWER_DEMO_PORT` for the website (default 8080) and `FLOWER_DEMO_SERVER_PORT` for the Flower API (default 18080). Use this demo on a trusted machine. Local applications can reach the Flower API directly.

Press Ctrl-C to stop. Restart with the same command to keep tasks and assignments. The `.flower-demo/` directory holds the database and credentials outside the web root. Remove it only when the demo has stopped and you want to erase its data.

## Try live tasks

Open <http://127.0.0.1:8080> in two tabs. Wait for **Live** in both, add a task in the first, then check it off in the second. Both lists follow the module's `open_tasks` query over HTTP. The query follows its index cursor until it has all open tasks. The optional `page_size` argument controls how many rows the guest reads at a time.

## Record a delivery offline

1. Follow **Tournées et livraisons hors ligne** and choose **Alice**. The first launch assigns **COLIS-001** to her. Wait for the confirmed route and the offline-ready message.
2. Switch the tab offline in developer tools. Select **Marquer livré**. The preview changes from one remaining parcel to one pending delivery. Reload the page while offline.
3. Enter `OLIS` in **Filtrer les colis**. Both counts drop to zero. Enter `COLIS-0` to see the pending delivery again. The browser runs each prefix query locally using the cached WebAssembly model, the saved route and the action journal.
4. Open **Affectations** at `/dispatch.html` in a second, online window. Assign the parcel to **Karim**. Reconnect Alice's tab. Flower rejects her pending delivery because it checks the current assignment.
5. Choose **Karim** and mark the parcel delivered. Flower confirms it and removes the parcel from Karim's route. Use **Affectations** to reassign the parcel and repeat.

Alice and Karim are intentionally selectable identities for this loopback demo. Switching profiles clears the outgoing profile’s saved views and locks its action journal. Returning to that profile reopens its journal, including pending and decided actions. The service worker caches the route page and SDK assets. Flower responses stay outside that cache. Only the server and deployment processes read the operator credential.

The demo enables a SharedWorker for open tabs. Open the saved route in two tabs with the same driver to share the live watch. Either tab can record a delivery. One tab sends queued requests and a peer can take over if it closes. Each login has its own Rust/Wasm instance for search, receipt reconciliation and delivery previews. When a SharedWorker is unavailable, tabs coordinate through IndexedDB. The separate service worker keeps the application shell available offline.

The app records the original driver with every delivery. Flower refuses the gesture if the login now belongs to another driver, even when that driver has the parcel. If five submissions fail, choose **Réessayer la livraison** to retry with the same request ID.

A confirmed delivery disappears from the route even if the watch disconnects before sending the new route. A later reassignment can bring the parcel back. Under **Mes actions**, choose **Effacer du journal** to free space by removing a settled entry from this device. A confirmed delivery can be removed once the displayed and saved routes catch up in the same database history. A restored database starts a new history, so earlier confirmations stay protected. The journal rejects new actions that would exceed 4,096 entries or 32 MiB per profile. Existing actions can still finish and save larger receipts.

Before upgrading, resolve any outstanding deliveries with the build that recorded them. The new screen cannot retry or reconcile older deliveries without a recorded driver. They appear as **À vérifier · action incompatible** and continue to hold their place in the queue. Rebuild the guest, app and browser model together.

For a blocked delivery recorded with the current build, use **Classer sans livraison** when the gesture is known to have had no effect. If a submission may have succeeded, use **Rechercher la preuve de livraison**. The app checks the driver, parcel, intent and database history before confirming.

## Change the demo

Edit the pages under `examples/tasks-compose/public/` or the task module in
`web/docs/examples/quickstart/src/lib.rs`. The [Rust route model](../../sdk/typescript/integration/route-model/src/lib.rs)
defines search and delivery rules for both the browser and the
[server module](../../sdk/typescript/integration/routes/src/lib.rs). Only the
server can authorize a driver, read current assignments and commit a delivery.
The browser follows the driver’s route in batches. It checks every page against
the same driver, route version and database history before replacing the
saved route. Searches cover every saved batch, including after a restart.
A byte budget can leave the route partial, which the screen labels explicitly.
Rebuild in a new directory to refresh the compiled modules and offline cache.

### Configure the demo

Set these variables when building. The build validates the public settings
and includes them in the offline application cache. For example, to fetch
250 stops per request and store up to 4 MiB of parcel IDs, run

```sh
FLOWER_DEMO_PAGE_SIZE=250 FLOWER_DEMO_MAX_ROUTE_BYTES=4194304 bash scripts/build-tasks-demo.sh ../flower-large-demo
```

| Build variable | Default | Controls |
| --- | ---: | --- |
| `FLOWER_DEMO_PAGE_SIZE` | 100 | Route batches, display pages and task index scans (1–10,000) |
| `FLOWER_DEMO_JOURNAL_PAGE_SIZE` | 32 | Actions displayed at a time (1–4,096) |
| `FLOWER_DEMO_MAX_ROUTE_BYTES` | 1,048,576 | Encoded JSON array of parcel IDs |
| `FLOWER_DEMO_MAX_MODEL_BYTES` | 1,048,576 | Each Wasm request and response |
| `FLOWER_DEMO_PAGE_TIMEOUT_MS` | 20,000 | Deadline for a route continuation |
| `FLOWER_DEMO_RETRY_DELAY_MS` | 250 | Initial route and task retry delay |
| `FLOWER_DEMO_MAX_RETRY_DELAY_MS` | 5,000 | Local retry backoff ceiling |

## Test in Chromium

From the checkout, after installing the CLI and SDK dependencies, run the
browser test with `CHROME_BIN` set to a Chrome or Chromium executable.
It builds a disposable copy, checks live updates and retries, restarts
the services, then verifies offline delivery across a browser restart.

```sh
CHROME_BIN="$(command -v chromium)" node sdk/typescript/integration/demo/demo.mjs
```
