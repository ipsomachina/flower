# Flower tasks demo

Extract the supplied `flower-tasks-demo.tar.gz`. If it came with a local server image, load that image with `docker load -i <image-archive>` and set `FLOWER_IMAGE` to the tag printed by Docker. A release bundle with a published versioned image uses that image by default. From the extracted directory, run:

```sh
cd flower-tasks-demo
docker compose up
```

Open <http://127.0.0.1:8080> in two tabs. Wait for **Live** in both, add a task in the first, then check it off in the second. Both lists follow the module's `open_tasks` query over HTTP. The query returns up to 100 open tasks.

## Confirm a delivery offline

1. Follow **Tournées et livraisons hors ligne** and choose **Alice**. The first launch assigns **COLIS-001** to her. Wait for the confirmed route and the offline-ready message.
2. Switch the browser tab offline in its Network developer tools. Select **Marquer livré**, then reload the same URL. The cached route and the action awaiting confirmation survive the reload.
3. Use a second, online browser window to open **Affectations** at `/dispatch.html`. Assign the parcel to **Karim**. Reconnect Alice's tab. Flower rejects her pending delivery because it checks the current assignment.
4. Choose **Karim** and mark the parcel delivered. Flower confirms it and removes the parcel from Karim's route. Use **Affectations** to reassign the parcel and repeat.

Alice and Karim are intentionally selectable identities for this loopback demo. Switching profiles clears the outgoing profile’s saved views and locks its action journal. Returning to that profile reopens its journal, including pending and decided actions. The service worker caches the route page and SDK assets. Flower responses stay outside that cache. The operator credential stays inside the private Docker services.

In the extracted archive, `reference/mark-delivered.ts` and `reference/routes.rs` are the source of the delivery screen and its Rust guest. `reference/browser-sdk.md` describes the SDK. In the source repository, these live under `sdk/typescript/src`, `sdk/typescript/integration/routes/src` and `sdk/typescript/README.md`.

Flower source checkouts that include multi-group recovery provide an operator exercise in `crates/flower-bench/recovery/README.md`. The exercise starts a separate Raft cluster and restores it after simulated source loss.

The demo requires Docker with Compose v2 or newer and a modern browser. The same archive runs on Linux containers on Intel/AMD x86-64 and ARM64, including Apple Silicon. Docker selects the native Flower and Caddy images automatically. Set `FLOWER_DEMO_PORT` to choose another local port. Only the web service is published on loopback. It forwards task calls and subscriptions to a private, single-node Flower server.

Press Ctrl-C to stop and run `docker compose up` to resume. `docker compose down` removes the containers and keeps the tasks. Use `docker compose down -v` to erase this demo's data.

## Change the demo

Edit the HTML, CSS and JavaScript in `public/` and refresh the browser. The guest source is in `module/src/lib.rs`; `tasks.wasm` is already built. To change the Rust logic, install the Rust toolchain from the [quickstart](https://flower.ipsomachina.com/docs/quickstart.html), rebuild and redeploy:

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path module/Cargo.toml --release --target wasm32-unknown-unknown
cp module/target/wasm32-unknown-unknown/release/tasks.wasm tasks.wasm
docker compose run --rm deploy
```

From a combined Flower source checkout, run `npm ci --prefix sdk/typescript` with Node.js 24 and then `bash scripts/package-tasks-demo.sh /tmp/flower-tasks-demo.tar.gz`. The archive contains both compiled guests and the ESM files from the packaged SDK. To exercise a locally built server image, set `FLOWER_IMAGE` (e.g. `flower:ci`). To test a different architecture on a Docker engine with emulation, set `DOCKER_DEFAULT_PLATFORM` to `linux/amd64` or `linux/arm64`.
