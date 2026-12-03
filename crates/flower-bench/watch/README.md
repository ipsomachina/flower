# Live watch sender measurements

The effective integration base is `ad6be8291902389c5b12280db5a8c76c18bd589e`, tree `b1588de91afd675707c9778250e8975715dc48b1`. No published head or tag on the fork contained all four inputs. The three preparation merges add Compose, coordinated restore and SQL set writes to `0139a1d241267d1fb7e5926ce25ce44857b0f806` in that order. Feature work starts after the last merge.

## Sender comparison

The release microbenchmark uses 4,096 already evaluated rows. It changes one middle flag, changes every flag, reverses the array, or submits equal rendered documents. The base path parses two owned JSON trees, diffs them and serializes borrowed operations. The candidate splits changed containers into borrowed raw JSON children and writes operations through a capped buffer. The base already skipped diff construction when nobody requested patches. The candidate also skips it when no authorized subscriber holds the old result.

| Edit | Diff CPU, base → candidate (ms) | Allocations, base → candidate | Peak extra live bytes, base → candidate | SSE bytes, snapshot / base / candidate |
| --- | ---: | ---: | ---: | ---: |
| One flag | 3.421 → 0.497 | 41,000 → 32 | 5,816,618 → 132,191 | 289,776 / 113 / 113 |
| All flags | 2.939 → 0.788 | 44,984 → 1,314 | 5,828,788 → 146,479 | 285,681 / 285,681 / 285,681 |
| Reverse | 3.081 → 0.764 | 43,067 → 802 | 5,828,548 → 146,239 | 289,777 / 289,777 / 289,777 |
| Unchanged | 0.014 → 0.005 | 0 → 0 | 0 → 0 | 0 / 0 / 0 |

For a sparse edit, total requested bytes fell from 6,078,604 to 263,259. The returned patch string held 128 versus 64 bytes of capacity. Both dense and reorder cases released all temporary diff allocations before returning. The hub retains complete rendered views for delivery and comparison. Fan-out queues now share these immutable bytes. The axum SSE writer still copies the outgoing value or patch into each connection's framed buffer. Rust code using the server library directly can call `HubEvent.value.to_vec()` when it needs an owned vector.

The benchmark builds each sender in a separate optimized executable. Both use serde_json's default and `raw_value` features. The candidate also enables `float_roundtrip` and `unbounded_depth`, matching the feature graph of its release node. To inspect either checkout, run `cargo tree --locked -p cargo-flower -e features,no-dev -i serde_json`. CPU figures are medians of nine batches of 30 invocations after five warmups, measured with the process CPU clock on an Apple M4 running macOS 27.0.1 and Rust 1.99.1. A separate executable counts allocation and reallocation requests through the system allocator. Peak bytes count live requested capacity above the pre-call value. Allocator metadata, transient internal realloc copies and process RSS are outside that metric. Frame counts include the event line, the entire JSON data line and the terminating blank line, with fixed small counters and null history. The browser study counts actual frames from the socket. [Complete sender measurements](./sender.csv)

## Where the live request spends CPU

A second run placed thread CPU and wall clocks around the actual `query_certified`, canonical renderer and delta branch on the synchronous evaluation worker. Disposable copies of the pinned base and current sender at `e5155ecc424d61b24f5786fbe9f8f9239eb17da4` served the same authenticated 1,024-row Wasm query in Chrome. All measured refreshes succeeded. The later terminal-refusal change in `f754d498666e1f4ba0866f8b3223fdd8265de498` runs on a separate error path. Both nodes used the current packed SDK so they received identical `deltas` flags for the snapshot-only, single-delta and mixed-subscriber cases. The workload changes text and booleans or reorders rows with small integer IDs. The trace is written after the three intervals. Each case discarded four warmups and kept 20 updates. [All 18 timing rows](./stages.csv)

| Edit, one actual delta subscriber | Base diff CPU (µs) | Candidate diff CPU (µs) | Candidate query CPU (µs) | Candidate render CPU (µs) |
| --- | ---: | ---: | ---: | ---: |
| One flag | 896.77 | 129.77 | 1,467.31 | 111.96 |
| Reverse | 585.29 | 184.04 | 1,333.77 | 108.96 |
| All flags | 551.52 | 227.04 | 1,386.25 | 109.60 |

The branch and adjacent clock reads took 0.21–0.46 µs with zero delta subscribers on the candidate. Mixed fan-out shared one query evaluation per mutation. Query and render costs vary with scheduling on this shared machine. The query still constructs every record on every evaluation. The browser report measures loopback chunk arrival intervals, renderer work and time through the callback independently.

To reproduce the two sender matrices, use the base checkout and current packed archive from the browser reproduction commands. Keep the environment of those commands, including the Chrome executable and release target directory.

```sh
python3 crates/flower-bench/watch/stages.py "$scratch/base" --archive "$candidate_pkg" --output "$scratch/base-stages.csv"
python3 crates/flower-bench/watch/stages.py . --archive "$candidate_pkg" --output "$scratch/candidate-stages.csv"
```

## Why keep the wire format

The bounded operations reconstruct arbitrary authorized results on the Rust and browser clients. Arrays use positions. Object member names use JSON Pointer escaping. A replacement value is copied verbatim from the new rendered result, preserving the numeric spelling the snapshot consumer would parse. The pinned base's release diff rounded a replacement of `1.9999999999999998` to `2.0`. The current sender retains the original numeric token. A client opts in with `deltas: true`. The browser owns one private baseline per active connection and copies each delivery for its mutable observer. [JSON Pointer](https://www.rfc-editor.org/rfc/rfc6901.html), [JSON Patch](https://www.rfc-editor.org/rfc/rfc6902.html), [serde_json RawValue](https://docs.rs/serde_json/latest/serde_json/value/struct.RawValue.html)

JSON Merge Patch was evaluated as a cheaper sender alternative. A changed top-level array is always the entire replacement array. Framing that already rendered replacement in a hypothetical merge event took 4.6–10.6 µs, three allocation requests and 857–869 kB of total requested capacity across these cases. Its framed sparse edit cost 289,768 bytes versus 113 bytes for the existing patch. Dense and reversed arrays used 285,673 and 289,769 bytes, within eight bytes of a full snapshot in the chosen envelope. Merge Patch also uses null to remove an object member, while Flower permits a present null value. [JSON Merge Patch](https://www.rfc-editor.org/rfc/rfc7396.html)

## Reproduction and verification

Run from the feature checkout on a Unix host with Python 3.11+, Rust 1.99.1 and the wasm32 target. The microbenchmark reuses registry packages from the locked server build.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
cargo build --locked --release -p cargo-flower
python3 crates/flower-bench/watch/measure.py --base ad6be8291902389c5b12280db5a8c76c18bd589e
cargo fmt --all -- --check
cargo clippy --release --locked -p flower-engine -p flower-server -p flower-client -p flower-protocol -p sdk-test-routes --all-targets --features flower-client/replica,flower-client/conformance -- -D warnings
cargo test --release --locked -p flower-server -p flower-client -p flower-protocol --lib --test watch --test watch_keys --test watch_clear --test sql_write_watch --test auth --test dashboard --test telemetry
cargo test --release --locked -p flower-protocol
cargo test --release --locked -p flower-server --test api a_watch_
cargo test --release --locked -p flower-client --test conformance --features conformance
cargo test --release --locked -p flower-client --test client --features replica watch
(cd sdk/typescript && npm ci && npm run check && npm test && npm run test:pack)
```

The shared fixture records the real hub's mixed delta and snapshot-only deliveries through axum's SSE encoder. The native and TypeScript receivers replay the same bytes. Each reconstructed value is checked against the separate queue of complete snapshots. To regenerate it after a deliberate contract change, run `FLOWER_UPDATE_WATCH_FIXTURE=1 cargo test --release --locked -p flower-server --lib shared_live_watch_frames_match_the_sender`. [Shared frames and snapshot oracle](../../flower-protocol/fixtures/live-watch.json), [fixture generator](../../flower-server/src/watch/tests/frames.rs)

The real-node browser study covers archive installation, connections that deliver only snapshots, concurrent snapshot and delta watches, authorization, disconnection and offline view persistence. Its report includes commands for both release node builds and browser runs. [Browser measurements and commands](../../../sdk/typescript/bench/live-deltas.md)

The native reader study measures the cost of exact binary64 decoding through the public Rust stream, including allocations for sparse patches and complete snapshots. [Native reader measurements](./native-reader.md)

For the cross-engine gates, use the same release CLI and an installed SDK archive. The six target profiles exercise three desktop engines and three emulated touch devices. The benchmark timings use desktop Chrome over loopback.

```sh
export FLOWER_TEST_CLI="$scratch/candidate-cli"
export FLOWER_MATRIX_TARGETS=chrome,firefox,webkit,chrome-android-emulated,firefox-android-emulated,webkit-ios-emulated
(cd sdk/typescript && npx playwright-core install firefox webkit)
bash sdk/typescript/integration/run.sh --watch-deltas
npm --prefix sdk/typescript run test:browsers
```
