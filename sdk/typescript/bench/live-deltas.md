# Live-watch deltas in Chrome

A packed SDK watched an authorized Wasm query that constructed all 1,024 parcel records on each evaluation. The mutation changed a middle-row flag, reversed the array, or changed every flag. Each workload used one snapshot-only subscription, one subscription opting into deltas, and both together using identical credentials. The pinned SDK sent `deltas: false` for every connection. The current SDK sent `deltas: true` only on the opted-in connections.

The table compares the pinned archive and node with the current archive and node. It shows one subscriber passing `deltas: true`. Each number is the median of three fresh-page trials in one browser process against one running node per build. Each trial measured 20 sequential mutations after four warmups. The p50 and p95 columns summarize each trial's callback latencies before taking the median across trials.

| Result change | Mean SSE bytes/update | Mutation call to callback p50, ms | Mutation call to callback p95, ms | Receiver CPU, ms/frame | Sampled JS allocation, B/frame |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sparse | 92,196.5 → 121.5 | 10.1 → 14.4 | 13.3 → 26.7 | 0.823 → 0.236 | 533,904 → 163,242 |
| Reorder | 92,197.0 → 92,196.0 | 16.8 → 14.0 | 22.3 → 17.9 | 0.881 → 1.027 | 544,745 → 699,188 |
| Dense | 91,685.0 → 91,684.0 | 17.1 → 12.2 | 22.8 → 19.3 | 0.911 → 1.262 | 539,702 → 695,774 |

A sparse update saved 99.87% of the SSE bytes. With mixed subscribers, each trial delivered 20 patches to the opting-in connection and 20 snapshots to its peer. The median of the per-trial mean frame sizes was 121.5 bytes for patches and 92,195.5 bytes for snapshots. The server counted 20 watch reevaluations for those 20 mutations. Reordered and dense results used complete snapshots throughout.

Each update called `structuredClone` once for the mutable callback result on the opting-in connection. A snapshot-only subscriber made zero such copies. For one sparse subscriber, peak sampled JS heap was 2.56 → 2.79 MiB. Steady heap with live subscriptions after forced GC was 1.09 → 1.21 MiB. Full snapshots on an opted-in connection pay for decoding and the complete copy. For sparse updates the three trial p50s ranged from 9.1–18.0 ms on the base and 13.5–14.6 ms on the candidate. End-to-end timing includes both network legs of the loopback proxy, the database write, query reevaluation, serialization and browser scheduling.

A separate fresh page in each archive run measured explicit JavaScript copies in `watchOffline` for the same 1,024-row sparse edit. After four warmups, all 20 base updates used zero explicit copies and all 20 candidate updates used two. The transport copied its mutable patch baseline before handing a complete receipt to asynchronous storage (median 0.2 ms). The offline observer received its own copy at confirmation (median 0.2 ms). The median combined time per update was 0.4 ms. This keeps the authorized view available for a disconnect even when a write fails and the application edits its callback argument. The probe wrapped `structuredClone` in the page and timed only calls receiving this complete watch result. IndexedDB's internal serialization is outside these counts.

## Method

The machine used an Apple M4 with 16 GiB, macOS 27.0.1, headless Chrome 158.0.8127.89, Rust 1.99.1, Node 26.8.1 and npm 11.19.0. The two runs were consecutive on the same host and used the same release profile and unthrottled local HTTP proxy. Other processes were active on this shared workstation during both runs and contributed to wall-time variation. The base was `ad6be8291902389c5b12280db5a8c76c18bd589e`. The current runtime sources were `d95bbfd7bc45cf064824b80e290b7642d2931693` for the SDK and `f754d498666e1f4ba0866f8b3223fdd8265de498` for the node. Both nodes deployed the guest Wasm with SHA-256 `96afe83d9b75a01169a0914d39b77faf9ccccd12dab3d4f2108ba80f0875e534`. The benchmark opened a fresh page for each case and reversed case order in the second trial. It checked the `deltas` request field, update count, wire frame kinds, row order and changed flags.

- The proxy counted complete UTF-8 SSE blocks including the event, data and blank delimiter. Heartbeats, HTTP headers and transport chunking are excluded. At entry into the callback, the browser recorded its timestamp and the first and last observed chunk timestamps for that update. For one sparse subscriber, the p50 interval between first and last observed chunks was 0.2 → 0.0 ms. The interval from the final chunk to callback was 0.7 → 0.3 ms. A single-chunk frame has zero observed span. These times include browser scheduling on the local network. Decimal envelope counter widths and the alternate boolean spellings affect the mean frame sizes.
- Receiver CPU uses Chrome DevTools Protocol `Performance.getMetrics` with `timeDomain: threadTicks`. A separate pass replayed all 24 captured update frames through the installed SDK, starting from the actual initial snapshot. Encoding and bootstrap happened before sampling. The measurement covers byte parsing, JSON decoding, patch application or snapshot replacement, cloning, callback dispatch and the replay loop.
- A second replay sampled V8 allocations at 4,096-byte intervals including objects collected by minor and major GC. Byte totals per frame are statistical estimates. Live clone counts cover both subscriptions together in mixed fan-out. Peak heap is the largest of 20 post-mutation samples. Steady heap is sampled after a GC with subscriptions active. Separate conformance tests retain earlier callback results, including objects mutated by application code.
- The server stage study times the actual Wasm query, canonical JSON rendering and bounded diff on the evaluation worker. Each opted-in connection on the current node began with a full snapshot. The current conformance gate checks signed zero and `1.9999999999999998` against a concurrent full-snapshot subscriber. [Server measurements](../../../crates/flower-bench/watch/README.md)
- The raw JSON contains every trial, the SHA-256 of both installed archives, node binaries and guest Wasm, as well as requested and observed delta flags. [Browser measurement data](./live-deltas-results.json)

## Reproduction

Run from the feature checkout on a machine with Chrome and the Rust wasm32 target. The feature checkout supplies the guest and benchmark driver to both runs. Set `CHROME_BIN` to the installed executable for the host.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
export CHROME_BIN='/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
rustup target add wasm32-unknown-unknown --toolchain "$RUSTUP_TOOLCHAIN"
scratch=$(mktemp -d)
export CARGO_TARGET_DIR="$scratch/target"
git worktree add --detach "$scratch/base" ad6be8291902389c5b12280db5a8c76c18bd589e
mkdir "$scratch/base-package" "$scratch/candidate-package"
(cd "$scratch/base" && cargo build --locked --release -p cargo-flower)
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/base-cli"
(cd "$scratch/base/sdk/typescript" && npm ci && npm pack --silent --pack-destination "$scratch/base-package")
cargo build --locked --release -p cargo-flower
cp "$CARGO_TARGET_DIR/release/cargo-flower" "$scratch/candidate-cli"
(cd sdk/typescript && npm ci && npm pack --silent --pack-destination "$scratch/candidate-package")
base_pkg="$scratch/base-package/flower-local-browser-0.4.1.tgz"
candidate_pkg="$scratch/candidate-package/flower-local-browser-0.4.1.tgz"

export FLOWER_BENCH_FILE=integration/live-delta-benchmark.mjs
FLOWER_TEST_CLI="$scratch/base-cli" FLOWER_TEST_ARCHIVE="$base_pkg" \
  FLOWER_BENCH_OUTPUT="$scratch/base.json" bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  FLOWER_BENCH_OUTPUT="$scratch/candidate.json" bash sdk/typescript/integration/run.sh --watch-deltas
unset FLOWER_BENCH_FILE
node sdk/typescript/bench/compare-live.mjs "$scratch/base.json" "$scratch/candidate.json" "$scratch/combined.json"

FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  bash sdk/typescript/integration/run.sh --watch-deltas
FLOWER_TEST_CLI="$scratch/candidate-cli" FLOWER_TEST_ARCHIVE="$candidate_pkg" \
  npm --prefix sdk/typescript run test:integration
```
