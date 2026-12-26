# Browser action queue measurements

Reference commit `024da0bedff710a6148a13ec0f31b9fe7278ed43`. Measured candidate commit `1da028433b6dbde9081857af3cfce79cf4f28ae4`. Its installed archive had SHA-256 `8f34465fa1f0a23e9e0df7f5018614b3d2ae503a6c18f883cf1ec4a654ced7f2`. Measured on 2 December 2026 on an Apple M4 with 10 CPU cores, 16 GiB RAM and macOS 27.0.1. Node 24.20.0, npm 11.19.0, Chrome 158.0.8127.89 and Rust 1.99.1. Timed runs were run successively on the same host. The server used the local debug CLI and deployed release Wasm. Values cover this host, browser and loopback deployment.

The measurements below predate the post-review journal, authorization and receipt fixes. The current SDK opens the unified database and checks for a legacy cache on the first offline watch. The benchmark records this initialization separately and compares counters for ordinary calls and warmed offline watches.

## Ordinary SDK entry point

Two independent series of ten alternating BASE/candidate pairs use the installed archives. Each sample starts with a fresh Chromium context. The harness delivers fixed HTTP and SSE responses through an injected Fetch, warms each method five times and measures 600 mutations, 200 subscriptions and 40 persistent view subscriptions. The latter use real IndexedDB. Times are median milliseconds, with the interquartile interval across passes.

| Operation    |                      BASE |                Candidate |
| ------------ | ------------------------: | -----------------------: |
| Import ESM   | 11.3000 [10.0000–12.5500] | 12.4500 [9.5750–13.4750] |
| mutate       |    0.0327 [0.0325–0.0329] |   0.0328 [0.0325–0.0330] |
| watch        |    0.0310 [0.0309–0.0315] |   0.0315 [0.0309–0.0316] |
| watchOffline |    0.9187 [0.9019–1.0819] |   1.0500 [0.8844–1.0862] |

The ordinary entry fetched 13 modules and 115,522 uncompressed bytes at BASE, and 13 modules and 98,679 bytes on the measured candidate. JavaScript builds omit source comments and the generated TypeScript declarations retain API documentation. The full compressed npm archives were 40,809 and 54,509 bytes respectively, including the optional queue, example and documentation.

All import counters were zero. Across the existing operations the counters matched BASE on every pass, including the existing view store, 931 timeouts and 45 channels. Both had zero retention calls and opened no action journal. Importing the optional entry without constructing a queue also left the counters unchanged.

## Active queue against Flower

Three passes alternate size order and nominal/fault order on the same provisioned nodes. Each case used fresh assignments and a fresh browser profile. The dispatcher assigns fresh parcels before timing. A tab enqueues sequentially while its worker is paused, then the harness exits Chromium, restarts the same profile and opens two competing queue workers. Each reported row summarizes three runs. Brackets give the minimum and maximum across runs.

| Actions | Case    | Local commit p50, ms | Local commit p95, ms | App open to page, ms | Browser launch to page, ms |         Two-tab drain, ms |        Effects/s |
| ------: | ------- | -------------------: | -------------------: | -------------------: | -------------------------: | ------------------------: | ---------------: |
|       1 | nominal |        1.8 [1.6–1.9] |        1.8 [1.6–1.9] |     15.4 [12.8–16.9] |        511.6 [498.7–528.6] |          28.6 [23.3–29.0] | 35.0 [34.5–42.9] |
|       1 | backoff |        1.8 [1.7–1.8] |        1.8 [1.7–1.8] |     14.9 [13.2–18.0] |        500.3 [491.9–512.9] |    2024.7 [2024.2–2029.6] |    0.5 [0.5–0.5] |
|     100 | nominal |        0.8 [0.8–0.8] |        1.0 [0.9–1.0] |     19.5 [17.4–19.9] |        491.9 [482.8–510.6] |    1091.5 [1059.3–1156.2] | 91.6 [86.5–94.4] |
|     100 | backoff |        0.8 [0.8–0.8] |        1.0 [1.0–1.1] |     16.0 [16.0–19.5] |        490.3 [485.9–494.6] |    3075.6 [3071.8–3124.4] | 32.5 [32.0–32.6] |
|    1000 | nominal |        0.8 [0.8–0.8] |        1.0 [1.0–1.1] |     18.0 [16.7–22.8] |        522.3 [519.6–533.4] | 10673.9 [10620.5–11094.4] | 93.7 [90.1–94.2] |
|    1000 | backoff |        0.8 [0.8–0.8] |        1.1 [1.0–1.1] |     17.7 [17.2–19.2] |        507.0 [471.4–525.0] | 13113.8 [12985.3–13168.4] | 76.3 [75.9–77.0] |

| Actions | Case    | Resume to commit p50 / p95, ms | Mutation POSTs | Retry identity GETs | Duplicate replies | Server effects |
| ------: | ------- | -----------------------------: | -------------: | ------------------: | ----------------: | -------------: |
|       1 | nominal |                    28.6 / 28.6 |              1 |                   2 |                 0 |              1 |
|       1 | backoff |                2024.7 / 2024.7 |              2 |                   3 |                 1 |              1 |
|     100 | nominal |                 541.5 / 1009.5 |            100 |                  14 |                 0 |            100 |
|     100 | backoff |                2576.7 / 3031.4 |            101 |               15–16 |                 1 |            100 |
|    1000 | nominal |               5391.1 / 10113.1 |           1000 |                 124 |                 0 |           1000 |
|    1000 | backoff |               7568.2 / 12561.3 |           1001 |                 126 |                 1 |           1000 |

In the backoff case the proxy receives the first committed reply, then returns HTTP 504 with Retry-After of one second. The proxy measures the delay until redelivery of that exact scoped key and the harness asserts the retry floor. The independent dispatcher count must increase by exactly N in every run. The completion lag includes waiting behind earlier work. Its timestamps come from successful IndexedDB receipt transactions in both tabs. The timer for application reopen starts before importing the SDK. The browser launch measurement also includes Chromium startup and page navigation.

The first page requested 16 items and examined at most 17 rows, including the continuation sentinel. Per-enqueue index lookups are bounded. The harness counts IndexedDB requests and rows and fails on unbounded bulk reads during admission. Browser timing instrumentation, scheduling, profile startup and OS caching all contribute to variation. All timings used loopback and small payloads. Storage device and remote-network performance will change both the median and the tail.

## Reproduce

Run the following from the SDK directory on a machine with Chromium, Rust, the Wasm target and the BASE checkout. Set `CHROME_BIN` to the browser executable.

```sh
pnpm install --frozen-lockfile
pnpm pack --out "$ARTIFACTS/sdk.tgz"
for series in 1 2; do
  BENCH_PASSES=10 node bench/inactive.mjs "$BASE_TGZ" "$ARTIFACTS/sdk.tgz" > "$ARTIFACTS/inactive-$series.json"
done
BENCH_PASSES=3 BENCH_JSON="$ARTIFACTS/active.json" FLOWER_BENCH_FILE="$PWD/integration/action-benchmark.mjs" FLOWER_TEST_ARCHIVE="$ARTIFACTS/sdk.tgz" pnpm run test:integration
```

Build BASE with `npm ci && npm pack` in its SDK directory. Set `BASE_TGZ` to that archive and `ARTIFACTS` to an existing output directory. Both benchmark harnesses install the archives in temporary clean consumers. The active harness provisions two isolated Flower nodes and removes their state on exit.

Observed same-key retry delays across the nine gateway faults ranged from 2.00 to 13.14 seconds.

An unrelated Rust build was active on this host during the measurement window. Treat these timings as local observations under competing load. Effect counts, replay delay checks and index bounds are independently asserted.
