# SQL pagination measurements

The release measurements used an Apple M4 with 16 GiB RAM, macOS arm64, Rust 1.99.1 and Node 26.8.1. Each end-to-end trial used a fresh single-member database, a deployed Wasm module and loopback HTTP. The end-to-end trials and the three-trial table below were rerun after local builds and tests. The host still ran its usual operating-system services. Times include scheduling, durable storage, Wasm, JSON and transport. The HTTP and browser harnesses use nearest-rank percentiles. With 30 samples the reported p99 is the slowest sample.

## Release-node revalidation

A second release-node matrix exercised the revised residual scan and delivery paths. The original measurements below remain available for comparison. Each cell in this table shows the median of three trial medians and their minimum and maximum, in milliseconds, for 2,000 parcels. The trials used the same crossover order, release controls and 30 iterations per cell as the original matrix.

| Workload | PR 17 baseline | Feature, ordinary index | Feature, ranked index |
| --- | ---: | ---: | ---: |
| Projected field edit, one writer | 12.79 (8.01–17.74) | 7.81 (7.09–8.38) | 10.95 (6.69–10.96) |
| Priority move, one writer | 12.12 (7.71–13.49) | 9.43 (6.09–9.54) | 9.86 (6.44–11.98) |
| Priority moves, four writers | 16.88 (13.84–19.79) | 19.66 (11.87–22.16) | 18.73 (10.90–21.75) |
| Cached ordinary query | 1.96 (1.88–2.83) | 1.85 (1.84–3.03) | 1.81 (1.78–2.62) |
| Ordinary query after a field edit | 9.22 (8.39–11.59) | 8.11 (7.76–14.24) | 8.02 (7.73–8.56) |

The three-trial ranges for the ordinary index and the baseline overlapped on every workload. The change for four concurrent writers at 2,000 rows was +16.5%, with paired changes ranging from -29.7% to +60.2%. At 201 rows the median invalidated-query time went from 2.490 to 2.769 ms (+11.2%). Three trials on one host do not establish small performance differences. The four-second profiles contained 0 and 0 counted-index stack lines for the two ordinary paths and 23 for the numbered positive control.

At page 80, HTTP p50 was 1.90 ms for a numbered jump, 1.71 ms for key continuation, 2.44 ms for the full SQL control. Both indexed paths examined 25 candidates. With four distinct screens, commit-to-SDK p50/p95/p99 was 1.69 / 1.98 / 2.04 ms, with 14.90 / 22.33 / 22.97 ms to presentation. Chromium reported 270 paints and 270 presentations for 270 expected visible changes. The 32-screen fan-out cells recorded 30 shared evaluations and 960 distinct-page evaluations for 30 commits. All delayed-reader cells converged within 258.2 ms after resumption.

Each five-run export cell published five runs under stable data, one forced conflict or a slow sink. All five runs under continuing conflicts exhausted their three-attempt bound. Median elapsed time was 45.38 ms for stable data and 164.10 ms with a forced conflict. The combined artifact retains the 16 harness outputs and hashes for the executables and Wasm guests. Each input SHA-256 covers the harness's two-space-indented JSON and final newline. Measurements cover loopback on a single member. [Revalidation results](results/revalidation.json)

## Continuation and watch review

The next release-node comparison used the same 2,000-parcel Wasm fixture
on an Apple M4, with 30 calls per mode and three interleaved trials for
`1bea509` and the candidate. At page 80 the two indexed modes still examined
25 rows. The numbered jump read 13 index nodes, the continuation read 12,
and their response bodies were about 1.65 kB and 1.59 kB respectively, with
1,351 bytes of row JSON in either case. The bounded SELECT returned 106,586
bytes before slicing. The numbers below are medians of the trial p50s in
milliseconds, with their minimum and maximum.

| Page 80 mode | Before | After |
| --- | ---: | ---: |
| Numbered rank | 2.83 (2.75–3.04) | 2.95 (2.85–2.96) |
| Moving continuation | 2.87 (2.86–2.88) | 2.86 (2.75–2.98) |
| Bounded SELECT control | 3.09 (3.04–3.24) | 3.21 (3.10–3.24) |

The trial ranges overlap in all three modes. The separate residual fixture
shows the work reduction where it applies, from 17 index-node reads to 7
for the same 86 candidates. [Residual continuation costs](storage.md#residual-continuation-costs)

The live trial used the same updated SDK and browser with both server
binaries. With four distinct screens, commit-to-SDK p99 was 1.80 ms before
and 1.79 ms after. Commit-to-presentation p99 was 15.12 ms and 14.49 ms,
with all 120 expected Chromium presentations in each trial. Five of five
stable exports succeeded, with a 43.48 ms median for the updated server.
All five exports under continuous relevant writes exhausted the three-attempt
bound. These are single-trial loopback measurements. Run `depth.mjs` and
`live.mjs` with the same `FLOWER_TEST_WASM` and `FLOWER_TEST_EXPORTER`, and
point `FLOWER_TEST_CLI` to each release binary in turn.

## Depth and order

`depth.mjs` records the received HTTP response body length. The useful JSON
column measures re-encoding just the returned rows.

The storage microbenchmark used to choose the index compares an exact count-and-OFFSET scan, a native seek, a counted seek and a numbered selection on identical fixture keys. It reads 25 of 20,000 parcels, including a jump to zero-based rank 19,975, and times record materialization separately. The storage tables isolate the algorithm and record reads. The following tables use independent release-node trials with authorization, SQL projection and HTTP. [Storage experiment, amplification and commands](storage.md)

The HTTP trial verified pages 1, 40 and 80 against the full ordered result of the ordinary SQL query. Page 80 was a fresh numbered request. The moving request used its preceding continuation. The scan control fetched the ordinary SQL result and sliced it at the client. A warm query cache can reduce its compute time. Wire diagnostics require the test operator credential.

| Page 80 of 80, 2,000 authorized rows | HTTP p50 / p95 / p99, ms | Row candidates examined | Counted nodes read | Useful JSON bytes | Response JSON bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| Numbered | 1.62 / 1.92 / 2.00 | 25 | 13 | 1,351 | 1,652 |
| Moving | 1.60 / 1.74 / 1.75 | 25 | 12 | 1,351 | 1,587 |
| Full SQL control | 1.81 / 2.18 / 2.21 | — | — | 1,351 | 106,586 |

Both indexed requests examined 25 row candidates at all three depths. [All depths and node bytes](results/depth.json)

## Writes and bounded queries without page requests

`measure.mjs` ran three crossover trials in the orders base/unranked/ranked, ranked/base/unranked and unranked/ranked/base. All three used the same parcel IDs, priorities, changes and ordinary queries. The baseline and unranked feature loaded byte-identical unranked Wasm. Each trial measured 30 iterations per cell for 201 and 2,000 parcels. Four writers produced 120 write samples per cell. The next table shows the median of the three trial medians, with their minimum and maximum in parentheses, in milliseconds for 2,000 parcels.

| Workload | PR 17 baseline | Feature, ordinary index | Feature, ranked index |
| --- | ---: | ---: | ---: |
| Projected field edit, one writer | 9.83 (6.06–15.17) | 6.08 (6.00–9.02) | 6.01 (4.33–6.20) |
| Priority move, one writer | 6.04 (6.03–12.60) | 6.09 (5.97–8.85) | 6.04 (4.78–6.42) |
| Priority moves, four writers | 10.64 (10.14–25.18) | 10.26 (10.11–12.12) | 10.79 (7.74–11.67) |
| Cached ordinary query | 1.97 (1.85–3.50) | 1.88 (1.87–3.44) | 2.14 (1.91–3.03) |
| Ordinary query after a field edit | 13.78 (8.26–15.17) | 8.20 (8.09–12.31) | 8.41 (8.15–8.44) |

The unranked feature's median was +0.9% on a single-writer priority move, -4.7% on the cached ordinary query and -40.5% after a field edit, relative to the baseline. The three-trial ranges for the ordinary index and baseline overlapped on every workload. The ranked feature's invalidated ordinary query measured -38.9% relative to baseline. During an earlier pass with concurrent builds, the unranked single-writer move median was 20.7% above baseline. The three-trial ranges overlapped. The ranked projected-field p95 spanned 9.61–32.40 ms. The table uses the subsequent crossover pass after the local builds and tests. The JSON files preserve both series under `trials` (table) and `concurrentBuildTrials` (earlier pass).

The ranked fixture used 7,360,512 allocated bytes after seeding 2,000 parcels, against 4,210,688 with the ordinary index. These are whole member files. The storage experiment isolates logical index bytes. Each JSON includes writer throughput, CPU, RSS, payload sizes and p95/p99 where measured. [Baseline trials](results/base.json) · [Unranked trials](results/unranked.json) · [Ranked trials](results/ranked.json)

A four-second macOS `sample` ran every millisecond during four reads per projected-field update. The baseline and ordinary feature profiles contained 439 and 403 matching SQL stack lines, with zero counted-index lines in either. The positive control read numbered page 40 and recorded 9 matching rank or page-execution lines. These are counts of matching lines in the process profile. They identify sampled execution paths. Scheduler load and three trials limit estimates of small changes in elapsed time. [Baseline profile](results/profile-base.json) · [Unranked profile](results/profile-unranked.json) · [Positive control](results/profile-ranked.json)

## Connected screens and exports

The release node timestamps the local application of the committed write after apply and before notifying observers. The example records entry to the SDK callback, updates the affected DOM rows and records a timestamp inside the next animation-frame callback. Chromium Element Timing separately reports changed-label paint and compositor presentation. The harness aligns same-host timestamps using `performance.timeOrigin`. The start excludes submission and consensus time. The end is the browser's headless presentation timestamp. Writer latency, SSE payload and server CPU are available in the raw results.

Chrome 158.0.8127.89 recorded 270 text paints and 270 compositor presentations for 270 expected visible label changes. Columns are milliseconds from local commit apply, p50 / p95 / p99. Each commit changes the first visible label of every distinct page in the cell.

| Screens | SDK observer | Animation frame | Text paint | Compositor presentation |
| --- | --- | --- | --- | --- |
| 1 | 1.27 / 1.83 / 2.29 | 7.34 / 9.32 / 9.57 | 7.44 / 9.32 / 9.57 | 10.21 / 13.29 / 13.38 |
| 4 identical | 1.78 / 2.43 / 2.75 | 6.83 / 17.97 / 18.55 | 6.89 / 17.97 / 18.55 | 10.27 / 21.36 / 22.37 |
| 4 distinct | 1.96 / 3.29 / 3.65 | 7.18 / 18.89 / 20.62 | 7.18 / 18.89 / 20.62 | 10.76 / 22.27 / 24.08 |

With 32 identical screens, 30 mutations caused 30 shared evaluations and 960 delivered frames. Distinct pages caused 960 evaluations and 960 frames. Server process CPU totalled 70 ms and 590 ms respectively. A single subscription reserved 1,311,303 bytes. Registration 52 reached the default 64 MiB reservation limit. Foreign writes produced zero application updates and 0 counted SSE payload bytes in the browser benchmark. [Fan-out and reservations](fanout.md) · [Slow-reader recovery and authorization selectivity](slow-watch.md) · [Browser samples](results/live.json)

The export trial streams 2,000 rows per successful run into a provisional counting sink in pages of 100. Each cell runs five times. The wall-clock percentiles include retries and backoff through publication or abandonment. The p95 and p99 are each the slowest of five runs. Payload columns sum serialized JSON row bytes across the five runs. RSS is the peak sampled RSS of the whole client process, including the benchmark harness.

| Export workload | Published / abandoned | Attempts | Elapsed p50 / p95 / p99, ms | Published JSON bytes | Discarded JSON bytes | Peak client RSS, MiB |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| Stable | 5 / 0 | 5 | 45.05 / 54.55 / 54.55 | 533,190 | 0 | 181.0 |
| First attempt invalidated | 5 / 0 | 10 | 157.95 / 159.14 / 159.14 | 533,155 | 25,557 | 183.5 |
| Continuous changes | 0 / 5 | 15 | 336.41 / 349.33 / 349.33 | 0 | 76,650 | 185.0 |
| Slow sink, 5 ms per append | 5 / 0 | 5 | 174.11 / 176.68 / 176.68 | 533,155 | 0 | 185.2 |

The largest possible attempt count here was three per run. All continuously changing runs exhausted that bound. The sink measures transport, serialization and algorithm work. The native file example exercises durable checkpoints, fsync and atomic publication in its separate crash-recovery tests. [Export samples](results/live.json)

## Reproduce

From the repository root, build the release node and the unranked control.
Use Node 24 or later. Set `CHROME_BIN` to an installed Chrome executable or
install Playwright's matching Chromium. Set the Rust toolchain as in CI.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
cargo build --locked --release -p cargo-flower
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript
target/release/cargo-flower build --locked -p pagination-parcels --no-default-features --out-dir target/control-guest
target/release/cargo-flower build --locked -p pagination-parcels --out-dir target/ranked-guest
export FLOWER_TEST_WASM="$PWD/target/ranked-guest/pagination-parcels.wasm"
node crates/flower-bench/pagination/depth.mjs
node crates/flower-bench/pagination/live.mjs
node crates/flower-bench/pagination/fanout.mjs
node crates/flower-bench/pagination/slow-watch.mjs
node crates/flower-bench/pagination/measure.mjs ranked
node crates/flower-bench/pagination/profile.mjs ranked
export FLOWER_UNRANKED_WASM="$PWD/target/control-guest/pagination-parcels.wasm"
node crates/flower-bench/pagination/measure.mjs unranked
node crates/flower-bench/pagination/profile.mjs unranked
```

For the baseline, build `cargo-flower` with `cargo build --locked --release
-p cargo-flower` in a separate clean checkout at
`978a5045a5da6bf218e42e1293faeace8bbc689b`. Set `FLOWER_TEST_CLI` to its
absolute binary path, retain `FLOWER_UNRANKED_WASM` and run `measure.mjs base`
and `profile.mjs base`. The scripts accept `FLOWER_BENCH_OUT` for JSON output.
`measure.mjs` accepts `FLOWER_BENCH_SIZES` and `FLOWER_BENCH_REPEATS`.
The storage benchmark source includes its seed and controlled candidate layout.
