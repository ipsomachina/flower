# Multi-group recovery release measurements

Baseline `5d36f1dde0d599d875c77dbecb558f7f3f9554a7`. Candidate `4717d098ac891cd168b720bb5cade5c81385c284`. All servers ran in release mode on an Apple M4 with 10 logical CPUs and 16 GiB RAM, APFS and rustc 1.99.1. The baseline and candidate binaries have SHA-256 `024c6311ac53bc3007ac085d920b75bc3ffcc5392cf018330d06f03c7175bd67` and `39e41663a37229f3f3d922c792b4ba5d1e5f2bced4e9529b23be53f6c5faa3e3` respectively. The Rust guest has SHA-256 `bb97208f28c6293fa8add778a63b96246d0b1ff17c4c64ffdcd301527ef68405`.

The [raw observations](benchmark-review.jsonl) include 70 launches with their host observations, including rejected high-load trials and the four memory diagnostics. The collector failure boundary is implemented at `ee6724d6eab07ff134b1e22c005c2694c5b51153`, the replay-length fixture at `4392a63` and the atomic outage fixture at `060cdff`. All inactive trials use the same fixed-work function. The source uses its default durable Raft and redb settings. Every run creates fresh directories, group members and client keys. All trials acquired the same machine-wide advisory lock used by the join and set-write benchmarks.

## Inactive workload

Each launch runs 72 additions, 72 fresh reads, 72 transfers and 18 watches at an offered rate of 12 iterations/s. Root hosts two databases on one member. The data layout has three processes and two data groups, including a two-voter subset. Legacy backup runs every 250 ms when enabled. The one-member legacy run also installs a backup and verifies its balance through the public API.

A/A uses the upstream binary on both sides. A/B compares upstream with the candidate. A/B order reverses in alternate pairs. Only complete pairs with both trials below the host limits enter the tables. A launch waits for external, busiest-process and competing Flower/compiler CPU below 170%, 40% and 4% respectively. One-second samples of 200% total external CPU or 12% competing CPU trigger a rerun. Percentages use one logical core as 100%. The ranges span the minimum and maximum observed pair. CPU is summed across server processes. RSS is sampled every four iterations.

| Layout | Legacy backup | A/A pairs | A/A add p95 change | A/A transfer p95 change | A/B pairs | A/B add p95 change, median (range) | A/B transfer p95 change, median (range) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Root | off | 2 | -8.79 to -6.6% | 2.65–4.43% | 3 | -0.47% (-7.96 to 2.01) | -1.47% (-2.8 to 0.45) |
| Root | on | 2 | 1.06–3.56% | -1.97 to 4.55% | 3 | -1.74% (-7.54 to 1.58) | -0.68% (-3.05 to 1.15) |
| Data | off | 2 | 1–11.97% | -9.64 to -6.76% | 3 | -1.48% (-18.25 to 7.9) | 11.18% (5.91–12.67) |
| Data | on | 2 | -5.85 to 7.21% | -0.36 to 6.07% | 3 | 2.66% (-6.81 to 13.03) | 4.25% (-1.85 to 10.05) |

Absolute values below are medians across the same qualified A/B pairs. Each cell gives baseline / candidate. Server byte counters include kernel data attributed to all local voters.

| Layout | Legacy | Calls/s | Add p50/p95/p99 ms | Transfer p50/p95/p99 ms | Server CPU ms | RSS MiB | Writes MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Root | off | 39.41 / 39.39 | 6.93/8.35/10.48, 6.85/8.27/9.67 | 6.15/6.94/7.38, 6.13/6.84/7.29 | 419.81 / 415.21 | 130.33 / 131.73 | 13.96 / 13.96 |
| Root | on | 39.42 / 39.39 | 7.03/8.37/10.1, 6.92/8.23/9.31 | 6.16/7.03/7.3, 6.07/6.93/10.21 | 510.34 / 536.19 | 134.59 / 136.39 | 13.79 / 13.84 |
| Data | off | 39.12 / 39.09 | 9.92/12.68/21.46, 9.7/12.49/13.87 | 43.3/54.11/59.81, 43.65/57.33/69.6 | 2242.51 / 2309.91 | 396.25 / 402.58 | 101.74 / 103.55 |
| Data | on | 39.09 / 39.14 | 9.88/13.65/19.82, 10.17/14.01/21.37 | 42.16/57.48/70.5, 43.38/59.92/76.98 | 2609.01 / 2565.1 | 404.11 / 411.98 | 108.13 / 110.49 |

Server counter ranges per launch are shown across qualified A/B pairs. Each cell gives baseline / candidate. The raw records also contain read fences, forwarding, cache work, disk reads and legacy backup/restore timings.

| Layout | Legacy | Public calls | Writer writes | Raft writer batches | Watch evaluations |
| --- | --- | --- | --- | --- | --- |
| Root | off | 234 | 146 / 146 | 146 / 146 | 18 / 18 |
| Root | on | 234 | 146 / 146 | 146 / 146 | 18 / 18 |
| Data | off | 234 | 577 / 577 | 577 / 577 | 18 / 18 |
| Data | on | 234 | 577 / 577 | 577 / 577 | 18 / 18 |

Inactive sampled server RSS increased in every configuration. The paired median increases range from 1.03% to 1.87%. The footprint diagnostics below separate private memory and resident code.

### Transfer tail latency follow-up

The first three distributed pairs with legacy backup disabled had higher candidate transfer p95 values. A separate set doubles each launch to 144 iterations (468 public calls) on that layout. Alternating order, durability and offered rate are unchanged. The table shows each individual launch and relative difference.

| Pair | Baseline → candidate p50 ms | Baseline → candidate p95 ms | p95 change | Baseline → candidate p99 ms | Server CPU ms | Writer batches | Quorum rounds |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 43.3 / 42.91 | 57 / 52.44 | -8% | 67.23 / 60.23 | 4661.78 / 4671.16 | 1153 / 1153 | 144 / 144 |
| 2 | 43.53 / 43.23 | 64.71 / 53.33 | -17.59% | 71.44 / 61.99 | 4795.89 / 4586.02 | 1153 / 1153 | 144 / 144 |
| 3 | 44.17 / 42.94 | 54.14 / 54.78 | 1.17% | 58.22 / 65.84 | 4638.4 / 4704.92 | 1153 / 1153 | 144 / 144 |

The longer follow-up gave p95 changes from -17.59% to +1.17% (median -8%). The increase across the three shorter pairs did not repeat.

### Inactive memory attribution

Four additional root-only processes ran the standard 72-iteration workload in baseline/candidate/candidate/baseline order. After the final public consistency checks, macOS vmmap sampled the running process. Resident text includes shared libraries. Malloc bytes are the live allocation total. The physical-footprint peak includes startup and guest deployment.

| Release | Workload RSS MiB | Physical footprint / peak MiB | Resident text / const data MiB | Live allocator MiB |
| --- | --- | --- | --- | --- |
| Upstream | 130.19 | 107.1 / 169.5 | 152.7 / 7.99 | 7.9 |
| Candidate | 131.31 | 107.3 / 169.8 | 153.6 / 8.05 | 7.96 |
| Candidate | 131.72 | 107.7 / 169.9 | 153.6 / 8.05 | 7.96 |
| Upstream | 130.28 | 107.2 / 169.6 | 152.7 / 7.99 | 7.96 |

The candidate’s resident text increased by 0.9 / 0.9 MiB in the two pairs. Its physical footprint increased by 0.2 / 0.5 MiB. The corresponding changes in live allocated memory were 62 / 1 KiB.

## Continuous archive on the candidate

The idle and active configurations use the same fsync-enabled backup setup, 48 additions, 48 transfers, 48 queries and 12 watches. The collector interval is 250 ms. The serial client offers 12 iterations/s. Latency starts when a request is dispatched. Scheduling lateness measures the delay from the requested dispatch time. Ordering is idle/active for the first pair and active/idle for the second. Every data group receives an equal share of local additions. Transfers always touch groups 0 and 1. Ranges give individual launch values.

| Groups | Collector | Realized iter/s | Dispatch lateness p95 ms | Calls/s | Add p95 ms | Transfer p95 ms | Server CPU ms | Collector CPU ms | Server RSS MiB | Server writes MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | idle | 11.85–11.91 | 41.02–85.61 | 38.51–38.72 | 19.26–23.8 | 77.17–79.41 | 2275.42–2275.89 | — | 404.81–405.27 | 73.02–74.54 |
| 2 | active | 11.71–11.99 | 19.99–131.31 | 38.05–38.98 | 15.42–16.71 | 74.95–82.61 | 2324.36–2339.66 | 129.89–143.79 | 408–409.3 | 69.07–69.1 |
| 8 | idle | 10.61–10.93 | 328.46–475.18 | 34.49–35.51 | 20.17–20.39 | 93.69–96.72 | 2745.15–2775.7 | — | 426.59–429.41 | 82.64–83.12 |
| 8 | active | 10.47–10.7 | 460.82–507.42 | 34.03–34.77 | 19.88–20.64 | 95.27–102.64 | 2921.14–2926.64 | 123.34–130.03 | 433.05–433.14 | 76.27–78.12 |

### Recoverable work and return to service

The collector is killed and reaped immediately before killing the source. Its shutdown duration appears in every continuous source-loss record. Independent replacement processes read both balances and retry the last recovered transfer. RTO starts at source failure and ends after the first new public transfer. Both clocks are on the benchmark host. The age interval uses the observation endpoints at failure. The acknowledgement age is measured on the workload client’s monotonic clock. Cut counts exclude the initial base and include publications during the public consistency checks following the workload. Every row below selects the latest recoverable point.

| Groups / trial | Offered / realized iter/s | Dispatch lateness p95 ms | New cuts before source loss | Last transfer / last write | Lost transfers / 48 | Cut age ms | Last recovered write ACK age ms | Source loss → new transfer s | Base ms | Max pin hold µs | Archive KiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 / active-0 | 12 / 11.99 | 19.99 | 9 | wire-42 / wire-42 | 5 | 432–434 | 442.34 | 12.39 | 845.32 | 0.46 | 947.08 |
| 2 / active-1 | 12 / 11.71 | 131.31 | 8 | wire-44 / wire-44 | 3 | 277–280 | 279.71 | 12.55 | 901.94 | 0.42 | 917.31 |
| 2 / rate4 | 4 / 4.06 | 10.07 | 33 | wire-46 / wire-46 | 1 | 162–164 | 281.39 | 13.45 | 889.73 | 0.58 | 2270.28 |
| 2 / rate40 | 40 / 11.82 | 2663.76 | 8 | wire-44 / wire-44 | 3 | 286–288 | 295.41 | 13.14 | 885.34 | 0.42 | 961.11 |
| 8 / active-0 | 12 / 10.7 | 460.82 | 4 | wire-26 / local-27 | 21 | 1949–1953 | 1970.26 | 14.91 | 1842.6 | 0.75 | 2274.21 |
| 8 / active-1 | 12 / 10.47 | 507.42 | 5 | wire-38 / wire-38 | 9 | 957–970 | 943.51 | 17 | 1906.38 | 1.88 | 2278.1 |
| 8 / rate4 | 4 / 4.06 | 10.04 | 26 | wire-44 / wire-44 | 3 | 612–617 | 786.3 | 18.32 | 1908.6 | 1.92 | 3623.16 |
| 8 / rate40 | 40 / 11.11 | 2906.85 | 4 | wire-28 / wire-28 | 19 | 1815–1818 | 1803.47 | 15.28 | 1940.4 | 1.71 | 2216.67 |

### Full base while writing

The named base begins one third of the way through an offered batch of 48 iterations. Pin hold is the time the engine mutex protects read-view acquisition in the slowest group. Capturing the images continues while clients submit writes.

| Groups | Capture ms | Max pin wait / hold µs | Adds / transfers acknowledged during capture | Write p95 / max ms | Transfer p95 / max ms |
| --- | --- | --- | --- | --- | --- |
| 2 | 3081.25 | 0.29 / 3.92 | 32 / 32 | 18.32 / 21.01 | 87.9 / 91.35 |
| 8 | 4970.48 | 0.33 / 1.62 | 32 / 32 | 22.18 / 22.66 | 101.56 / 118.76 |

The first outage attempt was discarded. A concurrent writer recreated the directory between the original rename and creation of a blocking file. The measured run uses atomic namespace exchange, verifies an object write fails and restores the original directory on either normal or exceptional exit.

In the two-group outage run the store was inaccessible for 1267.58 ms. The source acknowledged 16 transfers during that window. After the store returned, the observer confirmed a published cut covering both participant positions of the last such transfer after 431.54 ms, including polling and archive-list time. Source-loss recovery on that run took 12.22 s.

### Recovery phase timings

The verifier samples RSS and temporary disk use every 25 ms. Installer scratch includes destination staging. Per-group validation, download, replay and image-install wall times are summed across the verifier’s groups. The three member installations are timed individually in the raw data.

| Groups / trial | Raft index span from initial base | Plan / verify ms | Validate / download / replay / image install ms | Finalize ms | Verify RSS / scratch MiB | Install all / bootstrap ms | Max installer RSS / scratch+stage MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2 / 0 | 345 | 2099.21 / 2105.24 | 6.18 / 18.6 / 1444.32 / 489.5 | 99.35 | 121.69 / 3.02 | 6439.79 / 1148.26 | 123.27 / 4.02 |
| 2 / 1 | 361 | 2340.43 / 2136.88 | 6.5 / 19.67 / 1480.7 / 484.36 | 97.64 | 169.7 / 4.03 | 6399.94 / 1071.7 | 123.28 / 6.04 |
| 8 / 0 | 217 | 2812.11 / 2198.03 | 4.27 / 44.05 / 899.95 / 900.28 | 281.44 | 151.56 / 9.07 | 6360.81 / 2479.71 | 123.48 / 16.11 |
| 8 / 1 | 311 | 3239.1 / 2553.72 | 5.88 / 47.69 / 1276.77 / 885.75 | 283.53 | 123.11 / 9.07 | 7960.86 / 2193.93 | 123.75 / 17.11 |

### Named point and intermediate replay lengths

Each layout restores the same archive three times using fresh member directories and ports. The source is deleted before planning. The base follows one confirmed transfer. The two increments follow three and twenty-four additional transfers. Every target reads both balances, retries the corresponding transfer and commits a new one. The table times each restore from its own plan start. The runs execute in named, short, long order on the same host without flushing the filesystem cache between trials. They have separate recovery time origins. The Raft index span sums per-group differences between the verified positions and the verified base. Ordering and cache state limit comparisons of incremental replay costs.

| Groups | Target | Raft index span from verified base | Plan / verify ms | Install all / bootstrap ms | Recovery start → new transfer s |
| --- | --- | --- | --- | --- | --- |
| 2 | named | 0 | 856.39 / 637.42 | 2083.1 / 1143.96 | 4.79 |
| 2 | short | 22 | 959.83 / 730 | 2398.71 / 1150.53 | 5.32 |
| 2 | long | 169 | 1569.19 / 1350.62 | 4254.33 / 1200.36 | 8.45 |
| 8 | named | 0 | 1831.57 / 1217.1 | 3522.28 / 2418.72 | 9.06 |
| 8 | short | 21 | 2076.28 / 1345.82 | 4499.96 / 2380.6 | 10.37 |
| 8 | long | 168 | 2666.26 / 2038.89 | 6322.65 / 2505.83 | 13.59 |

## Reproduction

Build both server revisions in release mode. Supply the same compiled external-transactions Rust guest for both servers. The inactive comparison and the representative 12 Hz active case use the commands below. The raw host records include the additional fixed-work invocations.

```sh
cargo build --locked --offline --release -p cargo-flower
python3 crates/flower-bench/recovery/paired.py --baseline "$baseline" --candidate "$baseline" \
  --guest "$guest" --out "$results" --label base --pairs 2 --quiet \
  --lock /tmp/flower-chantier-4-5-bench.lock --reservation /tmp/flower-chantier4-bench-window
python3 crates/flower-bench/recovery/paired.py --baseline "$baseline" --candidate "$candidate" \
  --guest "$guest" --out "$results" --label compare --pairs 3 --quiet \
  --lock /tmp/flower-chantier-4-5-bench.lock --reservation /tmp/flower-chantier4-bench-window
python3 crates/flower-bench/recovery/exercise.py --server "$candidate" --guest "$guest" \
  --groups 2 --count 48 --rate 12 --archive-interval-ms 250
python3 crates/flower-bench/recovery/paired.py --baseline "$baseline" --candidate "$candidate" \
  --guest "$guest" --out "$results" --label confirm --groups 2 --legacy off --count 144 --pairs 3 --quiet \
  --lock /tmp/flower-chantier-4-5-bench.lock --reservation /tmp/flower-chantier4-bench-window
```

The forced collector-exit check stopped the watcher with exit code 37 before source failure. The previous harness reported a successful restore with only the initial base and no recovered transfers. The current harness returned a diagnostic and produced no measurement.
