# Flower multi-group recovery measurements

Release builds on Apple M4, 10 logical CPUs, 16 GiB RAM, APFS, Darwin 27.0, rustc 1.99.1. Application writes use the default durable Raft and redb settings. All runs used the same compiled external-transactions Rust guest. Local continuous backup used file and directory fsync. The historical backup configuration retained its original object-store settings. Open the raw JSON lines for kernel read bytes, write bytes, per-method percentiles, binary hashes and individual observations.

Each group receives an equal number of local additions. Transfers debit database 0 and credit database 1. A fixed number of fresh reads and watch snapshots is verified. ROOT means two databases in a single-voter root. DATA means three processes with root plus two additional groups, one of them on a voter subset. A legacy-on row runs the existing automatic collector every 250 ms and creates a root base. The one-group run installs and boots an independent legacy restore and verifies the final balance.

All heavyweight comparisons used the same machine-wide advisory lock as the joins and set-writes work. The initial paired runs overlapped non-benchmark jobs including rustc, other Flower tests and simulator services. Later low-load runs sampled other process CPU every second and waited for compiler and Flower activity to subside before launch. The low-load sample records are percentages of a single logical CPU summed over other processes, on a machine with 1000% total capacity.

## Integrated release observations

On e70f046 the 250 ms collector recovered wire-42 of IDs 0–47 on two data groups and wire-32 on eight. The loss-to-first-new-transfer times were 13.01 s and 21.50 s. The corresponding cut ages were 412 ms and 1391–1409 ms. During a 1.161 s store interruption the source confirmed 16 transfers. The published cut covered both participant positions of the last of those transfers 478 ms after the store returned.

With multi-group recovery inactive, the nine complete low-load comparison pairs ran exactly 234 public calls per trial. Root recorded 145–146 writer writes and committed batches per trial. Distributed runs recorded 577–580, including background activity. Each side performed 18 watch evaluations. Across configurations the paired median change in add p95 ranged from −6.49% to +11.29%. The sampled server RSS rose consistently, with per-configuration paired medians from +0.84% to +1.48%. The VM inspection and the full tail-latency, CPU and I/O ranges below quantify the limits of these observations.

## Measured server revisions

| Label | Release server commit | Compared behavior |
|---|---|---|
| noise | `5d36f1dde0d599d875c77dbecb558f7f3f9554a7` | A/A upstream reference |
| m1 | `72eb364d5194a204312002aaaa9ed1bbb6d9aceb` | Contract and reference model |
| named | `c0da42360095fd0e08c6ce6fba0b99e81d16410e` | Online coordinated named base and deployment restore |
| pitr | `fc3ff42ec66da5a74842e13a0c55a45a784b3b71` | Continuous incremental cuts |
| operator | `0cda0769ed1aaeda7a39b9f6caafcca2155f168a` | Operator verification and catch-up |
| m5 | `47674507b1d6785964eb4120a5f501415f028e4a` | Recovery of ordinary retry after partition relocation |
| final | `34a4068e107668522fc78d5463531bac5b30a666` | Integrated runtime with full-base bridges, status caching and activation checks |
| repair | `e70f046796badfc498dcca7f7ec4f1f138c167cc` | Archive-availability recheck and receipt-scope fixes |

The M1 and upstream release executables were byte-for-byte identical. The archived server SHA-256 inside each raw record identifies the executable. The client workload and fsync configuration stayed fixed. As instrumentation became available the harness added out-of-window metrics queries, per-command resource sampling and local-operation recovery checks. Source failure follows the final counter and balance checks. Consequently the client ACK ages include this brief interval. Compare active and idle runs from the same harness generation when estimating overhead.

## Historical release reservations

Each reservation held the same file lock and checked the separate joins benchmark marker. Job start and finish are the local file timestamps of the prelaunch sample and completed raw run. Background jobs seen records launch samples in which a compiler or other named Flower process consumed at least 5% of a logical core. Cargo test, browser and simulator jobs outside that reservation remained possible.

| Suite | First measured start | Last measured finish | Heavy runs | Launch samples with background jobs |
|---|---|---|---|---|
| noise | 03:03:48 | 03:06:40 | 24 | 24 |
| m1 | 03:07:57 | 03:10:56 | 16 | 16 |
| named | 03:15:39 | 03:24:53 | 16 | 15 |
| pitr | 03:17:30 | 03:26:13 | 16 | 16 |
| operator | 03:27:03 | 03:52:31 | 16 | 11 |
| m5 | 03:29:15 | 03:55:12 | 16 | 12 |

At 04:50:49 the requester ended performance measurements to focus on the code. No benchmark was in flight at shutdown. The integrated e70f046 comparison finished 21 retained launches, including ten complete matched pairs. Both members of nine pairs met the CPU thresholds. One more launch had no matching partner. The final low-load comparisons and deterministic counters below use just the nine qualified pairs. All 16 observations in the repeated low-load A/A baseline qualified. Earlier noisy trials and discarded reruns are available in the raw data.

## Baseline variation

Numbers are medians across A/A observations with the observed minimum and maximum in brackets. Durations are milliseconds. Peak RSS and write I/O are MiB, summed across the server processes. Group-specific disk traffic and cache warmth can differ between process starts.

| Window | Layout | Legacy | n | Calls/s | Write p95 ms | 2PC or local transfer p95 ms | Server CPU ms | RSS MiB | Written MiB |
|---|---|---|---|---|---|---|---|---|---|
| noise | ROOT | off | 6 | 39.78 [39.21, 39.91] | 29.48 [8.22, 74.32] | 27.35 [7.52, 40.92] | 144.65 [132.68, 180.11] | 132.37 [131.19, 135.67] | 6.52 [6.21, 6.63] |
| noise | ROOT | on | 6 | 39.73 [39.53, 39.92] | 21.45 [10.33, 42.47] | 17.62 [11.31, 39.37] | 182.84 [150.88, 217.37] | 136.05 [132.77, 138.69] | 6.69 [6.29, 7.09] |
| noise | DATA | off | 6 | 38.11 [22.25, 39.37] | 34.32 [13.49, 64.39] | 122.69 [66.26, 231.24] | 775.67 [701.35, 907.04] | 402.49 [401.55, 404.86] | 54.72 [50.66, 65.24] |
| noise | DATA | on | 6 | 38.38 [36.16, 39.05] | 18.71 [15.32, 30.55] | 98.99 [74.26, 115.32] | 878.76 [792.31, 973.84] | 407.15 [403.34, 411.75] | 55.2 [52.97, 60.84] |
| quietnoise | ROOT | off | 4 | 39.39 [39.37, 39.41] | 10.65 [9.33, 11.8] | 7.6 [7.24, 11.75] | 379.95 [327.4, 412.63] | 130.33 [130.11, 130.59] | 13.33 [13.2, 13.44] |
| quietnoise | ROOT | on | 4 | 39.39 [39.39, 39.43] | 8.38 [7.8, 9.28] | 6.89 [6.73, 8.22] | 448.33 [367.38, 489.68] | 134.63 [134.03, 134.98] | 12.91 [12.52, 13.6] |
| quietnoise | DATA | off | 4 | 39.09 [39.05, 39.12] | 12.66 [12.61, 14.67] | 59.79 [59.31, 63.65] | 2139.39 [1944.11, 2214.22] | 397.76 [396.25, 399.41] | 102.58 [101.52, 104.03] |
| quietnoise | DATA | on | 4 | 39.12 [39.06, 39.2] | 13.91 [13.81, 15.56] | 60.82 [55.63, 66.3] | 2447.1 [2239.55, 2611.51] | 403.47 [402.86, 405.2] | 108.87 [108.16, 110.57] |

## Inactive distributed recovery, by milestone

Entries give percent change B/A per matching pair. Positive values mean an increase in that metric. Each cell gives the median and observed range of those paired changes. Every process starts afresh. The original matrix used 36 iterations at 12/s (117 confirmed calls). Each low-load recheck used 72 iterations at 12/s (234 confirmed calls) in both variants. Tail percentiles are nearest-rank within one run. A p99 from 36 samples is its maximum. The intervals in these tables are observed ranges, with no claim to a population confidence interval.

| Candidate | Layout | Legacy | Pairs | Calls/s % | Add p95 % | Tx p95 % | Tx p99 % | CPU % | RSS % | Disk writes % |
|---|---|---|---|---|---|---|---|---|---|---|
| m1 | ROOT | off | 2 | 0.9 [-0.33, 2.13] | 197.46 [-39.7, 434.61] | -7.48 [-9.3, -5.65] | 1.6 [-0.46, 3.65] | -5.25 [-8.39, -2.1] | 0.34 [0.13, 0.55] | 2.53 [-0.24, 5.29] |
| m1 | ROOT | on | 2 | -0.11 [-0.18, -0.05] | -16.08 [-53.71, 21.55] | -20.44 [-51.44, 10.56] | -38.87 [-67.19, -10.54] | 3.1 [1.91, 4.3] | -11.05 [-31.32, 9.23] | 1.27 [-0.12, 2.66] |
| m1 | DATA | off | 2 | 1.6 [-5.88, 9.08] | -11.49 [-15.42, -7.55] | -16.42 [-43.66, 10.83] | -19.14 [-34.37, -3.9] | 8.13 [-0.17, 16.44] | 0.88 [0.14, 1.63] | 0.92 [0.4, 1.44] |
| m1 | DATA | on | 2 | -0.88 [-1.71, -0.05] | 2.58 [-13.62, 18.77] | 7.64 [-1.48, 16.76] | 19.26 [-0.42, 38.94] | 8.63 [6.19, 11.06] | -0.21 [-0.94, 0.52] | 5.65 [3.02, 8.28] |
| named | ROOT | off | 2 | 0.63 [0.48, 0.79] | 50.69 [8.45, 92.93] | 2.98 [-38.77, 44.72] | -26.19 [-30.24, -22.13] | 1.94 [-1.05, 4.92] | -0.06 [-0.14, 0.01] | 0.2 [0.16, 0.24] |
| named | ROOT | on | 2 | -26.71 [-53.19, -0.23] | 550.96 [390.56, 711.36] | 323.6 [217.18, 430.01] | 847.41 [680.94, 1013.88] | 25.41 [-8.39, 59.22] | 0.71 [-1.76, 3.18] | 1.79 [-1.54, 5.11] |
| named | DATA | off | 2 | -11.45 [-21.66, -1.25] | 7.02 [-20.53, 34.56] | 37.74 [7.95, 67.52] | 100.84 [-9.72, 211.4] | -6.84 [-13.42, -0.26] | 1.76 [0.98, 2.54] | 9.43 [7.54, 11.32] |
| named | DATA | on | 2 | -6.15 [-10.34, -1.96] | -1.41 [-36.43, 33.6] | 14.14 [-7.18, 35.47] | 42.6 [35.24, 49.97] | -6.14 [-9.26, -3.03] | 1.3 [0.9, 1.71] | 7.94 [3.88, 11.99] |
| pitr | ROOT | off | 2 | 0.15 [0.1, 0.2] | 126.12 [-9.38, 261.62] | 75.12 [30.12, 120.11] | 94 [55.5, 132.5] | 6.61 [-5.33, 18.55] | 0.12 [-0.68, 0.92] | 3.56 [1.27, 5.84] |
| pitr | ROOT | on | 2 | -0.41 [-0.5, -0.33] | -5.18 [-59.39, 49.04] | 53.16 [13.52, 92.8] | 46.65 [-5.27, 98.57] | -8.95 [-41.06, 23.15] | -0.16 [-0.86, 0.55] | -1.03 [-6.64, 4.58] |
| pitr | DATA | off | 2 | -10.28 [-20.35, -0.2] | 21.88 [3.37, 40.39] | 20.09 [15.97, 24.22] | 18.94 [14.34, 23.55] | 11.81 [10.85, 12.77] | 0.71 [0.17, 1.24] | 1.24 [-1.5, 3.97] |
| pitr | DATA | on | 2 | 42.26 [-1.44, 85.97] | -43.55 [-61.53, -25.58] | -24.1 [-57.28, 9.08] | -23.03 [-57.03, 10.98] | -18.17 [-33.48, -2.86] | 0.66 [0.1, 1.23] | -14.33 [-22.62, -6.04] |
| operator | ROOT | off | 2 | -0.18 [-0.18, -0.18] | -15.03 [-71.75, 41.69] | -17.42 [-57.63, 22.78] | -28.22 [-60.69, 4.25] | 60.79 [35.19, 86.39] | -1.41 [-3, 0.18] | -1.28 [-3.24, 0.67] |
| operator | ROOT | on | 2 | 0.32 [0.15, 0.48] | -40.22 [-41.17, -39.26] | -47.47 [-47.6, -47.33] | -56.61 [-64.92, -48.29] | 27.09 [19.24, 34.94] | 1.35 [1.34, 1.37] | -3.4 [-6.32, -0.47] |
| operator | DATA | off | 2 | 23.27 [-4.04, 50.59] | 27.99 [-44.34, 100.32] | -13.22 [-50.33, 23.9] | -11.27 [-46.66, 24.11] | -4.13 [-14.18, 5.91] | 7.38 [-0.19, 14.96] | -8.61 [-22.13, 4.91] |
| operator | DATA | on | 2 | -11.86 [-14.09, -9.63] | 54.56 [42.65, 66.46] | 93.69 [31.65, 155.74] | 140.18 [21.05, 259.32] | 38.34 [32.17, 44.51] | 1.06 [0.58, 1.55] | 10.63 [10.44, 10.82] |
| m5 | ROOT | off | 2 | 0.1 [0, 0.2] | 1.12 [-46.39, 48.63] | 1.51 [-35.04, 38.05] | -17.34 [-48.18, 13.5] | 8.53 [-2.3, 19.37] | 1.14 [0.17, 2.11] | 4.21 [4.17, 4.26] |
| m5 | ROOT | on | 2 | -0.36 [-0.93, 0.2] | -21.13 [-27.43, -14.84] | 8.35 [7.43, 9.27] | 25.04 [-6.31, 56.39] | -9.19 [-26.73, 8.34] | -0.28 [-0.51, -0.05] | 0.53 [-2.76, 3.81] |
| m5 | DATA | off | 2 | -16.91 [-34.41, 0.59] | 63.52 [-15.02, 142.05] | 94.89 [-3.14, 192.92] | 122.78 [35.45, 210.1] | 16.54 [12.03, 21.04] | 0.77 [-0.94, 2.47] | 16.96 [11.07, 22.84] |
| m5 | DATA | on | 2 | -1.33 [-4.42, 1.75] | 31.53 [26.84, 36.21] | 38.8 [22.6, 54.99] | 47.7 [33.19, 62.22] | 28.83 [14.63, 43.03] | 2.01 [1.83, 2.18] | 7.92 [-0.47, 16.3] |
| rechecknamed | ROOT | on | 2 | 0.1 [0.08, 0.13] | -10.15 [-21.65, 1.35] | 4.46 [-31.07, 39.99] | 6.72 [-48.97, 62.41] | 14.65 [-14.69, 43.98] | 1.43 [0.77, 2.1] | -6.09 [-6.99, -5.19] |
| quietfinal | ROOT | off | 1 | 0.05 [0.05, 0.05] | 20.87 [20.87, 20.87] | 35.36 [35.36, 35.36] | 30.8 [30.8, 30.8] | 3.15 [3.15, 3.15] | 0.49 [0.49, 0.49] | -1.4 [-1.4, -1.4] |
| quietrepair | ROOT | off | 3 | 0 [-0.1, 0.1] | -6.49 [-32.8, -6.38] | -4.1 [-22.5, 0.93] | -26.87 [-40.42, -1.78] | -8.97 [-11.47, -6.02] | 0.87 [0.78, 1.39] | 0 [-5.56, 1.17] |
| quietrepair | ROOT | on | 3 | -0.08 [-0.13, 0] | 9.91 [1.22, 21.35] | -3.46 [-4.7, 6.76] | -9.35 [-18.08, 6.34] | 15.81 [-17.08, 148.53] | 1.43 [1.11, 1.53] | -1.84 [-2.41, 0.09] |
| quietrepair | DATA | off | 2 | -0.05 [-0.2, 0.1] | -0.46 [-14.29, 13.37] | 0.57 [-7, 8.14] | 1.12 [-8.66, 10.89] | 57.59 [-1.07, 116.24] | 0.84 [0.58, 1.09] | 0.5 [-1.86, 2.87] |
| quietrepair | DATA | on | 2 | -0.04 [-0.13, 0.05] | 5.42 [-3.82, 14.65] | 1.58 [-0.53, 3.69] | -17.54 [-29.02, -6.06] | -13.72 [-27.65, 0.21] | 1.4 [1.15, 1.64] | 1.63 [0.84, 2.42] |

## Paired uncertainty for the final candidate

Accompanying low-load run label: `quietrepair`.

The final matrix retained three clean pairs for ROOT without legacy backup and two clean pairs per other layout. Every bound below is a measured minimum or maximum. These sample counts cannot establish a 95% confidence interval for the median. High-percentile latency and CPU differences therefore remain uncertain. Compare the deterministic committed work and the low-load A/A ranges when interpreting them.

| Layout | Legacy | n | CPU % | RSS % | Disk writes % | Write p95 % | Write p99 % | Transfer p95 % | Transfer p99 % |
|---|---|---|---|---|---|---|---|---|---|
| ROOT | off | 3 | -8.97 [-11.47, -6.02] | 0.87 [0.78, 1.39] | 0 [-5.56, 1.17] | -6.49 [-32.8, -6.38] | -22.09 [-32.81, -20.68] | -4.1 [-22.5, 0.93] | -26.87 [-40.42, -1.78] |
| ROOT | on | 2 | -0.64 [-17.08, 15.81] | 1.48 [1.43, 1.53] | -2.13 [-2.41, -1.84] | 11.29 [1.22, 21.35] | 1.95 [-10.85, 14.75] | -4.08 [-4.7, -3.46] | -13.71 [-18.08, -9.35] |
| DATA | off | 2 | 57.59 [-1.07, 116.24] | 0.84 [0.58, 1.09] | 0.5 [-1.86, 2.87] | -0.46 [-14.29, 13.37] | 10.06 [-2.06, 22.17] | 0.57 [-7, 8.14] | 1.12 [-8.66, 10.89] |
| DATA | on | 2 | -13.72 [-27.65, 0.21] | 1.4 [1.15, 1.64] | 1.63 [0.84, 2.42] | 5.42 [-3.82, 14.65] | 1.77 [-4.48, 8.01] | 1.58 [-0.53, 3.69] | -17.54 [-29.02, -6.06] |

## Resident memory attribution

Four fresh mono-group servers per comparison ran the same 72-iteration workload in AB/BA order. After the final public consistency checks, vmmap sampled the still-running process. Text and data section resident sizes include shared libraries. Physical footprint and its lifetime peak include deployment and guest compilation. These samples complement the workload-window RSS in the paired table.

| Comparison | Pair | Variant | Physical footprint / lifetime peak | Resident __TEXT / __DATA_CONST | Live allocator bytes / blocks |
|---|---|---|---|---|---|
| Integrated e70f046 | 0 | A | 107.6M / 169.8M | 149.0M / 8815K | 8082K / 7458 |
| Integrated e70f046 | 0 | B | 107.6M / 170.0M | 149.5M / 8879K | 8137K / 7481 |
| Integrated e70f046 | 1 | A | 107.1M / 169.5M | 147.4M / 8815K | 8141K / 7494 |
| Integrated e70f046 | 1 | B | 108.2M / 170.0M | 147.8M / 8879K | 8082K / 7460 |
| Fully deferred CLI parse | 0 | A | 109.4M / 170.8M | 132.9M / 8159K | 8142K / 7474 |
| Fully deferred CLI parse | 0 | B | 108.5M / 171.7M | 133.8M / 8255K | 8149K / 7505 |
| Fully deferred CLI parse | 1 | A | 109.1M / 171.1M | 86.2M / 4949K | 8145K / 7510 |
| Fully deferred CLI parse | 1 | B | 109.7M / 172.1M | 129.2M / 7573K | 8091K / 7466 |
| Recovery-only deferred CLI parse | 0 | A | 110.1M / 172.9M | 127.6M / 7407K | 8140K / 7486 |
| Recovery-only deferred CLI parse | 0 | B | 110.6M / 170.1M | 128.0M / 7327K | 8141K / 7473 |
| Recovery-only deferred CLI parse | 1 | A | 107.8M / 170.8M | 127.4M / 7423K | 8141K / 7488 |
| Recovery-only deferred CLI parse | 1 | B | 110.8M / 171.0M | 128.2M / 7487K | 8136K / 7450 |

For the integrated runtime, BASE-to-candidate clean resident text grew by 0.5 MiB and 0.4 MiB in the two pairs. Its dirty text remained zero. Dirty constant data grew by 64 KiB in both pairs. Physical footprint changed by 0.0 and +1.1 MiB. Live allocated bytes changed by +55 and −59 KiB. The release executable grew from about 57 to 62 MiB on disk. Two local prototypes deferred the CLI parser, either for the recovery branch alone or across all commands. Neither reduced the physical footprint in both pairs. All production measurements use the integrated release and the pilots are recorded only as diagnostics.

## Absolute low-load candidate timings

| Layout | Legacy | Variant | n | Calls/s | Write p50/p95/p99 ms | Read p95 ms | Tx p50/p95/p99 ms | Watch p95 ms | CPU ms | RSS MiB | Read / written MiB | Legacy base / restore ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ROOT | off | A | 3 | 39.39 | 6.97/9.84/13.15 | 1.61 | 6.12/7.26/10.69 | 1.23 | 399.27 | 130.05 | 0.21 / 13.27 | — / — |
| ROOT | off | B | 3 | 39.43 | 6.76/8.38/8.83 | 1.56 | 5.9/6.97/7.82 | 1.21 | 373.8 | 131.55 | 0.23 / 13.2 | — / — |
| ROOT | on | A | 2 | 39.38 | 6.94/8.58/13.97 | 1.67 | 6.04/7.26/11.91 | 1.43 | 481.88 | 134.52 | 0.2 / 13.48 | 12.73 / 398.09 |
| ROOT | on | B | 2 | 39.37 | 7.29/9.55/14.14 | 1.67 | 5.95/6.96/10.11 | 1.19 | 472.15 | 136.51 | 0.22 / 13.19 | 12.85 / 388.67 |
| DATA | off | A | 2 | 39.11 | 8.76/14.16/19.85 | 1.55 | 46.1/60.7/67.02 | 1.4 | 1542.23 | 398.2 | 2.3 / 101.58 | — / — |
| DATA | off | B | 2 | 39.09 | 9.81/13.79/21.62 | 1.95 | 43.66/60.67/67 | 1.86 | 2082.25 | 401.53 | 2.17 / 102.04 | — / — |
| DATA | on | A | 2 | 39.14 | 9.66/15.66/20.9 | 1.94 | 42.42/58.17/80.94 | 1.89 | 2435.15 | 402.29 | 2 / 106.88 | 1.51 / — |
| DATA | on | B | 2 | 39.12 | 10.37/16.38/21.36 | 1.87 | 43.84/59.07/65.72 | 1.93 | 2096.47 | 407.9 | 2.02 / 108.6 | 1.08 / — |

## Measured machine activity during reserved windows

Times below are local Europe/Paris on 2 December. The early and late times bracket disjoint reservations, not one uninterrupted exclusive period. A sample is taken after each elapsed second, plus one before launching the workload. External CPU is summed across all other processes, measured as a percent of a logical core. Saw foreign work means any compiler or other Flower process consumed 12% or more at any sample, or all external work summed to at least 200%. Retained runs crossing these thresholds after exhausting retries are marked here.

| Window | First start to last finish, local | Retained runs | Peak external CPU, median [min,max] | Crossed noise threshold |
|---|---|---|---|---|
| rechecknamed | 03:28:12 – 03:49:39 | 4 | 147.55 [30.9, 333.2] | 2 |
| quietnoise | 03:42:15 – 04:31:00 | 16 | 49.4 [19.7, 175.9] | 0 |
| quietfinal | 04:06:22 – 04:18:46 | 3 | 67 [53.7, 161.8] | 0 |
| quietrepair | 04:07:08 – 04:31:10 | 21 | 41 [17, 331.3] | 1 |

## Deterministic work counters

Per-replica counter readings bracket the workload outside timing. The values shown are run minima and maxima. Leadership and background retention can change individual counts. Check the raw group applied deltas, cache hits/misses, watch evaluations, quorum rounds and purge counts alongside the fixed public work.

| Layout | Legacy | Variant | n | Confirmed application calls | Writer writes | Committed batches | Retries decided without a proposal | Stale batches | Watch evaluations | Purge deletions |
|---|---|---|---|---|---|---|---|---|---|---|
| ROOT | off | A | 3 | 234 | 145–146 | 145–146 | 0 | 0–1 | 18 | 0 |
| ROOT | off | B | 3 | 234 | 145–146 | 145–146 | 0 | 0–1 | 18 | 0 |
| ROOT | on | A | 2 | 234 | 146 | 146 | 0 | 0–1 | 18 | 0 |
| ROOT | on | B | 2 | 234 | 145 | 145 | 0 | 0 | 18 | 0 |
| DATA | off | A | 2 | 234 | 577–580 | 577–580 | 0 | 0 | 18 | 0 |
| DATA | off | B | 2 | 234 | 577–580 | 577–580 | 0 | 0 | 18 | 0 |
| DATA | on | A | 2 | 234 | 577 | 577 | 0 | 0 | 18 | 0 |
| DATA | on | B | 2 | 234 | 577 | 577 | 0 | 0 | 18 | 0 |

## Continuous collector and recoverable acknowledged work

Each row used 48 transfers plus 48 local writes, 48 reads and 12 watches. The number in the last ID is zero-based. The RTO starts at simulated source loss and includes offline status, plan, verification, installation of all members, bootstrap, inspection of recovered balances and a new successful public transfer. Cut age brackets both ends of the collector observation at failure. ACK age comes from the test client monotonic clock and is defined only for a recovered transfer. These are latest restores with no deliberate rollback.

| Run | Base ms | Calls/s | Add p95 ms | Tx p95 ms | Slowest group pin hold µs | Ticks | Last recovered | Lost / 48 | Cut age ms | ACK age ms | RTO s | Archive KiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| active-2-1000-0 | 1208.47 | 27.2 | 27.95 | 135.42 | — | 1 | none | 48 | 5728–5733 | — | 8.85 | 566.11 |
| active-2-250-0 | 889.64 | 27.55 | 32.26 | 134.24 | — | 2 | wire-15 | 32 | — | 3872.94 | 9.02 | 621.2 |
| active-8-250-0 | 3222.36 | 16.11 | 68.99 | 411.72 | — | 1 | none | 48 | 9689–9695 | — | 11.62 | 2074.81 |
| cost-2-0-active | 721.61 | 32.8 | 23.24 | 94.36 | 1 | 13 | wire-44 | 3 | 275–276 | 246.81 | 25.17 | 731.28 |
| cost-2-1-active | 694.08 | 35.68 | 19.04 | 100.46 | 1.42 | 13 | wire-45 | 2 | 163–172 | 227.23 | 31.62 | 708.85 |
| cost-8-0-active | 1738.98 | 38.82 | 16.68 | 79.25 | 1.17 | 10 | wire-40 | 7 | 620–623 | 614.7 | 41.12 | 2255.21 |
| cost-8-1-active | 1594.84 | 30.56 | 23.95 | 105.35 | 2.46 | 9 | wire-42 | 5 | 550–552 | 589.82 | 33.96 | 2253.7 |
| finalactive-2-1000-0 | 993.66 | 29.37 | 51.95 | 153.02 | 3.21 | 5 | wire-42 | 5 | 712–726 | 691.75 | 17.83 | 630.6 |
| finalactive-2-250-0 | 753.6 | 31.32 | 19.97 | 100.39 | 3.75 | 13 | wire-44 | 3 | 279–279 | 323.1 | 14.47 | 738.07 |
| finalactive-2-250-1 | 778.65 | 36.69 | 20.16 | 100.46 | 2.54 | 8 | wire-45 | 2 | 203–204 | 235.79 | 14.43 | 652.59 |
| finalactive-8-250-0 | 1491.82 | 31.42 | 20.56 | 103.86 | 2.38 | 7 | wire-39 | 8 | 880–883 | 876.8 | 19.58 | 2218.08 |
| finalcost-2-0-active | 861.11 | 34.1 | 20.15 | 95.79 | 3.71 | 12 | wire-44 | 3 | 270–271 | 249.18 | 13.68 | 722.09 |
| finalcost-2-1-active | 1255.19 | 34.41 | 34.74 | 137.91 | 3.5 | 10 | wire-41 | 6 | 387–389 | 434.48 | 19.79 | 678.71 |
| finalcost-8-0-active | 1907.56 | 28.09 | 23.37 | 126.44 | 3.54 | 6 | wire-40 | 7 | 890–900 | 884.17 | 17.02 | 2179.35 |
| finalcost-8-1-active | 2089.63 | 30.91 | 27.09 | 115.13 | 4.04 | 7 | wire-42 | 5 | 619–623 | 613.5 | 35.27 | 2213.12 |
| finalsaturation-2-4 | 804.74 | 13.16 | 16.11 | 91.87 | 3.04 | 37 | wire-45 | 2 | 323–332 | 507.51 | 16.27 | 1361.23 |
| finalsaturation-2-40 | 891.3 | 41.59 | 19.25 | 100.89 | 3.25 | 10 | wire-39 | 8 | 395–397 | 377.43 | 13.94 | 687.94 |
| finalsaturation-8-4 | 1840.97 | 13.19 | 17.95 | 87.49 | 3.42 | 34 | wire-45 | 2 | 283–298 | 477.82 | 20.61 | 3177.48 |
| finalsaturation-8-40 | 2063.15 | 33.29 | 20.93 | 107.8 | 6.62 | 7 | wire-42 | 5 | 271–274 | 296.15 | 23.27 | 2217.75 |
| operatoractive-2-1000-0 | 891.85 | 33.71 | 25.19 | 117.54 | 1.25 | 4 | wire-29 | 18 | 1183–1184 | 1191.35 | 18.85 | 630.12 |
| operatoractive-2-250-0 | 1035 | 33.13 | 24.55 | 108.08 | 2.46 | 13 | wire-45 | 2 | 168–172 | 178.63 | 23.48 | 727.56 |
| operatoractive-2-250-1 | 696.08 | 37.31 | 14.94 | 87.55 | 1.42 | 8 | wire-44 | 3 | 278–279 | 299.75 | 23.33 | 646.52 |
| operatoractive-8-250-0 | 1838.63 | 32.02 | 23.87 | 100.75 | 2.75 | 9 | wire-42 | 5 | 562–571 | 535.91 | 29.26 | 2266.3 |
| repairactive-2-1000-0 | 930.68 | 32.12 | 39.11 | 112.88 | 3.38 | 4 | wire-33 | 14 | 1211–1212 | 1200.65 | 17.28 | 631.15 |
| repairactive-2-250-0 | 841.43 | 39.07 | 15.94 | 89.53 | 2.33 | 12 | wire-42 | 5 | 412–412 | 391.86 | 13.01 | 688.98 |
| repairactive-2-250-1 | 921.47 | 37.22 | 18.38 | 89.09 | 3.04 | 7 | wire-43 | 4 | 425–426 | 417.88 | 17.82 | 633.01 |
| repairactive-8-250-0 | 1919.83 | 31.87 | 22.06 | 109 | 1.38 | 6 | wire-32 | 15 | 1391–1409 | 1448.66 | 21.5 | 2224.98 |
| repaircost-2-0-active | 789.86 | 38.97 | 17.88 | 77.54 | 1.04 | 11 | wire-43 | 4 | 292–294 | 316.31 | 18.26 | 696.4 |
| repaircost-2-1-active | 892.35 | 30.77 | 27.19 | 146.74 | 2.79 | 12 | wire-44 | 3 | 375–376 | 355.79 | 18 | 716.87 |
| repaircost-8-0-active | 1529.02 | 33.64 | 20.95 | 110.65 | 2.92 | 7 | wire-42 | 5 | 546–548 | 544.43 | 20.52 | 2228.47 |
| repaircost-8-1-active | 1664.76 | 34.8 | 21.28 | 98.99 | 3.71 | 7 | wire-41 | 6 | 683–687 | 715.95 | 25.87 | 2219.71 |
| saturation-2-4 | 741.29 | 13.17 | 21.29 | 102.22 | 1.04 | 37 | wire-46 | 1 | 145–146 | 255.44 | 70.03 | 1247.42 |
| saturation-2-40 | 855.06 | 35.07 | 18.08 | 91.46 | 3.17 | 13 | wire-46 | 1 | 97–97 | 94.39 | 30.6 | 716.12 |
| saturation-8-4 | 1647.47 | 13.18 | 26.81 | 101.31 | 9.5 | 34 | wire-46 | 1 | 149–151 | 273.5 | 89.32 | 3060.53 |
| saturation-8-40 | 1694.08 | 47.52 | 18 | 85.1 | 1.54 | 7 | wire-40 | 7 | 568–570 | 598.41 | 29.58 | 2221 |

Intervals appear in run names (250 or 1000 ms). In saturation runs the last number is offered iterations per second. Inspect offer_lateness for the backlog of this serial driver. The outage flag (last field 1 in an active run) makes the local store path unavailable for the middle third. Access is restored while writes continue. Failed M3 watch on store outage exited with status 1. The M4 retry survived the same fault. In the later harness a poll records the first published vector that covers both participant positions of the last transfer acknowledged during the outage.

| Outage run | Store unavailable ms | Confirmed during outage | Catch-up observed ms | Last recovered |
|---|---|---|---|---|
| finalactive-2-250-1 | 1311.73 | 16 | 388.9 | wire-45 |
| operatoractive-2-250-1 | 1209.75 | 16 | 1558.43 | wire-44 |
| repairactive-2-250-1 | 1160.79 | 16 | 478.16 | wire-43 |

Slowest-stream entry lag uses the last public applied samples collected on the chosen hosting replicas shortly before failure. The archive uses a vector cut, so individual groups can trail by different numbers of Raft entries. Quiet groups can keep the same index throughout an interval. Polling samples bound observed progress.

## Collector resource comparison at identical durability

Each pair uses the same server binary with multi-group backup enabled in both configurations. Idle leaves the coordinator stopped. Active runs it at 250 ms. They use the identical durable store, guest, dataset and offered work.

| Run | Calls/s | Write p50/p95/p99 ms | Tx p50/p95/p99 ms | CPU ms | RSS MiB | Disk written MiB |
|---|---|---|---|---|---|---|
| cost-2-0-active | 32.8 | 14.07/23.24/25.02 | 82.23/94.36/100.08 | 950.35 | 411.44 | 72.22 |
| cost-2-0-idle | 33.54 | 14.04/25.95/32.22 | 81.33/97.32/103.08 | 1146.57 | 410.22 | 71.05 |
| cost-2-1-active | 35.68 | 13.08/19.04/24.62 | 75/100.46/114.49 | 990.85 | 410.36 | 74.58 |
| cost-2-1-idle | 35.84 | 13.08/20.14/29.8 | 75.02/97.93/107.94 | 1522.38 | 407.27 | 68.21 |
| cost-8-0-active | 38.82 | 10.53/16.68/17.84 | 49.77/79.25/98.45 | 1396.3 | 436.23 | 75.75 |
| cost-8-0-idle | 35.98 | 12.91/21.79/36.93 | 65.16/111.17/113.28 | 1371.5 | 445.14 | 83.61 |
| cost-8-1-active | 30.56 | 15.96/23.95/28.63 | 90.29/105.35/106.67 | 1525.43 | 438.94 | 78.03 |
| cost-8-1-idle | 34.08 | 13.87/21.8/27.52 | 77.1/96.19/101.02 | 1636.46 | 427.72 | 81.88 |
| finalcost-2-0-active | 34.1 | 14.65/20.15/20.45 | 78.88/95.79/99.22 | 1509.23 | 412.84 | 70.72 |
| finalcost-2-0-idle | 34.32 | 14.06/19.55/33.78 | 79.17/97.25/112.47 | 1187.67 | 411.36 | 73.96 |
| finalcost-2-1-active | 34.41 | 12.92/34.74/131.03 | 70.88/137.91/150.03 | 1284.56 | 413.03 | 79.07 |
| finalcost-2-1-idle | 30.58 | 14.39/30.15/39.11 | 83.29/119.47/195.22 | 1267.82 | 409.75 | 83.46 |
| finalcost-8-0-active | 28.09 | 16.02/23.37/24.27 | 96.51/126.44/147.53 | 1474.07 | 440.89 | 90.3 |
| finalcost-8-0-idle | 30.98 | 14.19/21.46/24.01 | 85.54/111.38/119 | 957.65 | 428.27 | 85.39 |
| finalcost-8-1-active | 30.91 | 15.05/27.09/34.06 | 85.13/115.13/130.03 | 1814.19 | 438.44 | 84.95 |
| finalcost-8-1-idle | 33.17 | 14.43/20.08/23.65 | 78.83/103.69/110.96 | 2378.95 | 424.72 | 80.27 |
| repaircost-2-0-active | 38.97 | 11.93/17.88/28.49 | 61.47/77.54/80.11 | 2090.1 | 407 | 68.16 |
| repaircost-2-0-idle | 30.42 | 14.45/20.73/27.83 | 88.42/111.19/135.25 | 1121.45 | 408.55 | 78.16 |
| repaircost-2-1-active | 30.77 | 14.91/27.19/43.3 | 81.64/146.74/152.89 | 1538.57 | 412.17 | 76.37 |
| repaircost-2-1-idle | 30.31 | 14.96/22.6/23.52 | 89.78/115.27/154.48 | 1115.85 | 414.47 | 74.93 |
| repaircost-8-0-active | 33.64 | 14.33/20.95/25.77 | 82.45/110.65/120.76 | 1341.84 | 440.03 | 79.37 |
| repaircost-8-0-idle | 35.9 | 13.52/19.22/22.64 | 73.83/96.48/108.54 | 1902.76 | 370.7 | 78 |
| repaircost-8-1-active | 34.8 | 14.1/21.28/22.48 | 74.82/98.99/112.39 | 1963.72 | 443.67 | 77.02 |
| repaircost-8-1-idle | 37.41 | 10.13/21.31/39.86 | 60.48/120.36/159.84 | 1392.74 | 440.11 | 85.66 |

The collector CPU and I/O below belong to the separate watch process while public work runs. Its sampled resident memory excludes server memory. Cached file reads can record zero physical disk bytes. The kernel attributes buffered disk writes independently of the logical size of the archive.

| Active run | Collector CPU ms | RSS MiB | Read / written MiB | Worst sampled uncovered Raft entries | Last retained write | Lost writes |
|---|---|---|---|---|---|---|
| finalactive-2-1000-0 | 16.48 | 16.56 | 0 / 0.04 | g0 +28 | wire-42 | 10 |
| finalactive-2-250-0 | 46.64 | 16.72 | 0 / 0.14 | g0 +15 | local-45 | 5 |
| finalactive-2-250-1 | 35.75 | 16.92 | 0 / 0.07 | g0 +9 | local-46 | 3 |
| finalactive-8-250-0 | 54.36 | 17.02 | 0 / 0.13 | g0 +42 | wire-39 | 16 |
| finalcost-2-0-active | 56.31 | 16.73 | 0 / 0.12 | g0 +17 | wire-44 | 6 |
| finalcost-2-1-active | 40.66 | 16.69 | 0.09 / 0.09 | g0 +30 | local-42 | 11 |
| finalcost-8-0-active | 39.29 | 16.84 | 0 / 0.1 | g0 +36 | wire-40 | 14 |
| finalcost-8-1-active | 59.93 | 17.03 | 0 / 0.1 | g0 +26 | wire-42 | 10 |
| finalsaturation-2-4 | 147.35 | 17.3 | 0 / 0.75 | g0 +9 | local-46 | 3 |
| finalsaturation-2-40 | 42.52 | 16.61 | 0 / 0.09 | g0 +46 | wire-39 | 16 |
| finalsaturation-8-4 | 155.97 | 17.64 | 0.09 / 1.09 | g0 +9 | local-46 | 3 |
| finalsaturation-8-40 | 51.13 | 16.89 | 0 / 0.1 | g0 +24 | local-43 | 9 |
| repairactive-2-1000-0 | 47.76 | 16.7 | 0 / 0.04 | g0 +78 | wire-33 | 28 |
| repairactive-2-250-0 | 73 | 16.98 | 0 / 0.12 | g0 +28 | wire-42 | 10 |
| repairactive-2-250-1 | 63.73 | 17.11 | 0 / 0.06 | g0 +23 | wire-43 | 8 |
| repairactive-8-250-0 | 154.57 | 17.11 | 0 / 0.11 | g0 +74 | local-33 | 29 |
| repaircost-2-0-active | 148.34 | 16.8 | 0 / 0.11 | g0 +21 | local-44 | 7 |
| repaircost-2-1-active | 109.55 | 16.78 | 0 / 0.12 | g0 +18 | wire-44 | 6 |
| repaircost-8-0-active | 100.66 | 17.12 | 0 / 0.14 | g0 +26 | wire-42 | 10 |
| repaircost-8-1-active | 156.14 | 16.86 | 0 / 0.14 | g0 +29 | local-42 | 11 |

## One full base under concurrent writes

The client starts a fresh named capture during a fixed traffic run, with the continuous collector stopped. Pin hold covers the local critical section. Observed write latency includes consensus and storage. Confirmed writes during capture count local additions and transfers separately.

| Groups | Capture ms | Max pin wait / hold µs | Adds / transfers during capture | Write p95 / max ms | Transfer p95 / max ms |
|---|---|---|---|---|---|
| 2 | 3144.94 | 0.92/2.12 | 29 / 28 | 22.39/24.08 | 112.36/119 |
| 8 | 4819.48 | 15.62/3.38 | 32 / 32 | 23.41/26.22 | 116.52/146.84 |

## Offline phase breakdown

Times are milliseconds. Group measurements below are summed for the verifier. Download covers reading and unsealing objects. The runtime timing fields give the exact boundaries. Process RSS and scratch bytes are sampled every 25 ms. Peak scratch covers logical scratch file lengths. The installer table includes scratch and destination staging in builds measured by the latest harness. Restored data and the independent source object store are outside that transient byte count. The measured restore command CPU window and setup vary with replay length.

| Run | Replayed span (all groups) | Plan ms | Verify ms | Validation / transfer / replay / install ms | Finalize ms | Verify RSS / scratch MiB | Install all ms | Max installer RSS / scratch + stage MiB | Bootstrap ms |
|---|---|---|---|---|---|---|---|---|---|
| cost-2-0-active | 358 | 3682.59 | 2244.55 | 2.77/14.02/1561.14/518.76 | 110.92 | 121.39 / 3.02 | 5989.08 | 122.89/— | 1840.04 |
| cost-2-1-active | 373 | 4989.94 | 2899.04 | 3.78/152.29/1545.2/987.97 | 133.86 | 121 / 4.03 | 7305.91 | 138.22/— | 2017.46 |
| cost-8-0-active | 327 | 4987.08 | 2992.29 | 2.31/25.31/1554.49/1008.42 | 354.54 | 121.14 / 9.07 | 10348.59 | 122.56/— | 2644.59 |
| cost-8-1-active | 347 | 5283.27 | 2240.94 | 2.76/28.83/1178.77/845.67 | 140.08 | 122.33 / 9.07 | 8968.08 | 177.42/— | 2387.85 |
| finalactive-2-1000-0 | 343 | 4191.89 | 2030.47 | 2.59/21.5/1074.27/826.65 | 64.88 | 121.8 / 3.02 | 8150.3 | 123.64/6.04 | 2215.12 |
| finalactive-2-250-0 | 363 | 3896.49 | 2150.21 | 2.19/10.63/1485.51/504.74 | 110.78 | 120.91 / 3.02 | 6683.81 | 120.91/6.04 | 1130.92 |
| finalactive-2-250-1 | 371 | 4922.15 | 2374.65 | 3.17/11.47/1778.07/482.2 | 72.02 | 120.97 / 3.02 | 5446.27 | 123.3/4.02 | 1080.29 |
| finalactive-8-250-0 | 319 | 5544.11 | 2662.67 | 3.44/40.57/931.95/1065.28 | 554.03 | 123.8 / 10.07 | 8390.33 | 125.36/18.13 | 1842.77 |
| finalcost-2-0-active | 359 | 4135.88 | 1826.64 | 3.28/12.88/1171.49/451.94 | 162.19 | 130.83 / 3.02 | 5982.33 | 151.02/6.04 | 982.7 |
| finalcost-2-1-active | 340 | 5985.65 | 2764.98 | 3.81/16.46/1836.34/721.65 | 161.1 | 121.88 / 3.02 | 8192.01 | 123.73/6.05 | 1436.46 |
| finalcost-8-0-active | 327 | 5581.25 | 1799.97 | 2.13/21.16/807.16/744.07 | 206.15 | 168.97 / 9.07 | 6302.05 | 145.12/18.13 | 1998.37 |
| finalcost-8-1-active | 343 | 8352.97 | 5430.48 | 3.46/63.25/2858.67/1848.67 | 615.15 | 129.66 / 9.07 | 16501.47 | 126.53/18.13 | 3206.23 |
| finalsaturation-2-4 | 372 | 4728.94 | 2933.83 | 5.04/27.44/1973.52/688.59 | 203.7 | 122.19 / 3.02 | 6819.53 | 149.84/6.04 | 1053.26 |
| finalsaturation-2-40 | 317 | 3046.04 | 2061.48 | 3.41/14.6/1289.19/614.79 | 107.62 | 122.75 / 3.02 | 6546.95 | 123.59/5.03 | 1629.13 |
| finalsaturation-8-4 | 371 | 6027.48 | 2204.5 | 2.67/31.59/1221.73/669.55 | 243.61 | 122.03 / 9.07 | 9468.44 | 122.59/18.1 | 1853.27 |
| finalsaturation-8-40 | 346 | 7221.21 | 3653.25 | 3.85/44.3/1817.7/1293.46 | 438.07 | 123.09 / 9.07 | 9056.84 | 124.09/18.12 | 2161.18 |
| operatoractive-2-1000-0 | 241 | 3598.27 | 2123.56 | 1.29/15.95/1335.68/587.21 | 147.88 | 120.27 / 3.02 | 5439.65 | 122.14/— | 2078.21 |
| operatoractive-2-250-0 | 368 | 3900.24 | 1906.51 | 2.3/10.7/1336.83/479.44 | 43.97 | 120.72 / 3.02 | 5691.66 | 122.39/— | 1864.21 |
| operatoractive-2-250-1 | 362 | 3748.07 | 2203.76 | 6.26/17.73/1516.45/512.97 | 83.92 | 122.22 / 4.03 | 6445.57 | 122.75/— | 1791.16 |
| operatoractive-8-250-0 | 342 | 4895.21 | 1718.99 | 3.49/37.72/787.11/702.99 | 140.64 | 121.53 / 9.07 | 7003.78 | 164.52/— | 2338.35 |
| repairactive-2-1000-0 | 271 | 6420.85 | 1897.78 | 1.62/10.4/1186.29/543.58 | 118 | 121.98 / 3.02 | 6812.61 | 122.84/6.04 | 1366.58 |
| repairactive-2-250-0 | 343 | 3733.94 | 1683.1 | 2.3/8.52/1077.7/464.41 | 86.9 | 123.88 / 3.02 | 6067.84 | 139.17/6.05 | 916.42 |
| repairactive-2-250-1 | 351 | 4349.58 | 2221.78 | 3.19/12.31/1437.77/617.55 | 107.52 | 121.7 / 3.02 | 8359.94 | 122.64/6.03 | 2112.42 |
| repairactive-8-250-0 | 269 | 5607.45 | 3621.4 | 6.14/62.63/1893.26/1043.58 | 537.63 | 122.8 / 9.06 | 9141.24 | 157.14/18.09 | 1875.43 |
| repaircost-2-0-active | 354 | 5559.98 | 2699.57 | 7.41/30.4/1881.79/574.46 | 141.85 | 122.58 / 3.02 | 8156.54 | 138.39/5.03 | 1164.56 |
| repaircost-2-1-active | 358 | 5290.82 | 2655.39 | 3.62/16.12/1501.84/976.47 | 111.58 | 120.78 / 3.02 | 7619.2 | 145.5/6.03 | 1133.09 |
| repaircost-8-0-active | 344 | 6149.18 | 2636.27 | 2.68/29.22/1384.9/889.35 | 307.95 | 121.58 / 9.07 | 8450.19 | 133.3/17.11 | 2025.21 |
| repaircost-8-1-active | 338 | 6661.37 | 3853.98 | 3.55/38.99/1551.85/1826.27 | 383.59 | 122.11 / 9.07 | 11017.14 | 124.44/18.12 | 2878.72 |
| saturation-2-4 | 377 | 3707.71 | 2235.48 | 8.04/36.76/1551.4/491.42 | 103.46 | 122.27 / 3.02 | 6153.44 | 131.12/— | 1804.41 |
| saturation-2-40 | 375 | 3350.87 | 1964.02 | 2.74/10.49/1254.23/553.38 | 121.77 | 122.97 / 3.02 | 7711.4 | 121.5/— | 2074.06 |
| saturation-8-4 | 377 | 6288.53 | 3305.97 | 3.84/56.51/1816.88/1013.01 | 358.85 | 122.06 / 10.08 | 10201.46 | 145.61/— | 2561.77 |
| saturation-8-40 | 331 | 4278.38 | 2585.23 | 2.01/20.38/1364.24/867.67 | 298.08 | 121.28 / 9.07 | 8104.64 | 122.92/— | 2354.63 |

## Fault regressions

The historical flower-bench fault binary ran all nine tests against release e70f046 in 67.99 seconds. The earlier portable-suite run against the PITR milestone also passed nine tests in 71.80 seconds. BASE demonstrated a historical read-lease window with a surviving root leader. A public read succeeded 0.73 ms after isolation and its later call refused at 2.515 s. The updated fault oracle waits up to 10 seconds for refusal. The old hardcoded certificate also failed on this host. The ported ephemeral rcgen fixture covered forwarding, TLS and leader loss in both passing suites.

## Source-loss drills

| Build | Restored target | Balances | Planning / verify / install / bootstrap s | Restore to first new transfer s | Absolute elapsed from the one source loss s |
|---|---|---|---|---|---|
| release-named | named | 100/0 | 1.2/1.03/17.23/2.62 | 22.15 | 22.32 |
| release-pitr | named | 100/0 | 3.59/1.61/26.6/3.22 | 35.18 | 37.02 |
| release-pitr | before-delete | 83/17 | 2.91/2.6/11.69/2.9 | 20.53 | 62.05 |
| release-pitr | after-delete | 83/17 | 2.59/2.42/7.6/3.21 | 16.49 | 85.55 |
| release-operator | named | 100/0 | 0.93/0.91/14.11/1.82 | 17.85 | 22.59 |
| release-operator | before-delete | 83/17 | 1.22/1.08/3.74/1.91 | 8.06 | 33.22 |
| release-operator | after-delete | 83/17 | 1.11/0.98/3.8/1.99 | 7.99 | 43.29 |
| release-m5 | named | 100/0 | 0.63/0.62/13.48/1.83 | 16.66 | 20.32 |
| release-m5 | before-delete | 83/17 | 1.34/0.83/2.65/1.97 | 7.01 | 29.78 |
| release-m5 | after-delete | 83/17 | 1.01/1.1/3.52/1.74 | 7.46 | 39.93 |
| release-m5 | after-move | 83/17 | 1.18/0.97/2.92/1.82 | 6.97 | 48.97 |
| release-final | named | 100/0 | 0.78/0.94/13.17/1.16 | 16.13 | 18.54 |
| release-final | before-delete | 83/17 | 0.67/0.63/2.63/1.63 | 5.64 | 26.38 |
| release-final | after-delete | 83/17 | 0.76/1/2.92/1.22 | 6.01 | 34.86 |
| release-final | after-move | 83/17 | 0.77/0.75/2.98/1.21 | 5.77 | 43.1 |
| release-repair | named | 100/0 | 1.83/0.97/15.42/1.21 | 19.5 | 24.35 |
| release-repair | before-delete | 83/17 | 3.04/0.99/3.98/1.54 | 9.67 | 36.86 |
| release-repair | after-delete | 83/17 | 1.46/0.82/3.63/1.69 | 7.81 | 47.35 |
| release-repair | after-move | 83/17 | 1.39/1.34/2.95/0.93 | 6.65 | 56.72 |


At final, the separate two-base drill ran without any incremental tick between the two full seals. It installed two fresh three-member clusters from the second token.

| Selector | Root / g0 / g1 indices | Original document present | Ordinary retry result | Next transfer |
|---|---|---|---|---|
| --before | 12 / 12 / 8 | True | [83, 17] | [81, 19] |
| --through | 12 / 13 / 8 | False | [83, 17] | [81, 19] |

At final, the queue and timer drill reopened an independent external SQLite sink. Its two test delivery keys each produced one durable effect. The restored queue item used the same external key, the old claim was refused with INVALID_VALUE, and the timer fired once.

At repair, the separate two-base drill ran without any incremental tick between the two full seals. It installed two fresh three-member clusters from the second token.

| Selector | Root / g0 / g1 indices | Original document present | Ordinary retry result | Next transfer |
|---|---|---|---|---|
| --before | 13 / 12 / 8 | True | [83, 17] | [81, 19] |
| --through | 13 / 13 / 8 | False | [83, 17] | [81, 19] |

At repair, the queue and timer drill reopened an independent external SQLite sink. Its two test delivery keys each produced one durable effect. The restored queue item used the same external key, the old claim was refused with INVALID_VALUE, and the timer fired once.

The nominal source transaction moved 17 units from 100/0 to 83/17. Restoring immediately before the deletion recovered the original document text. Restoring through that entry returned an absent document. The legitimate text and the transfer survived both targets. A transfer of one additional unit after the last named seal was acknowledged by the source and deliberately excluded. Deliberate rollback and collector lag are thus separate observations. Named-drill times include a killed founder, an interrupted installation, a negative key/destination check and a repeat of the same plan. Several restores run consecutively after one source loss, so the final column accumulates earlier exercises.
