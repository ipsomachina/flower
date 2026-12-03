# Durable delivery write latency

A delivery write finishes when the application receives its Flower receipt. PostgreSQL observes the effect asynchronously. A team setting a 7 ms target should track both the p95 of the first interval and the lag of its PostgreSQL projection. The original Apple M4 rehearsal measured write p95/p99 of 7.03/10.84 ms with the connector stopped and 11.94/15.12 ms with it active. In a paired test of the connector and queue optimizations, this Mac sustained more commands and caught PostgreSQL up sooner. The active-write p95 for that revision remained above 7 ms. [Original measurements](EVIDENCE.md#operational-measurements) · [Machine-readable comparison](evidence/latency-comparison.json)

## Release build under concurrent load

The final M4 series replayed the old release, the optimized build with its default writer setting, and the same optimized binary with a 500 µs successor wait. Each closed-loop cell pooled two 500-write blocks. The 75/s cells each used 500 writes. Both connector directions and the planner remained active. Every timed command reached PostgreSQL. [Per-mode results, binary fingerprints, disk controls and individual p95s](evidence/latency-release.json)

| Load | Release and successor wait | Foreground p95 / p99 | Achieved writes/s | PostgreSQL visible by ACK, p95 |
|---|---|---:|---:|---:|
| Closed loop | Original | 24.36 / 30.96 ms | 81.4 | 600.82 ms |
| Closed loop | Optimized, 0 µs (default) | 19.78 / 24.16 ms | 120.3 | 74.87 ms |
| Closed loop | Optimized, 500 µs | 18.89 / 32.10 ms | 147.6 | 121.23 ms |
| 75 writes/s | Original | 22.62 / 33.85 ms | 75.0 | 242.04 ms |
| 75 writes/s | Optimized, 0 µs (default) | 46.40 / 68.33 ms | 48.6 | 157.17 ms |
| 75 writes/s | Optimized, 500 µs | 15.69 / 20.94 ms | 75.1 | 73.04 ms |

The local volume’s 4 KiB flush p95 ranged from 4.15 to 13.97 ms across the nine blocks. Even with the connector off, closed-loop p95 was 17.04 ms on the old binary and 12.41 ms on the optimized default. Under offered load, one default block fell behind its 75/s schedule and reached 2.79 s at p95 measured from scheduled arrival. These M4 numbers include substantial variation in storage service time and do not establish a 7 ms tail on this machine. The same-binary crossover below isolates the writer setting over four blocks per arm.

## Hosted release build under concurrent load

The three-arm experiment also ran on one Ubuntu 24.04.5 VM with four AMD EPYC 9V74 vCPUs. Each saturated cell pools all 1,000 active writes from two blocks. At 75/s each cell has 500 writes. Flower requested durable flushes throughout. Both versions already met the 7 ms foreground p95 on this virtual ext4 volume. [Raw per-request samples, driver and binary fingerprints](https://github.com/charlesbr1/flower/actions/runs/47173759880/artifacts/15760807094)

| Active connector load | Release and successor wait | Foreground p95 / p99 | Writes/s | PostgreSQL visible by ACK, p95 |
|---|---|---:|---:|---:|
| Closed loop | Original | 3.88 / 6.32 ms | 356.2 | 187.90 ms |
| Closed loop | Optimized, 0 µs (default) | 3.05 / 4.03 ms | 487.3 | 34.66 ms |
| Closed loop | Optimized, 500 µs | 3.91 / 5.40 ms | 456.4 | 37.20 ms |
| 75 writes/s | Original | 3.21 / 3.78 ms | 75.1 | 9.42 ms |
| 75 writes/s | Optimized, 0 µs (default) | 2.81 / 3.22 ms | 75.1 | 27.91 ms |
| 75 writes/s | Optimized, 500 µs | 4.21 / 4.79 ms | 75.1 | 31.87 ms |

## Where the time went

The historical rehearsal measured wall time. A separate five-mode run on that release captured Flower’s existing `Server-Timing` header for every write. With both connector directions running, 422 of 440 replies took at least 7 ms. In **all 422**, the Raft commit occupied more than three quarters of that individual request. Among those slow requests the median was 8.08 ms end to end, including 7.6 ms in commit. The Wasm evaluation took 0.2 ms at the median and the client-side remainder took 0.22 ms. The append timer starts when the entry is submitted to Raft and ends when its log is durable. Commit also covers quorum and application. The stages overlap. [Server timing definitions](../../crates/flower-server/src/telemetry.rs) · [Five-mode results](evidence/latency-comparison.json)

The background writers use the same Flower member as the delivery client. In the paired saturation test they made 1,443 successful Flower requests during the baseline’s 1,000 timed writes, including 912 single-event settlements and 366 inbound apply calls. The candidate made 538 requests during its 1,000 writes, including 163 batch settlements, two single settlements and 208 inbound applies. A separate 4 KiB overwrite and data flush on the same local APFS volume took 4.13–4.17 ms at p95 immediately before the four measurement blocks. These observations identify shared durable commit work as the main cost. The individual background requests, disk flushes and Raft phases can overlap.

Three changes reduce work on that path.

- The delivery client retries the same permanent command ID. The guest’s existing receipt ledger answers the retry across handback. The normal call avoids writing a second transport idempotency record.
- Continuous inbound replication keeps its PostgreSQL sender open. Committed plan changes and their Flower checkpoint still share one mutation. Keepalives acknowledge the last durable position. Periodic markers cover unrelated WAL that would otherwise accumulate.
- The worker writes a claimed page to PostgreSQL in one transaction, then settles valid claim tokens together on capable Flower hosts. Older hosts retain single-item settlement. A short wait after a partial batch lets new work accumulate. The worker holds no PostgreSQL transaction or outstanding claim during that wait. [Worker and authority](outbound.py) · [Inbound operation](INBOUND.md)

## Local comparison of connector and queue optimizations

Apple M4, 10 logical CPUs, 16 GiB, macOS 27.0.1, local APFS, PostgreSQL 17.12. The baseline was `671ae7e`. Both versions used the same Wasm guest, 512 plans, one primary, one Flower member, one application writer and a separate PostgreSQL planner. Each closed-loop cell pools two 500-command runs. Each 75/s cell contains 500 commands. The baseline pumps every 5 ms. The candidate uses a 5 ms empty-poll delay and its 20 ms partial-batch delay. [Build hashes, driver versions and individual run p95s](evidence/latency-comparison.json)

| Load | Connector | Baseline p95 / p99 | Candidate p95 / p99 | Achieved writes/s, baseline → candidate | PostgreSQL visible by ACK, p95 |
|---|---|---:|---:|---:|---:|
| Closed loop | Off | 6.91 / 11.52 ms | 6.91 / 8.55 ms | 177.1 → 185.4 | Worker stopped |
| Closed loop | Active | 11.05 / 15.82 ms | 12.24 / 14.51 ms | 116.2 → 132.8 | 389.71 → 64.48 ms |
| 75 writes/s | Off | 7.65 / 13.13 ms | 7.73 / 11.92 ms | 75.1 → 75.1 | Worker stopped |
| 75 writes/s | Active | 9.91 / 15.10 ms | 10.27 / 11.65 ms | 75.1 → 75.0 | 45.29 → 56.85 ms |

Under saturation, the median active response fell from 8.07 to 6.40 ms. By the last foreground reply PostgreSQL had acknowledged 912/1,000 baseline commands and 992/1,000 candidate commands. Both workers then settled the entire outstanding population on their normal cadence. At 75/s the scheduled-arrival p95 was 12.51 ms on the baseline and 12.56 ms on the candidate. Forcing both versions to wait exactly 5 ms after every poll gave active p95s of 9.67 and 10.77 ms. Faster settlement and fewer requests improved throughput on this drive while leaving the application's p95 dependent on the shared commit path.

The receiver deadline determines how long it makes sense to coalesce. A separate saturated candidate sweep measured 101, 136 and 139 writes/s at 0, 20 and 40 ms respectively. The corresponding downstream p95 bounds were 28.83, 62.74 and 83.18 ms. Foreground p95 stayed between 11.98 and 12.34 ms. Run the same sweep on the deployment volume before setting a receipt-lag budget. If the member’s durable append dominates, compare persistent storage under simultaneous PostgreSQL and Flower writes. [Worker options](README.md) · [Per-policy measurements](evidence/latency-comparison.json)

The end-to-end handback rehearsal also reran its original four 100-write rounds under the injected failures. The final optimized build with default settings recorded p95/p99 of 9.05/11.98 ms with the connector off and 15.39/21.51 ms active. Its two 100-event post-outage backlogs drained in 53.1 and 63.3 ms. This separate rehearsal checked the restored data, fences and recovery at the same time. [Original and optimized rehearsal](EVIDENCE.md) · [Optimized raw report](evidence/pg17-optimized.json)

## Hosted comparison

The experiment workflow at commit `01314f1` runs the paired connector and queue comparison on standard Ubuntu 24.04 x64 and macOS 26 ARM runners. Each machine builds its own baseline and candidate binaries. The workflow retains per-write samples, per-run reports, hardware, software versions and SHA-256 fingerprints in separate artifacts for each operating system. [Exact workflow and commands](https://github.com/charlesbr1/flower/blob/01314f125ebbb7e61925dc58336fa901b855305f/.github/workflows/postgres-domain-transfer.yml) · [Hosted run](https://github.com/charlesbr1/flower/actions/runs/47167124001)

The Ubuntu 24.04.5 x64 VM had four logical Intel Xeon Platinum 8573C CPUs and 16.76 GB RAM. Both versions ran sequentially inside that VM. Its `ext4` mount reported `nobarrier,data=writeback`. Flower requested durable flushes in both arms. These elapsed times characterize this VM and storage configuration. The rehearsal exercised process crashes. Physical power-loss behavior of the hosted disk remains unverified. [Successful Ubuntu job](https://github.com/charlesbr1/flower/actions/runs/47167124001/job/144470154901) · [Raw samples and runner metadata](https://github.com/charlesbr1/flower/actions/runs/47167124001/artifacts/15758915948)

| Active connector load | Baseline p95 / p99 | Candidate p95 / p99 | Achieved writes/s, baseline → candidate | PostgreSQL visible by ACK, p95 |
|---|---:|---:|---:|---:|
| Closed loop | 4.46 / 5.80 ms | 3.87 / 4.70 ms | 290.7 → 373.8 | 211.58 → 37.05 ms |
| 75 writes/s | 3.68 / 4.42 ms | 3.48 / 3.79 ms | 75.1 → 75.1 | 10.78 → 30.85 ms |

Both versions met a 7 ms foreground p95 on this runner. At 75/s the candidate’s scheduled-arrival p95 was 3.57 ms. With the candidate fully loaded, greedy settlement gave a downstream p95 bound of 11.00 ms at 325.5 writes/s. A repeat with the 20 ms window measured 37.01 ms and 379.3 writes/s. GitHub reported unavailable ARM capacity on both hosted macOS attempts. Neither acquired a runner. The M4 measurements above are local. [First macOS job](https://github.com/charlesbr1/flower/actions/runs/47167124001/job/144470155144) · [Second macOS job](https://github.com/charlesbr1/flower/actions/runs/47167124001/job/144481460786)

## Sharing a durable append on the M4

The writer can prepare its next group of mutations while the preceding Raft entry commits. With `FLOWER_WRITER_SUCCESSOR_WAIT_US=500`, a small prepared group can admit one more arrival after its predecessor commits. Those writes can then share a durable append. Only a group of at most eight prepared items and 64 KiB qualifies. Preparation checks the applied head before extending the group. Idle writes and groups with a backlog take the ordinary path. The default `0` submits immediately. The setting bounds the wait for an arrival, and preparation and durability still take additional time. [Writer implementation](../../crates/flower-cluster/src/writer.rs)

The following trial ran the same prototype binary and active connector on the local M4 with the wait set to 0 or 500 µs. The eight closed-loop blocks alternated in the order A B B A B A A B, with 500 writes and 20 warmups per block. The 75/s pair had 500 writes per setting. The worker’s 20 ms coalescing interval and both databases’ durability settings stayed fixed. [Binary hash, per-block p95s and pooled quantiles](evidence/writer-latency.json)

| Offered load | Successor wait | Foreground p95 / p99 | Writes/s | PostgreSQL visible by ACK, p95 |
|---|---:|---:|---:|---:|
| Closed loop | 0 µs | 11.91 / 16.50 ms | 137.9 | 63.63 ms |
| Closed loop | 500 µs | 7.50 / 12.14 ms | 183.0 | 65.60 ms |
| 75 writes/s | 0 µs | 10.62 / 13.27 ms | 75.1 | 57.69 ms |
| 75 writes/s | 500 µs | 11.55 / 14.46 ms | 75.0 | 65.26 ms |

Under saturation the wait reduced the measured Raft commit p95 from 11.1 to 6.8 ms. Of 2,000 foreground replies, 889 reached 7 ms with immediate submission and 145 with the wait. The four wait-enabled block p95s ranged from 6.99 to 8.16 ms. At 75/s both foreground and downstream p95 increased. The single-writer client, concurrent connector and storage latency determine how often another request arrives in time to share an append.

## Heap cost of claiming a page

The queue planner now moves an existing payload through promotion and claim. A native probe counts Rust allocations while planning a poll of 16 records with a 64 KiB string each. It runs the real engine against a private database and checks returned IDs, lease tokens and attempts. For each of the three cases, the baseline and optimized builds produced the same SHA-256 digest over every returned claim and every ordered storage write. Each case ran three times per build. [Probe source](../../crates/flower-engine/examples/queue_allocations.rs) · [Exact allocation counts, bytes and digests](evidence/queue-allocations.json)

| Claim path | Allocation calls, baseline → optimized | Cumulative requested heap | Reduction |
|---|---:|---:|---:|
| Already ready | 3,958 → 3,713 | 25.34 → 22.32 MiB | 11.9% |
| Promoted from waiting | 4,054 → 3,713 | 27.34 → 22.32 MiB | 18.4% |
| Redelivered after lease expiry | 4,139 → 3,750 | 27.34 → 22.32 MiB | 18.4% |

Peak additional live Rust heap fell from 3.36 to 3.29 MiB in all three paths. The returned plan retained 3,174,066 bytes in both builds. The counter measures allocator requests during planning and charges reallocations at their full new size. Database setup, digesting and disk commits fall outside the measurement. Run the same probe in both checkouts with `cargo run --release --locked -p flower-engine --example queue_allocations -- /tmp`. For the baseline at `671ae7e`, copy the example source from the candidate into `crates/flower-engine/examples/` first.

## Reproduce

From the repository root, install the [rehearsal prerequisites](README.md#rehearse-on-a-workstation). Use a new output directory for each run.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0
rustup target add wasm32-unknown-unknown
cargo build --release --locked -p cargo-flower
cargo build --release --locked --target wasm32-unknown-unknown -p delivery-transfer
target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
example=examples/postgres-domain-transfer
uv run --python 3.13 --no-project --with-requirements "$example/requirements.txt" \
  python "$example/latency.py" --node "$target/release/cargo-flower" \
  --wasm "$target/wasm32-unknown-unknown/release/delivery_transfer.wasm" \
  --output-dir /tmp/flower-latency-1 --samples 500 --rounds 2 --modes off,mixed
```

For an attribution run, select `--modes off,idle,worker,inbound,mixed`. The idle worker polls an empty diagnostic queue. For matched offered load, add `--rate 75`. For matched pump cadence, use `--worker-interval-ms 5 --coalesce-ms legacy` on both versions. Compare candidate `--coalesce-ms 0` with `--coalesce-ms 20` to quantify the throughput and lag tradeoff.

To reproduce the writer crossover, run `--samples 500 --rounds 1 --modes mixed` in a fresh directory per block. Set `FLOWER_WRITER_SUCCESSOR_WAIT_US=0` for A and `500` for B in the eight-block order above, then repeat A and B at `--rate 75`.

The final three-arm comparison runs original → optimized default → optimized 500 µs → optimized 500 µs → optimized default → original, alternating the order of the connector-off and active modes. It then runs each arm with `--modes mixed --rate 75`. [Exact release experiment](https://github.com/charlesbr1/flower/blob/bfcf85248c45eedb79b296ca80454319f946e5c7/.github/workflows/postgres-domain-transfer.yml)

The paired procedure builds the baseline and candidate from their own checkouts and installs each checkout’s pinned requirements. Copy the candidate’s `latency.py` into the baseline example directory. Pass each arm its own host and guest paths. Run baseline → candidate → candidate → baseline with one round each and alternate `off,mixed` with `mixed,off`. Each mode starts fresh processes and data, warms up 20 commands, drains them, then measures new command IDs.

Both arms force `FLOWER_FSYNC=on` and `FLOWER_APPLY_FLUSH_MS=1000`. A successful single-member write has a durable Raft log entry and may recover its applied state from that log. The connector uses durable SQL commits. Every timed call records client wall time and the server stages, rounded by Flower to 0.1 ms. `scheduled_ms` also includes any lateness relative to fixed-rate arrivals. `pg_visible_by_ack_ms` runs from command submission to the worker’s successful Flower completion reply. PostgreSQL has already committed the effect by then. Counters stop at the last foreground reply, while the active worker keeps its configured cadence through the final acknowledgment. Recovery drains for stopped-worker modes are identified separately.

`latency.json` contains per-round counters, timings and fingerprints. Each mode also writes one line per sample to `samples.jsonl`. Pool the raw samples for a workload and select rank `ceil(0.95 × N)` or `ceil(0.99 × N)`. The experiments use a single hot delivery over loopback. A remote PostgreSQL primary, multiple writers and a multi-member Raft quorum need separate measurements.
