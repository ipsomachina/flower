# Numbered watch fan-out

From the repository root, build the release CLI and run six trials. The driver
provisions a fresh Raft node and deploys the parcel guest for every trial.

```sh
cargo build --locked --release -p cargo-flower
FLOWER_BENCH_OUT=crates/flower-bench/pagination/results/fanout.json \
  node crates/flower-bench/pagination/fanout.mjs
```

Every trial starts with the same 800 records. Every transaction edits exactly
32 labels, one in each 25-row page. Four warm-up commits precede 30 measured
commits. A single browser-compatible HTTP connection per screen drains all of
its frames before the next write. Watch refreshes come from Flower's admin
metrics. CPU is process CPU consumed over 30 commits, measured with `ps` at
10 ms resolution on Darwin arm64. RSS includes the node's storage, Wasm
runtime and networking. Admission charges each subscriber for its maximum
window and queue sizes.

| Screens | Distinct pages | Refreshes | Delivered frames | CPU ms | Ending RSS KiB | Reserved bytes |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0 | 0 | 0 | 50 | 135,056 | 0 |
| 1 | 1 | 30 | 30 | 50 | 133,424 | 1,311,303 |
| 8 | 1 | 30 | 240 | 70 | 135,808 | 10,490,424 |
| 32 | 1 | 30 | 960 | 70 | 136,560 | 41,961,696 |
| 8 | 8 | 240 | 240 | 230 | 135,504 | 10,490,424 |
| 32 | 32 | 960 | 960 | 590 | 139,568 | 41,961,696 |

Eight and 32 equivalent screens both required 30 shared evaluations. Both runs measured 70 ms of process CPU at 10 ms resolution, despite the 720 extra frame deliveries. This run could not resolve the marginal CPU cost. At 32 screens, changing from one shared page to 32 distinct pages added 930 evaluations and 520 ms of CPU for the same 960 delivered frames. These differences include transport, scheduling and payload variation.

The 52nd simultaneous registration received HTTP 503 at 66,876,453 reserved bytes with the default 64 MiB limit. Process CPU and RSS vary with scheduling, allocator reuse, compaction and other activity on the measurement host. Each condition has one independent node run. Exact evaluation, delivery and reservation counts are deterministic for this input. Detailed timings, wire bytes, opening times and RSS samples are in [the raw results](results/fanout.json).
