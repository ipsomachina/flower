# Slow numbered page readers

This release benchmark starts a fresh single-member database per cell and seeds the same 2,000 parcels. Alice can access 200 and Karim can access 1,800. Both queries use the ranked route index. Each screen runs the production TypeScript SDK in Node with a separate HTTP/2 session and a 16 KiB stream receive window. The adapter stops reading selected streams after their first 25-row snapshot. Writers and other readers continue throughout the pause.

Every cell runs 80 commits. Each commit changes one projected 8 KiB label on pages one and two of each courier. The SQL result size, mutation schedule and payload are identical across cells. After the last commit, the benchmark resumes each paused reader. It checks the final revision, authorized total, effective page and final label on every screen. The release node emits the commit timestamp.

| Connected screens | Paused | Shared refresh evaluations | Writes/s | Writer p50 / p95 / p99, ms | Server CPU, ms | Sampled peak server RSS, KiB | All screens current after resume, ms |
| --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| None | 0 | 0 | 107.01 | 7.90 / 14.79 / 36.03 | 110 | 138,576 | — |
| Alice page 1 | 1 | 14 | 131.65 | 7.09 / 8.79 / 14.00 | 110 | 137,168 | 257.05 |
| Karim page 1 | 1 | 14 | 147.31 | 6.11 / 8.19 / 12.68 | 90 | 137,312 | 254.27 |
| Four Alice page 1 | 3 | 80 | 128.96 | 7.04 / 11.55 / 16.18 | 130 | 137,168 | 255.07 |
| Alice and Karim pages 1 and 2 | 2 | 188 | 133.93 | 7.04 / 8.73 / 13.06 | 200 | 136,320 | 254.91 |

Every paused screen processed zero updates during the pause. Across the run each received 12 complete SDK models. Paused readers opened 2 HTTP/2 sessions per screen, including their initial connection, and resynchronized from full snapshots after reconnecting. SSE payload ranged from 101,276 to 101,334 bytes per paused reader. Each fast reader applied 80 models on its original connection. Identical windows shared refresh work while each connection independently applied its delivery and flow-control limits.

A page watch has a bounded data queue and a separate, priority terminal signal. When a subscriber falls behind, the server signals overload. On the next poll the delivery stream discards queued snapshots and patches and yields the terminal signal first. Revocation and loss of authority take the same priority path. Bytes already accepted by HTTP/2 or the network can still reach the SDK. After overload, the SDK reconnects, reauthorizes and restores the current window from a full snapshot. A terminal access denial clears the view.

The SDK transport sampled its Node stream's buffered response bytes and process RSS every eighth commit. The largest observed stream buffer was 74,532 bytes. Kernel and socket buffers are outside this measurement. Whole-process RSS includes the database, runtime and allocator. Each cell has one node run on a shared host. Resume time includes the SDK's reconnect delay and transport recovery.

Build the CLI in release mode and build the TypeScript SDK, then run from the repository root.

```sh
cargo build --locked --release -p cargo-flower
(cd sdk/typescript && npm ci && npm run build)
FLOWER_BENCH_OUT=crates/flower-bench/pagination/results/slow-watch.json \
  node crates/flower-bench/pagination/slow-watch.mjs
```

[Machine-readable results](results/slow-watch.json)

## Browser paint measurement

The companion browser benchmark waits for the changed first-row label in each displayed window. The example marks the newly rendered label cell with an `elementtiming` identifier containing its database revision. Chromium reports the visible text's paint and compositor presentation timestamps through a `PerformanceObserver`. The harness checks the intersection rectangle, matches the revision and adds the browser's time origin. Callback entry and the first animation frame have separate metrics. A missing or unsupported timing entry increments the difference between expected and observed sample counts. The presentation timestamp is the browser's report from headless rendering on this host. [Element Timing draft](https://w3c.github.io/element-timing/)

Chromium 158.0.8127.89 reported 270 paint and 270 presentation entries for 270 expected text updates. One screen measured commit-to-presentation p50/p95/p99 of 10.211 / 13.292 / 13.375 ms. Four identical screens measured commit-to-presentation p50/p95/p99 of 10.268 / 21.356 / 22.366 ms. Four distinct pages measured commit-to-presentation p50/p95/p99 of 10.758 / 22.274 / 24.077 ms. [Browser measurements](results/live.json)
