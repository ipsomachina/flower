# Measuring indexed catch-up

From the repository root, build a release member and the example guest.
Run on macOS or Linux with Python 3 and a clean, idle machine.

```sh
cargo build --release --locked -p cargo-flower
cargo build --release --locked --target wasm32-unknown-unknown -p offline-projections
python3 crates/flower-bench/projections/measure.py target/release/cargo-flower \
  target/wasm32-unknown-unknown/release/offline_projections.wasm \
  --rows 10000 --modes write snapshot patch live resume failover
```

Each trial deploys to fresh loopback members and seeds batches of 100 parcels.
A single edit changes the middle label. The script checks delivery, counts
response bodies including SSE framing, and records kernel CPU, sampled RSS,
physical writes and acknowledgement-to-body latency. Times include reading
the payload and decoding projection pages. They exclude rendering. The
writes-only mode retains the declaration, so the member still records history.

Snapshot and patch watches evaluate a complete guest query. Each projection
page reports the number of candidate keys evaluated, excluding journal scans,
authorization and boundary probes. The failover case kills the leader after
acknowledgement and resumes on the newly elected leader. Use `--others 16`
and `--slow` with `--modes live` to include idle subscribers and a stalled
reader. Expect a periodic reauthorization after 15 seconds.
