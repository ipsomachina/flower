# Measuring entity preconditions

The same Rust fixture runs on the integration baseline and this tree. It seeds
parcels, opens drafts and saves them through the prepared patch path with
immediate durability. Each case uses 96 submissions. Compare an ordinary save,
a database revision, an application counter and a version tied to one parcel.
Eight editors change different rows or compete for a single row. The manual
counter allocates a fresh serial after recreation. A separate batch changes
32 parcels using an explicit Rust mutation.

From a checkout containing the baseline commit, use Python 3.11 or later and
the Rust toolchain from the workspace. The runner builds release binaries in
separate target directories, alternates their order and saves raw measurements
outside the source tree. Set `--target` and `--base-target` to reuse caches.

```sh
python3 crates/flower-bench/entity/measure.py --out /tmp/edits.jsonl --controls-out /tmp/controls.jsonl
cargo test --release --locked -p flower-engine --test entity_guard_bench -- --ignored --nocapture --test-threads=1
```

Latency includes local preparation, apply, file sync and any wait on the writer.
The tests report accepted edits, conflicts, CPU, peak allocations and patch
sizes. File bytes count requests to the storage backend. They exclude filesystem
amplification. Replay uses a retained identity. The physical layout comparison
measures record framing separately. These tests exclude network round trips.

For a separate comparison between two builds that both support the guarded
API, use `envelopes.py --guard-only --base REV --out /tmp/guard.jsonl`.
