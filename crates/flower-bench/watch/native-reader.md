# Native live watch reader

The public Rust `DeltaStream::next_event` delivered the expected binary64 bits for the checked row on all 144 frames in each workload with `serde_json/float_roundtrip` enabled. The previous reader returned `2.0` for `1.9999999999999998` on 36 of the same 144 deliveries in each workload. The input and output binary64 bit patterns for that decimal were `0x3fffffffffffffff` and `0x4000000000000000`, respectively, before the fix.

| Workload, 1,024 rows | Before, µs/frame | After, µs/frame | Change | Allocation calls/frame, both | Bytes requested/frame, both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Single replacement at `/512/reading` | 107.747 | 111.669 | +3.6% | 5,133 | 731,098 |
| Full mixed snapshot | 362.794 | 371.007 | +2.3% | 10,258 | 1,815,432 |

The probe opens an opted-in watch through Flower's in-memory `MockTransport`. The first frame contains a complete snapshot. Each row has an integer ID, a string title and a floating-point reading. The producer cycles through `1.9999999999999998`, `-0.0`, `1.0000000000000002` and `0.1`. The reader compares the updated row's bits to Rust's independent `str::parse::<f64>()` and checks its revision, row count and ID.

Each SSE frame is built and enqueued before timing starts. The measured interval includes reading the queued chunk, SSE and JSON decoding, updating the connection's baseline, delivering the owned complete result, inspecting one row and dropping the result. The initial snapshot is excluded. No database or network participates in the measurement.

Measurements used Apple M4, macOS 27.0.1 and Rust 1.99.1 in the Cargo release profile. Single-thread CPU uses `CLOCK_THREAD_CPUTIME_ID`. Each trial discards 16 warmup frames and reports the median of nine batch means of 16 frames each. The table gives the median of five trials with alternating execution order. The full-snapshot trial medians ranged from 355–372 µs before and 364–547 µs after. Allocation counts and requested sizes come from a separate binary with a counting allocator. They include reallocations at the new size.

## Reproduce

From the repository root, run the following commands with the dependencies in Cargo's cache. The runner compiles both checkouts before timing them.

```sh
git worktree add --detach ../flower-reader-before 7cae0b184788bdd54103426e7775c9d6fd391449
git worktree add --detach ../flower-reader-after e5155ecc424d61b24f5786fbe9f8f9239eb17da4
RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$PWD/target" \
  python3 crates/flower-bench/watch/native-reader.py ../flower-reader-before ../flower-reader-after
```
