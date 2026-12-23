# Measure SQL pagination on a real member

Use [the dispatch example](../../../examples/sql-pagination/README.md) to
install the SDK dependencies, build the CLI and select a local Chrome binary.
Each command creates a new single-member deployment in a temporary directory.
All changes go through the dispatcher's Rust mutation methods. The scripts
print JSON or write it to the path named by `FLOWER_BENCH_OUT`.

Run from the repository root with the same build profile for every variant.

```sh
cargo build --locked --release -p cargo-flower
export FLOWER_TEST_CLI="$PWD/target/release/cargo-flower"
export FLOWER_BENCH_REPEATS=20 FLOWER_BENCH_SIZES=2000 FLOWER_BENCH_ROWS=2000
bench=crates/flower-bench/pagination
node "$bench/depth.mjs"
node "$bench/measure.mjs" unranked
node "$bench/measure.mjs" ranked
node "$bench/live.mjs"
node "$bench/fanout.mjs"
FLOWER_BENCH_REPEATS=80 node "$bench/slow-watch.mjs"
```

To exclude build work from a repeated run, set `FLOWER_TEST_WASM` and
`FLOWER_UNRANKED_WASM` to the guest with and without default features.
For an upstream control, build the unranked guest on this branch and run
`measure.mjs base` with that Wasm file and the upstream CLI. Use the same
data and repeat in different orders to reduce the effect of host load.
The macOS-only `profile.mjs` accepts the same variant names as `measure.mjs`.

| Script | What to check |
| --- | --- |
| `depth.mjs` | Compare first, middle and last windows with an ordinary ordered SQL call. Inspect authorized candidate counts, index nodes, transferred bytes and latency. The control can use a cached full result. |
| `measure.mjs` | Measure single and concurrent writes, allocated storage after seeding, process CPU and resident memory, and ordinary calls with and without cache invalidation. |
| `live.mjs` | Match local Raft apply notifications to browser updates and text presentation. Count visible updates and ensure foreign writes stay silent. Export to a slow sink and under conflicting writes. |
| `fanout.mjs` | Compare shared and distinct windows using the hub's evaluation and reserved-byte counters. |
| `slow-watch.mjs` | Hold open HTTP/2 streams without draining them. Measure queue pressure, memory, writer latency and progress on other screens. |

The storage tests below isolate rank and keyset traversal from HTTP,
authorization and rendering. The first uses 20,000 rows by default. Change
`FLOWER_RANK_ROWS` to vary the population. The sparse test charges work for
filtered candidates and limits repeated reads of the same leaf.

```sh
cargo test --locked --release -p flower-engine --lib storage::rank::tests::bench -- --ignored --nocapture --test-threads=1
cargo test --locked -p flower-engine --test sql_pagination sparse_ -- --nocapture
```

### Reading the results

For 2,000 dispatch parcels in pages of 25, both indexed modes examined 25
candidates at page 80. The numbered jump read 13 index nodes and the moving
cursor read 12. The diagnostic responses occupied 1,652 and 1,587 bytes
respectively. The full SQL control sent 106,586 bytes before client slicing.
These counts and body sizes were identical on the earlier ranked branch
and the integration port.

Ranking adds a maintained index. On the local APFS fixture, allocated storage
after seeding increased from 1,449,984 to 2,502,656 bytes. A cached ordinary
query can be faster than a fenced window despite its larger response.
Use the latency distributions and write costs for the actual deployment
when deciding whether a collection should opt in.
