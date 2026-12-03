# Counted SQL index measurements

Apple M4, 16 GiB, arm64 macOS, Rust 1.99.1, release profile, vendored
flower-redb 4.4.0-flower.1. The test creates a fresh durable file for each
configuration. Seed 22 generates 20,000 parcels over 128 priorities. IDs and
partition identifiers have fixed width so the native seek and scan controls
can use exactly the same total order. The hot case has all rows in one route.
The 32-route case has 625 authorized rows per equality partition. Each sample
reads 25 entries. Reads below are medians of 31 samples of 10 warm repetitions.
Writer latency covers 200 batches of 100 inserts, including durable commits.

```sh
FLOWER_RANK_ROWS=20000 cargo test --release --locked -p flower-engine --lib \
  storage::rank::tests::bench::compare_sql_rank_paths -- --ignored --nocapture --test-threads=1
```

| Partition rows | Zero-based depth | Count and OFFSET, µs | Keyset, µs | Rank and count, µs | Rank nodes | Node bytes | 25 record reads, µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 0 | 463.23 | 3.56 | 3.70 | 8 | 2,234 | 10.62 |
| 20,000 | 10,000 | 461.15 | 6.01 | 6.17 | 14 | 3,628 | 21.13 |
| 20,000 | 19,975 | 458.69 | 4.35 | 3.92 | 9 | 2,562 | 10.87 |
| 625 | 0 | 13.80 | 3.44 | 3.63 | 8 | 2,492 | 10.59 |
| 625 | 312 | 13.71 | 4.28 | 4.46 | 5 | 3,025 | 10.62 |
| 625 | 600 | 13.52 | 3.67 | 2.65 | 4 | 2,063 | 10.47 |

The streaming count/offset control visits each authorized index entry once
and copies the visible keys. The radix tree reads counted pages, including
the root for an exact range count. Keyset uses the previous composite key
as an exclusive search bound. Both return equivalent keys. The final column
reads and decompresses the corresponding records separately. It excludes SQL
projection, encoding, query authorization and transport. The native
fixed-width, no-total seek control took 1.47 µs at depth 19,975; it lacks
the range counts used to locate an arbitrary page. The program emits every
row for both configurations. [Raw storage results](results/storage.csv)

| Routes | Indexes | Logical index bytes | File bytes | Insert ns/row | Batch p50, ms | p95, ms | p99, ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Native | 1,220,000 | 4,919,296 | 73,137 | 7.03 | 11.69 | 17.69 |
| 1 | Native and counted | 2,457,670 | 8,425,472 | 89,300 | 8.48 | 12.95 | 19.41 |
| 32 | Native | 1,220,000 | 4,919,296 | 88,383 | 6.57 | 16.83 | 20.75 |
| 32 | Native and counted | 2,351,766 | 8,425,472 | 81,498 | 7.69 | 12.54 | 14.80 |

Logical bytes sum persisted index keys and payloads, including Flower key
framing for the database and index ID. File size also includes records,
metadata, allocation pages and unused space. The native-only rows use the
same new binary with the companion disabled. These storage timings include
one writer per group and no subscribers. A second writer cannot commit
another redb write transaction while the first holds it. Use the node
benchmarks for writer admission, coalescing, process memory, network and
browser measurements. Absolute durable latencies also depend on background
I/O. The deep page reads 25 records regardless of depth, while its count and
selection cost varies with node occupancy and key distribution.

During design, a seed-22 structural comparison using 10,000 distinct
composites gave 15,721 internal byte prefixes for a directory with a counter
at every byte. A densely packed fanout-32 counted B+ tree requires 324 nodes
and three levels on this corpus. The selected adaptive radix pages compress
common prefixes and keep up to 32 entries in each leaf. This uses ordinary
redb keys, existing group transactions and index lifecycle machinery. The
existing redb branch pages expose neither rank selection nor per-child counts.

A separate run of the same benchmark during concurrent CI compilation
measured 1,638.20 µs for count and OFFSET, 9.39 µs for keyset, 8.49 µs for
rank and count, and 21.90 µs for the separate 25 record reads at depth
19,975 on the hot route. Each run examined nine counted nodes and 2,562
bytes for rank selection. Disk and CPU contention affect absolute timings.

### Mixed sort and key directions

The following release microbenchmark reads 256 index entries at zero-based
rank 3,001 in a 4,096-row redb memory store. The sort is ascending and ties
use descending primary keys. It uses 31 samples of ten warm repetitions on
the machine above. Each row has a fixed-width string primary key. Times cover
index selection and decoding. They exclude reads of projected records.

```sh
cargo test --release --locked -p flower-engine --lib \
  storage::rank::tests::bench::mixed_order_rank_cost -- --ignored --nocapture --test-threads=1
```

| Rows per priority | Before, µs | After, µs | Nodes before → after | Key and node bytes before → after |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2,492.83 | 79.59 | 4,096 → 285 | 2,690,048 → 36,834 |
| 21 | 151.65 | 32.39 | 224 → 49 | 85,568 → 21,485 |
| 4,096 | 28.43 | 23.10 | 39 → 39 | 11,192 → 11,192 |

The original implementation looked up the rank bounds of each tie group.
The current reader locates at most two boundary groups, reflects the partial
intervals within those groups and scans whole interior groups once. It
reverses each complete group in memory and uses one pinned redb table handle
for these lookups. A window of distinct priorities can still visit a sparse
leaf for each returned entry.

Three further executions under concurrent CI compilation yielded mixed-window
medians of 77–160 µs for distinct priorities, 32–58 µs for groups of 21 and
23–50 µs for one large tie group. The node and byte counts were identical in
all runs. Active record updates with unchanged index components generate no
counted index patch entries. During a live rebuild the staging still performs
remove and insert maintenance on row writes. This cost ends at activation.

### Residual continuation costs

The engine integration test seeds 103 parcels with IDs `id-000` through
`id-102`. Priority is the row number modulo five. Every third row belongs
to Karim and the others belong to Alice. Alice requests one row in ascending
priority order with the additional predicate `priority >= 4`. The first
visible row is `id-004`. Establishing that another visible match exists
requires examining 86 candidates in this data set.

| Reader | Candidate records examined | Counted index nodes read |
| --- | ---: | ---: |
| `46ab8ce` | 86 | 117 |
| Seek from the root for each leaf (`1bea509`) | 86 | 17 |
| One branch stack per read | 86 | 7 |

The last two runs read 7,021 and 3,724 bytes of counted index keys and
node payloads respectively. A same-direction residual scan consumes successive
leaves from one traversal. A proven exact range can report whether more entries
exist from its remaining leaf entries and sibling subtrees. Mixed-direction
residual scans still use rank windows and may exhaust their read or
candidate budget when matches are far apart. An exhausted budget returns
an error even after enough rows to fill the screen were found if an
additional visible match still needs proof.

A separate two-row fixture uses one-character and 450-character primary
keys. Both keys are projected twice. With page size one, a 3,800-byte
budget and 100,000 work units, both pages are delivered. The existence
check evaluates visibility and the predicate without projecting the next
row. The byte limit and expression-work limit are independently enforced.
In a second sparse range, 4,352 parcels have distinct priorities. The first
17-row page examines 4,114 records in each direction, including one visible
lookahead. Ascending order reads 3,237 nodes and 314,807 node bytes. Descending
order reads 3,398 nodes and 321,238 node bytes. In each direction all 256
exported rows match one ordinary SELECT on the same pinned snapshot, including
order and field redaction. These are deterministic operation counts and return
values. The timed storage comparisons above measure a different workload.

```sh
cargo test --locked -p flower-engine --test sql_pagination sparse_continuation -- --nocapture
cargo test --locked -p flower-engine --test sql_pagination residual_lookahead
cargo test --locked -p flower-engine --test sql_pagination a_mixed_order_candidate_limit
cargo test --locked -p flower-engine --test sql_pagination sparse_sorted_ranges -- --nocapture
cargo test --locked -p flower-engine --test sql_pagination residual_export_keeps_collection_proof
```

For the baseline comparison, use the same test fixture
(`crates/flower-engine/tests/sql_pagination.rs`) on `46ab8ce`. The sparse
test prints its observed counts before checking the improved bound.
