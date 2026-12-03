# Compact record measurements

The combined ranked-SQL and entity release uses value format 11. Its focused release observations compare ordinary writes against the published ranked head and guarded operations against the previous entity head. [Combined release controls](stack.md).

At revision 1, the native writer stores a 32-byte incompressible JSON value in 33 bytes, down from 50 with the published fixed envelope. The corresponding 2,048-row compacted redb file shrank from 221,184 to 184,320 bytes. In the warmed 32-row SQL workload, backend writes fell from 48,000 to 43,264 bytes per commit. Seven alternating release pairs gave overlapping ranges for execution time. [Raw storage and durable observations](envelopes.jsonl), [in-memory CPU control](envelope-cpu.jsonl).

## Whole-record widths

The fixed build is `bb4fab0dc617e2c292a80ec37c0b9bb23634f031`. Both release binaries generate their native frames through activated Flower storage, assign a real write revision and retrieve the stored bytes. The harness checks the committed database revision, independently decodes the revision in every measured frame, decodes each native value and verifies equality to the original JSON. It also checks that no sampled frame exceeds the published fixed frame for the same value and that each frame retains the exact raw JSON or LZ4 block. The third encoding puts revision minus one and a raw bit in a single varint and, for LZ4, appends the decoded length as a varint. It is decoded separately and round-tripped against both the expected revision and original JSON. It assumes a dedicated table whose format is known when reading the row. Moving existing rows into such a table would require migration or separate lookup/routing. The native format can read ordinary older frames in place. A legacy v7 value declaring exactly `u32::MAX` decoded bytes needs normalization using the known source format. [Storage and restore contract](../../../ENTITY-PRECONDITIONS.md), [width and disk driver](../../flower-engine/tests/entity_bench/envelope.rs), [previous feature and side-table study](https://github.com/charlesbr1/flower/blob/bb4fab0dc617e2c292a80ec37c0b9bb23634f031/crates/flower-bench/entity/README.md).

Numbers below count the entire encoded value in bytes, excluding its key and redb page overhead. Repeated inputs are quoted runs of one ASCII character. Random inputs are deterministic printable ASCII strings with fixed seeds. Their 1-byte case is the JSON number zero. “Max” is revision `u64::MAX`.

| JSON B | Content | Fixed | Compact at 1 | Compact at max | Dedicated at 1 | Compact payload at 1 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | random | 18 | 2 | 10 | 2 | raw |
| 8 | random | 25 | 9 | 17 | 9 | raw |
| 15 | random | 33 | 16 | 24 | 16 | raw |
| 32 | repeated | 29 | 15 | 23 | 15 | LZ4 |
| 32 | random | 50 | 33 | 41 | 33 | raw |
| 64 | repeated | 29 | 15 | 23 | 15 | LZ4 |
| 64 | random | 82 | 65 | 73 | 65 | raw |
| 128 | random | 146 | 129 | 137 | 129 | raw |
| 1,024 | random | 1,045 | 1,025 | 1,033 | 1,025 | raw |
| 16,384 | repeated | 93 | 81 | 89 | 81 | LZ4 |
| 16,384 | random | 16,466 | 16,385 | 16,393 | 16,385 | raw |
| 1,048,576 | repeated | 4,140 | 4,128 | 4,136 | 4,128 | LZ4 |
| 1,048,576 | random | 1,052,706 | 1,048,577 | 1,048,585 | 1,048,577 | raw |

For unescaped raw records at revisions 1–56, the one-byte header carries both format and generation. It reaches a worst-case lower bound for these 56 revisions when the raw payload stays unchanged, the metadata is byte-aligned and self-contained, and decoding uses no external state. With zero metadata bytes, only one of those revisions could share that exact payload unambiguously. More complex payload coding or out-of-row metadata changes the bound. The dedicated format uses one byte for a few additional early revisions, and ten at maximum. Compression adds a canonical one-to-five-byte decoded length to the compact header. Redb already supplies the raw record boundary.

| Revision | Native header B for JSON `1234` | Dedicated header B | Selected prefix |
| --- | --- | --- | --- |
| 1 | 1 | 1 | standard |
| 56 | 1 | 1 | standard |
| 57 | 2 | 1 | standard |
| 127 | 2 | 2 | standard |
| 255 | 2 | 2 | standard |
| 256 | 3 | 2 | standard |
| 65,535 | 3 | 3 | standard |
| 65,536 | 4 | 3 | standard |
| 8,421,504 | 4 | 4 | alternate |
| 16,777,216 | 5 | 4 | standard |
| 4,294,967,296 | 6 | 5 | standard |
| 72,057,594,037,927,936 | 9 | 9 | standard |
| 9,223,372,036,854,775,808 | 9 | 10 | standard |
| 18,446,744,073,709,551,615 | 9 | 10 | standard |

The native writer compares the byte lengths of raw, compact LZ4 and the published 16-byte fixed-header LZ4 form, including any escape. An extended revision has two possible byte encodings. If the ordinary prefix could also denote a legacy row, the writer tries the complementary encoding before adding the four-byte escape. For the JSON number `1234` at revision `0x808080`, this keeps the header at four bytes. At revision `0x0180808080808080`, a 2 MiB repeated JSON value uses compact LZ4. Its header is 13 bytes versus 16 in the fixed build. At 18 MiB, a mixed JSON value with a 17 MiB pseudo-random prefix has a compressed payload large enough that both prefixes can resemble a v7 record. At the maximum revision, the native writer falls back to the fixed 16-byte header. It takes 17,900,891 bytes for the entire frame, two bytes more than the dedicated table. These are compatibility costs within the tested choices. The width probe covers 46 input shapes and 197 revision positions (9,062 pairs per engine), including both sides of each positive binary power up to 2⁶³, the direct threshold, the alternate prefix and maximum revision. It also checks the 18 MiB value at four revisions. The raw `steps` lists a new row when a sampled revision changes the outcome. Unsampled revisions between two steps have no measurement. [Complete widths and special cases](envelopes.jsonl).

## Compacted files and full-value reads

Each cell uses its own redb file and identical key encoding, cache budget, insertion order, row count and 16 deterministic payload seeds. Disk cases insert native frames produced by the selected release binary or the dedicated reference bytes. The table stores one record per key. Replication, application indexes and unrelated state are excluded from this physical comparison. After timed point lookups with full decoding, redb compacts the file. The file/leaf/stored byte counts agreed across all three passes of each case. The last column gives the medians of the three per-pass p50 lookup latencies. Each pass reads 64–512 records depending on size, with a 32 MiB redb cache. See the raw observations for p95, p99, fill traffic, backend reads and logical bytes stored.

| JSON B | Content | Revision | Rows | Fixed file B | Compact file B | Dedicated file B | File B saved/row | Read p50 fixed/compact µs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 8 | random | 1 | 2,048 | 167,936 | 135,168 | 135,168 | 16.00 | 1.08/0.54 |
| 32 | random | 1 | 2,048 | 221,184 | 184,320 | 184,320 | 18.00 | 0.58/0.54 |
| 64 | repeated | 1 | 2,048 | 176,128 | 147,456 | 147,456 | 14.00 | 0.67/0.54 |
| 64 | random | 1 | 2,048 | 286,720 | 253,952 | 253,952 | 16.00 | 0.54/1.08 |
| 64 | random | 65,535 | 2,048 | 286,720 | 258,048 | 258,048 | 14.00 | 0.54/1.12 |
| 64 | random | 18,446,744,073,709,551,615 | 2,048 | 286,720 | 270,336 | 270,336 | 8.00 | 0.54/0.54 |
| 1,024 | random | 1 | 2,048 | 2,908,160 | 2,908,160 | 2,908,160 | 0.00 | 0.79/0.67 |
| 16,384 | repeated | 1 | 1,024 | 176,128 | 163,840 | 163,840 | 12.00 | 0.96/0.92 |
| 16,384 | random | 1 | 1,024 | 33,705,984 | 33,705,984 | 33,705,984 | 0.00 | 6.54/6.04 |
| 1,048,576 | repeated | 1 | 32 | 299,008 | 299,008 | 299,008 | 0.00 | 23.83/23.58 |
| 1,048,576 | random | 1 | 32 | 69,210,112 | 69,210,112 | 69,210,112 | 0.00 | 154.92/137.96 |
| 4,040 | random | 1 | 128 | 1,097,728 | 573,440 | 573,440 | 4,096.00 | 0.67/0.62 |

An isolated sweep of high-entropy values, 3,984 through 4,080 bytes in eight-byte increments, placed four values (4,024, 4,032, 4,040 and 4,048 bytes) on opposite sides of an allocation boundary. The compact frame saved one 4,096-byte page per live row at those points. Both adjacent sizes outside that band used the same file space in both builds. At 1 MiB, the incompressible frame saved 4,129 bytes at revision 1, while the compacted files had identical sizes. File savings therefore depend on page fill, encoded key lengths and value allocation boundaries. The full disk matrix includes five revision levels per common shape, plus two cases using the complementary encoding in the native format. The 18 MiB escape and fixed fallback are probed separately by the width driver. [All 75 disk cases per layout per pass](envelopes.jsonl).

## Ordinary writes and 32-row SQL commits

Both binaries run the same NativeRuntime application, prepared patch and authoritative apply on disk. Each run seeds 2,048 indexed rows, warms 128 SQL commits plus 128 single-row commits, then measures another 128 of each. SQL updates one 32-row bucket per commit. The neighboring single-row control selects its key with stride 61. The workload checks the handler result after every commit and alternates the order of the two operations. Seven process pairs alternate the order of builds. Ordinary starts at the initial database revision. Full-width seeds the database revision at `u64::MAX - 1024` before inserting records. All later operations use eight-byte extension values. Each measured commit issued exactly one real backend sync and zero backend reads in both arms. CPU measures process time through preparation and commit. Backend bytes count actual positional writes before filesystem amplification. Proposal bytes count the state-machine payload. [SQL and point-write driver](../../flower-engine/tests/entity_bench/sql_control.rs).

| Revision regime | Operation | Build | Commits/s | p50/p95/p99 ms | CPU µs/op | Sync ms/op | Backend B/op | Proposal B/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ordinary | SQL ×32 | fixed | 93 | 10.02/19.02/23.79 | 648 | 10.22 | 48,000 | 4,669.0 |
| ordinary | SQL ×32 | compact | 79 | 11.99/25.70/35.97 | 708 | 12.00 | 43,264 | 4,669.0 |
| ordinary | point | fixed | 93 | 9.09/19.05/21.95 | 310 | 10.51 | 41,280 | 236.0 |
| ordinary | point | compact | 88 | 10.17/23.17/32.89 | 353 | 11.07 | 37,184 | 236.0 |
| full-width | SQL ×32 | fixed | 232 | 3.92/9.13/12.32 | 786 | 3.56 | 48,000 | 4,669.0 |
| full-width | SQL ×32 | compact | 214 | 4.07/7.22/10.08 | 563 | 4.32 | 47,808 | 4,669.0 |
| full-width | point | fixed | 272 | 3.87/7.13/13.13 | 322 | 3.41 | 41,280 | 236.0 |
| full-width | point | compact | 227 | 4.06/7.16/8.87 | 230 | 4.31 | 41,280 | 236.0 |

Each cell is the median across seven passes. For latency, each pass calculates its nearest-rank percentiles first. Pairwise compact/fixed ratios divide observations from the same pass before taking the median. Ordinary SQL saves 148 backend bytes per updated row, falling to six bytes per row in the full-width workload. The ordinary point write saves 4,096 backend bytes; the full-width point write has identical write volume. The two builds emit equal proposal lengths for both operations.

| Revision regime | Operation | Paired mean wall ratio | Seven-pair range | Paired CPU ratio | Paired sync ratio |
| --- | --- | --- | --- | --- | --- |
| ordinary | SQL ×32 | 1.181 | 0.650–1.959 | 1.194 | 1.174 |
| ordinary | point | 1.058 | 0.642–1.802 | 1.141 | 1.053 |
| full-width | SQL ×32 | 1.034 | 0.698–1.723 | 0.746 | 1.083 |
| full-width | point | 0.966 | 0.667–1.865 | 0.797 | 0.943 |

In the ordinary disk workload the compact build returned 79 SQL commits/s versus 93 with fixed frames. Its paired mean wall-time ratio was 1.181 while the sync ratio was 1.174. Both changed direction across pairs. At full-width revisions the median CPU ratio fell to 0.746 even as the sync ratio rose to 1.083. These measurements separate CPU from synchronization, but shared-disk activity prevents attribution of the wall-time differences to the row codec alone. A separate control retains the actual redb buffer/page/transaction work and the full Flower prepare/apply path, and substitutes a real redb in-memory backend to remove filesystem waits. It starts at the ordinary revision, warms 512 commits of each kind and measures 2,048 of each, for each binary in each of seven alternating pairs. All proposal lengths again agree. CPU values below are per commit.

| Operation | Fixed µs | Compact µs | Paired CPU ratio | Seven-pair range |
| --- | --- | --- | --- | --- |
| SQL ×32 | 294.43 | 296.76 | 1.001 | 0.985–1.041 |
| point | 53.88 | 54.09 | 0.996 | 0.986–1.056 |

One-minute load samples ranged from 3.6 to 8.8 during the release controls on ten logical CPUs. Timing intervals from the two builds overlap on disk and in memory. The disk-byte differences were reproducible across passes. These workloads measure the physical row change with ordinary writers on a versioned database. The guarded admission, read and replay control follows below. The earlier feature matrix covers the browser and the end-to-end rollout against the pre-feature baseline. [Durable runs](envelopes.jsonl), [in-memory runs](envelope-cpu.jsonl), [fixed-envelope feature matrix and client timings](https://github.com/charlesbr1/flower/blob/bb4fab0dc617e2c292a80ec37c0b9bb23634f031/crates/flower-bench/entity/README.md).

## Protected reads, saves and replay

Seven further pairs run authorized versioned reads, newly constructed scoped commands and retained receipt replay through both releases. The read driver warms 4,096 calls across 2,048 rows and then measures 32,768 authorized versioned point reads with the query result cache disabled. For scoped saves each process measures 96 new identities on the same row. The success case reads the current validator before each new intention and charges a separate accounting row. The stale case uses its original validator after one competing write. A subsequent pass submits the original 96 commands again. Every retained success or conflict must replay the original decision, with zero new patch bytes and the same final charge count. These probes use a handler with a server-required guard and unrestricted collection access. The replay is a receipt present at admission. Cross-node readmission after concurrent preparation is outside these timing samples. [Scoped and versioned workload](../../flower-engine/tests/entity_guard_bench.rs).

For new commands the latency starts at command construction and includes fingerprinting, preparation and durable authoritative apply. Aggregate CPU and wall time also include refreshing the successful forms. Read and replay latency include authorization. Each new intent performs one backend sync. All warm reads and receipt replays issue zero backend reads, writes and syncs. End-to-end test counts per pass were 96 successes and 96 charges for fresh commands, 96 proven stale conflicts and zero charges for stale forms. All 192 receipts replayed the same decision. Paired wall ratios below are compact/fixed means per operation, with the range of seven pairs.

| Operation | Build | Responses/s | p50/p95/p99 µs | CPU µs/op | Backend B/op | Proposal B/op | Paired mean wall ratio (range) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| authorized versioned read | fixed | 86,597 | 9.83/20.71/26.04 | 10.87 | 0.0 | 0.0 | — |
| authorized versioned read | compact | 96,730 | 9.62/10.62/21.38 | 10.01 | 0.0 | 0.0 | 0.915 (0.764–1.214) |
| new success | fixed | 195 | 4,091.25/9,974.54/28,440.04 | 320.27 | 44,480.0 | 441.9 | — |
| new success | compact | 218 | 3,835.54/13,585.00/35,363.17 | 338.61 | 44,480.0 | 441.9 | 0.842 (0.565–2.552) |
| new stale conflict | fixed | 156 | 5,380.08/13,730.46/28,404.42 | 314.68 | 28,266.7 | 440.0 | — |
| new stale conflict | compact | 248 | 3,863.46/7,915.67/35,630.71 | 266.57 | 28,266.7 | 440.0 | 1.121 (0.426–1.420) |
| replay success | fixed | 152,130 | 6.33/6.75/16.21 | 6.58 | 0.0 | 0.0 | — |
| replay success | compact | 147,910 | 6.46/6.92/16.62 | 6.77 | 0.0 | 0.0 | 1.014 (0.679–1.514) |
| replay conflict | fixed | 130,361 | 6.54/10.75/37.17 | 7.43 | 0.0 | 0.0 | — |
| replay conflict | compact | 149,475 | 6.50/7.04/15.67 | 6.69 | 0.0 | 0.0 | 0.966 (0.428–2.021) |

Backend write volume and proposal lengths stayed equal across the two builds for these small scoped commands. The compact build made nine fewer allocations on each new guarded success and conflict in the separate allocation probe. Both builds made 151 on retained replay. The large paired timing ranges leave small changes in the cost of the guard unresolved.

The separate allocation driver counts allocations on the calling thread from admission through apply, or through confirmed replay. Its success and conflict use commands without a scoped identity. The replay case first creates a scoped success. Peak bytes are additional live allocation bytes observed during the measured call. Values in the table are medians across the seven processes per build. [All protected timings and allocations](envelope-guard.jsonl).

| Operation | Fixed allocations | Compact allocations | Fixed peak B | Compact peak B |
| --- | --- | --- | --- | --- |
| success | 1,155 | 1,146 | 37,236 | 37,236 |
| conflict | 1,044 | 1,035 | 23,269 | 23,269 |
| replay | 151 | 151 | 498 | 498 |

## Reproduce

On an Apple M4 with 10 logical CPUs and 16 GiB RAM, macOS 27.0.1, APFS, Rust 1.99.1 and the workspace's locked redb 4.4.0-flower.1, run the following from the repository root. The runner needs Python 3.11+ and local Git objects for the fixed base. It creates a temporary detached copy of the published tree, overlays only the benchmark fixtures, builds each source with an independent release target and saves each executable before running the comparisons.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
python3 crates/flower-bench/entity/envelopes.py --out envelopes.jsonl --cpu-out envelope-cpu.jsonl \
  --target target/compact --base-target target/fixed
python3 crates/flower-bench/entity/envelopes.py --guard-only --out envelope-guard.jsonl \
  --target target/compact --base-target target/fixed
```

The raw data record the executable SHA-256, full engine source digest and complete codec file digest for each binary. The compact checkout was uncommitted at measurement time. The runner froze each engine in a private copy before compiling. The disk and in-memory executables used codec digest `1ffc6f9e625e…`. The guard run used `04b91e90f925…`, after changes to normalization of the exceptional v7 maximum-length row. Both sets of compact binaries contain the alternate extension, raw/LZ4 choice, fixed fallback and fused record/index scans. None of these workloads imports a legacy database or moves a partition. [Reproduction driver](envelopes.py).
