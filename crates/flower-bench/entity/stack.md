# Release controls for ranked SQL with entity preconditions

This integration uses the published ranked SQL release `ee75f256c5c075308a8d1c9d6f7db52384a08eb1` (#26) for the ordinary SQL and point-write baseline. The guarded baseline is `0fcfaff4bbfab9529f97513b7cd3b6c77be3aa32`, the separately published entity-precondition head (#27). Its release already has compact row frames, HMAC-derived validators and scoped replay. The subsequent #26 head `1bea509` changes documentation only. The combined build uses state machine 0x5718, Raft wire 9 and value format 11.

Each executable ran the same fixtures, with a separate Cargo target for the baseline and combined binary in each comparison. The driver froze each source in a private checkout. The raw rows identify the Git parent, full engine source digest and actual executable SHA-256. These runs used Rust 1.99.1 on an Apple M4 with 10 logical CPUs and 16 GiB RAM on macOS 27.0.1. A one-minute load sample reached 28.2 while other workspace checks were running. Seven pairs alternated the build order. The tables report medians across the seven runs. Each run computes its nearest-rank percentiles. The paired mean wall-time ratio compares integrated/base within a pair and gives the seven-pair range.

## Ordinary writes on the ranked release and the combined release

The real NativeRuntime, SQL planner, prepared patch and authoritative apply update 32 rows in one indexed bucket. The neighboring point write advances keys with stride 61. The workload uses an ordinary secondary index on 2,048 rows. It checks every returned row count. The disk control warms and measures 128 commits of each kind with a 32 MiB redb cache and immediate durability on APFS. Each commit issues one real sync and zero backend reads. The in-memory redb control warms 512 and measures 2,048 commits per kind. Its sync count is an invocation of the in-memory backend. Bytes count positional writes before filesystem amplification. The scope of these timings is the set write and adjacent point write. The separate real-node storage drill seeds 1,000 records on #17, persists a partial ranked-index backfill on #26, and then resumes it on the combined node. It checks crash recovery, activation and the restored rank. A separate engine test edits a ranked row with a guard and checks its page and the neighboring draft. [Durable observations](stack-sql.jsonl), [in-memory observations](stack-cpu.jsonl), [ranked upgrade and restore drill](../../../examples/sql-pagination/storage-test.mjs), [guarded ranked-row test](../../flower-engine/tests/sql_pagination.rs).

| Backend | Operation | Build | Commits/s | p50/p95/p99 µs | CPU µs/op | Sync µs/op | Backend B/op | Proposal B/op | Paired mean wall ratio (range) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| APFS | SQL ×32 | #26 | 126 | 6,260.92/17,473.12/28,521.21 | 906.17 | 6,968.25 | 43,200 | 4,669.0 | — |
| APFS | SQL ×32 | combined | 122 | 6,419.92/16,302.67/31,192.58 | 846.34 | 7,302.86 | 43,264 | 4,669.0 | 1.027 (0.460–1.233) |
| APFS | adjacent point | #26 | 143 | 5,856.83/16,060.38/25,140.58 | 434.52 | 6,541.54 | 37,184 | 236.0 | — |
| APFS | adjacent point | combined | 135 | 5,631.58/14,040.25/25,091.58 | 424.70 | 7,061.47 | 37,184 | 236.0 | 1.012 (0.473–1.229) |
| memory | SQL ×32 | #26 | 1,144 | 638.08/2,118.75/7,932.71 | 504.60 | 0.02 | 43,200 | 4,669.0 | — |
| memory | SQL ×32 | combined | 1,155 | 677.88/1,720.92/8,562.42 | 533.85 | 0.02 | 43,264 | 4,669.0 | 0.873 (0.531–2.232) |
| memory | adjacent point | #26 | 4,933 | 102.04/286.83/2,011.62 | 108.79 | 0.02 | 37,184 | 236.1 | — |
| memory | adjacent point | combined | 5,248 | 134.54/281.50/1,464.29 | 119.34 | 0.02 | 37,184 | 236.1 | 0.782 (0.627–3.099) |

The SQL batch wrote 43,200 backend bytes on #26 and 43,264 on the combined build. Each proposed 4,669.0 bytes. The paired CPU ratio in memory was 0.985 (0.778–1.201). On disk the paired SQL sync-time ratio was 1.030 (0.404–1.285), with an adjacent point-write sync ratio of 1.021 (0.446–1.241).

## Protected reads, durable decisions and replay

The versioned read control warms 4,096 calls across 2,048 rows, then measures 32,768 reads with the query result cache disabled. Each scoped decision case submits 96 fresh identities on one row and subsequently replays all 96 retained decisions. The success path rereads before each new intention and charges a separate accounting row. The conflict path retains its old token after a competing write. Per process the fixture observed 96 charges on successes, zero charges on conflicts and the original 192 decisions on replay. Each new decision synced once. Reads and retained replays issued zero backend I/O. Save latency runs from command construction through apply. The aggregate CPU and throughput also include obtaining fresh validators on the success path. [Guard and allocation observations](stack-guard.jsonl).

| Operation | Build | Responses/s | p50/p95/p99 µs | CPU µs/op | Backend B/op | Proposal B/op | Paired mean wall ratio (range) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| authorized versioned read | #27 | 66,893 | 9.75/21.58/39.88 | 13.10 | 0.0 | 0.0 | — |
| authorized versioned read | combined | 57,509 | 9.92/21.92/35.29 | 14.47 | 0.0 | 0.0 | 1.045 (0.659–1.565) |
| scoped save | #27 | 227 | 4,019.54/8,282.00/11,871.00 | 508.81 | 44,480.0 | 441.9 | — |
| scoped save | combined | 236 | 3,891.21/8,612.25/11,005.29 | 532.72 | 44,480.0 | 441.9 | 0.922 (0.733–2.248) |
| scoped stale conflict | #27 | 216 | 4,159.83/6,737.58/11,397.46 | 401.10 | 28,266.7 | 440.0 | — |
| scoped stale conflict | combined | 241 | 4,000.42/7,157.25/9,572.12 | 405.72 | 28,266.7 | 440.0 | 0.948 (0.548–2.335) |
| replay success | #27 | 70,148 | 13.83/14.96/28.67 | 14.22 | 0.0 | 0.0 | — |
| replay success | combined | 69,742 | 13.96/15.46/33.62 | 14.36 | 0.0 | 0.0 | 0.992 (0.463–2.227) |
| replay conflict | #27 | 95,345 | 6.71/15.17/44.75 | 10.44 | 0.0 | 0.0 | — |
| replay conflict | combined | 91,734 | 13.79/14.79/41.50 | 10.76 | 0.0 | 0.0 | 0.948 (0.536–2.175) |

Conflict replay p50 was 6.71 µs on #27 and 13.79 µs on the combined build across the seven runs. Both binaries alternated between approximately 6–7 and 14 µs. The median of the seven paired p50 ratios was 0.982 (0.461–2.165). For success replay it was 1.003 (0.458–2.255). The timings on this shared host do not establish a consistent latency change. All seven pairs agreed on allocations, peak bytes, proposal lengths and backend file bytes for both guarded decision paths.

The allocation driver measures a guarded save from admission through apply. Success and conflict omit a scoped identity. The replay case first creates a scoped success.

| Outcome | #27 allocations | Combined allocations | #27 peak B | Combined peak B | #27 patch B | Combined patch B |
| --- | --- | --- | --- | --- | --- | --- |
| success | 1,146 | 1,146 | 37,236 | 37,236 | 269 | 269 |
| conflict | 1,035 | 1,035 | 23,269 | 23,269 | 269 | 269 |
| replay | 151 | 151 | 498 | 498 | 0 | 0 |

## Reproduce

Run from the repository root with Python 3.11+, Rust 1.99.1 and the published commits available locally.

```sh
python3 crates/flower-bench/entity/envelopes.py --sql-only \
  --base ee75f256c5c075308a8d1c9d6f7db52384a08eb1 --out stack-sql.jsonl --cpu-out stack-cpu.jsonl \
  --base-target target/ranked-base --target target/combined
python3 crates/flower-bench/entity/envelopes.py --guard-only \
  --base 0fcfaff4bbfab9529f97513b7cd3b6c77be3aa32 --out stack-guard.jsonl \
  --base-target target/entity-base --target target/combined
```

The previous #17-to-fixed feature matrix, browser timings and fixed-to-compact physical layout results retain their original source attribution. The integration controls above reran only the named workloads. [Historical feature costs](https://github.com/charlesbr1/flower/blob/0fcfaff4bbfab9529f97513b7cd3b6c77be3aa32/crates/flower-bench/entity/README.md), [historical record layouts and disk density](https://github.com/charlesbr1/flower/blob/0fcfaff4bbfab9529f97513b7cd3b6c77be3aa32/crates/flower-bench/entity/envelopes.md).
