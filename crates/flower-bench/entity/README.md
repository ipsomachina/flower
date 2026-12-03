# Entity write preconditions — release measurements

The combined ranked-SQL and entity release uses value format 11. Its focused release observations compare ordinary writes against the published ranked head and guarded operations against the previous entity head. [Combined release controls](stack.md).

The compact row format and its release comparison against the published fixed envelope are measured in [Compact record measurements](envelopes.md). The feature matrix below uses the fixed-envelope implementation. Its original tables and datasets remain available in the [fixed-envelope release](https://github.com/charlesbr1/flower/tree/bb4fab0dc617e2c292a80ec37c0b9bb23634f031/crates/flower-bench/entity).

The delivery matrix compares the compatible base `978a5045a5da6bf218e42e1293faeace8bbc689b` with the release implementation after the history-salt and direct-write changes. The primary table data and the extended controls were regenerated from both source trees with independent Cargo targets. Both the scoped-save and detached-form probes used the same guarded executable as the delivery matrix. The Chromium data come from the final SDK build. [Primary observations](engine.jsonl), [extended controls](controls.jsonl), [browser observations](browser.jsonl).

## Workloads and interpretation

- One Apple M4 with 10 logical CPUs and 16 GiB RAM, macOS 27.0.1, aarch64, APFS, Rust 1.99.1 release, Flower redb 4.4.0-flower.1. The native harness creates a fresh disk file for every case, sets the redb cache to 32 MiB, disables the query-result cache, and uses immediate durability. Backend counters forward real positional I/O and syncs. They count bytes submitted to the file, before filesystem write amplification. The point-read and guard workloads fit in the warm redb cache.
- Both trees compile the same unconditional, SQL, database-revision and manual drivers. Native handlers and the real patch encoder, decoder and authoritative apply run in-process. Patch B measures the actual state-machine payload of a proposal. Replication fan-out, HTTP, Raft framing, batching, retries and TLS have deployment-specific costs outside this measurement. A retained replay reads the decision using its original scoped identity and proposes zero bytes.
- The manual comparator exports only a read, a seeder and a guarded editor. Every insertion and replacement allocates a checked serial from one durable sequence, in the same mutation as the row. This prevents a recreated key from regaining an old serial within a history. It measures the extra row write in a working application-level comparison. The fixture serializes prepare and apply for every writer, including sequence allocation. A system that prepares concurrently must validate those reads before committing. The serial is scoped to this application and database history. The executable check `manual_comparator_binds_distinct_serials_and_rejects_recreated_rows` also exercises deletion/recreation, writes on a neighboring key and attempted use of that key's serial. For the built-in comparator each collection is versioned after database activation. A plain read or no-row mutation measures unguarded traffic. An ordinary write to that same database measures the cost paid by an existing writer.
- The common edit matrix uses calls without a retained identity and preserves each open form's value and token, reads all forms in the wave, then submits them in order. The tables report operation service time (read plus save), with authorization, preparation, all commit work and fsync. The eight-thread case releases real readers through a barrier, then serializes preparation and apply together under the fixture's writer mutex. Its latency includes both waits. The generated model and replication tests exercise the separate case of two preparations preceding the first apply. Hot-key clients submit the same replacement text within a wave. Same-key conflicts measure stale drafts, including replacements that would produce identical JSON. The ordinary hot-key case counts accepted unguarded writes. Eight distinct keys are legal independent edits. Eight protected drafts of the same key yield one success and seven same-key conflicts in each wave.
- The workload cycles through keys with stride 61 and deterministic values. Per case, 96 measured submissions follow seeded/warmed state. The edit service measurements discard eight complete waves. SQL updates 32 indexed rows per commit. The no-row, single-write and SQL control cases start immediately after seeding. Each table reports the median of three per-pass measurements. Each latency triplet contains the median of the per-pass nearest-rank p50, p95 and p99. Useful saves/s divides successfully committed changes by total timed wall time, including conflicts. CPU is process time per attempt. Allocations use a separate invocation of the same operation on the calling thread.
- An independent driver compares a legacy record, the 12-byte envelope, and a second B-tree holding an 8-byte integer under the same encoded record key. Each record's JSON contains half compressible text and half seeded pseudorandom text. Runs use 2,048 rows, 32 warmup writes, 96 durable writes (one row or batches of 32) and 512 point reads with full decompression. Compaction runs after timing. The physical experiment adds the envelope to an already packed buffer. Production compresses directly into the framed buffer. The candidate engine measurements include that implementation.
- In the browser run (Chrome 158.0.8127.89), fresh contexts alternate the base, candidate and guarded candidate. Each context prepares groups of 32 commands and enqueues 128 separate gestures to actual IndexedDB, discarding the first 16 iterations for latency. The queue stays paused. One controlled fetch captures encoded request size and returns success. After each timed enqueue, the row-size diagnostic measures the UTF-8 JSON encoding of the object passed to IndexedDB, including its scope and queue state. Each pass reports the median of 112 retained sizes. The driver checks the actual request path, wire option and journaled validator. The raw output identifies both SDK builds by hashes of the served JavaScript files. Physical LevelDB allocation and network round-trip latency are outside this client measurement. The test asserts one records-store insertion per gesture.

## Reproduce

From the repository root, with the locked Rust dependencies, Python 3.11 or later, Node and Chromium installed.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
python3 crates/flower-bench/entity/measure.py --out engine.jsonl --controls-out controls.jsonl
cargo test --release --locked -p flower-engine --test entity_model
```

The Python driver checks out the pinned base into a temporary directory, copies the shared workload, then builds both trees with the same Cargo configuration. Set `CARGO_TARGET_DIR` to a reusable candidate release cache and `--base-target` to a separate baseline cache if available. The driver keeps the two Cargo directories independent so a workspace procedural macro from the older checkout cannot be reused in the candidate. Each of three alternating passes emits 68 primary observations (24 base, 24 common candidate, eight protected, 12 physical layouts). The optional controls file contains seven alternating warm-read pairs and one allocation pass (19 observations). Source builds record the checked-out engine and driver revisions, a driver worktree dirty flag and executable hashes. Runs using `--binaries` record executable hashes only. For this run, `engine_revision` names the checked-out Git parent and `driver_tree_dirty` records that the prepared release changes preceded the delivery commit. The complete candidate executable hashes are in the observations. The frozen production-source diff at measurement has SHA-256 `6dd80604bb1e8a760216eeec497ff52c6b7a143471ff73e279ec0bdc5a19fdac`. Verify it in the delivery checkout with the following command.

```sh
git diff --binary --full-index --no-renames 833c38884d21b46f087a34124f206f2498533515 -- \
  Cargo.lock Cargo.toml 'crates/flower-*/src/**' 'crates/flower-*/Cargo.toml' \
  vendor/redb | shasum -a 256
```

Run the client measurement against both packaged SDK builds.

```sh
git worktree add --detach ../flower-entity-bench-base 978a5045a5da6bf218e42e1293faeace8bbc689b
(cd ../flower-entity-bench-base/sdk/typescript && npm ci && npm run build)
(cd sdk/typescript && npm ci && npm run build)
# Set CHROME_BIN to an installed Chromium/Chrome executable when needed.
node sdk/typescript/bench/entity.mjs ../flower-entity-bench-base/sdk/typescript/dist sdk/typescript/dist > browser.jsonl
```

## Delivery results

### Unconditional operations

| Operation | Build | p50/p95/p99 ms | Ops/s | CPU µs/op | redb write B/op | Patch B/op |
| --- | --- | --- | --- | --- | --- | --- |
| Point read | base | 0.01/0.01/0.04 | 126991 | 7.8 | 0 | 0.0 |
| Point read | candidate | 0.01/0.02/0.04 | 93807 | 10.4 | 0 | 0.0 |
| No-row mutation | base | 5.94/11.97/17.75 | 149 | 117.8 | 20800 | 92.4 |
| No-row mutation | candidate | 4.11/10.06/20.17 | 196 | 147.4 | 20800 | 92.4 |
| Ordinary write | base | 4.98/12.93/14.41 | 155 | 259.3 | 37184 | 235.9 |
| Ordinary write | candidate | 4.28/9.92/16.16 | 192 | 211.4 | 41280 | 235.9 |
| SQL update, 32 rows | base | 4.61/12.06/13.58 | 170 | 396.0 | 43243 | 4648.4 |
| SQL update, 32 rows | candidate | 6.96/15.45/24.40 | 118 | 606.2 | 47979 | 4648.4 |

The 96-sample base point-read control ranged from 7.12–15.42 µs at p50. Seven additional alternating passes, each with 4,096 warmup and 32,768 measured reads, gave p50/p95/p99 of **8.00/8.71/17.79 µs** on base and **7.79/8.08/8.71 µs** on the delivery candidate. Median process CPU per lookup was 8.35 and 7.90 µs respectively. Base ordinary-write p50 ranged from 2.20–8.05 ms, its p99 from 4.11–34.29 ms and base SQL p50 from 2.57–5.70 ms. A host sample during the run showed concurrent Rust compilation, linking and other processes, with a one-minute load average of 19.35 on ten logical CPUs. These ranges limit timing comparisons between closely matched controls. [Extended controls](controls.jsonl)

The ordinary write to a 2,048-row active database incurred 4,096 more backend bytes per commit. The SQL patch length stayed identical. Its 32-row workload wrote 1,499 vs 1,351 backend bytes per updated row, a residual increase of **148 B/row** for this population and index. No-row mutations retained the original patch length and file-write volume.

Before the final changes, an independent rebuild of `833c388` repeated every non-timing counter in the earlier primary matrix. Its global-conflict allocation control recorded 847 allocations versus the original 834, with the same 22,935 B peak. The guarded admission replay p50 was 12.46 µs on that repeat and 6.17 µs in the original matrix. These are historical observations from the previous source, preserved with its [original matrix](https://github.com/charlesbr1/flower/blob/833c38884d21b46f087a34124f206f2498533515/crates/flower-bench/entity/engine.jsonl) and [original controls](https://github.com/charlesbr1/flower/blob/833c38884d21b46f087a34124f206f2498533515/crates/flower-bench/entity/controls.jsonl).

### SQL durability control

The delivery matrix measured 170 baseline and 118 candidate SQL commits/s. To investigate that difference, a separate test driver ran the same NativeRuntime application, indexed statement, 2,048 rows, 64-byte notes and immediate durability on the same production sources. Each of seven A/B pairs alternated the build order. Each process warmed 128 SQL commits and 128 point writes, then measured 128 additional commits of each kind. It alternated which operation ran first within each adjacent SQL/point-write pair. The backend timed its real sync and write calls. A is the base and B the delivery candidate. Each metric cell lists A/B, irrespective of run order.

| Pair | Order | SQL p50 ms | Adjacent point-write p50 ms | SQL mean sync ms | SQL CPU µs/commit |
| --- | --- | --- | --- | --- | --- |
| 1 | A/B | 7.61/12.01 | 7.74/11.19 | 6.73/11.05 | 1269.83/1059.41 |
| 2 | B/A | 7.83/6.51 | 7.53/5.93 | 6.97/6.37 | 1084.71/1373.09 |
| 3 | A/B | 6.41/6.60 | 6.71/6.23 | 6.15/6.43 | 661.30/886.00 |
| 4 | B/A | 8.04/13.29 | 7.87/11.96 | 7.24/12.30 | 1043.61/968.95 |
| 5 | A/B | 9.13/8.62 | 8.94/8.78 | 8.97/8.90 | 886.48/775.06 |
| 6 | B/A | 6.96/15.78 | 7.01/13.94 | 7.22/14.19 | 1000.32/1101.68 |
| 7 | A/B | 6.53/8.74 | 5.49/7.92 | 5.82/8.41 | 1201.56/828.19 |

Median paired candidate/base mean wall-time ratio was 1.327 (0.959–1.872), with higher candidate time in five of seven pairs. Dividing each pair's SQL ratio by its adjacent point-write ratio gave a median 1.020 (0.951–1.057). The adjacent candidate write also pays its normal record-stamping and storage costs. This ratio describes SQL's additional slowdown relative to ordinary writes under the same conditions.

For SQL, median per-pass mean wall time was 7.91/9.57 ms. The measured sync calls consumed 6.97/8.90 ms on average, or 89%/92% of wall time. Time outside sync was 0.906/0.836 ms, average CPU was 1,044/969 µs, and prepare p50 was 0.475/0.416 ms. Buffered file-write calls themselves averaged 0.074/0.071 ms per commit. Each warmed batch wrote 43,200/48,000 backend bytes on average (**+150 B per updated row**), using 11.47/12.64 write calls and exactly one sync on each build. Both proposed 4,669 B per commit and performed zero physical reads. The focused run confirms the extra page traffic and shows that sync time dominates the observed wall-time differences. These shared-host measurements cannot separate the extra pages' contribution to sync latency from other disk load. [All 28 focused observations](sql-control.jsonl)

```sh
python3 crates/flower-bench/entity/measure.py --sql-only --passes 7 --out sql-control.jsonl
```

### Read a form and save it

| Keys | Guard | Saved | False conflicts | Same-key conflicts | Useful saves/s | p50/p95/p99 ms | CPU µs/attempt | Patch B/attempt |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| distinct | ordinary | 96/96 | 0 | 0 | 154 | 4.85/12.32/24.13 | 257.8 | 229.9 |
| distinct | global | 12/96 | 84 | 0 | 24 | 5.16/9.24/10.76 | 176.7 | 237.9 |
| distinct | manual | 96/96 | 0 | 0 | 189 | 4.78/10.54/19.41 | 275.3 | 247.9 |
| distinct | entity | 96/96 | 0 | 0 | 211 | 4.09/8.07/20.52 | 184.1 | 272.9 |
| same | ordinary | 96/96 | 0 | 0 | 176 | 5.14/9.20/16.98 | 406.7 | 229.8 |
| same | global | 12/96 | 0 | 84 | 23 | 4.57/12.20/18.05 | 295.8 | 237.8 |
| same | manual | 12/96 | 0 | 84 | 34 | 3.12/5.65/10.78 | 242.6 | 168.1 |
| same | entity | 12/96 | 0 | 84 | 13 | 7.91/19.09/29.63 | 230.6 | 272.7 |

With the built-in guard, the successful hot-key saves took 4.94/15.25/15.25 ms at p50/p95/p99. The same-key conflicts took 7.91/19.09/29.63 ms. These timings include submitting a patch and durably advancing the apply position. The one-key guarded patch added **43 B/attempt** at this key size. Changing the body from 64 B to 8,192 B retained the same single-key comparison.

### Object size, population and number of open drafts

| Note B | Rows | Clients | Guard | Useful saves/s | p50/p95/p99 ms | CPU µs/attempt | redb write B/attempt | Compacted B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 64 | 64 | 1 | ordinary | 188 | 4.95/9.81/14.77 | 309.9 | 33088 | 69632 |
| 64 | 64 | 1 | entity | 205 | 4.17/7.14/10.86 | 170.1 | 33088 | 69632 |
| 64 | 2048 | 8 | ordinary | 143 | 5.91/14.98/16.50 | 263.5 | 41280 | 516096 |
| 64 | 2048 | 8 | entity | 205 | 4.16/8.98/13.51 | 254.0 | 41280 | 516096 |
| 8192 | 64 | 8 | ordinary | 157 | 5.99/10.97/18.24 | 324.2 | 33088 | 73728 |
| 8192 | 64 | 8 | entity | 207 | 4.09/8.42/14.41 | 268.8 | 33088 | 73728 |

### Eight concurrent native threads

| Keys | Guard | Saved/96 | Useful saves/s | Client p50/p95/p99 ms |
| --- | --- | --- | --- | --- |
| distinct | global | 12 | 27 | 20.01/42.45/60.07 |
| distinct | manual | 96 | 153 | 25.98/72.11/101.26 |
| distinct | entity | 96 | 241 | 16.06/32.05/42.10 |
| same | global | 12 | 25 | 21.58/43.28/55.37 |
| same | manual | 12 | 20 | 23.36/59.13/78.49 |
| same | entity | 12 | 29 | 19.90/37.13/46.00 |

### Allocation and storage counters

| Build | Guard | Read allocations | Prepare allocations | Prepare peak B | Distinct point reads in prepare (all tables) | Records | File writes/attempt | File reads/attempt |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| base | ordinary | 178 | 366 | 6602 | 6 | 1 | 9.0 | 0.0 |
| candidate | ordinary | 178 | 373 | 6754 | 6 | 1 | 9.0 | 0.0 |
| candidate | manual | 178 | 513 | 6935 | 9 | 2 | 9.4 | 0.0 |
| candidate | entity | 222 | 413 | 6831 | 6 | 1 | 9.0 | 0.0 |

The release probe `detached_form_counters` keeps 128 client buffers alive while issuing 128 authorized versioned reads on distinct keys. Each read certified exactly one record, with zero collection scans, index ranges or broad dependencies. Once each value and token had been copied to its preallocated client buffer, the synchronous engine thread retained zero net heap bytes over the warmed run. Query-cache entries, authorization-memo entries, database revision, backend reads, writes and syncs all stayed unchanged. A positive control enabled the 1 MiB query cache: another 128 forms over one warmed row added 128 hits on its single shared entry and retained zero additional native heap bytes. These counters cover detached point reads inside the native engine. An explicit live subscription has its own connection and server-side subscription state. Run `cargo test --locked --release -p flower-engine --test entity_guard_bench -- detached_form_counters --exact --ignored --nocapture`. [Counter observation](forms.jsonl)

The early prototype performed 380 allocations to prepare an ordinary save. The delivery build performed 373 and the baseline performed 366. The dedicated allocation diagnostic also measured complete saves, from admission to authoritative apply. An ordinary success made 1,061 allocations on base and 1,086 on the candidate. A guarded success made 1,155 allocations (peak 37,236 B), a guarded conflict made 1,044 (23,269 B), and a guarded replay made 151 (498 B). The corresponding manual success made 1,270 (41,445 B). These counts include the whole Flower invocation, allocator and storage path. [Allocation observations](controls.jsonl)

### Scoped saves with retained decisions

Each case submits 96 new scoped identities on parcel 0 through the delivery engine. The author handler binds the version, updates the note and debits a separate accounting row. A successful form reads a fresh version before its save. The conflict fixture keeps the draft preceding one competing write. The measured save starts at command construction and includes fingerprinting, preparation, durable authoritative apply and the receipt. Aggregate CPU and file counters also include refreshing successful forms. All reads hit the warm page cache. Each attempt synced once.

| Decision | Accepted/rejected | Charges | Save p50/p95/p99 ms | CPU µs/attempt | File write B/attempt | File writes/attempt | Proposal B/attempt |
| --- | --- | --- | --- | --- | --- | --- | --- |
| success | 96/0 | 96 | 4.00/4.10/7.77 | 144.1 | 44480 | 11.78 | 441.9 |
| conflict | 0/96 | 0 | 4.02/4.13/4.86 | 109.0 | 28267 | 7.82 | 440.0 |

After each run all 96 receipts replayed the exact decision with zero new proposal bytes. The net charge count remained 96 after replaying successful saves and zero after replaying rejected saves. The success fixture committed 247 useful saves/s, including the fresh reads. Values are medians of three release passes on the shared host. Reproduce with `cargo test --locked --release -p flower-engine --test entity_guard_bench -- scoped_edit_cost --exact --ignored --nocapture`. [Scoped observations](scoped.jsonl)

### Retained command replay

| Guard | p50/p95/p99 µs | CPU µs/replay | File writes/replay | Patch B/replay |
| --- | --- | --- | --- | --- |
| ordinary | 9.21/9.96/21.50 | 8.9 | 0.0 | 0 |
| entity | 8.67/17.12/34.75 | 9.0 | 0.0 | 0 |

Replay used the original scoped identity and validator after the first save had changed the row. The three early prototype runs, before rechecking the server-recorded row target, had a median p50 of 5.54 µs. The delivery build ran the additional authorization and its p50 was 8.67 µs. This measures a receipt already present at admission. A duplicate discovered during authoritative apply also requires leader-side readmission. The timing excludes that second route and its leadership check. These fixtures use an unrestricted collection on an authorized method. Applications with a row predicate will also pay for evaluating their predicate. [Historical prototype observations](prototype-replay.jsonl)

An intermediate review build added a domain-separated digest to bind a receipt to admission in the outer mutation. Three alternating release passes of `guarded_edit_cost` compared the published and reviewed binaries on this admission path. The pass medians for p50/p95/p99 were 5.96/7.17/27.46 µs on the published engine and 6.63/24.42/130.25 µs on the review build. All six runs applied zero writes and proposed zero bytes. Individual p50s ranged from 5.92 to 12.50 µs and 6.33 to 13.50 µs respectively while other builds ran on the host. The median difference is smaller than the within-build spread. Reproduce in each tree with `cargo test --locked --release -p flower-engine --test entity_guard_bench -- guarded_edit_cost --exact --ignored --nocapture`, using separate Cargo targets. [Paired replay observations](review-replay.jsonl)

### Physical redb layouts, 2,048 live rows

| Note B | Layout | LZ4 B (first row) | Point read p50/p95/p99 µs | Save p50/p95/p99 ms | CPU µs/save | redb write B/save | Leaf pages | Compacted B |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 64 | Legacy | 54 | 0.58/0.92/2.21 | 4.02/6.95/9.12 | 108.4 | 24896 | 47 | 229376 |
| 64 | Envelope | 54 | 0.54/0.88/1.04 | 4.88/8.81/13.94 | 117.5 | 24896 | 53 | 253952 |
| 64 | Separate | 54 | 0.96/1.62/8.67 | 4.07/11.79/16.98 | 204.6 | 33088 | 69 | 323584 |
| 8192 | Legacy | 4657 | 1.75/2.38/2.96 | 2.75/5.03/5.67 | 177.6 | 33088 | 2048 | 17043456 |
| 8192 | Envelope | 4657 | 1.79/2.38/2.75 | 2.64/5.74/10.69 | 184.2 | 33088 | 2048 | 17043456 |
| 8192 | Separate | 4657 | 2.33/5.12/13.42 | 4.02/7.74/12.53 | 216.8 | 41280 | 2070 | 17133568 |

The envelope adds exactly 12 stored bytes per live record. At 2,048 small rows the compacted file grew by 24,576 bytes (**12 B/row**), compared with 94,208 bytes (**46 B/row**) for the separate table. The larger envelope still fit the same large allocation per value at the tested 8 KiB shape. Compacting that database gave **0 incremental file B/row** for the envelope and **44 B/row** for the separate table. The separate table copied each record key and required a second point lookup and update. Median backend bytes per updated row in 32-row batches were 870/879/1,169 for the small records (legacy/envelope/separate), and 9,078/9,078/9,377 for the larger records. These are dataset-specific page costs. Application data close to a redb page boundary can have a larger jump.

Compared with the archived primary matrix, every non-timing storage, conflict and allocation counter in the 204 delivery observations matched. In the 33 extended controls only the candidate global-conflict allocation count differed, at 847 versus 834 in the original series.

The attached format keeps one table and makes row copies in snapshots and placement transfers carry their stamp together. A per-collection side table could avoid tracking completely ineligible collections, but would require coordinated activation for every writer plus explicit copy, deletion and restore coverage. Flower tracks all live collections once their database activates. It retains existing compressed rows until their first logical write. The HMAC key adds 32 secret bytes per activated database plus one metadata entry. Only the live record's last revision is retained.

### Chromium client, 64-byte note

| SDK build | Entity guard | Prepare p50/p95/p99 µs | IndexedDB enqueue p50/p95/p99 µs | Request B | Journal row JSON B |
| --- | --- | --- | --- | --- | --- |
| base | no | 3.12/6.25/6.25 | 400.00/1100.00/1500.00 | 189 | 751 |
| candidate | no | 3.12/6.25/6.25 | 400.00/700.00/800.00 | 189 | 751 |
| candidate | yes | 3.12/6.25/6.25 | 400.00/700.00/800.00 | 285 | 845 |


The 67-character validator added 96 UTF-8 bytes to the request and 94 bytes to the median serialized journal row. These Chromium measurements ran during the review builds on the same host. The measured median prepare latency occupied the same browser timing bucket in both builds. A user's network latency and JavaScript garbage collector timing will vary independently. [Browser samples](browser.jsonl)
