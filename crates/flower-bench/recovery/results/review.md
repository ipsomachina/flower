# Multi-group recovery review

The operator selects a named point, a certified UTC instant, an inclusive group position, or the latest recoverable token. Flower restores root and the data groups into a fresh deployment. A transaction becomes effective at its coordinator’s durable decision. A partition changes owner when root applies its cutover to Activating. The planner uses authenticated group histories and preserves whole Raft batches.

## Release acceptance

Runtime `4717d098ac891cd168b720bb5cade5c81385c284` was built in release mode. The primary exercise used a signed S3 service on loopback with root and two data groups, including a group on a voter subset. A relay dropped the original transfer response after the server committed. The source directories were deleted before either replacement was planned. Each row below used three fresh processes. Account reads entered through different members.

| Requested target | Document | Legitimate audit write | Before retry | After the same key | After a new transfer |
|---|---|---|---|---|---|
| Before deletion at g0@13 | Original content | Present | 83 / 17 | 83 / 17, duplicate | 81 / 19 |
| Through deletion at g0@13 | Absent | Present | 83 / 17 | 83 / 17, duplicate | 81 / 19 |

The confirmed source transfer and both retries returned the same two amounts. The fresh transfers each returned HTTP 200. The [machine-readable review results](review.json) include the group vectors and the receipts.

## Recovery, retention and monitoring

| Fault or boundary | Observed result |
|---|---|
| A data group's original voter volumes return at an earlier index | A new full base reports the group and both indices. The latest certified token remains available. |
| A backup stalls after uploading a view and orphan collection runs | The published manifest can still restore the uploaded data after the interrupted request resumes. A superseded or incorrect key cannot remove active data. |
| A wider pre-upgrade segment overlaps the only authenticated range after Raft compaction | The reader finds the authenticated range, and automatic collection preserves it. A retirement pass with no superseded key versions performs no inventory requests. |
| A second restoration follows collection and local reuse of a distributed key | Finalization discards the obsolete inherited receipt after checking the coordinator and preserves the current result. An abort tombstone from a delayed prepare can outlive its coordinator. A commit still requires coordinator evidence. |
| A live status probe crosses the maximum recovery age | The CLI reports a per-group probe failure and exits with the age alarm. UTC diagnostics classify candidate tokens using their stated clock uncertainty. |
| The continuous collector exits before source loss | The benchmark rejects the run. Successful measurements stop the collector at the source-loss boundary and verify the recovered operation through the public API. |

The process exercises also checked three-member restart, named and sliced recovery over signed S3, collection during key rotation, the four decision and ownership boundaries, retired coordinators and all four placement retry routes. Two SQL watches were reconnected after source loss. Their results matched the restored LEFT JOIN queries, the retry returned both original row counts, and a fresh DELETE committed. The [release evidence](review.json) records the returned values, native test names and tested revisions.

## Operator and storage regressions

| Scenario | Verified outcome |
|---|---|
| An operator retries a named point after a lost response | A sealed name binding identifies the slot and exact manifest. An unrelated damaged slot leaves that point accessible. A missing or reused bound slot cannot move its name to a later cut. |
| Two planners use the same local filename | One locator and one remote plan are published. An occupied filename preserves the original and creates no remote object. A delayed or uncertain publication can be checked using its reserved locator. |
| Uncertain time or ambiguous replacement input | An entry beyond the archive and a sub-millisecond instant are rejected. An undeclared UTC error bound cannot satisfy a recovery-age alarm. Duplicate voter IDs are rejected before materialization. |
| Interrupted or concurrent historical backup maintenance | Expiration and bounded resealing coordinate on each source manifest. A successor remains restorable after an interrupted cleanup. A manifest-only base can rotate, and an incorrect or superseded KEK leaves escrow unchanged. |
| Restart of a previously opened replacement | A missing or foreign local voter image keeps HTTP and scheduled work closed. Resuming an interrupted member install preserves files outside its private staging tree. |
| A partition moves again immediately after recovery | A cut before cutover retains source authority and permits the next move to the same destination. A source already thawed during abort also accepts the new move. |
| Group retirement follows an unkeyed commit | The sealed group keeps its coordinator until replicated collection. After source loss a new replacement replays the original keyed transfer and confirms a fresh transfer. |
| An ordinary key is reused after collection and a router clock rolls back | The historical coordinator's replicated binding identifies the current transaction. The first outcome was [1,1], the next was [2,2], and the retry returned [2,2] without another debit. |

The archive collector shares its S3 connection pool across group prefixes and the watch loop reuses its HTTP client. For overlapping surveys the collector tracks five transaction phases per side with bounded per-phase state. A 16 MiB budget bounds the retained identities and phase records. The dependency check matched the pairwise oracle on 27,000 three-event schedules. Live keyed lookup walks the retained placement history once. The performance tables below identify the revision used for each measurement.

The local SQL integration restored a distributed UPDATE and DELETE, reconnected two LEFT JOIN watches and returned the original row counts [2,2] on retry. A new DELETE affected two rows. The [machine-readable results](review.json) identify the exact integration build.

## Findings and regression coverage

| Finding | Changed behavior and evidence |
|---|---|
| Retained Raft entries and archived entries each covered only part of a gap | The collector joins contiguous ranges from the same incarnation. The reconstructed bytes match the control with the entire range retained. |
| A concurrent upload could reseal the same digest under the same object name | Conditional creation preserves the winning object on retries. The local and S3 tests include single PUT, multipart promotion, and a lost upload acknowledgement. |
| Key retirement could pass an upload that had already sealed with the old DEK | A store-visible intent spans a complete backup operation. Retirement closes superseded versions, checks outstanding writes and then inventories stored objects. Delayed historical views, unpublished manifests, distributed appends and stale escrow copies were exercised. An abandoned intent can be reclaimed offline after the writers have stopped. The CLI refused an invalid request and preserved unrelated objects. |
| Recovery could start with a different operation’s or voter’s Raft journal | An installed member checks the durable journal binding before replay. A prior unbound journal requires a matching snapshot and the original intact voter volume. A compatible restart and the foreign journal case were exercised with real processes. |
| SIGKILL after the founder persisted genesis left all candidates disabled | The founder can resume its initial election and waits for a quorum before opening. The process test killed it at the durable boundary and recovered a three-process deployment. |
| Rejected or repeated Raft proposals could appear as decision or cutover boundaries | Offline timeline and slicing use native apply results. Targeted tests included a stale batch, an unknown transaction, repeated decisions, same-batch catalog retries and a repeated freeze. |
| UTC selection overlooked a later observation starting earlier than the previous survey’s finish | An interval that exceeds the collectors’ clock uncertainties returns an ambiguity diagnostic. Explicit tokens remain usable. |
| A damaged current base hid a recoverable token and an issued slice could be reinterpreted at installation | Plans bind the reconstruction route and all group positions. Slot 3 survived corruption via its preceding base. Damaging both routes moved the latest usable token to slot 2. Neither already-issued plan switched routes. Repeating the named request found its original token with the source stopped. A sliced version 1 locator also resolved to its original three-group vector. |
| Moving databases could change the transaction protocol and lose the original idempotence receipt | The four split/merge exercises retained the original revision, position and balances (−7 / +7). The two earlier sources had already executed twice (−14 / +14). After upgrade, the collector refused to certify those conflicting increments and the earlier points remained available. A new transaction on the replacement survived another move. Losing its former coordinator quorum produced HTTP 503 with unchanged balances. Restoring quorum returned the original receipt and a fresh transfer reached −16 / +16. |
| Group retirement could erase the last evidence needed for a moved transaction’s retry | The root reserves the removal, the group checks its retained keys and outstanding work, and root commits the UID and terminal position. Retiring a group with a retained receipt was refused. An empty group was removed and its proof survived recovery. A cut during an unfinished removal reopens the active group in the replacement. |
| A recovery-aware v1 producer could still bypass v2 writer fences | A v2 collector reads existing v1 records offline, then attests the live fleet before its first extension. The mixed-fleet check refused an old leader, an old voter, and an incompatible learner before log replication. |

### Decision and ownership boundaries

| Cut | Root / g0 / g1 | Account balances | Owner of bank1 |
|---|---|---|---|
| before decision | 12 / 8 / 6 | 100 / 0 | g1, epoch 1 |
| after decision | 12 / 9 / 6 | 83 / 17 | g1, epoch 1 |
| before cutover | 15 / 17 / 8 | 83 / 17 | g1, epoch 1 |
| after cutover | 16 / 17 / 8 | 83 / 17 | g0, epoch 2 |

Each replacement served fresh reads, checked the owner and epoch, and committed a new transfer. The disk-full, client-device, timer and queue records from earlier revisions are preserved in the [original acceptance results](acceptance.json). The transaction/placement and archive drills above exercise the paths changed by this review.

## Availability and compatibility

An unproved historical group removal can leave too little evidence to identify a live caller key. A plan or transaction that depends on that missing history reports a refusal. Recover an earlier certified target retaining that group, or reestablish its quorum when the group still exists. Moved keys whose older epochs were already certified by a restore can continue through the remaining healthy owners. External actions that already took place still require application-level reconciliation.

The backup store must preserve the empty key-use and retirement objects as well as ciphertext. Upgrade all writers before overlapping key retirement with backup, distribute one authoritative escrow per group and drain outstanding requests before reclaiming abandoned intents. Each protected publication creates an intent, checks the version fence and releases the intent after confirmation. A named base also persists its name binding. Expiring or resealing a historical manifest uses a separate reservation. The stored per-operation counts are independent of wall-clock benchmark results.

## Reproduction

The commands below are the release build and the source-loss exercise. They take the path to the project's compiled external-transactions Rust guest and the version 1 planner at `11a77b7`. The recovery harness README describes the signed S3 fixture and the additional targeted fault drills.

```sh
cargo build --locked --offline --release -p cargo-flower
python3 crates/flower-bench/recovery/two_bases.py --server "$server" --guest "$guest" --local-s3 --legacy-planner "$historical"
```

The [release benchmark results](benchmark-review.md) and [raw release observations](benchmark-review.jsonl) cover the runtime tested above. The [historical performance tables](report.md) and [original observations](observations.jsonl) preserve the baseline and per-stage measurements at their original revisions.

## Revisions

| Stage | Commit |
|---|---|
| upstream/main base | `5d36f1dde0d599d875c77dbecb558f7f3f9554a7` |
| Recovery contract | `72eb364d5194a204312002aaaa9ed1bbb6d9aceb` |
| Named point | `c0da42360095fd0e08c6ce6fba0b99e81d16410e` |
| Continuous archive and prefix selection | `fc3ff42ec66da5a74842e13a0c55a45a784b3b71` |
| Operator recovery | `0cda0769ed1aaeda7a39b9f6caafcca2155f168a` |
| Earlier integrated acceptance | `348cc242bc710e19e677590ba3d0b05e37e13f44` |
| Reviewed runtime | `4717d098ac891cd168b720bb5cade5c81385c284` |
