# Delivery transfer rehearsal results

The final optimized build’s December 3, 2026 rehearsal fenced delivery at `0/D568F10` and reconciled eight outstanding receipts. The standalone reader rebuilt 517 plans and 413 receipts. A separate SQL cross-check reproduced both digests across all 930 records. The old writer and late worker were fenced, and a PostgreSQL client accepted version 4 after Flower stopped. Reconciliation took 82.9 ms and command probes bounded interruption at 136.1–187.7 ms. [Optimized rehearsal report](evidence/pg17-optimized.json) · [Latency comparison](LATENCY.md)

The final build copied 512 plans in 16 batches over 171.4 ms (2,987/s). The reader-outage backlog began 74,688 WAL bytes behind, with 419,384 bytes retained. It recovered 128 changes in 94.0 ms (1,362/s). The largest copy batch carried 9,046 bytes. The connector reached 46,039,040 bytes of peak RSS and the Flower process reached 154,058,752 sampled bytes. At exit the export occupied 81,439 bytes and PostgreSQL staging occupied 417,792 bytes. [Measurements and environment](evidence/pg17-optimized.json)

## Original release rehearsal

On December 3, 2026 a single Flower node built from upstream main (`5d36f1d`) with this feature handed delivery authority back to PostgreSQL 17.12 at LSN `0/D56AB38`. The independent reader verified all 517 plan rows, and the recipient matched all 411 accepted commands and their latest business effects. A separate SQL client accepted the next command with Flower offline. [Machine-readable evidence](evidence/pg17-release.json)

## Reproduce

From the repository root, using the prerequisites in the [runbook](README.md), run

```sh
./examples/postgres-domain-transfer/rehearse.sh --output-dir /tmp/flower-rehearsal-1
cd examples/postgres-domain-transfer
uv run --python 3.13 --with-requirements requirements.txt python -m unittest discover -v
```

Choose a fresh output directory. It contains PostgreSQL and Flower logs, two logical exports and the JSON report. Each run allocates new PostgreSQL history, generation and position identifiers. The tests compare state within that run. The installer and failure injector use a disposable PostgreSQL superuser. The connector, worker, planner and application run with their own non-superuser logins.

## Acceptance evidence

| Criterion | Reproducible observation |
| --- | --- |
| Bootstrap under writes | Killed the connector immediately after its first 32-row copy commit. The incomplete generation refused reads. While the copy was blocked, status observed 456 retained WAL bytes and reported the generation ineligible. During the fresh snapshot, one transaction deleted an already-copied key, moved another key without resending its external TOAST field, updated values across the copy cursor and inserted a new row. The second snapshot started at `0/15E1498`. Comparing all 512 tuples in both directions at `0/15E1920` returned zero differences. The independent reader replayed the snapshot and planning increment files. |
| Atomic effects and redelivery | Killed the worker immediately after PostgreSQL committed and before it reported completion. Killed and restarted Flower from its original directory. Claim attempt 2 carried the original adoption and receipt. PostgreSQL counted one duplicate, zero new effects and the single receipt `arrived / parcel-crash / 1`. Version 3 deferred until 2 arrived. With inbound apply interrupted after commit, Flower had reached `0/1631D18` and the slot still confirmed `0/1620DA8`. Replay skipped the committed transaction. The pre-commit interruption preserved the old target position. |
| Recoverability and schema changes | Removed retained WAL on the server and observed `wal_removed`. Introduced an incompatible column, then removed a publication member, committed a write and restored membership. The connector reported history or schema failure, refused to apply and hid partial generations. The final rebuild matched all 512 source tuples at `0/D06A6E8`. |
| Verified handback under traffic | Kept delivery and planning clients active, held a real worker claim and stopped the operator after fencing Flower. On resume, PostgreSQL reconciled 6 outstanding receipts. The old writer accepted 5 new commands before the fence and refused 7 afterwards. The planner made 18 background commits and replaced a plan key after the fence while keeping the row count constant. The file retained the original key, and the live exit table retained the replacement. Every accepted retry kept its version. The late worker was refused. With Flower stopped, PostgreSQL accepted `after-stop / parcel-crash / 4`. Its receipt survived deletion of the plan. |

The plan hash at the fence was `5e87e0e2041bb014984903e4ab0b89dfb810c9b63dab7c08c178b4c3c9438099`. A standalone copy of `logical.py` loaded the 928-record artifact into a fresh database and reproduced that hash. It also compared all 411 receipt tuples, in bytewise command order, with the frozen recipient ledger. The SHA-256 of those rows was `43abf2f228cc592e756cd192aa2e8bcdb717d0bbae80b670c5ca8c11e01db191`. The file commit digest was `ae15c34eadc313ddf82439d0121a010d8df5b3792f1f3106f0d4b1bf848b5e62`. The current reader also loaded the previous release rehearsal's 928-record artifact. All 517 plans and 411 receipts matched the original file field for field. Its original commit digest was `7baeda0916b8203cbf7e3d815b485af91da880bb8f6e363424afd1c6031a88f8`. [Logical format](FORMAT.md)

## Additional regressions

* A gateway returned a transient HTTP error with a stale-lease message after a settlement. The continuous worker waited for the outstanding lease and resumed polling. A missing batch route switched it to individual settlement on the next poll.
* The independent reader rejected a validly checksummed file claiming the current boundary with contradictory rows and receipts. Reordering the same records succeeded. On a case-insensitive filesystem, two writers using different spellings of a single filename also contended for the same export.
* PostgreSQL application triggers changed, renamed and recycled plan keys and seeded a plan after TRUNCATE. Both the live plan and its exit projection agreed. A replica-session table rewrite and a metadata-only default replacement after handback also updated the independent projection. The planner can switch to the exit table entirely through PostgreSQL. Repeating setup after that switch refused to restore the stale source writer and preserved new plans written directly to the exit table.
* A recipient released a real claim with a delay. An empty poll during the delay kept the drain open until the queue had zero pending and claimed items, without dead letters. The release rehearsal repeats this check before the outage measurements.

* Two real Flower deployments read the same primary. After the first one enabled delivery and lost its reply, the second refused to resume its adoption. PostgreSQL also stayed open when the preparation reply was lost before fencing. A second database tests a connection rerouted just before the authority update.
* PostgreSQL applied a table rewrite in a replica session with the same final column type. The DDL guard caught the value change and required a fresh snapshot. A separate replication client advanced the slot between preflight and replication startup. The consumer detected history loss before applying or confirming a later commit.
* Repeating the same snapshot batch preserves its plan rows. A contradictory duplicate aborts the whole batch. Two exporter processes killed before publication reused the same partial file. An exact reader retry checked every byte of the file and preserved the original PostgreSQL row versions.
* The independent reader rejected a floating-point destination for a signed bigint above 2^53 and refused a trigger that dropped a deleted plan's receipt. The handback tests also exercise altered destination schemas, row filtering, suppressed receipts and a changed authority gate. Repeating setup with a lost control record or control table refuses to reinitialize the PostgreSQL writer. A different caller-supplied SQL collation preserves distinct command and delivery identities.
* On the numeric-key integration engine, upgraded a running single-node installation from `5d52ead` using the [documented procedure](README.md#upgrade-an-installed-domain). The old guest accepted a version-2 decision while the recipient was offline. The new guest on the same deployment preserved the adoption and both receipts through an epoch rebuild. The updated worker applied the outstanding event once. PostgreSQL returned the two original receipts after handback and accepted version 3 after Flower stopped.
* Adoption refuses a different source database before closing its writer or importing any receipt. The rehearsal loses the successful Flower enable reply, accepts a Flower command in the resulting interval, and resumes the same adoption. A PostgreSQL recipient rejects an event tagged for a different adoption.
* Tests interrupt between slot export and target initialization, commit a `TRUNCATE` before the snapshot reader takes its lock, and connect to a different PostgreSQL cluster. They exercise origin-tagged planning updates, unchanged TOAST and multibyte text with a non-UTF-8 client setting.
* A PostgreSQL test commits a plan update and insertion immediately before the final table lock under an inherited `REPEATABLE READ` default. Both reach the exit table. Another holds an ordinary route update open during a delivery command and verifies that the key stays visible. Replica-mode writes and truncation also update the exit table.
* The portable reader holds a repeatable-read transaction across complete, identical and interrupted replacement imports. A reader that saw a ready generation retains that full view. A partial replacement never becomes ready. Export and import can be retried after increasing a small storage budget.

## Operational measurements

The table below records the original release rehearsal. A subsequent paired comparison traces durable commit time and measures the continuous connector and batched worker on the same workload. [Latency attribution and results](LATENCY.md)

Apple M4, 10 logical CPUs, 16 GiB RAM, macOS 27.0.1 arm64, local APFS. PostgreSQL 17.12, 64 MB slot retention, Rust 1.99.1 release host and Wasm guest, CPython 3.13.15, psycopg2-binary 2.9.11, libpq 17.6. See the JSON report for executable hashes. One PostgreSQL primary, one Flower member and one application writer. The operator login inherits repeatable read and asynchronous commit. The worker and application logins also inherit asynchronous commit. The transfer explicitly enforces its required snapshots and durability. The source includes nullable text, an 8 KiB external text value, key movement, deletion and exact signed bigint values.

| Measurement | Observed |
| --- | ---: |
| Snapshot copy | 512 rows in 16 batches, 108.7 ms, 4,711 rows/s |
| Live transaction and marker | 5 changes, 1,008 bytes initial WAL lag, 15.6 ms |
| Catch-up following reader outage | 128 changes, 17 transactions including the marker, 75,416 bytes initial WAL lag, 95.8 ms, 1,336 changes/s |
| WAL retained at start of backlog drain | 420,112 bytes |
| Largest copy payload / total staged plan fields | 9,046 / 22,649 bytes |
| Bootstrap connector / coordinator peak RSS | 35,766,272 / 42,352,640 bytes |
| Flower peak RSS sampled every 100 ms | 151,060,480 bytes |
| Two 100-event backlogs drained after the recipient stopped | 453 ms and 451 ms |
| Frozen export / physical PostgreSQL staging at exit | 81,299 / 409,600 bytes |
| Frozen export, independent import, checks and recipient reconciliation | 57.8 ms |
| PostgreSQL time from fence request to local gate update | 117.4 ms |
| Actual unavailability bounded by command probes | 83.1–125.0 ms |

| Connector | Timed writes | p95 | p99 |
| --- | ---: | ---: | ---: |
| Disabled | 200 | 7.03 ms | 10.84 ms |
| Enabled | 200 | 11.94 ms | 15.12 ms |

One separate run on the numeric-key integration engine restored 165 plans and 87 command receipts under the same logical profile. With Flower offline, PostgreSQL accepted the next confirmation in version 4.

Four closed-loop rounds issued distinct confirmations of the same delivery, in disabled/enabled/enabled/disabled order. Both arms used the production mutation, receipt write and transactional enqueue. The enabled arm ran inbound catch-up and a recipient with a persistent database connection. A separate planner wrote throughout. Each round drained its backlog before the next one.

Percentiles use nearest-rank client wall times from one local run. The bootstrap measure includes the deterministic traffic barrier. WAL distances include other activity in the database cluster. Staging size includes tables, indexes and TOAST. RSS excludes other processes and the OS page cache. PostgreSQL records the fence request and the gate update inside their respective transactions. Final comparisons and the commit can extend past the latter timestamp. The command probes bound client-visible unavailability, including the forced operator interruption. Larger datasets, remote connections and multiple Flower members require separate measurements.

### WAL for unchanged plans

Across three trials on identical 30,000-row tables, the earlier upsert generated 30,000 WAL records (1,620,000 bytes) per run while checking conflicts. The final merge generated zero. Both statements left the values unchanged. Reproduce in a scratch PostgreSQL 17 database with ordinary logged tables and autocommit. The full cutover also installs the artifact, checks the final sets and commits the authority change.

```sql
CREATE TABLE source_plan(id text COLLATE "C" PRIMARY KEY, route text, stops bigint);
CREATE TABLE exit_plan(LIKE source_plan INCLUDING ALL);
INSERT INTO source_plan SELECT i::text,'west',i FROM generate_series(1,30000) i;
INSERT INTO exit_plan SELECT * FROM source_plan;

EXPLAIN (ANALYZE, WAL, TIMING OFF)
INSERT INTO exit_plan AS e SELECT * FROM source_plan
ON CONFLICT(id) DO UPDATE SET route=EXCLUDED.route, stops=EXCLUDED.stops
WHERE (e.route,e.stops) IS DISTINCT FROM (EXCLUDED.route,EXCLUDED.stops);

EXPLAIN (ANALYZE, WAL, TIMING OFF)
MERGE INTO exit_plan e USING source_plan p ON e.id=p.id
WHEN MATCHED AND (e.route,e.stops) IS DISTINCT FROM (p.route,p.stops)
    THEN UPDATE SET route=p.route, stops=p.stops
WHEN NOT MATCHED BY TARGET THEN INSERT VALUES(p.id,p.route,p.stops)
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

## Repository checks

The original release passed 32 Python regressions with resource warnings enabled. The optimized connector passed 44. Workspace Rust formatting, Clippy, release selection, six release-script tests and dry runs of all 14 production packages passed. The guest is a non-publishable example. The dedicated GitHub workflow builds the checksummed PostgreSQL 17.12 release, runs the process rehearsal and regression suite, and preserves their evidence.

```sh
export RUSTUP_TOOLCHAIN=1.99.1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --features flower-client/replica,flower-client/conformance -- -D warnings
RUST_TEST_THREADS=2 cargo test --locked --workspace --no-fail-fast --features flower-client/replica,flower-client/conformance,flower-backup/s3
```

The workspace tests and isolated doctest rerun recorded 1,576 passes, 2 failures and 25 ignored tests. Both failures reproduced on a clean checkout of upstream `5d36f1d` on this Mac. The native TLS verifier rejected the localhost certificate in `https_with_a_ca_file_negotiates_http2`, and the TLS cluster in `members_speak_tls_on_both_ports_through_forwarding_and_a_leader_kill` timed out becoming ready. Both test fixtures and their transport code match upstream. PR #4 contains the short-lived localhost test certificates. On the numeric-key integration with that fix (`4f53021`), both exact tests passed on the same Mac. HTTP/2 negotiation took 0.05 s and the leader-kill test took 19.59 s. Seven doctest targets initially saw stale crate metadata in a shared build directory and all passed when rerun in isolation. [TLS fixture fix](https://github.com/ipsomachina/flower/pull/4)
