# Multi-group source-loss exercise

Run from the repository root with Python 3.9+ and the Flower Rust toolchain.
The drills create their own temporary directories, ephemeral loopback
addresses and random credentials. The workspace's `external-transactions`
Rust guest supplies additions, document writes, deletions and queries.

```sh
cargo build --locked --release -p cargo-flower
cargo build --locked --release --target wasm32-unknown-unknown -p external-transactions
server="${CARGO_TARGET_DIR:-target}/release/cargo-flower"
guest="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/external_transactions.wasm"
python3 crates/flower-bench/recovery/drill.py --server "$server" --guest "$guest" --out drill.json
```

The drill starts a three-voter root, a three-voter data group and a data group
on voters 2 and 3. Two clients race to publish one named point. A transfer
debits 17 from 100 and credits 17 to the other group. A one-shot HTTP relay
receives the server's reply and closes the client connection before delivering
it. A document write and an accidental deletion follow. The exercise also
moves the second partition, publishes its new placement, makes a second full
base, then confirms a later transfer outside the requested cuts. The source
processes are killed and their directories deleted before planning.

Each target gets a fresh plan, addresses, identities and member processes.
The operator verifies the archive, installs the plan and starts the cluster.
Public calls inspect the root-only database, physical placement via the
catalog, both balances and the exact affected document text. Old scoped IDs from retry epochs and sessions must produce
`wrong_history`, and every group must expose a new replication incarnation
through the public sync API. The retry with a plain idempotency key has
to return the two original balances with a duplicate indication. A distinct
transfer must commit. The members are then stopped and restarted from disk,
a voter is lost, and it rejoins after a new transfer. Elapsed times in the
drill include deliberate failure injections, verification and consecutive
restores of the same source loss. Use `--named-only` for the named milestone.

To exercise external effects, build the existing tasks guest and run a second
three-member drill. It restores an already delivered queue item, a claim and
a pending timer. A separate SQLite sink keeps its delivery idempotency key
across the source loss. The old queue claim must be refused and the timer
must emit its own item exactly once.

```sh
cargo build --locked --release --target wasm32-unknown-unknown -p flower-guest-test
tasks="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/flower_guest_test.wasm"
python3 crates/flower-bench/recovery/effects.py --server "$server" --guest "$guest" --task-guest "$tasks"
```

## Fixed-work runs

```sh
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" --groups 0 --count 36 --rate 12
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" --groups 0 --count 36 --rate 12 --legacy-backup
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" --groups 2 --count 36 --rate 12
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" --groups 2 --count 36 --rate 12 --legacy-backup
```

Zero data groups places two databases on a one-member root. Two or eight data
groups share three server processes. Even-numbered groups have three voters.
Odd-numbered groups have voters 2 and 3. Each group receives one guest and an
equal share of the round-robin local additions. Every transfer uses the first
two databases. One iteration sends one addition, one fresh read, one transfer
and, every fourth iteration, establishes a watch through its first snapshot.
Durability is Flower's default fsync policy. A fixed schedule, a serial client
and measured dispatch lateness expose offered load the server cannot keep up
with. Comparisons must keep iteration count, rate, guest hash, group layout
and durability equal.

`--legacy-backup` enables the existing per-group backup drivers with a 250 ms
archive interval. The root base, and on the one-group run its offline restore
and public follow-up read, are checked. `--archive-interval-ms 250` instead
enables the explicit multi-group contract and runs a separate collector
during the same writes. Use `--capture-idle` for exactly the same server
configuration and fsync-enabled backup store with the collector stopped.
Set `--base-ms` for the coordinated base cadence. To measure a full base
under traffic, pass `--capture-idle --online-base`. The client launches a
separate named capture one third of the way through the workload and
counts writes acknowledged during its execution.
`--storage-outage` atomically exchanges the test store directory with a regular file
for the middle third of offered operations. New object creation must fail while
the exchange is in effect. The original directory is restored on completion or
error. This exercise requires rename exchange on macOS or Linux. The run
polls the archive until a new token covers every participant position of the
last transfer acknowledged during the outage. The collector must survive.

Each report includes the binary identities, operation counts, latency
percentiles and useful calls per second. Public
metrics from every hosting voter include writer batches and writes, cache and watch evaluations, quorum rounds, retention and purge work. The CPU, I/O and sampled aggregate resident memory cover the workload window on macOS and
Linux. The verifier and installer use an isolated temporary directory for
sampled scratch usage, destination staging and kernel RSS. Capture pin hold times
measure time holding the per-group engine mutex to pin a read view. Offline
phase timings break down validation, transfer from the object store,
installation and replay. The active run kills and waits for the collector before killing the source, so a
publication cannot advance the measured cut after source loss. It records
collector shutdown separately. An unexpected collector exit invalidates the run.
Fresh members verify both sides of the last retained transfer and its retry.
The RTO ends at the first new publicly confirmed transfer.
`recovered_transfer_ack_age_ms` is measured on the workload client's
monotonic clock. `age_ms` in the archive status describes the collector's
coverage independently. A sample with zero recovered transfers has no last
transfer acknowledgement time. The later
`last_recovered_write` and `lost_confirmed_write_ids` fields inspect each
local counter on the restored cluster, independently of transaction balance.
`sampled_unarchived_entries` compares the last sampled live applied index
with the recovered vector per group, measured in Raft entries.

Run multiple alternating pairs on an idle machine with a machine-wide
exclusive benchmark reservation. Preserve raw JSON (via `--out`), commands,
compiler, both commit SHAs and load observations. Separate the SHA of the
unchanged harness from that of the server binary supplied to it.

The measured continuous runs used 48 iterations. These commands exercise
the same two layouts, seal cadence, store outage, full-base overlap and
saturation rates as the release measurement:

```sh
for groups in 2 8; do
  for rate in 4 12 40; do
    python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" \
      --groups "$groups" --count 48 --rate "$rate" --archive-interval-ms 250
  done
  python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" \
    --groups "$groups" --count 48 --rate 12 --capture-idle
  python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" \
    --groups "$groups" --count 48 --rate 12 --capture-idle --online-base
done
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" \
  --groups 2 --count 48 --rate 12 --archive-interval-ms 250 --storage-outage
python3 crates/flower-bench/recovery/exercise.py --server "$server" --guest "$guest" \
  --groups 2 --count 48 --rate 12 --archive-interval-ms 1000
```

The acceptance variant below starts from a second full base with no
intervening operator tick. It restores to both sides of the destructive
entry using the preceding base and the bridge covered by the new seal.

```sh
python3 crates/flower-bench/recovery/two_bases.py --server "$server" --guest "$guest"
python3 crates/flower-bench/recovery/two_bases.py --server "$server" --guest "$guest" --wait-for-collection
```

With `--wait-for-collection`, the exercise waits 65 seconds after the deletion without issuing another application write, allowing the transaction resolver to run its periodic collection. The exercise requires the archived `g0` timeline to show a `collect` entry between the deletion and the second base. It emits that entry's index with both restored targets. Each JSON line records the document and audit queries, both public balance reads before and after the duplicate retry, the new transfer's receipt, and both final balance reads. The option also works with `--local-s3`. Pass `--legacy-planner PATH` to issue the before-deletion plan with the version 1 executable at `11a77b7` and verify its original vector with the current CLI.

## Target and failure exercises

- `two_bases.py` creates two full bases around a transfer, a legitimate document write and a deletion. With no intervening manual tick, it uses the second publication's previous-base route to restore both sides of the deletion on separate three-member replacements.
- `split_receipt.py` drops a transfer reply, then moves its databases together and apart on live and restored clusters. It checks old coordinator quorum loss, a fresh write whose ownership history was fully restored, and a new confirmed transfer after moving the first database. The legacy cases upgrade all three source processes on their existing disks, reject ambiguous increments and use an earlier point after source loss. Run `python3 crates/flower-bench/recovery/split_receipt.py --server "$server" --guest "$guest" --legacy-server "$historical"`, where `historical` is the release executable at `11a77b7`. Omit that option to exercise only current sources.
- `transitions.py` restores the prefixes immediately before and through a durable 2PC decision and a partition cutover. It checks balances, routing, epoch, retry and a fresh transfer.
- `lifecycle.py` restores before, during and after a data group's lifetime.
- `rotation.py` plans by RFC 3339 civil time, verifies a sealed plan after rotation and bounded resealing, and resumes an install.
- `coverage.py` removes or truncates components in its test archive. Supply `--legacy-server` for a voter predating recovery, or `--v1-server` for a fleet with an active protocol v1 writer (delivered revision `11a77b7`). The latter creates a signed v1 generation, refuses its first new increment on the old leader and with the old voter under a new leader, then extends it after upgrading the final voter. Add `--mixed-only` to run just these selected upgrade scenarios.
- `enospc.py` requires a disposable, mounted filesystem of at most 128 MiB. It fills that volume, checks the ENOSPC refusal, frees its own filler and boots the member from the same plan. See the operations guide for the disk-image commands.

Each script accepts `--help`. The built guides describe the archive contract and show commands for offline planning and commissioning.

## S3 source-loss drill

The two-base drill can start an isolated S3 HTTP service on a random loopback port. The operator CLI and all three source processes use the same test bucket and URL prefix with per-group stores. After the source directories are destroyed, each selector runs offline planning and full verification, installs three replacements, retries the original transfer and commits a new one. The harness also lists root and both group prefixes over S3. Install Moto in a temporary Python environment for this mode.

```sh
uv venv --python 3.13 ../moto-env
uv pip install --python ../moto-env/bin/python 'moto[server]==5.2.6'
../moto-env/bin/python crates/flower-bench/recovery/two_bases.py --server "$server" --guest "$guest" --local-s3
```

Use the portable pair runner for the inactive workload. Supply release
executables and the same Rust guest on both sides. A/A sets `candidate` to
the baseline executable. A/B supplies the previously built candidate. The
runner creates new result, log and host-sample files for each pass and refuses
an existing result path. Each pair visits both server layouts with legacy
backup off and on. Successive pairs alternate A/B and B/A. Use the same
reservation file for any other heavy benchmark on this machine.

```sh
python3 crates/flower-bench/recovery/paired.py --baseline "$baseline" --candidate "$candidate" \
  --guest "$guest" --out "$results" --label quietrepair --pairs 6 --quiet \
  --lock /tmp/flower-chantier-4-5-bench.lock --reservation /tmp/flower-chantier4-bench-window
```

The example offers 12 iterations per second with 72 iterations per launch.
The optional quiet filter polls the host and retains both rejected observations
and their replacements. Each host record includes summed external CPU, the
busiest other process and the CPU used by other Flower binaries and compilers.
Process CPU is expressed as a percentage of one logical core. Launch waits
for values below 170%, 40% and 4% respectively. A sampled total of 200% or
other Flower/compiler CPU of 12% triggers a rerun, up to `--noise-retries`
times. Retained observations crossing either threshold carry that flag in
the host data.

The [measured release report](results/report.md) includes the host, revisions,
faults, archive lag, first successful transaction and per-stage tables.
[Individual observations](results/observations.jsonl) include rejected quiet
reruns and their host samples.

## Replay length

Compare a named base with two incremental targets from the same archive. The
source is deleted before planning. Each target starts three new members,
checks both balances, retries the original transfer and commits a new one.
Elapsed recovery time is measured from each plan start. Run with two and
eight data groups under the same benchmark reservation.

```sh
python3 crates/flower-bench/recovery/replay_cost.py --server "$server" --guest "$guest" --groups 2 --out replay-2.json
python3 crates/flower-bench/recovery/replay_cost.py --server "$server" --guest "$guest" --groups 8 --out replay-8.json
```

## Source-loss validation

To check a source restored from inconsistent voter backups, the following drill rolls one data group back behind its archived writes. A new named base must refuse the regression and keep the latest certified point.

```sh
python3 crates/flower-bench/recovery/volume_rollback.py --server "$server" --guest "$guest"
```

The [release review](results/review.md) and its [machine-readable results](results/review.json) record the current recovery paths, fault exercises and public API receipts.

The source-loss drill deletes the source directories and restores the selected cut into three fresh member processes. The two-base exercise reads both account balances separately through the public API. The lost-reply retry returns the original receipt and leaves both balances at 83 and 17. A new transfer changes them to 81 and 19. The audit entry is present on both sides of the deletion. The document query returns its original contents before the deletion and null once the deletion is included.

The [original acceptance results](results/acceptance.json) include the observed positions, public responses, replicated decision and partition cutover, storage interruption, key rotation, interrupted replacement, and the forward compatibility check for an older sealed plan. They also include the same two-base drill over a signed local S3 service, with a periodic receipt collection following the deletion. The combined SQL exercise checks the same retry guarantee across set writes on two groups and reconnects two LEFT JOIN watches.

The [current release benchmarks](results/benchmark-review.md) cover inactive costs, continuous collection and recovery latency. The [historical measurement tables](results/report.md) preserve the baseline and per-stage results. Each report identifies the measured binary.
