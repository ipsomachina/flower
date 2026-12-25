# Adopt and return the “mark delivered” operation

PostgreSQL continues to accept route planning changes. Flower imports the plans and takes over one command. A dispatcher supplies a stable command ID when confirming a delivery. The response identifies the delivery, the command and its resulting version. The command ledger also covers deliveries whose plans have since been deleted.

## Rehearse on a workstation

Use Linux or macOS with Rustup, a C/C++ toolchain, Clang, the libpq development headers, `pg_config` on PATH and the **PostgreSQL 17.12 server binaries**. Run as an ordinary user able to start a local postmaster. The script starts a private UTF-8 PostgreSQL cluster on a Unix socket and a single-member Flower node on loopback. It creates fresh temporary data directories and stops both processes on exit. Set `PG_BINDIR` if the server binaries are elsewhere. When using a custom PostgreSQL prefix, add its `bin` directory to PATH, `lib/pkgconfig` to PKG_CONFIG_PATH and `lib` to the dynamic library search path. For systems whose package manager has moved on, the [PostgreSQL 17.12 source distribution](https://ftp.postgresql.org/pub/source/v17.12/) includes the pinned source tarball. The SHA-256 of `postgresql-17.12.tar.bz2` is `9cf136a703d8ee2f83465c43be4e9e8e7930c82b0bfba13be7e2537be769ac55`.

```sh
rustup toolchain install 1.99.1 --profile minimal --target wasm32-unknown-unknown
./examples/postgres-domain-transfer/rehearse.sh --output-dir /tmp/flower-rehearsal-1
```

Choose a new output directory on each run. It holds the server logs, preflight and frozen logical files, and `evidence.json`. The [Rust operator](connector/src/main.rs) links libpq for SQL and replication. Its [separate manifest](connector/Cargo.toml) and lockfile keep POSIX and PostgreSQL requirements local to this example. The rehearsal checks the PostgreSQL executable version. See [portable format and support matrix](FORMAT.md), [source replication](INBOUND.md) and [authority and implementation decisions](ARCHITECTURE.md).

The rehearsal measures writes with the follower and worker running and stopped. To measure a longer run separately, compare foreground latency with the upper bound on when PostgreSQL can see a decision. A queue acknowledgment follows the recipient commit, so the bound includes queue settlement time.

```sh
target/release/delivery-connector latency --node target/release/cargo-flower \
  --wasm target/wasm32-unknown-unknown/release/delivery_transfer.wasm \
  --samples 500 --modes off,mixed --output-dir /tmp/flower-latency-1
```

The member normally submits a prepared successor immediately after the previous Raft entry resolves. To measure a short wait for one more request, repeat the command in a fresh directory with `FLOWER_WRITER_SUCCESSOR_WAIT_US=500`. The setting accepts 0–1000 microseconds and defaults to zero. It applies to a small prepared group with room to grow. An idle writer and an existing backlog skip the wait. The scheduler can wake later than the requested timeout. Measure both response time and queue acknowledgment before enabling it.

## Connect an application

| Operation or field | Before adoption | During Flower ownership | After exit |
| --- | --- | --- | --- |
| Create, move or remove route keys, change route or stops | PostgreSQL planner | PostgreSQL planner | PostgreSQL planner |
| Accept a new delivery command | PostgreSQL `mark` | Flower `mark` | PostgreSQL `mark` using the rebuilt tables |
| Set the delivery version and latest command | PostgreSQL | Flower mutation and transactional outgoing event | PostgreSQL |
| Deliver a prior result | PostgreSQL command receipt | Flower command receipt, imported on adoption or written by Flower | PostgreSQL command receipt, imported and verified during exit |

Use a permanent delivery ID. Changing a planning key moves the plan. A previous decision and its command history still refer to the original delivery. A newly inserted plan with that same ID refers to that same delivery. Choose a new ID for a different delivery. The planner publishes only `public.route_plan`. A recipient writes only the decision/receipt tables. Importing a plan changes neither a receipt nor a queue.

Keep the command ID when notifying either writer of an unknown outcome, including a network timeout. Before adoption the application calls the PostgreSQL function. During adoption PostgreSQL closes new commands before Flower opens them. During exit Flower closes new commands before PostgreSQL opens them. Existing receipts can still answer retries. A client seeing a fence retries with the same ID at the active endpoint. A newly received command during the closed interval has no success receipt and can be retried after opening. Routing changes affect availability, while the two write paths enforce authority even for a client with stale routing.

## Set up a deployment

The example uses a dedicated database and one deployment for this domain. Build from the repository root. Start the server on a test host, or use the existing Flower deployment's admin endpoint. The shell variables below refer to secrets provisioned on the operator host. Clients receive application credentials through their gateway.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
cargo build --release --locked -p cargo-flower
cargo build --release --locked --target wasm32-unknown-unknown -p delivery-transfer
export FLOWER_URL=http://127.0.0.1:8080
export FLOWER_TOKEN="$FLOWER_ADMIN_TOKEN"
export FLOWER_DB=deliveries FLOWER_MODULE=delivery

# Terminal 1, for a new single-member deployment
target/release/cargo-flower serve --dir delivery-node --id 1 --bootstrap 1

# Terminal 2, using the same environment
target/release/cargo-flower deploy --endpoint "$FLOWER_URL" --db "$FLOWER_DB" \
  --module "$FLOWER_MODULE" --wasm target/wasm32-unknown-unknown/release/delivery_transfer.wasm
cd examples/postgres-domain-transfer
cargo build --locked --release --manifest-path connector/Cargo.toml --target-dir ../../target
export PATH="$PWD/../../target/release:$PATH"
delivery-connector --help
```

Use a UTF-8 PostgreSQL 17 database with `wal_level=logical`, an available replication slot and WAL sender, and a finite `max_slot_wal_keep_size` (64 MB in the rehearsal). Set libpq connection strings for the installer, transfer operator, planner, delivery client and recipient. Use TLS and the appropriate certificate configuration for remote connections. The installer needs superuser privileges for the DDL event triggers.

```sh
PG_DSN="$INSTALLER_DSN" delivery-connector outbound setup
psql "$INSTALLER_DSN" -X -v ON_ERROR_STOP=1 --single-transaction -f operator.sql
export PG_DSN="$OPERATOR_DSN"

psql "$PLANNER_DSN" -v ON_ERROR_STOP=1 -c \
  "INSERT INTO public.route_plan(id,route,stops) VALUES ('parcel-7','west',9007199254740993)"
PG_DSN="$CLIENT_DSN" delivery-connector outbound pg-deliver first-arrival parcel-7
delivery-connector inbound bootstrap
delivery-connector inbound status
delivery-connector outbound adopt
delivery-connector mark first-arrival parcel-7
delivery-connector mark inspection-confirmation parcel-7
```

The two submissions of `first-arrival` return the same version. The second distinct command advances that delivery's version. The application never hands the Flower admin credential to end users. The trusted gateway supplies subject `delivery` for `mark`; the operator uses subject `operator` for transfer controls and exports. The server verifies the gateway bearer token before accepting an asserted principal.

Use separate database logins with membership in the installed NOLOGIN roles for `PLANNER_DSN`, `CLIENT_DSN` and `WORKER_DSN`. `delivery_planner` can write the published plan. `delivery_client` can execute `delivery_bridge.mark` and read the exit projection. `delivery_worker` can execute `delivery_bridge.apply_event`. Reserve the control, receipt, effect and exit tables for the installed SQL and transfer operator. Keep their column types, bytewise identity keys and unique constraints, with WAL logging enabled. Keep application triggers, rewrite rules and row-level security policies off these private tables. Provision a separate Flower worker token via `FLOWER_WORKER_TOKEN` on the server. The worker process can use it in `FLOWER_TOKEN` instead of the gateway credential.

```sh
# Operator process. Stream planning changes on one replication connection.
delivery-connector inbound follow

# Separate recipient process, with worker-only credentials.
PG_DSN="$WORKER_DSN" delivery-connector outbound worker
```

The PostgreSQL group roles are cluster-wide. Scope their logins and database access to the intended deployment.

The worker polls a page and commits the decisions and receipts together in PostgreSQL. If the poll advertises `batch_complete`, the worker can complete the page in one Flower write. A deferred version or an older host uses individual reports. A lost report can cause redelivery. The recipient checks the existing receipt before applying an effect. On a host that supports batch completion, set `--coalesce-ms N` to wait 0–1000 ms after a partial page. A full page immediately triggers the next poll. Zero and `--once` request the next claims as part of the last successful completion, up to the page limit.

An empty poll sleeps. The continuous worker reconnects after a transient failure. When a claim may already have committed, it waits at least its lease duration before polling again. After five consecutive reconnect attempts it exits with the error. Restore connectivity and restart the same worker command. Inspect pressure with `delivery-connector inbound status` (source confirmation, target checkpoint, lag, retained WAL), `delivery-connector outbound status` (authority and frozen proof), and the queue counts below. The CLI reads `FLOWER_WORKER_TOKEN` from the worker environment.

```sh
../../target/release/cargo-flower queue --endpoint "$FLOWER_URL" --db "$FLOWER_DB" stats --queue delivery_events
```

A version gap releases the job for a later poll and preserves its attempt budget. Repeated lease expiry can put a job in the dead state. With its queue item ID, inspect the payload and retry after restoring the recipient. Reconciliation during cutover also accounts for unapplied commands from Flower’s ledger.

```sh
../../target/release/cargo-flower queue --endpoint "$FLOWER_URL" --db "$FLOWER_DB" peek --queue delivery_events --id "$ITEM_ID"
../../target/release/cargo-flower queue --endpoint "$FLOWER_URL" --db "$FLOWER_DB" retry --queue delivery_events --id "$ITEM_ID"
```

## Reconcile, recover and return authority

Stop the inbound follower with SIGINT or SIGTERM and wait for it to exit before acquiring the operator lock for reconcile or cutover. The cutover consumes any remaining planning transactions through its own marker. Route planning and delivery traffic can continue. Live preflight pins a planning marker and checks a particular decision serial. A concurrent decision can force an export restart, reported as `BOUNDARY_CHANGED`. Repeat preflight or proceed to the fenced cutover.

```sh
delivery-connector outbound reconcile preflight.jsonl
delivery-connector outbound export checkpoint.jsonl
# Optional independent consumer. Use an empty target database it owns.
PG_DSN="$READER_DSN" delivery-connector outbound import checkpoint.jsonl

delivery-connector outbound cutover handback.jsonl
delivery-connector outbound status
psql "$CLIENT_DSN" -c "SELECT * FROM delivery_bridge.mark('next-arrival','parcel-7')"
```

Cutover first captures an independent PostgreSQL planning snapshot under a brief table lock and commits its marker. It catches Flower to that marker, persists the proof and fences new Flower decisions. It exports every plan and every immutable command receipt, including decisions for removed plans. It reconstructs a private PostgreSQL generation and checks plan keys and values, then reconciles missing recipient effects and compares the complete receipt and effect tables. An already claimed event can be included in this reconciliation. The worker is sealed before the final PostgreSQL transaction installs the verified data in `delivery_exit`, folds in subsequent planning commits, compares the live plan sets, and opens PostgreSQL. That last local transaction locks the planning table for the post-boundary update, comparison and authority switch. Future planning mutations mirror to the exit tables in the same commit.

| Status or interruption | Operator command |
| --- | --- |
| Transport failure during catch-up or a lost apply reply | Restore connectivity, run `delivery-connector inbound status`, then `delivery-connector inbound resume`. |
| Interrupted copy or pruning, lost WAL or missing slot on the same history | Run `delivery-connector inbound rebuild`. This replaces the generation from a fresh exported snapshot. |
| Incompatible source schema | Restore the supported schema/publication, then run `delivery-connector inbound rebuild`. |
| Wrong source identity, or a restore that lost accepted decisions | Reconnect the matching source and recover the authoritative decision history before resuming. |
| Missing authority record in an existing installation | Recover the original control state and confirm its receipts and authority with the original Flower deployment before resuming. Setup initializes authority only when creating a new domain. |
| Interrupted adoption | Run `delivery-connector outbound adopt` with the original endpoints. |
| Interrupted exit, including a completed Flower fence | Run `delivery-connector outbound cutover handback.jsonl` again. The stored proof and write-path fence stay in force. |
| Export interrupted before cutover | Repeat `delivery-connector outbound export checkpoint.jsonl`. A truncated file fails validation. |
| Standalone import interrupted | Repeat `delivery-connector outbound import checkpoint.jsonl` from the start. Only a verified complete generation is ready. |

Each handoff progresses in one direction. Leave the current writer running if you stop before its fence. Once the fence has committed, resume the same transition. Never change the authority rows manually to recover from a timeout. Stop the old worker after cutover and retain the receipts and logical file for the required replay window. This profile retains the full command history for the lifetime of the domain. After slot cleanup, PostgreSQL serves delivery independently of Flower. Inspect the final plan and decisions with ordinary SQL.

```sql
SELECT p.id, p.route, p.stops, e.command_id, COALESCE(e.version, 0) AS delivery_version
FROM delivery_exit.route_plan p LEFT JOIN delivery_exit.effects e USING (id)
ORDER BY p.id;
```

## Upgrade an installed domain

The [compatibility test](connector/tests/logical.rs) loads a snapshot and planning change from the original v1 writer and compares the new exports byte for byte. Preserve the existing DSNs, credentials and archive directory.

The host keeps state machine 17 and requires peer wire 11. Pause device sync before the coordinated restart. Verify each member has no snapshot or a checksummed `FLRSNP03` snapshot. For older images, use the [snapshot replacement procedure](../../web/docs/guides/operations.html#upgrades) on wire 10 while writes are still running. The legacy storage switch still requires binary snapshots.

Older members can interpret certain JSON keys and floating-point values differently, including in queue payloads. Check affected indexes. Stop writes and wait for every member to apply its full log on wire 10. Save the stopped directories for rollback. Never open upgraded directories with older binaries. Wire 11 refuses an unapplied tail and snapshots retained entries before starting Raft. Allow time and space for that snapshot. Take a new backup after the upgrade. Earlier archives require the previous binary for point-in-time recovery.

Upgrade devices before resuming sync. They accept version 1 snapshots and empty ranges, but reject version 1 writes without advancing. Devices behind the upgrade pull a snapshot before resuming version 2 deltas. For causal queries, check both `read_tokens` and `causal_read_ack` on each serving endpoint. Build each guest against its host SDK.

A Flower restore starts a new database history. Before crossing an incompatible storage boundary, finish the verified handback with matching binaries. Confirm `postgres_exit` and `slot_released=true` and retain the independent export. Reconcile any older device commands and external effects before allowing another adoption. A PostgreSQL planning rebuild alone cannot recover lost delivery decisions.

For a connector upgrade on the same engine, stop the inbound follower or periodic job and finish running operator commands. Read authority and planning status at the original endpoints. A domain with bare, unbound receipts in its queue must finish handback with its matching guest, connector and worker. For a domain with the adoption ID in every event, resume any interrupted adoption or cutover with the original endpoints first. If planning has already moved to the independent table, keep that installation. Setup refuses to reinstate a retired mirror.

If a lost adoption response was retried against a different Flower deployment on the older revision, inspect both command ledgers before upgrading. If both accepted decisions, suspend new delivery commands and reconcile those histories with the application owner. An automatic rebuild reads only its original deployment.

For a domain still using Flower, stop the old worker. When a guest upgrade is required, build the matching guest and use the deployment command above with the existing Flower database and module. Apply the PostgreSQL installation and grants from the example directory.

```sh
PG_DSN="$INSTALLER_DSN" delivery-connector outbound setup
psql "$INSTALLER_DSN" -X -v ON_ERROR_STOP=1 --single-transaction -f operator.sql
export PG_DSN="$OPERATOR_DSN"
```

Upgrading origin-only DDL guards advances the schema epoch. After that upgrade run `delivery-connector inbound rebuild` once for an existing planning generation, or `delivery-connector inbound bootstrap` for an empty guest with a free slot. Confirm `delivery-connector inbound status` reports `current=true`, then restart the updated inbound and worker commands. Skip these Flower steps after completed handback. A separate inbound-only login also needs the control-table column grants in the [source privilege instructions](INBOUND.md).

On the original Flower-owned ledger, rebuild replaces the plans and preserves the adoption, accepted decisions, command receipts and queued events. New delivery commands retry while the generation is unavailable. Already accepted command IDs keep their original result. If two deployments have already accepted conflicting decisions, recovering their authoritative ledger requires separate reconciliation.

### PostgreSQL transfer operator privileges

The [grant script](operator.sql) creates the replication login `delivery_transfer_operator`. Set its credential and configure `pg_hba.conf` for the deployment. Set `OPERATOR_DSN` to that login. It owns the private `delivery_stage` schema it creates on first import. Use that same login on subsequent imports.

The operator takes PostgreSQL 17 table locks with `MAINTAIN`. Business clients continue to use their distinct planner, client and worker roles. Give an independent reader CREATE and TEMPORARY on its destination database so it can create and own its private staging schema. [PostgreSQL 17 table lock privileges](https://www.postgresql.org/docs/17/sql-lock.html) · [Logical replication security](https://www.postgresql.org/docs/17/logical-replication-security.html)
