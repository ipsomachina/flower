# Adopt and return the “mark delivered” operation

PostgreSQL continues to accept route planning changes. Flower imports the plans and takes over one command. A dispatcher supplies a stable command ID when confirming a delivery. The response identifies the delivery, the command and its resulting version. The command ledger also covers deliveries whose plans have since been deleted.

The write-latency study includes a runnable profiler, before/after request timings and the PostgreSQL receipt-lag tradeoff. [Latency measurements](LATENCY.md)

## Rehearse on a workstation

Use Linux or macOS with Rustup, a C/C++ toolchain, Python 3, uv and the **PostgreSQL 17.12 server binaries**. Run as an ordinary user able to start a local postmaster. The script starts a private UTF-8 PostgreSQL cluster on a Unix socket and a single-member Flower node on loopback. It creates fresh temporary data directories and stops both processes on exit. Set `PG_BINDIR` if `pg_config` points elsewhere. For systems whose package manager has moved on, the [PostgreSQL 17.12 source distribution](https://ftp.postgresql.org/pub/source/v17.12/) includes the pinned source tarball. The SHA-256 of `postgresql-17.12.tar.bz2` is `9cf136a703d8ee2f83465c43be4e9e8e7930c82b0bfba13be7e2537be769ac55`.

```sh
rustup toolchain install 1.99.1 --profile minimal --target wasm32-unknown-unknown
./examples/postgres-domain-transfer/rehearse.sh --output-dir /tmp/flower-rehearsal-1
```

Choose a new output directory on each run. It holds the server logs, preflight and frozen logical files, and `evidence.json`. The rehearsal uses a released PostgreSQL patch, locked Rust dependencies, CPython 3.13, psycopg2-binary 2.9.11 for SQL and psycopg with its binary extra 3.3.9 for replication. The script checks the PostgreSQL executable version. See [measurements and fault evidence](EVIDENCE.md), [portable format and support matrix](FORMAT.md), [source replication](INBOUND.md) and [authority and implementation decisions](ARCHITECTURE.md).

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
uv venv --python 3.13 /tmp/flower-transfer-venv
. /tmp/flower-transfer-venv/bin/activate
uv pip install -r requirements.txt
```

Use a UTF-8 PostgreSQL 17 database with `wal_level=logical`, an available replication slot and WAL sender, and a finite `max_slot_wal_keep_size` (64 MB in the rehearsal). Set libpq connection strings for the installer, transfer operator, planner, delivery client and recipient. Use TLS and the appropriate certificate configuration for remote connections. The installer needs superuser privileges for the DDL event triggers.

```sh
PG_DSN="$INSTALLER_DSN" python outbound.py setup
psql "$INSTALLER_DSN" -X -v ON_ERROR_STOP=1 --single-transaction -f operator.sql
export PG_DSN="$OPERATOR_DSN"

psql "$PLANNER_DSN" -v ON_ERROR_STOP=1 -c \
  "INSERT INTO public.route_plan(id,route,stops) VALUES ('parcel-7','west',9007199254740993)"
PG_DSN="$CLIENT_DSN" python outbound.py pg-deliver first-arrival parcel-7
python inbound.py bootstrap
python inbound.py status
python outbound.py adopt
python flower.py first-arrival parcel-7
python flower.py inspection-confirmation parcel-7
```

The two submissions of `first-arrival` return the same version. The second distinct command advances that delivery's version. The application never hands the Flower admin credential to end users. The trusted gateway supplies subject `delivery` for `mark`; the operator uses subject `operator` for transfer controls and exports. The server verifies the gateway bearer token before accepting an asserted principal.

Use separate database logins with membership in the installed NOLOGIN roles for `PLANNER_DSN`, `CLIENT_DSN` and `WORKER_DSN`. `delivery_planner` can write the published plan. `delivery_client` can execute `delivery_bridge.mark` and read the exit projection. `delivery_worker` can execute `delivery_bridge.apply_event`. Reserve the control, receipt, effect and exit tables for the installed SQL and transfer operator. Keep their column types, bytewise identity keys and unique constraints, with WAL logging enabled. Keep application triggers, rewrite rules and row-level security policies off these private tables. Provision a separate Flower worker token via `FLOWER_WORKER_TOKEN` on the server. The worker process can use it in `FLOWER_TOKEN` instead of the gateway credential.

```sh
# Operator process. Stream planning changes on one replication connection.
python inbound.py follow

# Separate recipient process, with worker-only credentials.
PG_DSN="$WORKER_DSN" python outbound.py worker
```

The PostgreSQL group roles are cluster-wide. Scope their logins and database access to the intended deployment.

On a host that advertises batch completion, the recipient can acknowledge multiple committed deliveries in one Flower write. `outbound.py worker --coalesce-ms N` controls how long a continuous worker waits after settling a partial batch before polling again (0–1000 ms, see `worker --help` for the default). This wait gives newly arriving events time to form a batch and can add that interval to their receipt lag. A full batch immediately polls again. Zero and `--once` request the next available claims as part of the final settlement. Older hosts use individual settlements. The recipient always commits its PostgreSQL transaction first. If the batch reply is lost or a gateway returns a transient HTTP error, the worker waits for redelivery at lease expiry. If a forwarding member lacks the advertised batch route, the worker switches to individual settlements on its next poll.

An empty poll sleeps. A recipient batch commits effects and receipts before settling claims. The continuous worker reconnects after a transient failure. When a claim may already have committed, it waits at least its lease duration before polling again. After five consecutive reconnect attempts it exits with the error. Restore connectivity and restart the same worker command. Inspect pressure with `python inbound.py status` (source confirmation, target checkpoint, lag, retained WAL), `python outbound.py status` (authority and frozen proof), and the queue counts below. The CLI reads `FLOWER_WORKER_TOKEN` from the worker environment.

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
python outbound.py reconcile preflight.jsonl
python outbound.py export checkpoint.jsonl
# Optional independent consumer. Use an empty target database it owns.
PG_DSN="$READER_DSN" python logical.py checkpoint.jsonl

python outbound.py cutover handback.jsonl
python outbound.py status
psql "$CLIENT_DSN" -c "SELECT * FROM delivery_bridge.mark('next-arrival','parcel-7')"
```

Cutover first captures an independent PostgreSQL planning snapshot under a brief table lock and commits its marker. It catches Flower to that marker, persists the proof and fences new Flower decisions. It exports every plan and every immutable command receipt, including decisions for removed plans. It reconstructs a private PostgreSQL generation and checks plan keys and values, then reconciles missing recipient effects and compares the complete receipt and effect tables. An already claimed event can be included in this reconciliation. The worker is sealed before the final PostgreSQL transaction installs the verified data in `delivery_exit`, folds in subsequent planning commits, compares the live plan sets, and opens PostgreSQL. That last local transaction locks the planning table for the post-boundary update, comparison and authority switch. Future planning mutations mirror to the exit tables in the same commit.

| Status or interruption | Operator command |
| --- | --- |
| Transport failure during catch-up or a lost apply reply | Restore connectivity, run `python inbound.py status`, then `python inbound.py resume`. |
| Interrupted copy or pruning, lost WAL or missing slot on the same history | Run `python inbound.py rebuild`. This replaces the generation from a fresh exported snapshot. |
| Incompatible source schema | Restore the supported schema/publication, then run `python inbound.py rebuild`. |
| Wrong source identity, or a restore that lost accepted decisions | Reconnect the matching source and recover the authoritative decision history before resuming. |
| Missing authority record in an existing installation | Recover the original control state and confirm its receipts and authority with the original Flower deployment before resuming. Setup initializes authority only when creating a new domain. |
| Interrupted adoption | Run `python outbound.py adopt` with the original endpoints. |
| Interrupted exit, including a completed Flower fence | Run `python outbound.py cutover handback.jsonl` again. The stored proof and write-path fence stay in force. |
| Export interrupted before cutover | Repeat `python outbound.py export checkpoint.jsonl`. A truncated file fails validation. |
| Standalone import interrupted | Repeat `python outbound.py import checkpoint.jsonl` from the start. Only a verified complete generation is ready. |

Each handoff progresses in one direction. Leave the current writer running if you stop before its fence. Once the fence has committed, resume the same transition. Never change the authority rows manually to recover from a timeout. Stop the old worker after cutover and retain the receipts and logical file for the required replay window. This profile retains the full command history for the lifetime of the domain. After slot cleanup, PostgreSQL serves delivery independently of Flower. Inspect the final plan and decisions with ordinary SQL.

```sql
SELECT p.id, p.route, p.stops, e.command_id, COALESCE(e.version, 0) AS delivery_version
FROM delivery_exit.route_plan p LEFT JOIN delivery_exit.effects e USING (id)
ORDER BY p.id;
```

## Upgrade an installed domain

These steps upgrade the connector on the same Flower engine line. Build the guest with the SDK matching that engine. The standalone upstream host uses `flower.host_call` and store format `state12-snapshot1-value4`. The numeric-key integration host uses `flower.host_call_v2` and `state22293-snapshot1-value7`. To switch engine lines, finish verified handback on the original engine, retain the v1 export, and use a fresh deployment for any later adoption. The independent PostgreSQL reader accepts logical files produced on either engine.

Read `python outbound.py status` and `python inbound.py status` with the installed revision and the original endpoints. Stop the inbound follower or periodic job and finish any running operator command.

- **Through `e6146bc`**, queued events contain bare receipts. If adoption has started, finish it and run `python outbound.py cutover handback.jsonl` with that revision, its worker and its original guest. Confirm PostgreSQL shows `postgres_exit` and `slot_released=true` before updating. An installation still in `postgres` before adoption can upgrade directly. Its version 1 logical files remain readable.
- **From `184f6ff`** on the numeric-key integration engine, keep the existing host and guest. Apply the updated PostgreSQL setup, grants and Python code. A current planning generation with the ALWAYS DDL guards keeps its epoch. Check status and resume catch-up. For an exit already under way, finish it on the original endpoints first.
- **From `5d52ead`**, queued events already carry the adoption identity. An installation in `postgres` or `flower` can upgrade on the same deployment. Resume an interrupted `adopting` transition with `python outbound.py adopt` on the original endpoints. For an exit already under way (`exiting`, `verified` or a fenced guest), finish the original cutover first. A completed `postgres_exit` still using the source planning mirror needs only the PostgreSQL setup and grants below. If planning has already moved to the independent table, leave its native installation in place. Setup refuses to reinstate a retired mirror.

If a lost adoption response was retried against a different Flower deployment on the older revision, inspect both command ledgers before upgrading. If both accepted decisions, suspend new delivery commands and reconcile those histories with the application owner. An automatic rebuild reads only its original deployment.

For a domain still using Flower, stop the old worker. When a guest upgrade is required, build the matching guest and use the deployment command above with the existing Flower database and module. Apply the PostgreSQL installation and grants from the example directory.

```sh
PG_DSN="$INSTALLER_DSN" python outbound.py setup
psql "$INSTALLER_DSN" -X -v ON_ERROR_STOP=1 --single-transaction -f operator.sql
export PG_DSN="$OPERATOR_DSN"
```

Upgrading origin-only DDL guards advances the schema epoch. After that upgrade run `python inbound.py rebuild` once for an existing planning generation, or `python inbound.py bootstrap` for an empty guest with a free slot. Confirm `python inbound.py status` reports `current=true`, then restart the updated inbound and worker commands. Skip these Flower steps after completed handback. A separate inbound-only login also needs the control-table column grants in the [source privilege instructions](INBOUND.md).

On the original Flower-owned ledger, rebuild replaces the plans and preserves the adoption, accepted decisions, command receipts and queued events. New delivery commands retry while the generation is unavailable. Already accepted command IDs keep their original result. If two deployments have already accepted conflicting decisions, recovering their authoritative ledger requires separate reconciliation.

### PostgreSQL transfer operator privileges

The [grant script](operator.sql) creates the replication login `delivery_transfer_operator`. Set its credential and configure `pg_hba.conf` for the deployment. Set `OPERATOR_DSN` to that login. It owns the private `delivery_stage` schema it creates on first import. Use that same login on subsequent imports.

The operator takes PostgreSQL 17 table locks with `MAINTAIN`. Business clients continue to use their distinct planner, client and worker roles. Give an independent reader CREATE and TEMPORARY on its destination database so it can create and own its private staging schema. [PostgreSQL 17 table lock privileges](https://www.postgresql.org/docs/17/sql-lock.html) · [Logical replication security](https://www.postgresql.org/docs/17/logical-replication-security.html)
