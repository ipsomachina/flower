"""Destructive fault rehearsal, run only against the private processes started here."""

import argparse
import hashlib
import json
import math
import os
import platform
import resource
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import inbound
import inbound_rehearsal
import logical
import outbound
import psycopg2
from flower import Flower, FlowerError
from processes import flower_node, pg_bin, postgres

HERE = Path(__file__).resolve().parent
QUEUE = "delivery_events"


def sql(dsn, statement, params=()):
    with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
        cur.execute(statement, params)
        return cur.fetchall() if cur.description else []


@dataclass(frozen=True)
class Connections:
    admin: str
    operator: str
    planner: str
    worker: str
    client: str


def provision(dsn):
    outbound.setup(dsn)
    subprocess.run([pg_bin() / "psql", "-Xq", "-v", "ON_ERROR_STOP=1", "--single-transaction",
                    "-d", dsn, "-f", HERE / "operator.sql"], check=True)
    for role in ("planner", "worker", "client"):
        sql(dsn, f"CREATE ROLE rehearsal_{role} LOGIN IN ROLE delivery_{role}")
    return Connections(dsn, *(psycopg2.extensions.make_dsn(dsn, user=user) for user in
                              ("delivery_transfer_operator", "rehearsal_planner", "rehearsal_worker",
                               "rehearsal_client")))


def rejected(action, error, expected):
    try:
        action()
    except error as exc:
        if expected.lower() in str(exc).lower():
            return str(exc).splitlines()[0]
        raise
    raise AssertionError(f"Expected refusal containing {expected!r}")


def mark(client, key, command):
    return client.mark(key, command)


def drain(dsn, flower):
    start = time.monotonic()
    processed = 0
    with logical.session(dsn) as conn:
        while time.monotonic() - start < 120:
            batch = outbound.worker_once(dsn, flower, "recipient", connection=conn)
            processed += batch["claimed"]
            if not batch["claimed"]:
                # An expired or delayed claim may become eligible after an empty poll.
                query = urlencode({"db": flower.db, "queue": QUEUE})
                request = Request(f"{flower.url.geturl().rstrip('/')}/v1/queue/stats?{query}",
                                  headers={"Authorization": f"Bearer {flower.token}"})
                with urlopen(request, timeout=10) as response:
                    counts = json.load(response)
                assert counts["ok"] and not counts["dead"], counts
                if not counts["pending"] and not counts["claimed"]:
                    return {"seconds": time.monotonic() - start, "claims": processed}
                time.sleep(.025)
    raise TimeoutError("Recipient did not drain")


class ClaimTrace(Flower):
    def poll(self, *args, **kwargs):
        self.items = super().poll(*args, **kwargs)
        return self.items


def redelivery(pg, app, node, worker_trace):
    receipt = mark(app, "parcel-crash", "arrived")
    env = dict(os.environ, FLOWER_TRANSFER_FAILPOINT="after_recipient_commit",
               PG_DSN=pg.worker,
               FLOWER_TOKEN=os.environ["FLOWER_WORKER_TOKEN"])
    crashed = subprocess.run([sys.executable, HERE / "outbound.py", "worker", "--once",
                              "--lease-ms", "250"], env=env, timeout=30, check=False)
    assert crashed.returncode == 86, crashed
    select_effect = "SELECT command_id,version FROM delivery_bridge.effects WHERE id='parcel-crash'"
    assert sql(pg.admin, select_effect) == [("arrived", 1)]
    # Restart from the same directory without redeploying. Both the accepted
    # command and the leased queue item must survive an abrupt server exit.
    node.crash_and_restart()
    assert mark(app, "parcel-crash", "arrived") == receipt
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        batch = outbound.worker_once(pg.worker, worker_trace)
        if batch["claimed"]:
            break
        time.sleep(.025)
    else:
        raise AssertionError("The expired claim was never delivered again")
    assert batch["duplicates"] == 1 and batch["applied"] == 0, batch
    second, = worker_trace.items
    adoption = outbound.control(pg.operator)["adoption"]
    assert second["payload"] == {"adoption": adoption, "receipt": receipt} and second["attempts"] >= 2, second
    assert sql(pg.admin, select_effect) == [("arrived", 1)]
    assert sql(pg.admin, "SELECT command_id,id,version FROM delivery_bridge.receipts WHERE command_id='arrived'") == [
        ("arrived", "parcel-crash", 1)]
    assert mark(app, "parcel-crash", "arrived") == receipt
    # Deliver the third event to the SQL recipient before its predecessor.
    mark(app, "parcel-crash", "second")
    third = mark(app, "parcel-crash", "third")
    wrong_adoption = rejected(lambda: sql(pg.worker, "SELECT delivery_bridge.apply_event(%s,%s,%s,%s)",
                                         ("another-adoption", "wrong-recipient", "parcel-crash", 2)),
                              psycopg2.Error, "different delivery adoption")
    assert sql(pg.admin, select_effect) == [("arrived", 1)]
    outcome, = sql(pg.worker, "SELECT delivery_bridge.apply_event(%s,%s,%s,%s)",
                   (adoption, third["command_id"], third["id"], third["version"]))
    assert outcome == ("deferred",) and sql(pg.admin, select_effect) == [("arrived", 1)]
    drain(pg.worker, worker_trace)
    assert sql(pg.admin, select_effect) == [("third", 3)]
    return {"receipt": receipt, "attempts": second["attempts"], "node_crash_recovered": True, "redelivery": batch,
            "wrong_adoption": wrong_adoption, "third_before_second": outcome[0], "final_effect": ["third", 3]}


@contextmanager
def background(run, transport=None):
    """Wait for a live background session and propagate its failures to the caller."""
    stop = threading.Event()
    started = threading.Event()
    failure = []

    def target():
        try:
            run(stop, started.set)
        except BaseException as exc:  # noqa: BLE001 - Propagated to the controlling thread below.
            failure.append(exc)
            started.set()
        finally:
            if transport is not None:
                transport.close()

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    try:
        assert started.wait(30), "Background activity did not start"
        if failure:
            raise failure[0]
        yield
    finally:
        stop.set()
        thread.join(35)
        assert not thread.is_alive(), "Background activity did not stop"
        if failure:
            raise failure[0]


def activity(body, *args, transport=None):
    def repeat(stop, ready):
        while not stop.is_set():
            body(*args)
            ready()

    return background(repeat, transport)


def following(dsn, flower):
    def consume(stop, ready):
        inbound.follow(dsn, flower, stop=stop, ready=ready)

    return background(consume, flower)


def benchmark(pg, operator, app, worker, count):
    samples = {"disabled": [], "enabled": []}
    drains = []
    latest = 0
    source_updates = []
    def plan():
        sql(pg.planner, "UPDATE public.route_plan SET stops=stops+1 WHERE id='planning-live'")
        source_updates[-1] += 1
        time.sleep(.025)

    def pump(conn):
        window = outbound.DEFAULT_COALESCE_MS
        result = outbound.worker_once(pg.worker, worker, "recipient", connection=conn, chain=window == 0)
        time.sleep(outbound.worker_delay(result["claimed"], coalesce_ms=window if worker.batch_complete else 0,
                                         idle_ms=5))

    for run, mode in enumerate(("disabled", "enabled", "enabled", "disabled")):
        source_updates.append(0)
        with ExitStack() as jobs:
            jobs.enter_context(activity(plan))
            if mode == "enabled":
                conn = jobs.enter_context(logical.session(pg.worker))
                jobs.enter_context(activity(pump, conn, transport=worker))
                jobs.enter_context(following(pg.operator, operator))
            for n in range(count):
                start = time.perf_counter_ns()
                receipt = mark(app, "parcel-load", f"bench-{run}-{n}")
                samples[mode].append((time.perf_counter_ns() - start) / 1e6)
                latest += 1
                assert receipt["version"] == latest
        drains.append(dict(mode=mode, **drain(pg.worker, worker)))
        inbound.resume(pg.operator, operator)
    summary = {}
    for mode, ms in samples.items():
        ms.sort()
        summary[mode] = {"writes": len(ms), "p95_ms": ms[math.ceil(.95 * len(ms)) - 1],
                         "p99_ms": ms[math.ceil(.99 * len(ms)) - 1]}
    return {"writes": summary, "drain": drains, "route_updates_per_round": source_updates}


def handback(pg, operator, app, worker, path):
    held = mark(app, "parcel-pre", "stale-worker")
    claim, = worker.poll(QUEUE, "paused-worker", 1, 120000)
    adoption = outbound.control(pg.operator)["adoption"]
    assert claim["payload"] == {"adoption": adoption, "receipt": held}
    accepted = []
    refused = 0
    plans = 0
    observed = {}
    def traffic():
        nonlocal refused
        command = f"traffic-{len(accepted) + refused}"
        sent = time.monotonic_ns()
        try:
            accepted.append(mark(app, "parcel-live", command))
            observed["last_flower_start"] = sent
        except FlowerError as exc:
            if exc.code != "FENCED":
                raise
            refused += 1
            observed.setdefault("first_fenced_reply", time.monotonic_ns())
        time.sleep(.01)
    def planning():
        nonlocal plans
        sql(pg.planner, "UPDATE public.route_plan SET stops=%s WHERE id='planning-live'", (plans + 1,))
        plans += 1
        time.sleep(.008)
    def pg_probe():
        if "pg_success_reply" not in observed:
            sent = time.monotonic_ns()
            try:
                outbound.pg_deliver(pg.client, "opening-probe", "parcel-pre")
            except psycopg2.Error as exc:
                if "fenced" not in str(exc):
                    raise
                observed["last_pg_refusal_start"] = sent
            else:
                observed["pg_success_reply"] = time.monotonic_ns()
        time.sleep(.005)
    refusals = {}
    class OperatorStopped(Exception):
        pass
    def at_fence():
        refusals["old_flower"] = rejected(lambda: mark(app, "parcel-live", "late"), FlowerError, "FENCED")
        refusals["new_postgres"] = rejected(lambda: outbound.pg_deliver(pg.client, "late", "parcel-live"),
                                            psycopg2.Error, "fenced")
        assert mark(app, "parcel-crash", "arrived")["version"] == 1
        # Keep the plan count constant while changing the key set after the snapshot.
        with closing(psycopg2.connect(pg.planner)) as conn, conn, conn.cursor() as cur:
            cur.execute("UPDATE public.route_plan SET route='after fence' WHERE id='planning-live'")
            cur.execute("DELETE FROM public.route_plan WHERE id='parcel-load'")
            cur.execute("INSERT INTO public.route_plan VALUES ('replacement-after-fence',NULL,-9223372036854775808)")
        raise OperatorStopped
    with activity(planning), activity(traffic, transport=app), activity(pg_probe):
        try:
            outbound.cutover(pg.operator, operator, path, after_fence=at_fence)
        except OperatorStopped:
            pass
        else:
            raise AssertionError("Fence failpoint was not reached")
        result = outbound.cutover(pg.operator, operator, path)
        deadline = time.monotonic() + 5
        while "pg_success_reply" not in observed and time.monotonic() < deadline:
            time.sleep(.005)
    assert accepted and refused and plans
    for item in accepted:
        assert outbound.pg_deliver(pg.client, item["command_id"], item["id"]) == item
    assert sql(pg.client, "SELECT count(*) FROM delivery_exit.receipts WHERE id='parcel-live'") == [(len(accepted),)]
    assert sql(pg.client, "SELECT stops,route FROM delivery_exit.route_plan WHERE id='planning-live'") == [
        (plans, "after fence")]
    assert sql(pg.client, """SELECT id,route,stops FROM delivery_exit.route_plan
        WHERE id IN ('parcel-load','replacement-after-fence')""") == [
            ("replacement-after-fence", None, -(2**63))]
    assert outbound.pg_deliver(pg.client, "bench-0-0", "parcel-load")["version"] == 1
    refusals["late_worker"] = rejected(
        lambda: sql(pg.worker, "SELECT delivery_bridge.apply_event(%s,%s,%s,%s)",
                    (adoption, held["command_id"], held["id"], held["version"])), psycopg2.Error, "fenced")
    assert outbound.pg_deliver(pg.client, held["command_id"], held["id"]) == held
    assert outbound.pg_deliver(pg.client, "arrived", "parcel-crash")["version"] == 1
    assert operator.query("status")["authority"] == "retired"
    window_ms = {
        "lower": max(0, observed["last_pg_refusal_start"] - observed["first_fenced_reply"]) / 1e6,
        "upper": (observed["pg_success_reply"] - observed["last_flower_start"]) / 1e6,
    }
    return {"cutover": result, "observed_command_gap_ms": window_ms, "accepted_traffic": len(accepted), "refused_old_writer": refused,
            "concurrent_planning_commits": plans, "refusals": refusals,
            "resumed_after_fence": True, "export_bytes": path.stat().st_size}


def wrong_source(pg, operator):
    """Use a fully installed database with valid data and the wrong source identity."""
    with closing(psycopg2.connect(pg.admin)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE DATABASE other_source")
    dsn = psycopg2.extensions.make_dsn(pg.admin, dbname="other_source")
    outbound.setup(dsn)
    sql(dsn, "INSERT INTO public.route_plan VALUES ('other','west',0)")
    prior = outbound.pg_deliver(dsn, "other-receipt", "other")
    before = operator.query("status")
    error = rejected(lambda: outbound.adopt(dsn, operator), inbound.HistoryLost, "source")
    assert outbound.control(dsn)["phase"] == "postgres"
    assert outbound.pg_deliver(dsn, "other-receipt", "other") == prior
    assert operator.query("status") == before
    return error


def adoption_retry(pg, operator, app):
    class LostEnableReply(Flower):
        def mutate(self, name, args=None):
            result = super().mutate(name, args)
            if name == "enable":
                raise ConnectionResetError("Rehearsal lost the committed enable reply")
            return result

    prior = outbound.pg_deliver(pg.client, "before-adoption", "parcel-pre")
    with LostEnableReply() as interrupted:
        rejected(lambda: outbound.adopt(pg.operator, interrupted), ConnectionResetError, "enable reply")
    gate = outbound.control(pg.operator)
    assert gate["phase"] == "adopting" and operator.query("status")["authority"] == "flower"
    rejected(lambda: outbound.pg_deliver(pg.client, "adoption-retry", "parcel-pre"), psycopg2.Error, "fenced")
    assert mark(app, "parcel-pre", "before-adoption") == prior
    current = mark(app, "parcel-pre", "adoption-retry")
    outbound.adopt(pg.operator, operator)
    assert outbound.control(pg.operator)["phase"] == "flower"
    assert mark(app, "parcel-pre", "adoption-retry") == current
    return {"imported": prior, "accepted_while_adopting": current}


def exercise(pg, node, logs, rows, writes):
    with (Flower() as operator, Flower("delivery") as app,
          Flower(token=os.environ["FLOWER_WORKER_TOKEN"]) as worker):
        report = {"inbound": inbound_rehearsal.run(pg.admin, operator, rows=rows, operator_dsn=pg.operator)}
        print("Verified bootstrap, checkpoint replay, history and schema recovery.", flush=True)
        for key in ("parcel-crash", "parcel-load", "parcel-live", "planning-live", "parcel-pre"):
            sql(pg.planner, "INSERT INTO public.route_plan VALUES (%s, NULL, 9223372036854775807)",
                (key,))
        sql(pg.planner, "UPDATE public.route_plan SET stops=0 WHERE id='planning-live'")
        inbound.resume(pg.operator, operator)
        report["wrong_source_refusal"] = wrong_source(pg, operator)
        report["adoption_retry"] = adoption_retry(pg, operator, app)
        # A voluntarily delayed item is still part of the backlog on an empty poll.
        with Flower(token=os.environ["FLOWER_WORKER_TOKEN"]) as adopter:
            item, = adopter.poll(QUEUE, "delayed-recipient", 1, 120000)
            adopter.release(QUEUE, item["id"], item["token"], delay_ms=500)
            delayed = drain(pg.worker, adopter)
            assert delayed["claims"] == 1
            report["delayed_drain"] = delayed
        rejected(lambda: operator.mutate("mark", {"id": "parcel-pre", "command_id": "wrong-role"}),
                 FlowerError, "forbidden")
        with ClaimTrace(token=os.environ["FLOWER_WORKER_TOKEN"]) as worker_trace:
            report["redelivery"] = redelivery(pg, app, node, worker_trace)
        # Replicating fresh planning and a nullable change must preserve the prior delivery decision.
        sql(pg.planner, "UPDATE public.route_plan SET route='replanned' WHERE id='parcel-crash'")
        inbound.resume(pg.operator, operator)
        state = operator.query("status")
        row = next(r for r in outbound.pages(operator, state, "rows") if r["id"] == "parcel-crash")
        assert (row["route"], row["command_id"], row["version"]) == ("replanned", "third", 3)
        assert drain(pg.worker, worker)["claims"] == 0
        # Replacing a planning generation after adoption must preserve Flower's ledger.
        replacement = inbound.rebuild(pg.operator, operator)
        after = operator.query("status")
        restored = next(r for r in outbound.pages(operator, after, "rows") if r["id"] == "parcel-crash")
        assert replacement["generation"] != state["generation"]
        assert restored == row and after["serial"] == state["serial"]
        assert mark(app, "parcel-crash", "arrived") == report["redelivery"]["receipt"]
        assert drain(pg.worker, worker)["claims"] == 0
        report["rebuild_while_flower_owned"] = {"generation": after["generation"], "row": restored}
        report["reconciliation"] = outbound.reconcile(pg.operator, operator, logs / "preflight.jsonl")
        print("Verified recipient commit, worker crash, redelivery and ordering.", flush=True)
        report["cost"] = benchmark(pg, operator, app, worker, writes)
        report["handback"] = handback(pg, operator, app, worker, logs / "delivery.jsonl")
        stage_size, = sql(pg.operator, """
            SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class
            WHERE relnamespace='delivery_stage'::regnamespace AND relkind='r'
        """)
        report["postgres_staging_bytes_at_exit"] = stage_size[0]
    verify_offline(pg, node, report, logs)
    return report


def verify_offline(pg, node, report, logs):
    prior = report["adoption_retry"]["imported"]
    node.stop()
    assert node.process.poll() is not None
    # A new upstream-only client process uses the SQL application role and no Flower code.
    query = "SELECT row_to_json(r) FROM delivery_bridge.mark('after-stop','parcel-crash') AS r"
    following = json.loads(subprocess.check_output(
        [pg_bin() / "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", pg.client, "-c", query],
        text=True,
    ))
    sql(pg.planner, "DELETE FROM public.route_plan WHERE id='parcel-crash'")
    assert sql(pg.client, "SELECT id FROM delivery_exit.route_plan WHERE id='parcel-crash'") == []
    assert outbound.pg_deliver(pg.client, "after-stop", "parcel-crash") == following
    assert following["version"] == 4 and outbound.pg_deliver(pg.client, "before-adoption", "parcel-pre") == prior
    report["standalone"] = following
    # Copy just the standalone reader and the file to an empty database. It
    # requires neither the connector modules nor any preinstalled bridge tables.
    with closing(psycopg2.connect(pg.admin)) as admin:
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute("CREATE DATABASE independent_reader OWNER delivery_transfer_operator")
    reader_dsn = psycopg2.extensions.make_dsn(pg.operator, dbname="independent_reader")
    with tempfile.TemporaryDirectory() as reader_dir:
        reader = Path(reader_dir) / "logical.py"
        shutil.copyfile(HERE / "logical.py", reader)
        result = json.loads(subprocess.check_output(
            [sys.executable, "-I", reader, logs / "delivery.jsonl"], cwd=reader_dir,
            env=dict(os.environ, PG_DSN=reader_dsn), text=True,
        ))
    cut = report["handback"]["cutover"]
    assert result == cut["artifact"]
    assert sql(reader_dsn, """SELECT id FROM delivery_stage.plans
        WHERE id IN ('parcel-load','replacement-after-fence')""") == [("parcel-load",)]
    with closing(psycopg2.connect(reader_dsn)) as conn, closing(psycopg2.connect(pg.operator)) as source:
        verified = outbound.hash_plans(conn, "delivery_stage.plans")
        assert verified == {k: cut["proof"][k] for k in ("rows", "sha256")}
        # The sealed recipient retains precisely the ledger at the handback fence.
        # Compare actual rows in two independent databases, including deleted deliveries.
        digest = hashlib.sha256()
        count = 0
        with conn.cursor(name="restored") as restored, source.cursor(name="sealed") as sealed:
            restored.itersize = sealed.itersize = logical.BATCH
            restored.execute('SELECT command_id,id,version FROM delivery_stage.receipts ORDER BY command_id COLLATE "C"')
            sealed.execute('SELECT command_id,id,version FROM delivery_bridge.receipts ORDER BY command_id COLLATE "C"')
            for actual, expected in zip(restored, sealed, strict=True):
                assert actual == expected, (actual, expected)
                digest.update(logical.record(actual))
                count += 1
        assert count == result["serial"]
    report["isolated_reader"] = dict(verified, receipts=count, ledger_sha256=digest.hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", type=Path, required=True)
    parser.add_argument("--wasm", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, help="New directory for logs, evidence and export")
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--writes", type=int, default=100, help="Writes in each of four alternating rounds")
    args = parser.parse_args()
    if not __debug__:
        parser.error("The rehearsal requires Python assertions; unset PYTHONOPTIMIZE and omit -O")
    if args.rows < 80 or args.writes < 1:
        parser.error("Use at least 80 routes and one write per round")
    logs = args.output_dir or Path(tempfile.mkdtemp(prefix="flower-evidence-"))
    if args.output_dir:
        logs.mkdir(parents=True, exist_ok=False)
    logs = logs.resolve()
    print(f"Rehearsal evidence directory: {logs}", flush=True)
    with postgres(logs) as dsn, flower_node(args.node, args.wasm, logs) as node:
        pg = provision(dsn)
        # Exercise the connector with site defaults that would otherwise allow a
        # stale install snapshot or an early acknowledgment to the queue.
        sql(pg.admin, "ALTER ROLE delivery_transfer_operator SET default_transaction_isolation='repeatable read'")
        sql(pg.admin, "ALTER ROLE delivery_transfer_operator SET synchronous_commit=off")
        sql(pg.admin, "ALTER ROLE rehearsal_worker SET synchronous_commit=off")
        sql(pg.admin, "ALTER ROLE rehearsal_client SET synchronous_commit=off")
        peak_rss = 0
        def sample_node():
            nonlocal peak_rss
            mem = subprocess.run(["ps", "-o", "rss=", "-p", str(node.process.pid)],
                                 text=True, capture_output=True, check=False)
            if mem.returncode == 0 and mem.stdout.strip():
                peak_rss = max(peak_rss, int(mem.stdout) * 1024)
            time.sleep(.1)
        with activity(sample_node):
            report = exercise(pg, node, logs, args.rows, args.writes)
        report["sampled_flower_peak_rss_bytes"] = peak_rss
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report["environment"] = {"platform": platform.platform(), "architecture": platform.machine(),
                             "logical_cpus": os.cpu_count(), "python": platform.python_version(),
                             "psycopg2": psycopg2.__version__, "libpq": psycopg2.extensions.libpq_version(),
                             "replication_psycopg": inbound.psycopg.__version__, "replication_libpq": inbound.psycopg.pq.version(),
                             "flower_fsync": "on", "flower_apply_flush_ms": 1000,
                             "writer_successor_wait_us": int(os.getenv("FLOWER_WRITER_SUCCESSOR_WAIT_US", "0")),
                             "worker_coalesce_ms": outbound.DEFAULT_COALESCE_MS, "postgres": "17.12", "rows": args.rows,
                             "coordinator_peak_rss_bytes": rss if sys.platform == "darwin" else rss * 1024}
    for name, binary in (("node_sha256", args.node), ("guest_sha256", args.wasm)):
        with binary.open("rb") as stream:
            report["environment"][name] = hashlib.file_digest(stream, "sha256").hexdigest()
    encoded = json.dumps(report, sort_keys=True, indent=2, allow_nan=False)
    (logs / "evidence.json").write_text(encoded + "\n")
    print(encoded)


if __name__ == "__main__":
    main()
