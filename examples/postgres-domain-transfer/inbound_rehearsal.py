"""Destructive failure rehearsal. Use only a fresh private demonstration database."""

import hashlib
import json
import os
import resource
import select
import subprocess
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import patch

import inbound
import psycopg2
from flower import Flower, FlowerError
from psycopg2.extras import execute_values


def _child(mode, barrier):
    if not __debug__:
        raise RuntimeError("The rehearsal requires enabled Python assertions")
    stopped = False

    def hook(event, info):
        nonlocal stopped
        if not stopped and event == barrier and (event not in ("before_apply", "after_apply") or info["changes"]):
            stopped = True
            print(json.dumps({"barrier": event, **info}), flush=True)
            if sys.stdin.readline().strip() != "continue":
                raise RuntimeError("rehearsal controller disconnected")

    with Flower() as flower:
        result = getattr(inbound, mode)(os.environ["PG_DSN"], flower, hook=hook)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result["connector_peak_rss_bytes"] = rss if sys.platform == "darwin" else rss * 1024
    print(json.dumps(result), flush=True)


@contextmanager
def _at(dsn, mode, event):
    with subprocess.Popen([sys.executable, __file__, mode, event],
                          env=dict(os.environ, PG_DSN=dsn), stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as process:
        try:
            if not select.select([process.stdout], [], [], 90)[0]:
                raise TimeoutError(f"{mode} did not reach {event}")
            line = process.stdout.readline()
            if not line:
                raise RuntimeError(f"{mode} exited before {event}; see child error above")
            observed = json.loads(line)
            assert observed["barrier"] == event, observed
            yield process, observed
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(15)


def _continue(process):
    out, _ = process.communicate("continue\n", timeout=90)
    if process.returncode:
        raise RuntimeError(f"child failed with exit {process.returncode}")
    return json.loads(out)


def _denied(flower):
    s = flower.query("status")
    args = {k: s[k] for k in ("generation", "position", "serial")}
    try:
        flower.query("rows", dict(args, limit=1, after=None))
    except FlowerError as e:
        assert e.code == "WRONG_PHASE", e
        return s["phase"]
    raise AssertionError("an incomplete generation was readable")


def compare(dsn, flower, operator_dsn):
    """Make an independent PG snapshot at an exact marker, compare every tuple both ways."""
    with inbound.exclusive(operator_dsn) as owner, closing(psycopg2.connect(dsn)) as conn:
        conn.set_session(isolation_level="REPEATABLE READ")
        with closing(psycopg2.connect(dsn)) as locker, locker, locker.cursor() as lock:
            lock.execute("LOCK TABLE public.route_plan IN SHARE MODE")
            lock.execute("SELECT pg_export_snapshot()")
            with conn.cursor() as snap:
                snap.execute("SET TRANSACTION SNAPSHOT %s", (lock.fetchone()[0],))
                snap.execute("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE NOWAIT")
            marker = inbound.emit_marker(lock)
        # The reference transaction keeps its MVCC view; route writers can
        # continue even during the independent scan and the Flower comparison.
        with conn, conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE expected ON COMMIT PRESERVE ROWS AS TABLE public.route_plan")
        start = time.monotonic()
        result = inbound.resume(operator_dsn, flower, marker=marker, owner=owner)
        s = flower.query("status")
        assert result["position"] == s["position"]
        args = {k: s[k] for k in ("generation", "position", "serial")}
        with conn, conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE observed (LIKE public.route_plan INCLUDING ALL)")
            cursor = None
            while True:
                page = flower.query("rows", dict(args, after=cursor, limit=32))
                execute_values(cur, "INSERT INTO observed VALUES %s",
                               [(r["id"], r["route"], r["stops"]) for r in page["items"]])
                cursor = page["next"]
                if not cursor:
                    break
            cur.execute("""
                SELECT * FROM ((TABLE expected EXCEPT ALL TABLE observed)
                               UNION ALL (TABLE observed EXCEPT ALL TABLE expected)) diff LIMIT 1
            """)
            diff = cur.fetchone()
            assert diff is None, ("key/value/deletion differs at marker", marker, diff)
        digest = hashlib.sha256()
        n = 0
        with conn.cursor(name="domain_evidence") as cur:
            cur.execute('SELECT id, route, stops::text FROM expected ORDER BY id COLLATE "C"')
            for row in cur:
                digest.update(json.dumps(row, separators=(",", ":"), ensure_ascii=False).encode() + b"\n")
                n += 1
        return {"position": s["position"], "marker": marker, "rows": n, "sha256": digest.hexdigest(),
                    "symmetric_difference": 0, "compare_seconds": time.monotonic() - start}


def _seed(cur, n):
    cur.execute("""
        INSERT INTO public.route_plan
        SELECT 'rehearsal-' || lpad(i::text,8,'0'), 'route-' || (i %% 19), i::bigint
        FROM generate_series(1,%s) i
    """, (n,))
    # Force an external datum so the unchanged-TOAST patch is exercised by pgoutput.
    cur.execute("ALTER TABLE public.route_plan ALTER COLUMN route SET STORAGE EXTERNAL")
    cur.execute("""
        UPDATE public.route_plan SET route=(SELECT string_agg(md5(g::text),'')
                                          FROM generate_series(1,256) g)
        WHERE id='rehearsal-00000007'
    """)


def _traffic(cur):
    # Both the row already copied and the one still beyond the cursor change.
    cur.execute("DELETE FROM public.route_plan WHERE id='rehearsal-00000002'")
    cur.execute("UPDATE public.route_plan SET route=NULL, stops=-9223372036854775808 "
                "WHERE id='rehearsal-00000003'")
    cur.execute("UPDATE public.route_plan SET id='moved-route', stops=9007199254740993 "
                "WHERE id='rehearsal-00000007'")
    cur.execute("UPDATE public.route_plan SET route='later route' WHERE id='rehearsal-00000080'")
    cur.execute("INSERT INTO public.route_plan VALUES ('arrival',NULL,9223372036854775807)")


def _archive_replay(dsn, flower, operator_dsn):
    import logical
    import outbound

    with tempfile.TemporaryDirectory() as name:
        dest = Path(name)
        snapshot = dest / "snapshot.jsonl"
        outbound.export(flower, snapshot)
        logical.load(operator_dsn, snapshot)
        with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
            cur.execute("UPDATE public.route_plan SET id='archived-key' WHERE id='moved-route'")
            cur.execute("DELETE FROM public.route_plan WHERE id='pending-copy'")
            cur.execute("INSERT INTO public.route_plan VALUES ('pending-copy','archive replay',-1)")
        archive = dest / "increments"
        archive.mkdir()
        with patch.dict(os.environ, DELIVERY_ARCHIVE_DIR=str(archive)):
            result = inbound.resume(operator_dsn, flower)
        assert result["changes"] == 3
        def file_position(path):
            with path.open() as stream:
                return inbound.lsn_value(json.loads(next(stream))["boundary"]["position"])
        files = sorted(archive.glob("*.jsonl"), key=file_position)
        for file in files:
            first = logical.load(operator_dsn, file)
            assert logical.load(operator_dsn, file) == first
        with closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT (SELECT boundary->>'position' FROM delivery_stage.control WHERE ready),
                       NOT EXISTS ((SELECT id, route, stops FROM delivery_stage.plans
                                    EXCEPT ALL TABLE public.route_plan)
                                   UNION ALL
                                   (TABLE public.route_plan EXCEPT ALL
                                    SELECT id, route, stops FROM delivery_stage.plans))
            """)
            assert cur.fetchone() == (result["position"], True)
        return {"position": result["position"], "archive_files": len(files), "changes": result["changes"],
                    "symmetric_difference": 0}


def _lose_wal(cur, slot):
    # Real WAL removal in the pinned private postmaster. Each switch must see
    # a write or it can stay at the start of the same (empty) segment.
    cur.execute("SELECT pg_size_bytes(current_setting('max_slot_wal_keep_size')), "
                "pg_size_bytes(current_setting('wal_segment_size'))")
    cap, segment = cur.fetchone()
    if not 0 <= cap <= 128 * 1024**2:
        raise RuntimeError("private rehearsal requires max_slot_wal_keep_size between 0 and 128 MB")
    for _ in range(cap // segment + 8):
        inbound.emit_marker(cur)
        cur.execute("SELECT pg_switch_wal()")
    cur.execute("CHECKPOINT")
    cur.execute("SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name=%s", (slot,))
    reason = cur.fetchone()[0]
    assert reason == "wal_removed", reason
    return reason


def run(dsn, flower, rows=512, *, operator_dsn=None):
    if not __debug__:
        raise RuntimeError("The rehearsal requires enabled Python assertions")
    operator_dsn = operator_dsn or dsn
    if rows < 80:
        raise ValueError("the rehearsal needs at least 80 routes")
    with closing(inbound._session(dsn)) as source, source.cursor() as cur:
        _seed(cur, rows)
        with _at(operator_dsn, "bootstrap", "copy_batch") as (child, interrupted):
            assert interrupted["last_id"] == "rehearsal-00000032"
            with closing(psycopg2.connect(dsn)) as traffic, traffic, traffic.cursor() as t:
                t.execute("DELETE FROM public.route_plan WHERE id='rehearsal-00000001'")
                t.execute("INSERT INTO public.route_plan VALUES ('pending-copy','added',11)")
            busy = inbound.status(operator_dsn, flower)
            assert busy["transfer_state"] == "busy" and busy["phase"] == "copy" and not busy["current"]
            last = {"id": interrupted["last_id"], "route": "route-13", "stops": "32"}
            flower.mutate("copy", {"generation": busy["generation"], "rows": [last]})
            try:
                flower.mutate("copy", {"generation": busy["generation"], "rows": [dict(last, stops="33")]})
            except FlowerError as e:
                assert e.code == "SNAPSHOT_CONFLICT", e
            else:
                raise AssertionError("contradictory replay changed an immutable snapshot row")
            observation = busy["source_observation"]
            assert observation["confirmed"] == busy["snapshot"] and observation["retained_wal_bytes"] > 0
            assert observation["unconfirmed_wal_bytes"] == (
                inbound.lsn_value(observation["source_head"]) - inbound.lsn_value(observation["confirmed"])
            ) > 0
            child.kill()
            child.wait(10)
        interrupted_phase = _denied(flower)
        first = flower.query("status")["generation"]
        assert inbound.status(operator_dsn, flower)["recovery"] == "run rebuild"

        with _at(operator_dsn, "rebuild", "copy_batch") as (child, live):
            assert live["last_id"] == "rehearsal-00000032"
            with closing(psycopg2.connect(dsn)) as traffic, traffic, traffic.cursor() as t:
                _traffic(t)
            copied = _continue(child)
        assert copied["generation"] != first and copied["changes"] == 5
        copy_check = compare(dsn, flower, operator_dsn)
        assert copy_check["rows"] == rows

        archived = _archive_replay(dsn, flower, operator_dsn)

        # Two deliveries in the same source commit must appear together even
        # when the connector dies either side of the Flower commit.
        crashes = {}
        for stage in ("before_apply", "after_apply"):
            cur.execute("UPDATE public.route_plan SET stops=stops+1 "
                        "WHERE id IN ('rehearsal-00000011','rehearsal-00000012')")
            old = flower.query("status")["position"]
            with _at(operator_dsn, "resume", stage) as (child, info):
                assert info["changes"] == 2
                child.kill()
                child.wait(10)
            target = flower.query("status")["position"]
            slot = inbound.status(operator_dsn, flower)
            assert target == (old if stage == "before_apply" else info["position"])
            assert inbound.lsn_value(slot["confirmed"]) < inbound.lsn_value(info["position"])
            replay = inbound.resume(operator_dsn, flower)
            if stage == "after_apply":
                assert replay["replayed_transactions"] >= 1
            crashes[stage] = {"before": old, "commit": info["position"], "target_after_kill": target,
                                  "source_confirmation": slot["confirmed"], "replay": replay,
                                  "verified": compare(dsn, flower, operator_dsn)}

        # Build a bounded backlog during a connector outage, then measure drain.
        start = time.monotonic()
        for i in range(16):
            cur.execute("UPDATE public.route_plan SET route=%s WHERE id IN "
                        "(SELECT id FROM public.route_plan ORDER BY id LIMIT 8)", (f"run-{i}",))
        outage = time.monotonic() - start
        backlog = inbound.resume(operator_dsn, flower)
        assert backlog["changes"] == 128
        current = inbound.status(operator_dsn, flower)
        lost = _lose_wal(cur, current["slot"])
        report = inbound.status(operator_dsn, flower)
        assert report["transfer_state"] == "HistoryLost" and not report["current"], report
        try:
            inbound.resume(operator_dsn, flower)
        except inbound.HistoryLost:
            pass
        else:
            raise AssertionError("resume accepted missing WAL")
        assert _denied(flower) == "invalid"
        recovered = inbound.rebuild(operator_dsn, flower)
        assert recovered["generation"] != current["generation"]
        history_check = compare(dsn, flower, operator_dsn)

        cur.execute("ALTER TABLE public.route_plan ADD COLUMN dispatcher text")
        mismatch = inbound.status(operator_dsn, flower)
        assert mismatch["transfer_state"] == "SchemaMismatch" and not mismatch["current"]
        try:
            inbound.resume(operator_dsn, flower)
        except inbound.SchemaMismatch:
            pass
        else:
            raise AssertionError("resume accepted incompatible DDL")
        assert _denied(flower) == "invalid"
        cur.execute("ALTER TABLE public.route_plan DROP COLUMN dispatcher")
        repaired = inbound.rebuild(operator_dsn, flower)
        assert repaired["generation"] != recovered["generation"]
        # A dropped publication member can silently miss a source commit even
        # if membership is restored before the next reader starts. The durable
        # schema epoch must catch this despite an identical final catalog shape.
        cur.execute("ALTER PUBLICATION flower_delivery_plan DROP TABLE public.route_plan")
        cur.execute("UPDATE public.route_plan SET route='publication was offline' WHERE id='arrival'")
        cur.execute("ALTER PUBLICATION flower_delivery_plan ADD TABLE public.route_plan")
        reverted = inbound.status(operator_dsn, flower)
        assert reverted["transfer_state"] == "SchemaMismatch" and not reverted["current"]
        try:
            inbound.resume(operator_dsn, flower)
        except inbound.SchemaMismatch:
            pass
        else:
            raise AssertionError("resume accepted reverted publication DDL")
        assert _denied(flower) == "invalid"
        last = inbound.rebuild(operator_dsn, flower)
        assert last["generation"] != repaired["generation"]
        from outbound import setup
        setup(dsn)
        assert inbound.status(operator_dsn, flower)["current"], "idempotent setup changed the epoch"
        return {
            "dataset_rows": rows,
            "interrupted_generation": first,
            "unreadable_phase": interrupted_phase,
            "bootstrap": copied,
            "busy_copy_observation": observation,
            "bootstrap_verification": copy_check,
            "archive_replay": archived,
            "apply_crashes": crashes,
            "outage_load_seconds": outage,
            "backlog_drain": backlog,
            "lost_history": lost,
            "lost_status": report,
            "rebuilt_generation": recovered["generation"],
            "history_verification": history_check,
            "incompatible_status": mismatch,
            "reverted_publication_status": reverted,
            "final_snapshot": last["snapshot"],
            "final_verification": compare(dsn, flower, operator_dsn),
        }


if __name__ == "__main__":
    if len(sys.argv) == 3:
        _child(sys.argv[1], sys.argv[2])
    else:
        with Flower() as flower:
            print(json.dumps(run(os.environ["PG_DSN"], flower), indent=2))
