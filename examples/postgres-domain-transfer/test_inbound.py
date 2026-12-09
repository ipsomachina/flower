"""Private PostgreSQL/Flower regression for source history and snapshot acquisition."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Event, Timer
from unittest.mock import patch

import inbound
import outbound
import psycopg2
from flower import Flower
from processes import flower_node, postgres
from rehearsal import provision


class SourceBoundaryTest(unittest.TestCase):
    def test_rejects_non_durable_primary(self):
        for setting in ("fsync", "full_page_writes"):
            with self.subTest(setting=setting), tempfile.TemporaryDirectory() as name, \
                    postgres(Path(name)) as dsn, closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
                cur.execute(f"ALTER SYSTEM SET {setting} TO off")
                cur.execute("SELECT pg_reload_conf()")
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    cur.execute("SELECT current_setting(%s)", (setting,))
                    if cur.fetchone()[0] == "off":
                        break
                    time.sleep(.01)
                else:
                    self.fail(f"postmaster did not reload {setting}")
                with self.assertRaisesRegex(inbound.UnsafeSource, setting):
                    inbound._source(cur)

    def test_marker_overrides_only_asynchronous_commit(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn, \
                closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
            cur.execute("SET synchronous_commit=off")
            inbound.emit_marker(cur)
            marker_lsn, override = cur.fetchone()
            self.assertEqual(override, "on")
            cur.execute("SELECT pg_current_wal_flush_lsn() >= %s::pg_lsn, current_setting('synchronous_commit')",
                        (marker_lsn,))
            self.assertEqual(cur.fetchone(), (True, "off"))
            conn.autocommit = False
            for mode in ("off", "remote_apply"):
                with conn:
                    cur.execute("SELECT set_config('synchronous_commit',%s,true)", (mode,))
                    inbound.emit_marker(cur)
                    cur.execute("SHOW synchronous_commit")
                    self.assertEqual(cur.fetchone()[0], "on" if mode == "off" else mode)

    def test_post_exit_source_ddl_refreshes_the_independent_plans(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn, \
                closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
            db = provision(dsn)
            cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit',slot_released=true")
            cur.execute("INSERT INTO public.route_plan VALUES ('A','west',1),('B',NULL,2)")
            self.assertEqual(outbound.pg_deliver(db.client, "old", "A")["version"], 1)
            cur.execute("SET session_replication_role=replica")
            cur.execute("ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+9")
            cur.execute("""ALTER TABLE public.route_plan DROP COLUMN route,
                        ADD COLUMN route text DEFAULT 'new',ADD COLUMN planner_note text""")
            cur.execute("""ALTER TABLE public.route_plan ALTER id TYPE text COLLATE "C" USING ('new-'||id)""")
            cur.execute("RESET session_replication_role")
            cur.execute("SELECT id,route,stops FROM delivery_exit.route_plan ORDER BY id")
            self.assertEqual(cur.fetchall(), [("new-A", "new", 10), ("new-B", "new", 11)])
            self.assertEqual(outbound.pg_deliver(db.client, "old", "A")["version"], 1)
            self.assertEqual(outbound.pg_deliver(db.client, "next", "new-A")["version"], 1)
            with self.assertRaisesRegex(psycopg2.Error, "v1 column types"):
                cur.execute("ALTER TABLE public.route_plan ALTER stops TYPE double precision")

            # Setup also fixes an exit projection left stale by an older installer.
            cur.execute("UPDATE delivery_exit.route_plan SET stops=1 WHERE id='new-A'")
            outbound.setup(dsn)
            cur.execute("SELECT xmin::text,stops FROM delivery_exit.route_plan WHERE id='new-A'")
            restored = cur.fetchone()
            self.assertEqual(restored[1], 10)
            outbound.setup(dsn)
            cur.execute("SELECT xmin::text,stops FROM delivery_exit.route_plan WHERE id='new-A'")
            self.assertEqual(cur.fetchone(), restored)

            # A migration with an old transaction snapshot cannot safely refresh
            # rows committed by a concurrent planner. Other tables are independent.
            with closing(inbound._session(dsn)) as migration, migration.cursor() as ddl:
                ddl.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
                ddl.execute("SELECT id FROM public.route_plan ORDER BY id")
                cur.execute("INSERT INTO public.route_plan (id,route,stops) VALUES ('late',NULL,5)")
                ddl.execute("CREATE TABLE unrelated(n bigint)")
                ddl.execute("ALTER TABLE unrelated ALTER n TYPE bigint USING n+1")
                with self.assertRaisesRegex(psycopg2.Error, "READ COMMITTED"):
                    ddl.execute("ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+1")
                ddl.execute("ROLLBACK")
            cur.execute("SELECT stops FROM delivery_exit.route_plan WHERE id='late'")
            self.assertEqual(cur.fetchone(), (5,))

    def test_setup_preserves_a_retired_planning_endpoint(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn, \
                closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
            db = provision(dsn)
            cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit',slot_released=true")
            cur.execute("INSERT INTO public.route_plan VALUES ('A','old',1)")
            cur.execute("""BEGIN;
                LOCK TABLE public.route_plan,delivery_exit.route_plan IN ACCESS EXCLUSIVE MODE;
                REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON public.route_plan FROM delivery_planner;
                DROP TRIGGER delivery_plan_mirror ON public.route_plan;
                DROP TRIGGER delivery_plan_truncate ON public.route_plan;
                GRANT USAGE ON SCHEMA delivery_exit TO delivery_planner;
                GRANT SELECT,INSERT,UPDATE,DELETE,TRUNCATE ON delivery_exit.route_plan TO delivery_planner;
                COMMIT""")
            with closing(inbound._session(db.planner)) as planner, planner.cursor() as routes:
                routes.execute("INSERT INTO delivery_exit.route_plan VALUES ('B','native',2)")
                with self.assertRaisesRegex(psycopg2.Error, "planning mirror retired or incomplete"):
                    outbound.setup(dsn)
                with self.assertRaises(psycopg2.errors.InsufficientPrivilege):
                    routes.execute("UPDATE public.route_plan SET stops=10 WHERE id='A'")
                routes.execute("UPDATE delivery_exit.route_plan SET stops=3 WHERE id='B' RETURNING stops")
                self.assertEqual(routes.fetchall(), [(3,)])
                self.assertEqual(outbound.pg_deliver(db.client, "new", "B")["version"], 1)

    def test_follow_keepalive_restart_and_schema_change(self):
        target = Path(os.environ.get("CARGO_TARGET_DIR", Path(__file__).resolve().parents[2] / "target"))
        node = target / "release/cargo-flower"
        wasm = target / "wasm32-unknown-unknown/release/delivery_transfer.wasm"

        @contextmanager
        def follower(dsn, archive):
            env = dict(os.environ, PG_DSN=dsn, DELIVERY_ARCHIVE_DIR=str(archive))
            with subprocess.Popen([sys.executable, Path(inbound.__file__), "follow"], env=env,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
                try:
                    yield proc
                finally:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(10)

        def until(proc, read, condition):
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    self.fail(f"Follower exited early: {proc.stdout.read()}")
                observed = read()
                if condition(observed):
                    return observed
                time.sleep(.025)
            self.fail(f"Follower did not reach expected state, last observation {observed!r}")

        with tempfile.TemporaryDirectory() as name:
            logs = Path(name)
            with (postgres(logs) as dsn, flower_node(node, wasm, logs), Flower() as flower,
                  closing(inbound._session(dsn)) as conn, conn.cursor() as cur):
                db = provision(dsn)
                cur.execute("ALTER SYSTEM SET wal_sender_timeout='2s'")
                cur.execute("SELECT pg_reload_conf()")
                cur.execute("CREATE TABLE unrelated(n integer)")
                initial = inbound.bootstrap(db.operator, flower)["position"]
                def slot():
                    cur.execute("""SELECT slot.active_pid, slot.confirmed_flush_lsn::text, stat.reply_time
                        FROM pg_replication_slots slot LEFT JOIN pg_stat_replication stat ON stat.pid=slot.active_pid
                        WHERE slot.slot_name LIKE 'flower_delivery_v1_%'""")
                    return cur.fetchone()
                archive = logs / "archive"
                archive.mkdir()
                with follower(db.operator, archive) as proc:
                    until(proc, slot, lambda s: s[0] is not None)
                    cur.execute("INSERT INTO unrelated VALUES (1)")
                    cur.execute("SELECT pg_current_wal_insert_lsn()::text")
                    self.assertGreater(inbound.lsn_value(cur.fetchone()[0]), inbound.lsn_value(initial))
                    reply = until(proc, slot, lambda s: s[2] is not None)[2]
                    pid, confirmed, _ = until(proc, slot, lambda s: s[2] is not None and s[2] > reply)
                    self.assertEqual(confirmed, initial)
                    self.assertEqual(flower.query("status")["position"], initial)
                    self.assertEqual(inbound.status(db.operator, flower)["transfer_state"], "busy")
                    proc.kill()
                    proc.wait(10)
                # The sender received a keepalive at a later WAL end. With no
                # explicit target commit, a fresh reader must still be able to resume.
                inbound.resume(db.operator, flower)
                with follower(db.operator, archive) as proc:
                    new_pid = until(proc, slot, lambda s: s[0] is not None)[0]
                    self.assertNotEqual(pid, new_pid)
                    cur.execute("INSERT INTO public.route_plan VALUES ('A','north',1),('B',NULL,2)")
                    cur.execute("SELECT pg_logical_emit_message(false,'unrelated',repeat('x',100000))::text")
                    noise = inbound.lsn_value(cur.fetchone()[0])
                    end = until(proc, slot, lambda s: inbound.lsn_value(s[1]) >= noise)
                    self.assertEqual(end[0], new_pid)
                    proc.terminate()
                    report = json.loads(proc.communicate(timeout=10)[0])
                    self.assertEqual(proc.returncode, 0)
                    self.assertEqual(report["changes"], 2)
                    self.assertGreaterEqual(inbound.lsn_value(report["position"]), noise)
                state = flower.query("status")
                self.assertEqual(state["position"], report["position"])
                records = [json.loads(line) for path in archive.glob("*.jsonl") for line in path.read_text().splitlines()]
                self.assertEqual([r["change"]["id"] for r in records if "change" in r], ["A", "B"])
                with follower(db.operator, archive) as proc:
                    until(proc, slot, lambda s: s[0] is not None)
                    cur.execute("ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+1")
                    diagnostic = json.loads(proc.communicate(timeout=10)[0])
                    self.assertEqual(proc.returncode, 1)
                    self.assertEqual(diagnostic["error"], "SchemaMismatch")
                self.assertEqual(flower.query("status")["phase"], "invalid")
                self.assertEqual(inbound.rebuild(db.operator, flower)["copy_rows"], 2)
                self.check_stop_before_commit(db.operator, flower, cur, slot)

    def check_stop_before_commit(self, dsn, flower, cur, slot):
        before = flower.query("status")
        stop = Event()
        feed = inbound.Transactions.feed
        interrupted = []

        def consume(decoder, payload):
            transaction = feed(decoder, payload)
            if payload[:1] == b"I":
                interrupted.append(decoder.changes[0]["id"])
                stop.set()
            return transaction

        def write_plans():
            cur.execute("INSERT INTO public.route_plan VALUES ('C','east',3),('D','west',4)")

        timeout = Timer(10, stop.set)
        timeout.start()
        try:
            with patch.object(inbound.Transactions, "feed", consume):
                report = inbound.follow(dsn, flower, stop=stop, ready=write_plans)
        finally:
            timeout.cancel()
            timeout.join()
        self.assertEqual(interrupted, ["C"])
        self.assertEqual(report["changes"], 0)
        self.assertEqual(report["position"], before["position"])
        self.assertEqual(flower.query("status"), before)
        self.assertLessEqual(inbound.lsn_value(slot()[1]), inbound.lsn_value(before["position"]))
        bound = {key: before[key] for key in ("generation", "position", "serial")}
        self.assertEqual([r["id"] for r in flower.query("rows", dict(bound, after=None, limit=8))["items"]],
                         ["A", "B"])
        resumed = inbound.resume(dsn, flower)
        self.assertEqual(resumed["changes"], 2)
        bound["position"] = resumed["position"]
        self.assertEqual([r["id"] for r in flower.query("rows", dict(bound, after=None, limit=8))["items"]],
                         ["A", "B", "C", "D"])

    def test_copy_catchup_and_history_boundaries(self):
        target = Path(os.environ.get("CARGO_TARGET_DIR", Path(__file__).resolve().parents[2] / "target"))
        node = target / "release/cargo-flower"
        wasm = target / "wasm32-unknown-unknown/release/delivery_transfer.wasm"
        with tempfile.TemporaryDirectory() as name:
            logs = Path(name)
            with postgres(logs) as dsn, flower_node(node, wasm, logs):
                db = provision(dsn)
                # The profile must still deliver UTF-8 bytes to pgoutput if the
                # operator's environment normally requests a different encoding.
                reader = psycopg2.extensions.make_dsn(db.operator, client_encoding="LATIN1")
                flower = Flower()
                self.addCleanup(flower.close)
                with closing(inbound._session(dsn)) as conn, conn.cursor() as cur:
                    cur.execute("INSERT INTO public.route_plan VALUES ('before',NULL,0)")
                    self.check_orphan(reader, flower)
                    self.check_truncate(reader, flower, cur)
                    self.check_origin(reader, flower, cur)
                    self.check_wrong_endpoint(dsn, reader, flower, logs)
                    self.check_replica_ddl(dsn, reader, flower, cur)
                    self.check_slot_acquisition(reader, flower, cur)
                    self.check_legacy_adoption_rebuild(reader, flower, cur)

    def check_orphan(self, reader, flower):
        def stop(event, info):
            if event == "snapshot_exported":
                raise ConnectionError("snapshot owner disconnected before target begin")
        with self.assertRaises(ConnectionError):
            inbound.bootstrap(reader, flower, hook=stop)
        self.assertEqual(flower.query("status")["phase"], "empty")
        state = inbound.status(reader, flower)
        self.assertEqual(state["transfer_state"], "orphan_slot")
        with self.assertRaisesRegex(inbound.HistoryLost, "already exists"):
            inbound.bootstrap(reader, flower)

    def check_truncate(self, reader, flower, cur):
        def truncate(event, info):
            if event == "snapshot_exported":
                cur.execute("SET lock_timeout='2s'")
                cur.execute("TRUNCATE public.route_plan")
                cur.execute("INSERT INTO public.route_plan VALUES ('after','café',1)")
        # No first session may pin the relation while snapshot creation or a
        # second session waits. The old snapshot cannot be published, even if
        # the truncated table already appears empty to the copy transaction.
        with self.assertRaisesRegex(inbound.RebuildRequired, "TRUNCATE"):
            inbound.rebuild(reader, flower, hook=truncate)
        self.assertEqual(flower.query("status")["phase"], "invalid")
        result = inbound.rebuild(reader, flower)
        self.assertEqual(result["copy_rows"], 1)
        cur.execute("COMMENT ON COLUMN public.route_plan.route IS 'Route assigned by the planner'")
        self.assertTrue(inbound.status(reader, flower)["current"])

    def check_origin(self, reader, flower, cur):
        conn = cur.connection
        cur.execute("SELECT pg_replication_origin_create('route_feed')")
        cur.execute("SELECT pg_replication_origin_session_setup('route_feed')")
        conn.autocommit = False
        with conn:
            cur.execute("SELECT pg_replication_origin_xact_setup('0/1234',now())")
            cur.execute("INSERT INTO public.route_plan VALUES ('star★','Tokyo 🚉',9223372036854775807)")
        conn.autocommit = True
        cur.execute("SELECT pg_replication_origin_session_reset()")
        applied = inbound.resume(reader, flower)
        self.assertEqual(applied["changes"], 1)
        state = flower.query("status")
        bound = {key: state[key] for key in ("generation", "position", "serial")}
        page = flower.query("rows", dict(bound, after=None, limit=32))
        self.assertEqual({(r["id"], r["route"], r["stops"]) for r in page["items"]},
                         {("after", "café", "1"), ("star★", "Tokyo 🚉", "9223372036854775807")})

    def check_wrong_endpoint(self, dsn, reader, flower, logs):
        before = flower.query("status")
        # A second cluster with the same database name has a different system
        # identifier. Even absence of the profile on it must leave the original
        # generation usable and its replication slot intact.
        alternate_logs = logs / "other"
        alternate_logs.mkdir()
        with postgres(alternate_logs) as other:
            with self.assertRaises(inbound.DifferentSource):
                inbound.resume(other, flower)
            with (closing(inbound._session(dsn)) as conn, conn.cursor() as cur,
                  inbound._replication(other) as repl, repl.cursor() as sender,
                  self.assertRaises(inbound.DifferentSource)):
                inbound._check_sender(sender, inbound._schema(cur))
        self.assertEqual(flower.query("status"), before)
        self.assertTrue(inbound.status(reader, flower)["current"])

    def check_replica_ddl(self, dsn, reader, flower, cur):
        cur.execute("SET session_replication_role=replica")
        try:
            cur.execute("ALTER TABLE public.route_plan ALTER COLUMN stops TYPE bigint USING (-stops)")
        finally:
            cur.execute("RESET session_replication_role")
        with self.assertRaisesRegex(inbound.SchemaMismatch, "schema or publication changed"):
            inbound.resume(reader, flower)
        self.assertEqual(flower.query("status")["phase"], "invalid")
        inbound.rebuild(reader, flower)
        self.assertEqual(self.flower_stops(flower), "-1")

        # Upgrading origin-only hooks must invalidate unverifiable history. A
        # second setup with intact hooks must preserve the recovered generation.
        cur.execute("ALTER EVENT TRIGGER flower_plan_ddl ENABLE")
        self.assertEqual(inbound.status(reader, flower)["transfer_state"], "SchemaMismatch")
        outbound.setup(dsn)
        with self.assertRaisesRegex(inbound.SchemaMismatch, "schema or publication changed"):
            inbound.resume(reader, flower)
        inbound.rebuild(reader, flower)
        outbound.setup(dsn)
        self.assertTrue(inbound.status(reader, flower)["current"])

    def check_slot_acquisition(self, reader, flower, cur):
        cur.execute("UPDATE public.route_plan SET stops=22 WHERE id='after'")
        original = inbound._check_sender

        def advance_slot(rep, catalog):
            original(rep, catalog)
            cur.execute("SELECT * FROM pg_replication_slot_advance(%s,pg_current_wal_flush_lsn())",
                        (inbound._slot(catalog.database_oid),))

        with (patch.object(inbound, "_check_sender", advance_slot),
              self.assertRaisesRegex(inbound.HistoryLost, "ahead of durable target")):
            inbound.resume(reader, flower)
        self.assertEqual(flower.query("status")["phase"], "invalid")
        inbound.rebuild(reader, flower)
        self.assertEqual(self.flower_stops(flower), "22")

    def check_legacy_adoption_rebuild(self, reader, flower, cur):
        state = flower.query("status")
        self.assertEqual(state["adoption"], "")
        cur.execute("UPDATE delivery_bridge.control SET phase='adopting',adoption=%s", (state["generation"],))
        cur.execute("TRUNCATE public.route_plan")
        with self.assertRaisesRegex(inbound.RebuildRequired, "TRUNCATE"):
            inbound.resume(reader, flower)
        inbound.rebuild(reader, flower)
        after = flower.query("status")
        self.assertNotEqual(after["generation"], state["generation"])
        self.assertEqual(after["adoption"], state["generation"])
        self.assertTrue(inbound.status(reader, flower)["current"])

    def flower_stops(self, flower):
        state = flower.query("status")
        bound = {key: state[key] for key in ("generation", "position", "serial")}
        rows = flower.query("rows", dict(bound, after=None, limit=32))["items"]
        return next(r["stops"] for r in rows if r["id"] == "after")
