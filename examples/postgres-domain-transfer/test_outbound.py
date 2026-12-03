"""Recipient and independent PostgreSQL writer regression tests."""

import os
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

import outbound
import psycopg2
from flower import Flower, FlowerError
from processes import flower_node, postgres
from rehearsal import provision


class Recipient(unittest.TestCase):
    def test_repeated_setup_cannot_reopen_a_lost_authority_record(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='flower',adoption='original'")
                cur.execute("TRUNCATE delivery_bridge.control")
            with self.assertRaisesRegex(ValueError, "recover the original control state"):
                outbound.control(dsn)
            with self.assertRaisesRegex(psycopg2.Error, "recover the original control state"):
                outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT phase FROM delivery_bridge.control")
                self.assertEqual(cur.fetchall(), [])
                cur.execute("DROP TABLE delivery_bridge.control")
            with self.assertRaisesRegex(psycopg2.Error, "Missing delivery authority table"):
                outbound.setup(dsn)

    def test_only_original_flower_can_finish_interrupted_adoption(self):
        target = Path(os.environ.get("CARGO_TARGET_DIR", Path(__file__).resolve().parents[2] / "target"))
        node = target / "release/cargo-flower"
        wasm = target / "wasm32-unknown-unknown/release/delivery_transfer.wasm"
        with tempfile.TemporaryDirectory() as name:
            logs = Path(name)
            (logs / "original").mkdir()
            (logs / "other").mkdir()
            with (postgres(logs) as dsn, flower_node(node, wasm, logs / "other"), Flower() as other):
                outbound.setup(dsn)
                with outbound.transaction(dsn) as cur:
                    cur.execute("INSERT INTO public.route_plan VALUES ('X',NULL,0)")
                # A second deployment has a complete, earlier snapshot of the same primary.
                outbound.inbound.bootstrap(dsn, other)
                other_before = other.query("status")
                with (flower_node(node, wasm, logs / "original"), Flower() as original, Flower("delivery") as app):
                    outbound.inbound.rebuild(dsn, original)
                    mutate = original.mutate
                    def interrupt(when):
                        def lose_reply(name, args=None):
                            result = mutate(name, args)
                            if name == when:
                                raise ConnectionError(f"Lost {name} reply")
                            return result
                        return patch.object(original, "mutate", side_effect=lose_reply)
                    with interrupt("import_receipts"), self.assertRaisesRegex(ConnectionError, "import_receipts"):
                        outbound.adopt(dsn, original)
                    self.assertEqual(outbound.control(dsn)["phase"], "postgres")
                    prior = outbound.pg_deliver(dsn, "during-prepare", "X")
                    # After catch-up a fresh SQL connection from the same
                    # configured endpoint could land in a different history.
                    with closing(psycopg2.connect(dsn)) as admin:
                        admin.autocommit = True
                        with admin.cursor() as cur:
                            cur.execute("CREATE DATABASE rerouted")
                    alternate = psycopg2.extensions.make_dsn(dsn, dbname="rerouted")
                    outbound.setup(alternate)
                    resume, session = outbound.inbound.resume, outbound.logical.session
                    selected = dsn
                    def reroute_after_catchup(*args, **kwargs):
                        nonlocal selected
                        result = resume(*args, **kwargs)
                        selected = alternate
                        return result
                    with (patch.object(outbound.inbound, "resume", reroute_after_catchup),
                          patch.object(outbound.logical, "session", lambda _: session(selected)),
                          self.assertRaises(outbound.inbound.DifferentSource)):
                        outbound.adopt(dsn, original)
                    self.assertEqual(original.query("status")["authority"], "postgres")
                    self.assertEqual(outbound.control(dsn)["phase"], "postgres")
                    self.assertEqual(outbound.control(alternate)["phase"], "postgres")
                    with outbound.transaction(dsn) as cur:
                        cur.execute("""CREATE FUNCTION public.keep_writer() RETURNS trigger LANGUAGE plpgsql
                                       AS 'BEGIN RETURN OLD; END'""")
                        cur.execute("""CREATE TRIGGER keep_writer BEFORE UPDATE ON delivery_bridge.control
                                       FOR EACH ROW EXECUTE FUNCTION public.keep_writer()""")
                    with self.assertRaisesRegex(ValueError, "delivery_bridge.control.*no triggers"):
                        outbound.adopt(dsn, original)
                    self.assertEqual(original.query("status")["authority"], "postgres")
                    self.assertEqual(outbound.control(dsn)["phase"], "postgres")
                    with outbound.transaction(dsn) as cur:
                        cur.execute("DROP TRIGGER keep_writer ON delivery_bridge.control")
                    with interrupt("enable"), self.assertRaisesRegex(ConnectionError, "enable"):
                        outbound.adopt(dsn, original)
                    gate = outbound.control(dsn)
                    self.assertEqual(gate["phase"], "adopting")
                    accepted = app.mark("X", "original")
                    self.assertEqual(accepted["version"], 2)
                    with self.assertRaisesRegex(FlowerError, "COMMAND_CONFLICT"):
                        app.mark("another-delivery", "original")
                    def slot():
                        with outbound.transaction(dsn) as cur:
                            cur.execute("SELECT slot_name,restart_lsn,confirmed_flush_lsn FROM pg_replication_slots")
                            return cur.fetchall()
                    before = slot()
                    self.assertEqual(len(before), 1)
                    with self.assertRaisesRegex(ValueError, "different Flower target"):
                        outbound.adopt(dsn, other)
                    with self.assertRaises(outbound.inbound.DifferentSource):
                        outbound.inbound.rebuild(dsn, other)
                    self.assertEqual(slot(), before)
                    self.assertEqual(other.query("status"), other_before)
                    self.assertEqual(outbound.control(dsn), gate)
                    self.assertEqual(outbound.adopt(dsn, original)["phase"], "flower")
                    for receipt in (prior, accepted):
                        self.assertEqual(app.mark("X", receipt["command_id"]), receipt)

    def test_completed_exit_reads_the_locked_database_with_flower_stopped(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as completed:
            with closing(psycopg2.connect(completed)) as admin:
                admin.autocommit = True
                with admin.cursor() as cur:
                    cur.execute("CREATE DATABASE other")
            other = psycopg2.extensions.make_dsn(completed, dbname="other")
            outbound.setup(completed)
            outbound.setup(other)
            with outbound.transaction(completed) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit',slot_released=true")
            offline = Mock(spec=Flower)
            session = outbound.logical.session
            with patch.object(outbound.logical, "session", lambda _: session(other)):
                self.assertEqual(outbound.cutover(completed, offline, Path(name))["phase"], "postgres_exit")
            with (patch.object(outbound.logical, "session", lambda _: session(completed)),
                  self.assertRaisesRegex(ValueError, "Cannot cut over in PostgreSQL phase postgres")):
                outbound.cutover(other, offline, Path(name))
            offline.query.assert_not_called()

    def test_independent_writer_requires_the_installed_receipts_and_effects(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn:
            pg = provision(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("INSERT INTO public.route_plan VALUES ('X',NULL,1)")
                cur.execute("UPDATE delivery_bridge.control SET phase='verified'")
                source = outbound.inbound._schema(cur).identity
                cur.execute("""CREATE FUNCTION public.skip_install() RETURNS trigger LANGUAGE plpgsql
                               AS 'BEGIN RETURN NULL; END'""")
            state = {"source": source, "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 1}
            row = {"id": "X", "route": None, "stops": "1", "version": 1, "command_id": "known"}
            receipt = {"id": "X", "version": 1, "command_id": "known"}
            path = Path(name) / "frozen.jsonl"
            digest = outbound.logical.write_snapshot(path, state, [row], [receipt])
            outbound.logical.load(pg.operator, path)
            for damage, repair, error in (
                ("ALTER TABLE delivery_exit.receipts SET UNLOGGED",
                 "ALTER TABLE delivery_exit.receipts SET LOGGED", "ordinary logged table"),
                ("ALTER TABLE delivery_exit.route_plan ALTER stops TYPE double precision",
                 "ALTER TABLE delivery_exit.route_plan ALTER stops TYPE bigint", "exact column types"),
                ('ALTER TABLE delivery_exit.receipts ALTER command_id TYPE text COLLATE "POSIX"',
                 'ALTER TABLE delivery_exit.receipts ALTER command_id TYPE text COLLATE "C"', "collations"),
                ("ALTER TABLE delivery_exit.effects DROP CONSTRAINT effects_pkey",
                 "ALTER TABLE delivery_exit.effects ADD PRIMARY KEY(id)", "immediate unique keys"),
                ("""CREATE TRIGGER skip_future BEFORE INSERT ON delivery_exit.receipts FOR EACH ROW
                    WHEN (NEW.command_id='next') EXECUTE FUNCTION public.skip_install()""",
                 "DROP TRIGGER skip_future ON delivery_exit.receipts", "no triggers"),
                ("""CREATE CONSTRAINT TRIGGER deferred AFTER INSERT ON delivery_exit.effects
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.skip_install()""",
                 "DROP TRIGGER deferred ON delivery_exit.effects", "no triggers"),
                ("CREATE RULE skip AS ON INSERT TO delivery_exit.effects DO INSTEAD NOTHING",
                 "DROP RULE skip ON delivery_exit.effects", "rewrite rules"),
                ("ALTER TABLE delivery_bridge.receipts ENABLE ROW LEVEL SECURITY",
                 "ALTER TABLE delivery_bridge.receipts DISABLE ROW LEVEL SECURITY", "row security"),
            ):
                with self.subTest(damage=damage):
                    with outbound.transaction(dsn) as cur:
                        cur.execute(damage)
                    with self.assertRaisesRegex(ValueError, error):
                        outbound.install(pg.operator, state, digest)
                    self.assertEqual(outbound.control(dsn)["phase"], "verified")
                    with outbound.transaction(dsn) as cur:
                        cur.execute(repair)
            # Independently check the installed rows and control record even
            # after a clean catalog check. Inject an inconsistency in this local
            # transaction, just before the final route lock and authority change.
            lock = outbound.inbound.lock_exit_plans
            for statement, error in (
                ("INSERT INTO delivery_exit.receipts VALUES ('extra','X',2)", "receipts differs"),
                ("UPDATE delivery_exit.effects SET version=2 WHERE id='X'", "effects differs"),
                ("UPDATE delivery_bridge.control SET adoption='different'", "Unexpected change to the PostgreSQL authority"),
            ):
                with self.subTest(statement=statement):
                    def change_before_lock(cur, source, change=statement):
                        cur.execute(change)
                        lock(cur, source)
                    with (patch.object(outbound.inbound, "lock_exit_plans", change_before_lock),
                          self.assertRaisesRegex(ValueError, error)):
                        outbound.install(dsn, state, digest)
                    self.assertEqual(outbound.control(dsn)["phase"], "verified")
            with outbound.transaction(dsn) as cur:
                # With filtering, both the loaded receipt and its expected copy
                # disappear from the restricted operator's comparisons.
                cur.execute("ALTER TABLE delivery_stage.receipts ENABLE ROW LEVEL SECURITY")
                cur.execute("ALTER TABLE delivery_stage.receipts FORCE ROW LEVEL SECURITY")
            with self.assertRaisesRegex(psycopg2.errors.InsufficientPrivilege, "row.level security"):
                outbound.install(pg.operator, state, digest)
            self.assertEqual(outbound.control(dsn)["phase"], "verified")
            with outbound.transaction(dsn) as cur:
                cur.execute("ALTER TABLE delivery_stage.receipts DISABLE ROW LEVEL SECURITY")
            outbound.install(pg.operator, state, digest)
            self.assertEqual(outbound.pg_deliver(dsn, "known", "X"), receipt)
            self.assertEqual(outbound.pg_deliver(dsn, "next", "X")["version"], 2)

    def test_keys_are_byte_exact_with_a_caller_supplied_collation(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("INSERT INTO public.route_plan VALUES ('X',NULL,0),('x',NULL,0)")
            def collated(statement, params):
                with outbound.transaction(dsn) as cur:
                    cur.execute(statement, params)
                    return cur.fetchone()
            mark = 'SELECT * FROM delivery_bridge.mark(%s COLLATE "POSIX",%s COLLATE "POSIX")'
            self.assertEqual(collated(mark, ("one", "X")), ("one", "X", 1))
            self.assertEqual(collated(mark, ("one", "X")), ("one", "X", 1))
            self.assertEqual(collated(mark, ("ONE", "x")), ("ONE", "x", 1))
            with self.assertRaisesRegex(psycopg2.Error, "conflicts with the original"):
                collated(mark, ("one", "x"))
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='flower',adoption='A'")
            event = ('SELECT delivery_bridge.apply_event(%s COLLATE "POSIX",%s COLLATE "POSIX",'
                     '%s COLLATE "POSIX",%s)')
            self.assertEqual(collated(event, ("A", "two", "X", 2)), ("applied",))
            self.assertEqual(collated(event, ("A", "two", "X", 2)), ("duplicate",))
            with self.assertRaisesRegex(psycopg2.Error, "different delivery adoption"):
                collated(event, ("a", "two", "X", 2))

    def test_install_observes_commit_immediately_before_final_lock(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("INSERT INTO public.route_plan VALUES ('route','old',1)")
                cur.execute("UPDATE delivery_bridge.control SET phase='verified'")
                cur.execute("ALTER ROLE rehearsal SET default_transaction_isolation='repeatable read'")
                cur.execute("ALTER ROLE rehearsal SET synchronous_commit='off'")
                source = outbound.inbound._schema(cur).identity
            with closing(psycopg2.connect(dsn)) as check, check.cursor() as cur:
                cur.execute("SHOW transaction_isolation")
                self.assertEqual(cur.fetchone(), ("repeatable read",))
                cur.execute("SHOW synchronous_commit")
                self.assertEqual(cur.fetchone(), ("off",))
            state = {"source": source, "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 0}
            path = Path(tmp) / "frozen.jsonl"
            row = {"id": "route", "route": "old", "stops": "1", "version": 0, "command_id": None}
            digest = outbound.logical.write_snapshot(path, state, [row], [])
            outbound.logical.load(dsn, path)
            lock_plans = outbound.inbound.lock_exit_plans

            def concurrent_planner_commit(cur, source):
                # The operator has read its stage. The planner still sees 'verified'
                # and will leave these changes for the operator's final merge.
                with outbound.transaction(dsn) as planner:
                    planner.execute("UPDATE public.route_plan SET route='new' WHERE id='route'")
                    planner.execute("INSERT INTO public.route_plan VALUES ('late',NULL,2)")
                lock_plans(cur, source)
                cur.execute("SHOW synchronous_commit")
                self.assertEqual(cur.fetchone(), ("on",))

            with patch.object(outbound.inbound, "lock_exit_plans", concurrent_planner_commit):
                outbound.install(dsn, state, digest)
            self.assertEqual(outbound.control(dsn)["phase"], "postgres_exit")
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT id,route,stops FROM delivery_exit.route_plan ORDER BY id")
                self.assertEqual(cur.fetchall(), [("late", None, 2), ("route", "new", 1)])

    def test_replica_planner_writes_and_direct_commit_policy(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT epoch FROM delivery_bridge.plan_schema_epoch")
                epoch = cur.fetchone()
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT epoch FROM delivery_bridge.plan_schema_epoch")
                self.assertEqual(cur.fetchone(), epoch)
                cur.execute("UPDATE delivery_bridge.control SET phase='flower',adoption='A'")
            # These clients call the restricted SQL entry points without the connector.
            with closing(psycopg2.connect(dsn)) as raw, raw.cursor() as cur:
                cur.execute("SET synchronous_commit=off")
                cur.execute("SET LOCAL ROLE delivery_worker")
                cur.execute("SELECT delivery_bridge.apply_event('A','accepted','key',1)")
                cur.execute("SHOW synchronous_commit")
                self.assertEqual(cur.fetchone(), ("on",))
                raw.commit()
                cur.execute("SHOW synchronous_commit")
                self.assertEqual(cur.fetchone(), ("off",))
                cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit'")
                cur.execute("SET LOCAL session_replication_role=replica")
                cur.execute("INSERT INTO public.route_plan VALUES ('key','old',1),('remove',NULL,0)")
                cur.execute("UPDATE public.route_plan SET route='new' WHERE id='key'")
                cur.execute("DELETE FROM public.route_plan WHERE id='remove'")
                cur.execute("SELECT id,route FROM delivery_exit.route_plan")
                self.assertEqual(cur.fetchall(), [("key", "new")])
                raw.commit()
                cur.execute("SET LOCAL ROLE delivery_client")
                cur.execute("SELECT * FROM delivery_bridge.mark('next','key')")
                cur.execute("SHOW synchronous_commit")
                self.assertEqual(cur.fetchone(), ("on",))
                raw.commit()
                cur.execute("SET LOCAL session_replication_role=replica")
                cur.execute("TRUNCATE public.route_plan")
                cur.execute("SELECT id FROM delivery_exit.route_plan")
                self.assertEqual(cur.fetchall(), [])

    def test_install_keeps_application_constraints_on_the_planning_source(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn:
            with outbound.transaction(dsn) as cur:
                cur.execute("""CREATE TABLE public.route_plan(
                    id text COLLATE "C" PRIMARY KEY CHECK (octet_length(id) BETWEEN 1 AND 100),
                    route text UNIQUE CHECK (octet_length(route)<=16384),
                    stops bigint NOT NULL CONSTRAINT early_limit CHECK (stops>=0))""")
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                outbound.inbound._schema(cur)
                cur.execute("ALTER TABLE public.route_plan DROP CONSTRAINT early_limit")
                cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit'")
                cur.execute("SET LOCAL ROLE delivery_planner")
                cur.execute("INSERT INTO public.route_plan VALUES ('A','west',-1)")
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT * FROM delivery_exit.route_plan")
                self.assertEqual(cur.fetchall(), [("A", "west", -1)])

    def test_exit_mirrors_rows_after_cascading_planner_triggers(self):
        with tempfile.TemporaryDirectory() as name, postgres(Path(name)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit'")
                # PostgreSQL fires AFTER triggers of the same kind in name order.
                # This application's changes run before the delivery mirror.
                cur.execute("""CREATE FUNCTION public.assign_route() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF TG_OP='TRUNCATE' THEN
                            INSERT INTO public.route_plan VALUES ('default',NULL,0);
                        ELSIF TG_OP='DELETE' THEN
                            INSERT INTO public.route_plan VALUES (OLD.id,'reused',42);
                        ELSIF NEW.route='assign' THEN
                            UPDATE public.route_plan SET id=NEW.id||'-assigned',route=NULL WHERE id=NEW.id;
                        END IF;
                        RETURN NULL;
                    END $$;
                    CREATE TRIGGER assign_route AFTER INSERT OR UPDATE OR DELETE ON public.route_plan
                        FOR EACH ROW EXECUTE FUNCTION public.assign_route();
                    CREATE TRIGGER assign_defaults AFTER TRUNCATE ON public.route_plan
                        FOR EACH STATEMENT EXECUTE FUNCTION public.assign_route()""")
            def check(statement, expected):
                with outbound.transaction(dsn) as cur:
                    cur.execute("SET LOCAL ROLE delivery_planner")
                    cur.execute(statement)
                with outbound.transaction(dsn) as cur:
                    cur.execute("SELECT id,route,stops FROM public.route_plan ORDER BY id")
                    self.assertEqual(cur.fetchall(), expected)
                    cur.execute("SELECT id,route,stops FROM delivery_exit.route_plan ORDER BY id")
                    self.assertEqual(cur.fetchall(), expected)
            check("INSERT INTO route_plan VALUES ('A','assign',1)", [("A-assigned", None, 1)])
            check("UPDATE route_plan SET id='B',route='assign'", [("B-assigned", None, 1)])
            check("DELETE FROM route_plan", [("B-assigned", "reused", 42)])
            check("TRUNCATE route_plan", [("default", None, 0)])
            self.assertEqual(outbound.pg_deliver(dsn, "after-reset", "default")["version"], 1)

    def test_worker_reconnects_without_repolling_an_ambiguous_claim(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            client = Mock()
            errors = [FlowerError("transport", "lost reply"), {"claimed": 0},
                      FlowerError("overloaded", "retry later", 3000),
                      FlowerError("unauthorized", "credentials rejected")]
            with patch.object(outbound, "worker_once", side_effect=errors) as polls, \
                    patch.object(outbound.time, "sleep") as sleep, redirect_stderr(StringIO()):
                with self.assertRaisesRegex(FlowerError, "credentials rejected"):
                    outbound.run_worker(dsn, client, once=False, lease_ms=2000)
                self.assertEqual([x.args[0] for x in sleep.call_args_list], [2, .25, 3])
                self.assertEqual(polls.call_count, 4)
                self.assertEqual(client.close.call_count, 2)
            with patch.object(outbound, "worker_once", side_effect=psycopg2.OperationalError("connection closed")) as polls, \
                    patch.object(outbound.time, "sleep"), redirect_stderr(StringIO()):
                with self.assertRaises(psycopg2.OperationalError):
                    outbound.run_worker(dsn, client, once=False, lease_ms=1000)
                self.assertEqual(polls.call_count, 6)

    def test_worker_coalesces_only_after_settling_a_partial_live_batch(self):
        events = []
        client = Mock(batch_complete=True)
        for value in (-1, 1001):
            with self.assertRaisesRegex(ValueError, "coalescing"):
                outbound.run_worker("", client, once=False, lease_ms=1000, coalesce_ms=value)
        claims = [{"id": str(n), "token": str(n)} for n in range(outbound.PAGE)]
        client.poll.side_effect = [claims[:2], claims, FlowerError("unauthorized", "stop")]
        def finish(queue, reports, *, next_claim):
            events.append(("settled", len(reports), next_claim))
            return []
        client.complete_batch.side_effect = finish
        def committed(dsn, items, connection):
            return [(item, "applied") for item in items]
        with (patch.object(outbound.logical, "session"), patch.object(outbound, "commit_claims", committed),
              patch.object(outbound.time, "sleep", side_effect=lambda delay: events.append(("sleep", delay))),
              redirect_stdout(StringIO())):
            with self.assertRaisesRegex(FlowerError, "stop"):
                outbound.run_worker("", client, once=False, lease_ms=1000, coalesce_ms=20)
            self.assertEqual(events, [("settled", 2, None), ("sleep", .020), ("settled", outbound.PAGE, None)])
            events.clear()
            client.poll.side_effect = [claims[:2]]
            outbound.run_worker("", client, once=True, lease_ms=1000, coalesce_ms=20)
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0][:2], ("settled", 2))
            self.assertEqual(events[0][2]["limit"], outbound.PAGE - 2)

    def test_planner_update_keeps_concurrent_delivery_visible(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='postgres_exit'")
                cur.execute("INSERT INTO public.route_plan VALUES ('route','old',1)")
            with closing(psycopg2.connect(dsn)) as planner, closing(psycopg2.connect(dsn)) as application:
                with planner.cursor() as cur:
                    cur.execute("UPDATE public.route_plan SET route='new' WHERE id='route'")
                def deliver():
                    with application, application.cursor() as cur:
                        cur.execute("SELECT * FROM delivery_bridge.mark('arrival','route')")
                        return cur.fetchone()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    command = pool.submit(deliver)
                    try:
                        with planner.cursor() as cur:
                            # Force the command to encounter the planner's live update.
                            deadline = time.monotonic() + 5
                            while not command.done():
                                cur.execute("SELECT cardinality(pg_blocking_pids(%s))",
                                            (application.get_backend_pid(),))
                                if cur.fetchone()[0]:
                                    break
                                if time.monotonic() > deadline:
                                    self.fail("Delivery did not encounter the concurrent update")
                                time.sleep(.005)
                    finally:
                        planner.commit()
                    self.assertEqual(command.result(5), ("arrival", "route", 1))
            self.assertEqual(outbound.pg_deliver(dsn, "arrival", "route")["version"], 1)
            with patch.dict(os.environ, PGCLIENTENCODING="LATIN1"):
                confirmed = outbound.pg_deliver(dsn, "delivered📦", "route")
                self.assertEqual(confirmed, {"command_id": "delivered📦", "id": "route", "version": 2})


    def test_lease_settlement_and_unknown_history(self):
        class Claims:
            batch_complete = True

            def __init__(self):
                self.settled = []
                self.message = "claim token mismatch"

            def poll(self, *args):
                return [{"id": str(n), "token": str(n), "payload": {
                    "adoption": "original", "receipt": {"id": "route", "command_id": str(n), "version": n}}}
                        for n in (1, 2)]

            def complete_batch(self, queue, jobs, *, next_claim=None):
                raise FlowerError("INVALID_VALUE", self.message, business_refusal=True)

            def complete(self, queue, job, token, *, next_claim=None):
                if job == "1":
                    raise FlowerError("INVALID_VALUE", self.message, business_refusal=True)
                self.settled.append(job)
                return []

        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='adopting',adoption='original'")
                cur.execute("SELECT delivery_bridge.apply_event('original','1','route',1)")
                self.assertEqual(cur.fetchone(), ("deferred",))
                cur.execute("SELECT count(*) FROM delivery_bridge.receipts")
                self.assertEqual(cur.fetchone(), (0,))
                cur.execute("UPDATE delivery_bridge.control SET phase='flower'")
            claims = Claims()
            first = outbound.worker_once(dsn, claims)
            self.assertEqual((first["lost_claims"], first["applied"], claims.settled), (1, 2, ["2"]))
            replay = outbound.worker_once(dsn, claims)
            self.assertEqual((replay["lost_claims"], replay["duplicates"]), (1, 2))
            claims.message = "the claim was taken in another history"
            with self.assertRaisesRegex(FlowerError, "another history"):
                outbound.worker_once(dsn, claims)

    def test_worker_commits_chained_claims_within_one_page(self):
        requests = []
        def claim(n):
            return {"id": str(n), "token": str(n), "payload": {
                "adoption": "original", "receipt": {"id": "route", "command_id": str(n), "version": n}}}

        class Claims:
            batch_complete = False  # Older hosts never advertise batch completion.

            def poll(self, queue, owner, limit, lease_ms):
                requests.append(("poll", owner, limit, lease_ms))
                return [claim(1)]

            def complete(self, queue, job, token, *, next_claim=None):
                requests.append(("complete", job, next_claim))
                if next_claim is not None:
                    return [claim(3), claim(2)]
                return []

        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            outbound.setup(dsn)
            with outbound.transaction(dsn) as cur:
                cur.execute("UPDATE delivery_bridge.control SET phase='flower',adoption='original'")
            with patch.object(outbound, "PAGE", 3):
                summary = outbound.worker_once(dsn, Claims(), "recipient", 10000)
            self.assertEqual(summary, {"claimed": 3, "applied": 3, "duplicates": 0, "deferred": 0})
            self.assertEqual(requests, [("poll", "recipient", 3, 10000),
                                        ("complete", "1", {"owner": "recipient", "limit": 2, "lease_ms": 10000}),
                                        ("complete", "2", None), ("complete", "3", None)])
            with outbound.transaction(dsn) as cur:
                cur.execute("SELECT command_id,version FROM delivery_bridge.effects WHERE id='route'")
                self.assertEqual(cur.fetchall(), [("3", 3)])


if __name__ == "__main__":
    unittest.main()
