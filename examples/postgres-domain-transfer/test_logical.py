"""Portable-reader regressions on a fresh PostgreSQL 17 cluster, with Flower offline."""

import multiprocessing
import os
import signal
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import logical
import psycopg2
from processes import postgres


def hold_export(path, state, ready):
    def rows():
        yield {"id": "partial", "route": "x" * 16384, "stops": "1", "command_id": None, "version": 0}
        ready.send(True)
        signal.pause()
    logical.write_snapshot(path, state, rows(), [])


class PortableReader(unittest.TestCase):
    def test_crashed_export_reuses_staging_and_keeps_published_file(self):
        state = {"source": "pg/1", "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 0}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            path = directory / "delivery.jsonl"
            logical.write_snapshot(path, state, [], [])
            original = path.read_bytes()
            ctx = multiprocessing.get_context("spawn")
            partials = []
            for _ in range(2):
                receive, send = ctx.Pipe(duplex=False)
                with closing(receive), closing(send):
                    writer = ctx.Process(target=hold_export, args=(path, state, send))
                    writer.start()
                    try:
                        self.assertTrue(receive.poll(15))
                        self.assertTrue(receive.recv())
                        with self.assertRaisesRegex(ValueError, "Another export owns"):
                            logical.write_snapshot(path, state, [], [])
                        pending, = (directory / ".flower-partial-exports").iterdir()
                        if (directory / path.name.upper()).exists():
                            # Distinct spellings of one directory entry on e.g. default APFS.
                            with self.assertRaisesRegex(ValueError, "Another export owns"):
                                logical.write_snapshot(directory / path.name.upper(), state, [], [])
                        partials.append(pending.stat().st_ino)
                        self.assertEqual(path.read_bytes(), original)
                    finally:
                        writer.kill()
                        writer.join(15)
                        writer.close()
            self.assertEqual(partials[0], partials[1])
            logical.write_snapshot(path, state, [], [])
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(list((directory / ".flower-partial-exports").iterdir()), [])
            self.assertEqual({entry.name for entry in directory.iterdir()}, {path.name, ".flower-partial-exports"})

    def test_transaction_writer_rejects_lossy_or_impossible_archives(self):
        state = {"source": "pg/1", "generation": "A", "snapshot": "0/10", "position": "0/10", "serial": 0}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "transaction.jsonl"
            logical.write_transaction(path, state, "0/10", "0/20", [])
            original = path.read_bytes()
            for change in (
                {"op": "patch", "id": "A", "stops": 9007199254740993},
                {"op": "put", "id": "A", "route": None},
                {"op": "move", "id": "A", "old_id": "A"},
                {"op": "delete", "id": "A", "route": None},
                {"op": "patch", "id": "A", "route": "x" * 16385},
            ):
                with self.subTest(change=change["op"]), self.assertRaises(ValueError):
                    logical.write_transaction(path, state, "0/10", "0/20", [change])
                self.assertEqual(path.read_bytes(), original)
            with self.assertRaisesRegex(ValueError, "Invalid transaction range"):
                logical.write_transaction(path, state, "0/F", "0/20", [])
            self.assertEqual(path.read_bytes(), original)

    def test_retry_after_storage_limit(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn:
            path = Path(tmp) / "frozen.jsonl"
            state = {"source": "pg/1", "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 0}
            row = {"id": "parcel📦", "route": "Café", "stops": "10", "command_id": None, "version": 0}
            with patch.dict(os.environ, DELIVERY_MAX_FILE_BYTES="80"):
                with self.assertRaisesRegex(ValueError, "increase the storage budget"):
                    logical.write_snapshot(path, state, [row], [])
                self.assertFalse(path.exists())
            with patch.dict(os.environ, DELIVERY_MAX_FILE_BYTES="2048"):
                logical.write_snapshot(path, state, [row], [])
            with (patch.dict(os.environ, DELIVERY_MAX_FILE_BYTES="80"),
                  self.assertRaisesRegex(ValueError, "increase the storage budget")):
                logical.load(dsn, path)
            with patch.dict(os.environ, DELIVERY_MAX_FILE_BYTES="2048", PGCLIENTENCODING="LATIN1"):
                self.assertEqual(logical.load(dsn, path)["records"], 1)

    def test_drifted_stage_rejects_lossy_types_and_discarded_receipts(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn, closing(psycopg2.connect(dsn)) as db:
            db.autocommit = True
            path = Path(tmp) / "snapshot.jsonl"
            state = {"source": "pg/1", "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 0}
            logical.write_snapshot(path, state, [], [])
            logical.load(dsn, path)
            # The receipt for a deleted plan must survive independently of all current rows.
            row = {"id": "A", "route": None, "stops": "9007199254740993", "command_id": None, "version": 0}
            receipt = {"id": "deleted", "command_id": "arrived", "version": 1}
            logical.write_snapshot(path, dict(state, serial=1), [row], [receipt])
            with db.cursor() as cur:
                cur.execute("ALTER TABLE delivery_stage.plans ALTER COLUMN stops TYPE double precision")
                with self.assertRaisesRegex(ValueError, "Incompatible private delivery_stage"):
                    logical.load(dsn, path)
                cur.execute("ALTER TABLE delivery_stage.plans ALTER COLUMN stops TYPE bigint")
                cur.execute("""CREATE FUNCTION delivery_stage.skip_row() RETURNS trigger LANGUAGE plpgsql
                    AS $$ BEGIN RETURN NULL; END $$;
                    CREATE TRIGGER skip_row BEFORE INSERT ON delivery_stage.receipts FOR EACH ROW
                    EXECUTE FUNCTION delivery_stage.skip_row()""")
                with self.assertRaisesRegex(ValueError, "Incompatible private delivery_stage"):
                    logical.load(dsn, path)
                cur.execute("DROP TRIGGER skip_row ON delivery_stage.receipts")
                self.assertEqual(logical.load(dsn, path)["records"], 2)
                cur.execute("""SELECT p.stops,r.id,r.command_id,r.version FROM delivery_stage.plans p
                    CROSS JOIN delivery_stage.receipts r""")
                self.assertEqual(cur.fetchall(), [(9007199254740993, "deleted", "arrived", 1)])
                cur.execute("TRUNCATE delivery_stage.control")
                with self.assertRaisesRegex(ValueError, "Missing or invalid delivery_stage control row"):
                    logical.load(dsn, path)

    def test_exact_snapshot_retry_preserves_ready_rows_and_verifies_bytes(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn, closing(psycopg2.connect(dsn)) as db:
            path = Path(tmp) / "snapshot.jsonl"
            state = {"source": "pg/1", "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 1}
            row = {"id": "A", "route": "West", "stops": "1", "command_id": "arrived", "version": 1}
            receipt = {key: row[key] for key in ("id", "command_id", "version")}
            logical.write_snapshot(path, state, [row], [receipt])
            loaded = logical.load(dsn, path)
            tuples = """SELECT c.xmin::text,p.xmin::text,r.xmin::text FROM delivery_stage.control c,
                        delivery_stage.plans p,delivery_stage.receipts r WHERE c.ready"""
            with db.cursor() as cur:
                cur.execute(tuples)
                before = cur.fetchall()
                self.assertEqual(len(before), 1)
                self.assertEqual(logical.load(dsn, path), loaded)
                cur.execute(tuples)
                self.assertEqual(cur.fetchall(), before)
                path.write_bytes(path.read_bytes().replace(b"West", b"East"))
                with self.assertRaisesRegex(ValueError, "checksum"):
                    logical.load(dsn, path)
                cur.execute(tuples)
                self.assertEqual(cur.fetchall(), before)

            # A different valid encoding of the same snapshot still imports.
            head = dict(logical.header("snapshot", state), serial=1)
            logical.write_file(path, head, [{"receipt": receipt}, {"row": row}])
            reordered = logical.load(dsn, path)
            self.assertNotEqual(reordered["sha256"], loaded["sha256"])
            self.assertEqual(reordered["boundary"], loaded["boundary"])

    def test_same_boundary_requires_the_same_plans_and_entire_ledger(self):
        with tempfile.TemporaryDirectory() as tmp, postgres(Path(tmp)) as dsn, closing(psycopg2.connect(dsn)) as db:
            path = Path(tmp) / "snapshot.jsonl"
            state = {"source": "pg/1", "generation": "A", "snapshot": "0/1", "position": "0/2", "serial": 1}
            rows = [{"id": str(i), "route": None, "stops": "9007199254740993", "command_id": None, "version": 0}
                    for i in range(logical.BATCH + 1)]
            receipt = {"id": "removed", "command_id": "arrived", "version": 1}
            logical.write_snapshot(path, state, rows, [receipt])
            original = logical.load(dsn, path)
            for plans, last in (
                (rows[:-1] + [dict(rows[-1], route="")], receipt),
                (rows[:-1], receipt),
                (rows, dict(receipt, id="different")),
                (rows[:-1] + [rows[0]], receipt),
            ):
                logical.write_snapshot(path, state, plans, [last])
                with self.assertRaisesRegex(ValueError, "Conflicting snapshot at the same boundary"):
                    logical.load(dsn, path)
                with db.cursor() as cur:
                    cur.execute("SELECT digest FROM delivery_stage.control WHERE ready")
                    self.assertEqual(cur.fetchall(), [(original["sha256"],)])
                    cur.execute("SELECT count(*) FROM delivery_stage.plans WHERE route IS NULL")
                    self.assertEqual(cur.fetchone(), (len(rows),))
                    cur.execute("SELECT command_id,id FROM delivery_stage.receipts")
                    self.assertEqual(cur.fetchall(), [("arrived", "removed")])
            # A seekless reader can also verify independently reordered, equivalent bytes.
            logical.write_snapshot(path, state, reversed(rows), [receipt])
            with open(path, "rb") as stream, patch.object(stream, "seekable", return_value=False), \
                    patch("logical.open", return_value=stream):
                reordered = logical.load(dsn, path)
            self.assertNotEqual(reordered["sha256"], original["sha256"])
            self.assertEqual(reordered["boundary"], original["boundary"])

    def test_reader_keeps_published_generation_across_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with postgres(directory) as dsn:
                path = directory / "domain.jsonl"
                state = {"source": "pg/1", "generation": "A", "snapshot": "0/1",
                         "position": "0/5", "serial": 1}
                first = {"id": "a", "route": "West", "stops": "10",
                         "command_id": "arrived-a", "version": 1}
                receipt = {k: first[k] for k in ("id", "command_id", "version")}
                logical.write_snapshot(path, state, [first], [receipt])
                logical.load(dsn, path)
                for identical in (True, False):
                    with self.subTest(identical=identical), closing(psycopg2.connect(dsn)) as old:
                        old.set_session(isolation_level="REPEATABLE READ", readonly=True)
                        with old.cursor() as cur:
                            # Establish the snapshot without touching either data table.
                            cur.execute("SELECT ready,boundary->>'generation' FROM delivery_stage.control")
                            self.assertEqual(cur.fetchone(), (True, "A"))
                            if not identical:
                                next_row = dict(first, id="b", route=None, command_id="arrived-b")
                                next_receipt = dict(receipt, id="b", command_id="arrived-b")
                                logical.write_snapshot(path, dict(state, generation="B"),
                                                       [next_row], [next_receipt])
                                complete = path.read_bytes()
                                path.write_bytes(complete[:complete.rfind(b'{"commit"')])
                                with self.assertRaisesRegex(ValueError, "Missing commit"):
                                    logical.load(dsn, path)
                                with closing(psycopg2.connect(dsn)) as fresh, fresh.cursor() as now:
                                    now.execute("SELECT ready,boundary FROM delivery_stage.control")
                                    self.assertEqual(now.fetchone(), (False, None))
                                path.write_bytes(complete)
                            logical.load(dsn, path)
                            cur.execute("SELECT * FROM delivery_stage.plans")
                            self.assertEqual(cur.fetchall(), [("a", "West", 10, "arrived-a", 1)])
                            cur.execute("SELECT * FROM delivery_stage.receipts")
                            self.assertEqual(cur.fetchall(), [("arrived-a", "a", 1)])
                with closing(psycopg2.connect(dsn)) as fresh, fresh.cursor() as now:
                    now.execute("SELECT ready,boundary->>'generation' FROM delivery_stage.control")
                    self.assertEqual(now.fetchone(), (True, "B"))
                    now.execute("SELECT id,command_id FROM delivery_stage.plans")
                    self.assertEqual(now.fetchall(), [("b", "arrived-b")])

    def test_snapshot_incremental_and_failed_import(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with postgres(directory) as dsn, closing(psycopg2.connect(dsn)) as reader:
                reader.autocommit = True
                path = directory / "domain.jsonl"
                state = {"source": "pg-system-A/timeline-1/db-1", "generation": "A",
                         "snapshot": "0/1", "position": "0/F", "serial": 1}
                rows = [{"id": "a", "route": "Depot", "stops": "9007199254740993",
                         "command_id": "ok", "version": 1},
                        {"id": "b", "route": "Old", "stops": "-9223372036854775808",
                         "command_id": None, "version": 0}]
                receipts = [{"command_id": "ok", "id": "a", "version": 1}]
                logical.write_snapshot(path, state, rows, receipts)
                logical.load(dsn, path)
                changes = [{"op": "move", "old_id": "a", "id": "c"},
                           {"op": "patch", "id": "c", "route": None},
                           {"op": "delete", "id": "b"},
                           {"op": "put", "id": "a", "route": "New", "stops": "9223372036854775807"}]
                logical.write_transaction(path, state, "0/F", "0/10", changes)
                result = logical.load(dsn, path)
                self.assertEqual(logical.load(dsn, path), result)
                with reader.cursor() as cur:
                    cur.execute("SELECT * FROM delivery_stage.plans ORDER BY id")
                    self.assertEqual(cur.fetchall(), [("a", "New", 2**63-1, "ok", 1),
                                                      ("c", None, 9007199254740993, None, 0)])
                logical.write_transaction(path, state, "0/F", "0/10", [])
                with self.assertRaisesRegex(ValueError, "Conflicting replay"):
                    logical.load(dsn, path)
                for previous, modified in [("0/20", state), ("0/10", dict(state, source="other"))]:
                    logical.write_transaction(path, modified, previous, "0/30", [])
                    with self.assertRaisesRegex(ValueError, "gap or different"):
                        logical.load(dsn, path)

                # Within a single driver batch, earlier changes roll back when a later
                # key is missing. Driver quoting preserves SQL punctuation in text.
                invalid = [{"op": "patch", "id": "c", "route": "driver's stop; SELECT 1"},
                           {"op": "delete", "id": "missing"}]
                logical.write_transaction(path, state, "0/10", "0/30", invalid)
                with self.assertRaisesRegex(psycopg2.Error, "missing plan"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT route FROM delivery_stage.plans WHERE id='c'")
                    self.assertEqual(cur.fetchone(), (None,))

                # A late malformed commit also leaves the earlier checkpoint intact.
                logical.write_transaction(path, state, "0/10", "0/30", [{"op": "delete", "id": "a"}])
                content = path.read_bytes()
                path.write_bytes(content[:content.rfind(b'{"commit"')])
                with self.assertRaisesRegex(ValueError, "Missing commit"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT boundary->>'position' FROM delivery_stage.control WHERE ready")
                    self.assertEqual(cur.fetchone(), ("0/10",))
                    cur.execute("SELECT stops FROM delivery_stage.plans WHERE id='a'")
                    self.assertEqual(cur.fetchone(), (2**63-1,))

                # Fail beyond a previously committed staging batch, then reload from byte zero.
                many = [dict(rows[1], id=str(n)) for n in range(70)]
                logical.write_snapshot(path, dict(state, serial=0), many, [])
                clean = path.read_bytes()
                path.write_bytes(clean.replace(b'"Old"', b'"Bad"', 1))
                with self.assertRaisesRegex(ValueError, "checksum"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT ready FROM delivery_stage.control")
                    self.assertEqual(cur.fetchone(), (False,))
                path.write_bytes(clean)
                self.assertEqual(logical.load(dsn, path)["records"], len(many))


if __name__ == "__main__":
    unittest.main()
