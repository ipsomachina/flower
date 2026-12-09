"""One PostgreSQL 17 publication to one Flower delivery module."""

import argparse
import json
import os
import signal
import sys
import time
import uuid
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from threading import Event
from typing import NamedTuple

import psycopg
import psycopg2
from flower import FlowerError
from logical import utf8_size
from pgoutput import COLUMNS, PREFIX, RebuildRequired, SchemaMismatch, Transactions
from replication import ReplicationStream

PUBLICATION = "flower_delivery_plan"
SLOT_PREFIX = "flower_delivery_v1_"
BATCH_ROWS = 32
BATCH_BYTES = 96 * 1024
FOLLOW_CHECK_SECONDS = 1
FOLLOW_MARKER_BYTES = 64 * 1024


class HistoryLost(RebuildRequired):
    pass


class UnsafeSource(SchemaMismatch):
    """The source cannot guarantee recovery across a crash."""


class DifferentSource(HistoryLost):
    """The configured endpoints disagree. Do not mutate the target or its slot."""


def lsn_value(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def lsn_text(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def _session(dsn):
    conn = psycopg2.connect(dsn, application_name="flower-domain-transfer", client_encoding="UTF8")
    conn.autocommit = True
    return conn


@contextmanager
def exclusive(dsn):
    """Serialize operators only. Business sessions never acquire this lock."""
    with closing(_session(dsn)) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(16980755, 19)")
        if not cur.fetchone()[0]:
            raise RuntimeError("another transfer operator is active; retry after it finishes")
        yield conn


def emit_marker(cur):
    """Call inside the boundary transaction, then commit it."""
    token = uuid.uuid4().hex
    # The marker flushes this boundary and all earlier local WAL. Changing
    # the commit mode in the same statement also covers autocommit sessions.
    cur.execute("""
        SELECT pg_logical_emit_message(true, %s, %s::text),
               CASE WHEN current_setting('synchronous_commit')='off'
                    THEN set_config('synchronous_commit','on',true) END
    """, (PREFIX, token))
    return token


@contextmanager
def _replication(dsn):
    try:
        with closing(psycopg.connect(dsn, autocommit=True, replication="database", client_encoding="UTF8",
                                     application_name="flower-domain-slot")) as repl:
            yield repl
    except psycopg.Error as error:
        raise ConnectionError(f"replication connection interrupted: {error}") from error


class Catalog(NamedTuple):
    database_oid: int
    relation_oid: int
    epoch: int
    identity: str


def _source(cur, expected=None):
    # This first query uses only built-ins: even an unconfigured endpoint must
    # be identified before a shape error can invalidate the original guest.
    cur.execute("""
        SELECT current_database(), d.oid, to_regclass('public.route_plan')::oid,
               (pg_control_system()).system_identifier::text, pg_is_in_recovery(),
               CASE WHEN NOT pg_is_in_recovery() THEN
                   left(pg_walfile_name(pg_current_wal_insert_lsn()),8) END,
               current_setting('server_version_num')::int / 10000,
               current_setting('server_encoding'),
               current_setting('fsync')::boolean AND current_setting('full_page_writes')::boolean,
               (SELECT setting::int FROM pg_settings WHERE name='max_slot_wal_keep_size')
        FROM pg_database d WHERE d.datname=current_database()
    """)
    name, db, table, system, recovering, timeline, major, encoding, crash_safe, cap_mb = cur.fetchone()
    if recovering:
        raise DifferentSource("select the original writable PostgreSQL primary")
    identity = {"system": system, "timeline": int(timeline, 16), "database": name,
                    "database_oid": db, "relation_oid": table}
    if expected:
        try:
            bound = json.loads(expected)
        except (ValueError, TypeError) as e:
            raise DifferentSource("target does not name a PostgreSQL planning history") from e
        if not isinstance(bound, dict) or any(
            value != bound.get(key) for key, value in identity.items()
            if key != "relation_oid" or table is not None
        ):
            raise DifferentSource("source system, timeline, database or relation identity changed")
    if major != 17 or encoding != "UTF8":
        raise SchemaMismatch("requires PostgreSQL 17 and a UTF8 database")
    if not crash_safe:
        raise UnsafeSource("the durable delivery profile requires fsync=on and full_page_writes=on")
    if cap_mb < 0:
        raise SchemaMismatch("set a finite max_slot_wal_keep_size before setup")
    return identity


def _schema(cur, expected=None):
    return _catalog(cur, _source(cur, expected))


def _catalog(cur, identity):
    # Inspect the relation, constraints, publication and DDL guards in one
    # statement snapshot. Concurrent DDL cannot produce a mix of old and new
    # catalog observations. The publication function checks its catalogs
    # directly, without expanding a database-wide pg_publication_tables view.
    try:
        cur.execute("""
            SELECT c.relkind='r' AND c.relpersistence='p' AND c.relreplident='d'
                       AND NOT (c.relrowsecurity OR c.relforcerowsecurity)
                       AND NOT EXISTS (SELECT FROM pg_inherits WHERE c.oid IN (inhparent,inhrelid))
                       AND NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid=c.oid
                                       AND contype='p' AND condeferrable),
                   (SELECT jsonb_agg(jsonb_build_array(a.attname,a.atttypid::int,a.atttypmod,
                              a.attnotnull,a.attgenerated,COALESCE(coll.collisdeterministic,true)
                              AND (a.attname<>'id' OR a.attcollation='pg_catalog."C"'::regcollation),
                              EXISTS (SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary
                                      AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum))
                              ORDER BY a.attnum)
                    FROM pg_attribute a LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
                    WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
                   ARRAY(SELECT pg_get_expr(conbin,conrelid) FROM pg_constraint
                         WHERE conrelid=c.oid AND contype='c' AND convalidated),
                   w.epoch, w.relation_oid=c.oid AND w.supported_oid=delivery_bridge.supported_plan_publication(),
                   (SELECT count(*)=2 FROM pg_event_trigger e
                    WHERE (e.evtname,e.evtevent) IN (('flower_plan_ddl','ddl_command_end'),
                                                      ('flower_plan_drop','sql_drop'))
                      AND e.evtenabled='A' AND e.evttags IS NULL
                      AND e.evtfoid='delivery_bridge.note_plan_ddl()'::regprocedure)
            FROM pg_class c CROSS JOIN delivery_bridge.plan_schema_epoch w
            WHERE c.oid=to_regclass('public.route_plan') AND c.oid=%s AND w.singleton
        """, (identity["relation_oid"],))
    except (psycopg2.errors.UndefinedTable, psycopg2.errors.UndefinedFunction,
            psycopg2.errors.InvalidSchemaName) as e:
        raise SchemaMismatch("restore the installed delivery profile and DDL guards") from e
    row = cur.fetchone()
    if not row:
        raise SchemaMismatch("restore the registered public.route_plan and delivery schema epoch")
    ordinary, shape, constraints, epoch, published, guarded = row
    if not ordinary or shape != [["id", 25, -1, True, "", True, True],
                                 ["route", 25, -1, False, "", True, False],
                                 ["stops", 20, -1, True, "", True, False]]:
        raise SchemaMismatch("restore the ordinary v1 planning table, columns and primary key")
    if not {"((octet_length(id) >= 1) AND (octet_length(id) <= 100))",
            "(octet_length(route) <= 16384)"}.issubset(constraints):
        raise SchemaMismatch("restore the validated id and route byte limits from setup.sql")
    if not published or not guarded:
        raise SchemaMismatch(f"restore unfiltered publication {PUBLICATION} and its delivery DDL guards")
    return Catalog(identity["database_oid"], identity["relation_oid"], epoch,
                   json.dumps(identity, sort_keys=True, separators=(",", ":")))


def _check_sender(rep, catalog):
    rep.execute("IDENTIFY_SYSTEM")
    system, timeline, _, name = rep.fetchone()
    origin = json.loads(catalog.identity)
    if (system, int(timeline), name) != (origin["system"], origin["timeline"], origin["database"]):
        raise DifferentSource("replication and SQL sessions use different PostgreSQL histories")


def _slot(db_oid):
    # Reserve exactly this name in the operator-owned cluster.
    return f"{SLOT_PREFIX}{db_oid}"


def _slot_status(cur, name, db_oid):
    cur.execute("""
        SELECT datoid, plugin, active, invalidation_reason, confirmed_flush_lsn::text,
               pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint,
               wal_status, safe_wal_size, pg_current_wal_insert_lsn()::text
        FROM pg_replication_slots WHERE slot_name=%s
    """, (name,))
    row = cur.fetchone()
    if not row:
        raise HistoryLost(f"replication slot {name} is missing")
    if row[:2] != (db_oid, "pgoutput"):
        raise HistoryLost(f"reserved slot {name} has a different database or plugin")
    return {"slot": name, "active": row[2], "invalidation_reason": row[3],
            "confirmed": row[4], "retained_wal_bytes": row[5],
            "wal_status": row[6], "safe_wal_bytes": row[7], "source_head": row[8]}


def _check_adoption(cur, state):
    """Return a legacy adoption that must be bound before replacing its original generation."""
    cur.execute("SELECT phase, adoption FROM delivery_bridge.control WHERE singleton")
    gate = cur.fetchone()
    if gate:
        phase, adoption = gate
        if phase == "postgres" and state["authority"] == "postgres":
            return None
        if phase in ("adopting", "flower", "exiting") and adoption:
            if adoption == state["adoption"]:
                return None
            if (phase == "adopting" and state["authority"] == "postgres" and
                    not state["adoption"] and adoption == state["generation"]):
                return adoption
    raise DifferentSource("PostgreSQL authority does not identify this Flower installation for planning")


def _recoverable_slot(cur, catalog, position):
    slot = _slot_status(cur, _slot(catalog.database_oid), catalog.database_oid)
    if slot["invalidation_reason"]:
        raise HistoryLost(f"replication slot {slot['slot']} invalidated: {slot['invalidation_reason']}")
    if lsn_value(position) > lsn_value(slot["source_head"]):
        raise HistoryLost("durable target checkpoint is ahead of the source history")
    if not slot["confirmed"] or lsn_value(slot["confirmed"]) > lsn_value(position):
        raise HistoryLost("source confirmation is ahead of durable target progress")
    return slot


def _bound_catalog(cur, state):
    source = _source(cur, state["source"])
    try:
        legacy = _check_adoption(cur, state)
    except psycopg2.errors.UndefinedTable as e:
        raise DifferentSource("missing PostgreSQL authority record; check the endpoints and installed profile") from e
    # Check installation identity before a shape error may invalidate a guest.
    return _catalog(cur, source), legacy


def _verify(cur, state):
    catalog, _ = _bound_catalog(cur, state)
    if state["generation"].partition("-")[0] != str(catalog.epoch):
        raise SchemaMismatch("planning schema or publication changed since snapshot; run rebuild")
    return catalog, _recoverable_slot(cur, catalog, state["position"])


def _recovery(error):
    if isinstance(error, DifferentSource):
        return "reconnect the original PostgreSQL primary and Flower deployment"
    if isinstance(error, UnsafeSource):
        return "restore and verify durable PostgreSQL storage, then run rebuild"
    if isinstance(error, SchemaMismatch):
        return "restore the v1 source schema and run rebuild"
    return "run rebuild with a fresh slot snapshot on the original source history"


def _busy_observation(cur, state):
    # A rebuild can replace both slot and generation between reads. Return
    # only source-local measurements, without comparing positions to Flower.
    if not state["source"]:
        return None
    try:
        source = _source(cur, state["source"])
        if source["relation_oid"] is None:
            return None
        slot = _slot_status(cur, _slot(source["database_oid"]), source["database_oid"])
    except (RebuildRequired, psycopg2.Error):
        return None
    confirmed = slot["confirmed"]
    slot["unconfirmed_wal_bytes"] = (lsn_value(slot["source_head"]) - lsn_value(confirmed)
                                     if confirmed is not None else None)
    return slot


def status(dsn, flower):
    try:
        with closing(_session(dsn)) as conn, conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock_shared(16980755, 19)")
            locked = cur.fetchone()[0]
            state = flower.query("status")
            result = dict(state, current=False)
            if not locked:
                return dict(result, transfer_state="busy", source_observation=_busy_observation(cur, state),
                            recovery="monitor source_observation; stop a continuous follower before another operator command")
            if state["authority"] == "retired":
                return dict(result, transfer_state="retired", recovery="finish cutover and slot cleanup")
            if state["authority"] == "fenced":
                return dict(result, transfer_state="fenced", recovery="resume cutover at the frozen boundary")
            if state["phase"] == "empty":
                try:
                    _check_adoption(cur, state)
                except DifferentSource as e:
                    return dict(result, transfer_state=type(e).__name__, detail=str(e), recovery=_recovery(e))
                except psycopg2.errors.UndefinedTable:
                    return dict(result, transfer_state="unconfigured", recovery="run outbound.py setup")
                cur.execute("SELECT slot_name FROM pg_replication_slots WHERE slot_name = "
                            "(%s || (SELECT oid::text FROM pg_database WHERE datname=current_database()))",
                            (SLOT_PREFIX,))
                prior = cur.fetchone()
                if prior:
                    return dict(result, transfer_state="orphan_slot", slot=prior[0],
                                recovery="verify the reserved slot is unused, then run rebuild")
                return dict(result, transfer_state="empty", recovery="run bootstrap")
            try:
                _, slot = _verify(cur, state)
            except RebuildRequired as e:
                return dict(result, transfer_state=type(e).__name__, detail=str(e), recovery=_recovery(e))
            result.update(slot, lag_bytes=lsn_value(slot["source_head"]) - lsn_value(state["position"]))
    except psycopg2.OperationalError as e:
        return dict(flower.query("status"), current=False, transfer_state="Interrupted", detail=str(e),
                    recovery="restore connectivity and inspect status before resuming")
    phase = state["phase"]
    suggested = {"pruning": "run rebuild", "copy": "run rebuild", "invalid": "run rebuild",
                 "catchup": "run resume"}
    return dict(result, current=phase == "current", transfer_state=phase,
                recovery=suggested.get(phase, "run resume for the next boundary"))


def _hook(callback, event, **info):
    if callback:
        callback(event, info)


def _invalidate(flower, state, error):
    if state["phase"] not in ("empty", "invalid") and state["authority"] not in ("fenced", "retired"):
        flower.mutate("invalidate", {"generation": state["generation"], "reason": str(error)})


def _copy_batches(cursor):
    while fetched := cursor.fetchmany(BATCH_ROWS):
        batch, size = [], 0
        for item in fetched:
            row_size = sum(utf8_size(v) for v in item if v is not None)
            if batch and size + row_size > BATCH_BYTES:
                yield batch, size
                batch, size = [], 0
            batch.append(dict(zip(COLUMNS, item)))
            size += row_size
        yield batch, size


def bootstrap(dsn, flower, *, hook=None, rebuild=False):
    """Create one new generation from the slot's own exported snapshot."""
    with exclusive(dsn) as owner, owner.cursor() as ctl, _replication(dsn) as repl, \
            repl.cursor() as rep, closing(psycopg2.connect(dsn, client_encoding="UTF8")) as copy:
        old = flower.query("status")
        if old["phase"] != "empty" and not rebuild:
            raise RuntimeError("generation exists; run resume or explicitly run rebuild")
        if old["authority"] in ("fenced", "retired"):
            raise RuntimeError("handoff is fenced; resume cutover")
        try:
            catalog, legacy = _bound_catalog(ctl, old)
        except SchemaMismatch as e:
            _invalidate(flower, old, e)
            raise
        _check_sender(rep, catalog)
        slot = _slot(catalog.database_oid)
        ctl.execute("SELECT datoid, plugin, active FROM pg_replication_slots WHERE slot_name=%s", (slot,))
        prior = ctl.fetchone()
        if prior and old["phase"] == "empty" and not rebuild:
            raise HistoryLost(f"reserved slot {slot} already exists; verify the owner before rebuild")
        if prior and prior != (catalog.database_oid, "pgoutput", False):
            raise RuntimeError(f"reserved slot {slot} belongs to another database, plugin or active reader")
        # A previous connector could fence PG before binding the ledger. Only
        # that exact original generation can carry its identity across a rebuild.
        if legacy:
            flower.mutate("import_receipts", {"generation": old["generation"], "adoption": legacy, "receipts": []})
        # A rebuild revokes eligibility before replacing any old slot or clearing a row.
        _invalidate(flower, old, "starting a fresh generation")
        if prior:
            ctl.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
        # Slot creation may wait for an older XID. Holding a relation lock
        # while it waits can deadlock a concurrent rewrite in that transaction.
        rep.execute(f"CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput (SNAPSHOT 'export')")
        _, point, snapshot, _ = rep.fetchone()
        _hook(hook, "snapshot_exported", position=point)
        generation = f"{catalog.epoch}-{uuid.uuid4().hex}"
        with copy.cursor() as cur:
            cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            cur.execute("SET TRANSACTION SNAPSHOT %s", (snapshot,))
            cur.execute("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE")
            if _schema(cur, catalog.identity) != catalog:
                raise SchemaMismatch("source schema changed across snapshot acquisition")
        # A TRUNCATE or table rewrite between export and the copy lock can
        # affect this MVCC view. Its WAL truncate or DDL epoch marker refuses
        # the hidden generation before the same commit that makes it current.
        # The imported transaction now owns its view. Release the exporter
        # and its catalog snapshot before copying or waiting for catch-up.
        rep.close()
        repl.close()
        flower.mutate("begin", {"previous": old["generation"], "generation": generation,
                                    "source": catalog.identity, "snapshot": point})
        while flower.mutate("prune", {"generation": generation, "limit": 64}):
            pass
        start = time.monotonic()
        count = batches = max_batch_bytes = staged_bytes = 0
        with copy.cursor(name="flower_domain_copy") as rows:
            rows.execute('SELECT id, route, stops::text FROM ONLY public.route_plan ORDER BY id COLLATE "C"')
            for batch, size in _copy_batches(rows):
                flower.mutate("copy", {"generation": generation, "rows": batch})
                count += len(batch)
                staged_bytes += size
                max_batch_bytes = max(max_batch_bytes, size)
                batches += 1
                _hook(hook, "copy_batch", batches=batches, last_id=batch[-1]["id"])
        copy.commit()
        flower.mutate("copied", {"generation": generation})
        seconds = time.monotonic() - start
        result = _catch_up(dsn, flower, owner, None, hook)
        return dict(result, snapshot=point, copy_rows=count, copy_seconds=seconds,
                    copy_rows_per_second=count / seconds, copy_batches=batches,
                    peak_copy_batch_payload_bytes=max_batch_bytes, staged_plan_field_bytes=staged_bytes)


def rebuild(dsn, flower, **kwargs):
    return bootstrap(dsn, flower, rebuild=True, **kwargs)


def resume(dsn, flower, *, marker=None, owner=None, hook=None):
    with (nullcontext(owner) if owner is not None else exclusive(dsn)) as conn:
        return _catch_up(dsn, flower, conn, marker, hook)


def follow(dsn, flower, *, stop=None, ready=None):
    """Stream committed planning changes until stopped. Resume can consume any unread tail."""
    with exclusive(dsn) as owner:
        return _catch_up(dsn, flower, owner, None, None, stop=stop if stop is not None else Event(), ready=ready)


def _catch_up(dsn, flower, owner, marker, hook, *, stop=None, ready=None):
    state = flower.query("status")
    if state["phase"] not in ("catchup", "current"):
        raise RuntimeError(f"generation is {state['phase']}; run rebuild before resuming")
    if state["authority"] in ("fenced", "retired"):
        raise RuntimeError("handoff is fenced; resume cutover")
    generation = state["generation"]
    previous = state["position"]
    txs = changes_count = replays = peak_tx_bytes = 0
    start = time.monotonic()
    observed_marker = None
    try:
        with owner.cursor() as cur, _replication(dsn) as repl, repl.cursor() as rep:
            catalog, slot = _verify(cur, state)
            _check_sender(rep, catalog)
            if marker is None and (stop is None or state["phase"] == "catchup"):
                marker = emit_marker(cur)
            decoder = Transactions(catalog.relation_oid, marker)
            stream = ReplicationStream(repl.pgconn, slot["slot"], lsn_value(slot["confirmed"]), PUBLICATION)
            # PG starts at max(requested, confirmed_flush_lsn). A former reader
            # may have advanced/replaced the slot since preflight. Recheck while
            # this sender owns the slot, before applying or confirming anything.
            slot = _recoverable_slot(cur, catalog, previous)
            lag_before = lsn_value(slot["source_head"]) - lsn_value(previous)
            deadline = time.monotonic() + 60
            next_check = time.monotonic() + FOLLOW_CHECK_SECONDS
            if ready is not None:
                ready()
            while stop is None or not stop.is_set():
                now = time.monotonic()
                if stop is not None and now >= next_check:
                    _, current = _verify(cur, dict(state, position=previous))
                    if marker is None and lsn_value(current["source_head"]) - lsn_value(previous) >= FOLLOW_MARKER_BYTES:
                        marker = emit_marker(cur)
                        decoder.marker = marker.encode("ascii")
                        deadline = now + 60
                    next_check = now + FOLLOW_CHECK_SECONDS
                payload = stream.read()
                if payload is None:
                    if marker is not None and time.monotonic() >= deadline:
                        raise TimeoutError("marker not observed; retry resume with a fresh marker")
                    continue
                deadline = time.monotonic() + 60
                transaction = decoder.feed(payload)
                if transaction is None:
                    continue
                end, changes, at_marker, tx_bytes = transaction
                peak_tx_bytes = max(peak_tx_bytes, tx_bytes)
                position = lsn_text(end)
                if at_marker:
                    if _schema(cur, catalog.identity) != catalog:
                        raise SchemaMismatch("planning DDL crossed the requested boundary; run rebuild")
                    if end < lsn_value(previous) or (end == lsn_value(previous) and state["phase"] == "catchup"):
                        raise RuntimeError("marker precedes the target; establish a new boundary")
                if end > lsn_value(previous):
                    _hook(hook, "before_apply", previous=previous, position=position, changes=len(changes))
                    if archive := os.getenv("DELIVERY_ARCHIVE_DIR"):
                        from logical import write_transaction
                        path = Path(archive) / f"{generation}-{position.replace('/', '-')}.jsonl"
                        write_transaction(path, state, previous, position, changes)
                    try:
                        operation = "publish" if at_marker and state["phase"] == "catchup" else "apply"
                        flower.mutate(operation, {"generation": generation, "previous": previous,
                                                      "position": position, "changes": changes})
                    except FlowerError as e:
                        if e.code in ("DIVERGED", "UNSUPPORTED_VALUE", "INVALID_CHANGE"):
                            raise RebuildRequired(str(e)) from e
                        raise
                    previous = position
                    changes_count += len(changes)
                    txs += 1
                    _hook(hook, "after_apply", position=position, changes=len(changes))
                else:
                    replays += 1
                # A crash before this point replays at most the unconfirmed prefix;
                # Flower effects and its position already share one durable commit.
                stream.feedback(end)
                if at_marker:
                    observed_marker = marker
                    if stop is None:
                        break
                    state["phase"] = "current"
                    marker = decoder.marker = None
            seconds = time.monotonic() - start
            return {"generation": generation, "position": previous, "marker": observed_marker,
                    "changes": changes_count, "transactions": txs, "replayed_transactions": replays,
                    "seconds": seconds, "changes_per_second": changes_count / seconds,
                    "lag_before_bytes": lag_before, "peak_transaction_payload_bytes": peak_tx_bytes,
                    "retained_wal_bytes_at_start": slot["retained_wal_bytes"]}
    except DifferentSource:
        raise
    except RebuildRequired as e:
        _invalidate(flower, state, e)
        raise


def validate_source(cur, state):
    """Bind the caller's SQL session to the selected Flower planning history."""
    return _schema(cur, state["source"])


def lock_exit_plans(cur, expected):
    cur.execute("LOCK TABLE public.route_plan IN SHARE ROW EXCLUSIVE MODE")
    if _schema(cur, expected.identity) != expected:
        raise SchemaMismatch("planning schema changed during exit installation; inspect and retry cutover")


def cleanup(dsn, flower, owner=None):
    """Release WAL only after the guest's irreversible authority transition."""
    with (nullcontext(owner) if owner is not None else exclusive(dsn)) as conn, conn.cursor() as cur:
        state = flower.query("status")
        if state["authority"] != "retired":
            raise RuntimeError("slot cleanup requires the retired Flower authority")
        source = _source(cur, state["source"])
        cur.execute("SELECT phase, proof FROM delivery_bridge.control WHERE singleton")
        gate = cur.fetchone()
        if (not gate or gate[0] != "postgres_exit" or not gate[1] or
                (gate[1].get("generation"), gate[1].get("position")) !=
                (state["generation"], state["position"])):
            raise HistoryLost("PostgreSQL must have installed the matching retired Flower boundary")
        slot = _slot(source["database_oid"])
        cur.execute("SELECT datoid, plugin, active, confirmed_flush_lsn::text "
                    "FROM pg_replication_slots WHERE slot_name=%s", (slot,))
        row = cur.fetchone()
        if row is None:
            return {"slot": slot, "removed": False}
        if (row[:3] != (source["database_oid"], "pgoutput", False) or
                (row[3] and lsn_value(row[3]) > lsn_value(state["position"]))):
            raise HistoryLost("reserved slot was reassigned or is active; inspect pg_replication_slots")
        cur.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
        return {"slot": slot, "removed": True}


if __name__ == "__main__":
    from flower import Flower

    commands = {"bootstrap": bootstrap, "resume": resume, "follow": follow, "status": status,
                "rebuild": rebuild, "cleanup": cleanup}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=commands)
    args = parser.parse_args()
    if not os.getenv("PG_DSN"):
        parser.error("set PG_DSN to the PostgreSQL source connection string")
    options = {}
    if args.command == "follow":
        stop = Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
        options["stop"] = stop
    try:
        with Flower() as flower:
            result = commands[args.command](os.environ["PG_DSN"], flower, **options)
    except (OSError, RuntimeError, ValueError, psycopg2.Error) as error:
        action = (_recovery(error) if isinstance(error, RebuildRequired) else
                  "inspect status for the current phase and recovery command")
        print(json.dumps({"error": type(error).__name__, "detail": str(error), "recovery": action}),
              file=sys.stderr)
        sys.exit(1)
    print(json.dumps(result, indent=2))
