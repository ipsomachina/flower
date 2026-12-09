"""Portable delivery/v1 codec and independent PostgreSQL reader. No Flower dependency."""

import hashlib
import json
import os
import re
import stat
from contextlib import closing, contextmanager
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values

FORMAT = "flower.delivery"
SCHEMA = {"plans": [["id", "text:key"], ["route", "nullable:text"], ["stops", "int64:string"]],
          "receipts": [["command_id", "text:key"], ["id", "text"], ["version", "positive:int32"]]}
BOUNDARY = ("source", "generation", "snapshot", "position")
MAX_LINE = 128 * 1024
DEFAULT_FILE_BYTES = 1024 ** 3
BATCH = 64
STAGE = """
CREATE SCHEMA IF NOT EXISTS delivery_stage;
CREATE TABLE IF NOT EXISTS delivery_stage.control(
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    ready boolean NOT NULL, boundary jsonb, serial bigint, digest text);
INSERT INTO delivery_stage.control(ready) VALUES(false) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS delivery_stage.plans(
    id text COLLATE "C" PRIMARY KEY, route text, stops bigint NOT NULL,
    command_id text, version integer NOT NULL);
CREATE TABLE IF NOT EXISTS delivery_stage.receipts(
    command_id text COLLATE "C" PRIMARY KEY,id text COLLATE "C" NOT NULL,
    version integer NOT NULL, UNIQUE(id,version));
CREATE OR REPLACE FUNCTION delivery_stage.expect_one(affected bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF affected<>1 THEN RAISE EXCEPTION 'Change references a missing plan'; END IF;
END $$;
"""


@contextmanager
def session(dsn):
    """Own a PostgreSQL connection with fresh per-statement snapshots and durable commits."""
    with closing(psycopg2.connect(dsn, client_encoding="UTF8")) as conn:
        conn.set_session(isolation_level="READ COMMITTED", autocommit=True)
        with conn.cursor() as cur:
            cur.execute("""SELECT current_setting('fsync'),current_setting('full_page_writes'),
                set_config('row_security','off',false),
                CASE WHEN current_setting('synchronous_commit')='off'
                     THEN set_config('synchronous_commit','on',false) END""")
            if cur.fetchone()[:2] != ("on", "on"):
                raise ValueError("Durable transfer requires fsync=on and full_page_writes=on")
        conn.autocommit = False
        yield conn


def file_budget():
    limit = int(os.environ.get("DELIVERY_MAX_FILE_BYTES", DEFAULT_FILE_BYTES))
    if limit <= 0:
        raise ValueError("DELIVERY_MAX_FILE_BYTES must be positive")
    return limit


def record(data):
    return (json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode()


def exact(obj, names):
    # Callers supply the distinct field names of a format record.
    if isinstance(obj, dict) and len(obj) == len(names):
        for name in names:
            if name not in obj:
                break
        else:
            return
    raise ValueError(f"Expected exactly the members {sorted(names)}")


def utf8_size(value):
    return len(value) if value.isascii() else len(value.encode("utf-8"))


def string(value, maximum, minimum=1):
    if not isinstance(value, str) or "\0" in value or not minimum <= utf8_size(value) <= maximum:
        raise ValueError("Text outside delivery/v1 limits")
    return value


def integer(value, maximum, minimum=0):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("Integer outside delivery/v1 limits")
    return value


def lsn(value):
    if not isinstance(value, str) or not re.fullmatch(r"(?:0|[1-9A-F][0-9A-F]{0,7})/(?:0|[1-9A-F][0-9A-F]{0,7})", value):
        raise ValueError("Invalid canonical PostgreSQL LSN")
    hi, lo = value.split("/")
    return int(hi, 16) << 32 | int(lo, 16)


def boundary(state):
    result = {k: state[k] for k in BOUNDARY}
    string(result["source"], 4096)
    string(result["generation"], 256)
    if lsn(result["position"]) < lsn(result["snapshot"]):
        raise ValueError("Checkpoint precedes the snapshot")
    return result


def value_stops(value):
    if not isinstance(value, str) or len(value) > 20:
        raise ValueError("Expected a signed int64 decimal string")
    parsed = int(value)
    if str(parsed) != value or not -(2 ** 63) <= parsed < 2 ** 63:
        raise ValueError("Expected canonical signed int64")
    return parsed


def nullable_route(value):
    return None if value is None else string(value, 16384, 0)


def receipt(row):
    exact(row, ("command_id", "id", "version"))
    return (string(row["command_id"], 256), string(row["id"], 100),
            integer(row["version"], 2 ** 31 - 1, 1))


def plan(row):
    exact(row, ("id", "route", "stops", "command_id", "version"))
    version = integer(row["version"], 2 ** 31 - 1)
    command = row["command_id"]
    if version:
        string(command, 256)
    elif command is not None:
        raise ValueError("An undecided plan has a null command identity")
    return (string(row["id"], 100), nullable_route(row["route"]), value_stops(row["stops"]),
            command, version)


def header(kind, state):
    return {"format": FORMAT, "version": 1, "kind": kind, "schema": SCHEMA,
            "boundary": boundary(state)}


@contextmanager
def pending_file(path):
    """Reuse the same private staging file if an export was killed before rename."""
    import fcntl  # The writer runs on POSIX. The independent reader needs no file lock.

    reserved = ".flower-partial-exports"
    if (path.name.casefold().startswith(".flower-partial-")
            or any(part.casefold() == reserved for part in path.parent.resolve().parts)):
        raise ValueError("This path is reserved for incomplete delivery exports")
    # Use the destination's actual basename. A hash of its spelling gives two
    # writers different locks for case or Unicode aliases of one filesystem name.
    staging = path.parent / reserved
    staging.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(staging.lstat().st_mode):
        raise ValueError("The export staging directory must be a private directory")
    pending = staging / path.name
    fd = os.open(pending, os.O_CREAT | os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+b") as output:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            named = pending.stat(follow_symlinks=False)
        except (BlockingIOError, FileNotFoundError) as exc:
            raise ValueError("Another export owns this destination; retry after it finishes") from exc
        # A writer may have renamed or unlinked our inode between open and flock.
        # Never truncate a previously published output or another hard link.
        if not os.path.samestat(named, os.fstat(fd)) or not stat.S_ISREG(named.st_mode) or named.st_nlink != 1:
            raise ValueError("The export staging file changed; check the destination and retry")
        os.fchmod(fd, 0o600)
        try:
            output.truncate(0)
            yield output
            output.flush()
            os.fsync(fd)
        except BaseException:
            pending.unlink(missing_ok=True)
            raise
        os.replace(pending, path)
        for parent in (staging, path.parent):
            directory = os.open(parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)


def write_file(path, head, body):
    budget = file_budget()
    digest = hashlib.sha256()
    size = 0
    with pending_file(Path(path)) as out:
        def append(obj):
            nonlocal size
            data = record(obj)
            size += len(data)
            if len(data) > MAX_LINE:
                raise ValueError("Delivery artifact exceeds the v1 record limit")
            if size > budget:
                raise ValueError("Artifact exceeds DELIVERY_MAX_FILE_BYTES; increase the storage budget and retry")
            out.write(data)
            digest.update(data)

        append(head)
        count = 0
        for entry in body:
            append(entry)
            count += 1
        tail = record({"commit": {"sha256": digest.hexdigest(), "records": count}})
        if size + len(tail) > budget:
            raise ValueError("Artifact exceeds DELIVERY_MAX_FILE_BYTES; increase the storage budget and retry")
        out.write(tail)
    return digest.hexdigest()


def write_snapshot(path, state, rows, receipts):
    serial = integer(state["serial"], 2 ** 32 - 1)
    def entries():
        for row in rows:
            plan(row)
            yield {"row": row}
        count = 0
        for item in receipts:
            receipt(item)
            count += 1
            yield {"receipt": item}
        if count != serial:
            raise ValueError("Decision serial differs from exported receipts")
    return write_file(path, dict(header("snapshot", state), serial=serial), entries())


def write_transaction(path, state, previous, position, changes):
    head = header("plan_tx", dict(state, position=position))
    if not lsn(head["boundary"]["snapshot"]) <= lsn(previous) < lsn(position) or len(changes) > BATCH:
        raise ValueError("Invalid transaction range or size")
    return write_file(path, dict(head, previous=previous), ({"change": check_change(c)} for c in changes))


def decode_line(raw):
    def unique(pairs):
        obj = {}
        for k, v in pairs:
            if k in obj:
                raise ValueError(f"Duplicate member {k}")
            obj[k] = v
        return obj
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique)


def raw_lines(stream, remaining):
    while data := stream.readline(MAX_LINE + 1):
        remaining -= len(data)
        if remaining < 0:
            raise ValueError("Artifact exceeds DELIVERY_MAX_FILE_BYTES; increase the storage budget and retry")
        if len(data) > MAX_LINE or not data.endswith(b"\n"):
            raise ValueError("Oversized or unterminated delivery record")
        yield data


def check_commit(entry, digest, count, budget):
    exact(entry, ("commit",))
    tail = entry["commit"]
    exact(tail, ("sha256", "records"))
    if tail["sha256"] != digest or integer(tail["records"], budget) != count:
        raise ValueError("Commit checksum or record count differs")


def snapshot_replay(stream, header_bytes, budget, stored_digest):
    """Recognize a validated regular-file retry without rewriting the published tables."""
    start = stream.tell()
    lines = raw_lines(stream, budget - len(header_bytes))
    pending = next(lines, None)
    if pending is None:
        raise ValueError("Missing commit at end of delivery stream")
    digest = hashlib.sha256(header_bytes)
    count = 0
    for raw in lines:
        digest.update(pending)
        count += 1
        pending = raw
    checksum = digest.hexdigest()
    check_commit(decode_line(pending), checksum, count, budget)
    if checksum == stored_digest:
        return count
    # Another producer may encode the same boundary in a different record order.
    # Compare its decoded records with the ready tables. Only the digest of
    # already-validated bytes lets us skip the comparison.
    stream.seek(start)
    return None


def flush_snapshot(cur, plans, receipts, compare):
    if compare:
        # Keep only verified keys. A missing, different or duplicate row cannot
        # insert a key, including a duplicate from an earlier committed batch.
        plan_sql = """INSERT INTO pg_temp.delivery_replay_keys SELECT false,p.id
            FROM (VALUES %s) AS v(id,route,stops,command_id,version) JOIN delivery_stage.plans p
            ON p.id=v.id AND (p.route,p.stops,p.command_id,p.version)
                IS NOT DISTINCT FROM (v.route,v.stops,v.command_id,v.version) ON CONFLICT DO NOTHING"""
        receipt_sql = """INSERT INTO pg_temp.delivery_replay_keys SELECT true,r.command_id
            FROM (VALUES %s) AS v(command_id,id,version) JOIN delivery_stage.receipts r
            ON r.command_id=v.command_id AND (r.id,r.version)=(v.id,v.version) ON CONFLICT DO NOTHING"""
    else:
        plan_sql = "INSERT INTO delivery_stage.plans VALUES %s"
        receipt_sql = "INSERT INTO delivery_stage.receipts VALUES %s"
    for query, records in ((plan_sql, plans), (receipt_sql, receipts)):
        if records:
            execute_values(cur, query, records, page_size=BATCH)
            if compare and cur.rowcount != len(records):
                raise ValueError("Conflicting snapshot at the same boundary")
            records.clear()


def check_projection(cur):
    # Positive unique versions give a gapless 1..n history iff its largest
    # version equals n. Deleted plans still participate in that history check.
    cur.execute("""WITH histories AS (
            SELECT id,max(version) AS last,count(*) AS n FROM delivery_stage.receipts GROUP BY id
        )
        SELECT CASE WHEN h.last<>h.n THEN 'Incomplete receipt history'
                    ELSE 'Plan decision differs from the last receipt' END
        FROM histories h FULL JOIN delivery_stage.plans p USING(id)
        LEFT JOIN delivery_stage.receipts r ON r.command_id=p.command_id
        WHERE h.last<>h.n OR (p.id IS NOT NULL AND (
            p.version<>COALESCE(h.last,0) OR
            (p.version>0 AND (r.id,r.version) IS DISTINCT FROM (p.id,p.version))))
        LIMIT 1""")
    failure = cur.fetchone()
    if failure:
        raise ValueError(failure[0])


def check_change(change):
    """Validate the same v1 operation at both the file producer and the reader."""
    op = change.get("op") if isinstance(change, dict) else None
    if op not in ("put", "patch", "move", "delete"):
        raise ValueError("Unknown planning operation")
    key = string(change.get("id"), 100)
    if op == "put":
        exact(change, ("op", "id", "route", "stops"))
    elif op == "delete":
        exact(change, ("op", "id"))
    else:
        required = {"op", "id", "old_id"} if op == "move" else {"op", "id"}
        if not required <= change.keys() <= required | {"route", "stops"}:
            raise ValueError("Invalid patch members")
        if op == "move" and string(change["old_id"], 100) == key:
            raise ValueError("A move requires a different old key")
    if "route" in change:
        nullable_route(change["route"])
    if "stops" in change:
        value_stops(change["stops"])
    return change


def change_statement(cur, change):
    """Prepare a validated operation for an ordered one-trip PG batch."""
    op, key = change["op"], change["id"]
    if op == "put":
        statement = """INSERT INTO delivery_stage.plans SELECT %s,%s,%s,r.command_id,COALESCE(r.version,0)
            FROM (VALUES (1)) one(x) LEFT JOIN LATERAL (SELECT command_id,version FROM delivery_stage.receipts
                WHERE id=%s ORDER BY version DESC LIMIT 1) r ON true"""
        args = (key, change["route"], change["stops"], key)
    elif op == "delete":
        statement, args = "DELETE FROM delivery_stage.plans WHERE id=%s", (key,)
    else:
        old = change.get("old_id", key)
        assignments, args = ["id=%s"], [key]
        if "route" in change:
            assignments.append("route=%s")
            args.append(change["route"])
        if "stops" in change:
            assignments.append("stops=%s")
            args.append(change["stops"])
        if op == "move":
            assignments.extend(["command_id=(SELECT command_id FROM delivery_stage.receipts WHERE id=%s ORDER BY version DESC LIMIT 1)",
                                "version=COALESCE((SELECT max(version) FROM delivery_stage.receipts WHERE id=%s),0)"])
            args.extend([key, key])
        statement = "UPDATE delivery_stage.plans SET " + ",".join(assignments) + " WHERE id=%s"
        args.append(old)
    query = "WITH changed AS (" + statement + " RETURNING 1) SELECT delivery_stage.expect_one(count(*)) FROM changed"
    return cur.mogrify(query, args)


def check_private_tables(cur, expected, recovery):
    """Match stored columns and all unique keys before relying on an existing private table."""
    cur.execute("""SELECT name,
        c.relkind='r' AND c.relpersistence='p' AND NOT EXISTS
            (SELECT FROM pg_inherits h WHERE c.oid IN (h.inhrelid,h.inhparent)),
        NOT (c.relrowsecurity OR c.relforcerowsecurity)
          AND NOT EXISTS (SELECT FROM pg_rewrite r WHERE r.ev_class=c.oid)
          AND NOT EXISTS (SELECT FROM pg_trigger t WHERE t.tgrelid=c.oid),
        ARRAY(SELECT a.attname || ':' || format_type(a.atttypid,a.atttypmod) ||
                     CASE WHEN a.attnotnull THEN '!' ELSE '' END ||
                     CASE WHEN a.attgenerated<>'' OR a.attidentity<>'' OR NOT col.collisdeterministic
                              THEN '/unsupported'
                          WHEN a.attname='id' OR (c.relname='receipts' AND a.attname='command_id')
                              THEN CASE WHEN a.attcollation='pg_catalog."C"'::regcollation
                                        THEN '/C' ELSE '/unsupported' END
                          ELSE '' END
              FROM pg_attribute a LEFT JOIN pg_collation col ON col.oid=a.attcollation
              WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum),
        ARRAY(SELECT CASE WHEN i.indimmediate AND i.indisvalid AND i.indisready AND i.indislive
                               AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname='btree'
                     THEN (SELECT string_agg(a.attname,',' ORDER BY k.n)
                           FROM unnest(i.indkey,i.indcollation,i.indclass) WITH ORDINALITY
                               k(attnum,coll_oid,class_oid,n)
                           JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum
                           JOIN pg_opclass op ON op.oid=k.class_oid
                           WHERE k.n<=i.indnkeyatts
                           HAVING bool_and(op.opcdefault AND a.attcollation=k.coll_oid)) END
              FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid JOIN pg_am am ON am.oid=idx.relam
              WHERE i.indrelid=c.oid AND i.indisunique)
        FROM unnest(%s::text[]) required(name) LEFT JOIN pg_class c ON c.oid=to_regclass(name)
        ORDER BY name""", (list(expected),))
    for name, ordinary, plain_writes, columns, keys in cur:
        expected_columns, expected_keys = expected[name]
        if not ordinary:
            reason = "expected an ordinary logged table without inheritance"
        elif not plain_writes:
            reason = "private tables must have no triggers, rewrite rules or row security"
        elif columns != expected_columns:
            reason = "restore the exact column types, order, nullability and collations"
        elif set(keys) != set(expected_keys):
            reason = "restore the immediate unique keys defined by the profile"
        else:
            continue
        raise ValueError(f"Incompatible private {name}: {reason}; {recovery}")


def check_stage_schema(cur):
    check_private_tables(cur, {
        "delivery_stage.control": (["singleton:boolean!", "ready:boolean!", "boundary:jsonb", "serial:bigint",
                                    "digest:text"], ["singleton"]),
        "delivery_stage.plans": (["id:text!/C", "route:text", "stops:bigint!", "command_id:text", "version:integer!"],
                                 ["id"]),
        "delivery_stage.receipts": (["command_id:text!/C", "id:text!/C", "version:integer!"],
                                    ["command_id", "id,version"]),
    }, "import the snapshot into a fresh database")


def load(dsn, path):
    # Only readers/installers of this private staging schema serialize.
    with session(dsn) as conn, conn.cursor() as cur, open(path, "rb") as stream:
        cur.execute("SELECT pg_advisory_lock(800719, 2)")
        cur.execute("SELECT to_regprocedure('delivery_stage.expect_one(bigint)') IS NOT NULL")
        if not cur.fetchone()[0]:
            cur.execute(STAGE)
        check_stage_schema(cur)
        cur.execute("SELECT singleton,ready,boundary,serial,digest FROM delivery_stage.control LIMIT 2")
        control = cur.fetchall()
        if len(control) != 1 or not control[0][0]:
            raise ValueError("Missing or invalid delivery_stage control row; import into a fresh database")
        _, ready, current, previous_serial, old_digest = control[0]
        conn.commit()  # The session-level stage lock stays held during file I/O.
        budget = file_budget()
        lines = raw_lines(stream, budget)
        data = next(lines, None)
        if data is None:
            raise ValueError("Empty delivery stream")
        head = decode_line(data)
        kind = head.get("kind") if isinstance(head, dict) else None
        if kind not in ("snapshot", "plan_tx"):
            raise ValueError("Unknown delivery stream kind")
        snapshot = kind == "snapshot"
        exact(head, ("format", "version", "kind", "schema", "boundary", "serial" if snapshot else "previous"))
        if head["format"] != FORMAT or type(head["version"]) is not int or head["version"] != 1 or head["schema"] != SCHEMA:
            raise ValueError("Unsupported delivery format version or schema")
        exact(head["boundary"], BOUNDARY)
        bound = boundary(head["boundary"])
        replay = False
        compare_snapshot = False
        if snapshot:
            serial = integer(head["serial"], 2 ** 32 - 1)
            compare_snapshot = ready and current == bound and previous_serial == serial
            if compare_snapshot and stream.seekable():
                count = snapshot_replay(stream, data, budget, old_digest)
                if count is not None:
                    return {"boundary": bound, "serial": serial, "records": count, "sha256": old_digest}
            if compare_snapshot:
                cur.execute("""CREATE TEMP TABLE delivery_replay_keys(
                    is_receipt boolean NOT NULL,key text COLLATE "C" NOT NULL,PRIMARY KEY(is_receipt,key))
                    ON COMMIT PRESERVE ROWS""")
            else:
                cur.execute("UPDATE delivery_stage.control SET ready=false,boundary=NULL,serial=NULL,digest=NULL")
                # Readers may have observed readiness in an older MVCC snapshot
                # without reading the data tables yet. Preserve their tuple versions.
                cur.execute("DELETE FROM delivery_stage.plans")
                cur.execute("DELETE FROM delivery_stage.receipts")
            conn.commit()
        else:
            if not lsn(bound["snapshot"]) <= lsn(head["previous"]) < lsn(bound["position"]):
                raise ValueError("Transaction does not advance its checkpoint")
            if not ready:
                raise ValueError("Import a complete snapshot before a transaction")
            serial = previous_serial
            replay = current == bound
            if not replay and current != dict(bound, position=head["previous"]):
                raise ValueError("Transaction gap or different source history")
        digest = hashlib.sha256(data)
        plans, receipts, changes = [], [], []
        count = receipt_count = 0
        for raw in lines:
            entry = decode_line(raw)
            if isinstance(entry, dict) and "commit" in entry:
                check_commit(entry, digest.hexdigest(), count, budget)
                if next(lines, None) is not None:
                    raise ValueError("Trailing records after the commit")
                break
            digest.update(raw)
            count += 1
            if snapshot:
                if isinstance(entry, dict) and "row" in entry:
                    exact(entry, ("row",))
                    plans.append(plan(entry["row"]))
                else:
                    exact(entry, ("receipt",))
                    receipts.append(receipt(entry["receipt"]))
                    receipt_count += 1
                if len(plans) + len(receipts) == BATCH:
                    flush_snapshot(cur, plans, receipts, compare_snapshot)
                    conn.commit()
            else:
                exact(entry, ("change",))
                if count > BATCH:
                    raise ValueError("Transaction exceeds 64 operations")
                if not replay:
                    changes.append(change_statement(cur, check_change(entry["change"])))
        else:
            raise ValueError("Missing commit at end of delivery stream")
        result = {"boundary": bound, "serial": serial, "records": count, "sha256": digest.hexdigest()}
        if replay:
            if old_digest != result["sha256"]:
                raise ValueError("Conflicting replay at the same checkpoint")
            return result
        if changes:
            # The driver quotes each bound value. PostgreSQL executes up to 64 SQL
            # statements in order and rolls back the whole transaction on any error.
            cur.execute(b";".join(changes))
        if snapshot:
            flush_snapshot(cur, plans, receipts, compare_snapshot)
            if receipt_count != serial:
                raise ValueError("Decision serial differs from exported receipts")
            if compare_snapshot:
                cur.execute("""SELECT (SELECT count(*) FROM delivery_stage.plans)
                                    + (SELECT count(*) FROM delivery_stage.receipts)""")
                if cur.fetchone()[0] != count:
                    raise ValueError("Conflicting snapshot at the same boundary")
                if old_digest == result["sha256"]:
                    return result
            else:
                check_projection(cur)
        cur.execute("UPDATE delivery_stage.control SET ready=true,boundary=%s,serial=%s,digest=%s",
                    (Json(bound), serial, digest.hexdigest()))
        conn.commit()
        return result


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Import a delivery/v1 artifact into private PostgreSQL tables.")
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(load(os.environ.get("PG_DSN", ""), args.path), sort_keys=True))
    except (OSError, ValueError, psycopg2.Error) as exc:
        raise SystemExit(str(exc))
