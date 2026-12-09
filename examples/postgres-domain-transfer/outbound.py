"""Delivery authority, recipient and handback commands for PostgreSQL 17."""

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from contextlib import contextmanager, nullcontext
from pathlib import Path

import inbound
import logical
import psycopg2
from flower import Flower, FlowerError
from psycopg2 import sql
from psycopg2.extras import Json, execute_values

QUEUE = "delivery_events"
PAGE = 64
DEFAULT_COALESCE_MS = 20
RECEIPT_COUNTER = {"duplicate": "duplicates", "applied": "applied", "deferred": "deferred"}
ROOT = Path(__file__).resolve().parent


@contextmanager
def transaction(dsn, state=None):
    with logical.session(dsn) as conn, conn, conn.cursor() as cur:
        if state is not None:
            # A DSN can open a different database on reconnect. Check the same
            # backend that will actually change or confirm the authority gate.
            inbound.validate_source(cur, state)
        yield cur


def check_storage(cur):
    receipt = (["command_id:text!/C", "id:text!/C", "version:integer!"], ["command_id", "id,version"])
    effect = (["id:text!/C", "command_id:text!", "version:integer!"], ["id"])
    logical.check_private_tables(cur, {
        "delivery_bridge.control": (["singleton:boolean!", "phase:text!", "proof:jsonb", "slot_released:boolean!",
                                     "fenced_at:timestamp with time zone", "opened_at:timestamp with time zone",
                                     "adoption:text"], ["singleton"]),
        "delivery_bridge.receipts": receipt, "delivery_exit.receipts": receipt,
        "delivery_bridge.effects": effect, "delivery_exit.effects": effect,
        "delivery_exit.route_plan": (["id:text!/C", "route:text", "stops:bigint!"], ["id"]),
    }, "restore the private relation from setup.sql before transfer")


def setup(dsn):
    with transaction(dsn) as cur:
        for name in ("setup.sql", "inbound_schema.sql"):
            cur.execute((ROOT / name).read_text())
        check_storage(cur)
    return {"setup": "ready"}


def read_control(cur):
    cur.execute("""SELECT phase, adoption, proof, slot_released, EXTRACT(epoch FROM opened_at-fenced_at)::float8
                   FROM delivery_bridge.control WHERE singleton""")
    row = cur.fetchone()
    if row is None:
        raise ValueError("Missing delivery authority record; recover the original control state")
    phase, adoption, proof, released, window = row
    return {"phase": phase, "adoption": adoption, "proof": proof, "slot_released": released, "interruption_seconds": window}


def control(dsn, state=None):
    with transaction(dsn, state) as cur:
        return read_control(cur)


def require_committed_gate(dsn, state, phase, adoption, proof=None):
    """Check the committed PostgreSQL fence before the next cross-store step."""
    gate = control(dsn, state)
    if (gate["phase"] != phase or gate["adoption"] != adoption or
            (proof is not None and gate["proof"] != proof)):
        raise ValueError(f"PostgreSQL did not reach delivery phase {phase} for this adoption")


def pg_deliver(dsn, command_id, id):
    logical.string(command_id, 256)
    logical.string(id, 100)
    with transaction(dsn) as cur:
        cur.execute("SELECT * FROM delivery_bridge.mark(%s,%s)", (command_id, id))
        return dict(zip(("command_id", "id", "version"), cur.fetchone()))


def adopt(dsn, flower):
    with inbound.exclusive(dsn) as owner:
        state = flower.query("status")
        if state["phase"] != "current":
            raise ValueError("Bootstrap or rebuild a complete planning generation before adoption")
        # Validate before closing the original writer or sending its private
        # command ledger to a guest. resume may invalidate a broken generation.
        with owner.cursor() as cur:
            # A filtered ledger would silently lose previously accepted commands.
            cur.execute("SET row_security=off")
            inbound.validate_source(cur, state)
            check_storage(cur)
            gate = read_control(cur)
        phase, adoption = gate["phase"], gate["adoption"]
        if phase == "flower" and state["authority"] == "flower":
            require_adoption(state, adoption)
            return {"phase": phase}
        if phase not in ("postgres", "adopting"):
            raise ValueError(f"Cannot adopt from PostgreSQL phase {phase}")
        if phase == "postgres" and state["authority"] != "postgres":
            raise ValueError("Both endpoints must agree that PostgreSQL still owns delivery")
        if state["authority"] == "postgres":
            prepared = state.get("adoption")
            if phase == "postgres":
                if state["serial"] or adoption is not None:
                    raise ValueError("Unexpected prior command ledger or adoption; inspect the original deployment")
                # An interrupted preparation may already have pinned the original
                # generation. The guest keeps it even if planning needed a rebuild.
                adoption = prepared or state["generation"]
            elif (prepared or state["generation"]) != adoption:
                raise ValueError("Cannot resume adoption with a different Flower target")
            if not adoption:
                raise ValueError("Missing adoption identity; inspect the original deployment")
            inbound.resume(dsn, flower, owner=owner)
            if not prepared:
                # Bind the guest while PostgreSQL can still accept commands. Once
                # its gate closes an unbound replacement cannot take over a retry
                # of a previous target's possibly committed enable.
                flower.mutate("import_receipts", {"generation": state["generation"],
                                                  "adoption": adoption, "receipts": []})
            if phase == "postgres":
                with transaction(dsn, state) as cur:
                    cur.execute("""UPDATE delivery_bridge.control SET phase='adopting',adoption=%s
                                   WHERE phase='postgres'""", (adoption,))
                    if cur.rowcount != 1:
                        raise ValueError("PostgreSQL authority changed during adoption")
                require_committed_gate(dsn, state, "adopting", adoption)
            copied = 0
            after = None
            with owner.cursor() as cur:
                while True:
                    query = "SELECT id,version,command_id FROM delivery_bridge.receipts"
                    if after is not None:
                        query += " WHERE (id,version)>(%s,%s)"
                    cur.execute(query + " ORDER BY id,version LIMIT 64", after)
                    rows = cur.fetchall()
                    if not rows:
                        break
                    after = rows[-1][:2]
                    flower.mutate("import_receipts", {"generation": state["generation"],
                                                      "adoption": adoption, "receipts": [
                        {"id": k, "version": v, "command_id": cmd} for k, v, cmd in rows]})
                    copied += len(rows)
            # import_receipts checks every identity on replay. A surplus serial
            # would mean the guest also contains commands absent from this writer.
            if flower.query("status")["serial"] != copied:
                raise ValueError("Imported command ledger differs from PostgreSQL; inspect the original history")
            flower.mutate("enable", {"generation": state["generation"], "epoch": state["epoch"],
                                      "adoption": adoption})
        elif state["authority"] == "flower":
            require_adoption(state, adoption)
        else:
            raise ValueError("Flower delivery authority is already closed")
        with transaction(dsn, state) as cur:
            cur.execute("UPDATE delivery_bridge.control SET phase='flower' WHERE phase='adopting' AND adoption=%s",
                        (adoption,))
            if cur.rowcount != 1:
                raise ValueError("PostgreSQL authority changed during adoption")
        require_committed_gate(dsn, state, "flower", adoption)
        return {"phase": "flower"}


def require_adoption(state, adoption):
    if not adoption or state.get("adoption") != adoption:
        raise ValueError("Flower and PostgreSQL have different delivery adoption identities")


def apply_batch(cur, rows):
    return execute_values(cur, """SELECT n,delivery_bridge.apply_event(adoption,cmd,k,v)
        FROM (VALUES %s) AS batch(n,adoption,cmd,k,v) ORDER BY n""",
                          ((n, *row) for n, row in enumerate(rows)), fetch=True)


def commit_claims(dsn, items, connection):
    ordered = []
    for item in items:
        event = item["payload"]
        logical.exact(event, ("adoption", "receipt"))
        row = (logical.string(event["adoption"], 256), *logical.receipt(event["receipt"]))
        ordered.append((row, item))
    ordered.sort(key=lambda pair: pair[0][2:])
    session = nullcontext(connection) if connection is not None else logical.session(dsn)
    with session as conn, conn, conn.cursor() as cur:
        statuses = apply_batch(cur, (row for row, _ in ordered))
    if os.getenv("FLOWER_TRANSFER_FAILPOINT") == "after_recipient_commit":
        os._exit(86)
    return [(ordered[index][1], result) for index, result in statuses]


def lost_claim(error):
    return error.business_refusal and error.code == "INVALID_VALUE" and error.message in (
        "claim token mismatch", "unknown queue item", "claim lapsed on its last attempt")


def worker_once(dsn, flower, owner=None, lease_ms=30000, connection=None, *, chain=True):
    owner = owner or f"delivery-{uuid.uuid4()}"
    items = flower.poll(QUEUE, owner, PAGE, lease_ms)
    summary = {"claimed": 0, "applied": 0, "duplicates": 0, "deferred": 0}
    while items:
        summary["claimed"] += len(items)
        remaining = PAGE - summary["claimed"]
        next_claim = None
        if remaining and (chain or not flower.batch_complete):
            next_claim = {"owner": owner, "limit": remaining, "lease_ms": lease_ms}
        outcomes = commit_claims(dsn, items, connection)
        for _, result in outcomes:
            summary[RECEIPT_COUNTER[result]] += 1
        if len(outcomes) >= 2 and flower.batch_complete and all(result != "deferred" for _, result in outcomes):
            reports = [{"id": item["id"], "token": item["token"]} for item, _ in outcomes]
            try:
                items = flower.complete_batch(QUEUE, reports, next_claim=next_claim)
                continue
            except FlowerError as error:
                if not lost_claim(error):
                    raise
                # This business refusal guarantees no lease was settled or
                # acquired. Settle the still-valid leases individually.
        next_items = []
        for n, (claim, result) in enumerate(outcomes, 1):
            try:
                if result == "deferred":
                    flower.release(QUEUE, claim["id"], claim["token"], delay_ms=250)
                elif n == len(items) and next_claim:
                    # The last settlement can claim more in the same Raft commit.
                    # Process every returned lease here and cap the total at PAGE.
                    next_items = flower.complete(QUEUE, claim["id"], claim["token"], next_claim=next_claim)
                else:
                    flower.complete(QUEUE, claim["id"], claim["token"])
            except FlowerError as error:
                if not lost_claim(error):
                    raise
                # Another claimant owns settlement. Its immutable decision has the
                # same receiver identity, including when our SQL commit won the race.
                summary["lost_claims"] = summary.get("lost_claims", 0) + 1
        items = next_items
    return summary


def transient_connection(error):
    if isinstance(error, FlowerError):
        # A proxy can preserve an upstream error body on an ambiguous HTTP
        # response. Retry by polling after the lease even if its code looks final.
        return (error.http_status in (429, 502, 503, 504) or
                error.code in ("transport", "invalid_response", "forward", "unavailable", "overloaded"))
    if error.pgcode:
        return error.pgcode.startswith("08") or error.pgcode in ("57P01", "57P02", "57P03", "53300", "40001", "40P01")
    # libpq can report startup failures before SQLSTATE is available.
    detail = str(error).lower()
    return not any(text in detail for text in
                   ("password authentication failed", "no password supplied", "no pg_hba.conf entry",
                    "authentication failed", "certificate verify failed", "does not exist"))


def worker_delay(claimed, *, coalesce_ms, idle_ms):
    """Seconds to wait after all leases from this poll have been settled."""
    if not claimed:
        return idle_ms / 1000
    return coalesce_ms / 1000 if claimed < PAGE else 0


def run_worker(dsn, flower, *, once, lease_ms, coalesce_ms=DEFAULT_COALESCE_MS):
    if not 1 <= lease_ms <= 3_600_000:
        raise ValueError("A worker lease must be between 1 ms and one hour")
    if not 0 <= coalesce_ms <= 1000:
        raise ValueError("Worker coalescing must be between 0 and 1000 ms")
    owner = f"delivery-{uuid.uuid4()}"
    if once:
        return worker_once(dsn, flower, owner, lease_ms)
    failures = 0
    while True:
        claim_possible = False
        try:
            with logical.session(dsn) as conn:
                while True:
                    claim_possible = True
                    result = worker_once(dsn, flower, owner, lease_ms, connection=conn, chain=coalesce_ms == 0)
                    claim_possible = False
                    failures = 0
                    if result["claimed"]:
                        print(json.dumps(result), flush=True)
                    delay = worker_delay(result["claimed"], coalesce_ms=coalesce_ms if flower.batch_complete else 0,
                                         idle_ms=250)
                    if delay:
                        time.sleep(delay)
        except (FlowerError, psycopg2.OperationalError) as error:
            if not transient_connection(error) or failures == 5:
                raise
            delay = 0.5 * 2 ** failures
            if isinstance(error, FlowerError):
                delay = max(delay, error.retry_after_ms / 1000)
            if claim_possible:
                # The poll, PG commit or Flower settlement may already have won.
                # A fresh poll waits for redelivery of any unobserved leases.
                delay = max(delay, lease_ms / 1000)
            failures += 1
            flower.close()
            reason = type(error).__name__
            if isinstance(error, FlowerError):
                reason = f"HTTP {error.http_status} ({error.code})" if error.http_status else error.code
            print(f"Worker reconnecting in {delay:g}s after {reason} "
                  f"(retry {failures} of 5)", file=sys.stderr, flush=True)
            time.sleep(delay)


def pages(flower, state, name):
    args = {k: state[k] for k in ("generation", "position", "serial")}
    args.update(after=None, limit=PAGE)
    while True:
        page = flower.query(name, args)
        yield from page["items"]
        cursor = page["next"]
        if cursor is None:
            break
        if cursor == args["after"]:
            raise ValueError("Flower export cursor did not advance")
        args["after"] = cursor


def export(flower, path, state=None):
    state = state or flower.query("status")
    return logical.write_snapshot(path, state, pages(flower, state, "rows"), pages(flower, state, "receipts"))


def hash_plans(conn, table):
    """Stream ordered typed rows through a logically independent PG read path."""
    digest = hashlib.sha256()
    count = 0
    with conn.cursor(name="domain_hash") as cur:
        cur.itersize = PAGE
        cur.execute(sql.SQL("SELECT id,route,stops FROM {} ORDER BY id COLLATE \"C\"").format(
            sql.Identifier(*table.split("."))))
        for key, route, stops in cur:
            digest.update(logical.record([key, route, str(stops)]))
            count += 1
    return {"rows": count, "sha256": digest.hexdigest()}


def reference(dsn, flower, owner):
    # The lock orders the marker with respect to published route changes only.
    # After SET TRANSACTION SNAPSHOT the reader has its own MVCC view; route
    # writers run freely during the hash scan, catch-up, export and rebuild.
    with logical.session(dsn) as reader:
        reader.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with transaction(dsn) as cur, reader.cursor() as snap:
            cur.execute("LOCK TABLE public.route_plan IN SHARE MODE")
            cur.execute("SELECT pg_export_snapshot()")
            snap.execute("SET TRANSACTION SNAPSHOT %s", (cur.fetchone()[0],))
            # TRUNCATE and table rewrites are not MVCC-safe for an older snapshot.
            try:
                snap.execute("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE NOWAIT")
            except psycopg2.errors.LockNotAvailable as exc:
                raise RuntimeError("Planning DDL queued during snapshot capture; retry after it completes") from exc
            token = inbound.emit_marker(cur)
        expected = hash_plans(reader, "public.route_plan")
    caught = inbound.resume(dsn, flower, marker=token, owner=owner)
    return {**expected, "marker": token, "position": caught["position"],
            "generation": caught["generation"]}


def verify_stage(cur, bound, digest):
    cur.execute("SELECT pg_advisory_xact_lock(800719, 2)")
    cur.execute("SELECT boundary,serial,digest FROM delivery_stage.control WHERE ready")
    row = cur.fetchone()
    if not row or row != (logical.boundary(bound), bound["serial"], digest):
        raise ValueError("The complete imported generation differs from the frozen boundary")


def compare_plans(dsn, state, proof, digest):
    with transaction(dsn) as cur:
        verify_stage(cur, state, digest)
        actual = hash_plans(cur.connection, "delivery_stage.plans")
        if actual != {k: proof[k] for k in ("rows", "sha256")}:
            raise ValueError(f"Planning keys or values differ at {state['position']}: {actual}")
        return actual


def verify_decisions(cur, schema):
    """Compare the actual tables with the portable ledger, including multiplicity."""
    for table, selection in (("receipts", "SELECT command_id,id,version FROM delivery_stage.receipts"),
                             ("effects", """SELECT DISTINCT ON (id) command_id,id,version
                                           FROM delivery_stage.receipts ORDER BY id DESC,version DESC""")):
        actual = sql.Identifier(schema, table)
        cur.execute(sql.SQL("""SELECT 1 FROM (
                SELECT v.*,1 AS copies FROM ({}) v
                UNION ALL SELECT command_id,id,version,-1 FROM {}
            ) differences GROUP BY command_id,id,version HAVING sum(copies)<>0 LIMIT 1""").format(
                sql.SQL(selection), actual))
        if cur.fetchone():
            raise ValueError(f"{schema}.{table} differs from the frozen delivery decisions")


def reconcile_frozen(dsn, state, proof, digest):
    """Apply any outstanding immutable receipts in per-delivery order, then seal the recipient."""
    compare_plans(dsn, state, proof, digest)
    after = ("", 0)
    outstanding = 0
    with logical.session(dsn) as conn:
        while True:
            with conn, conn.cursor() as cur:
                verify_stage(cur, state, digest)
                cur.execute("""SELECT s.command_id,s.id,s.version FROM delivery_stage.receipts s
                    WHERE (s.id,s.version)>(%s,%s) AND NOT EXISTS (SELECT FROM delivery_bridge.receipts b
                        WHERE b.command_id=s.command_id)
                    ORDER BY s.id,s.version LIMIT 64""", after)
                missing = cur.fetchall()
                if not missing:
                    break
                results = apply_batch(cur, ((state["adoption"], *row) for row in missing))
                if any(result == "deferred" for _, result in results):
                    raise ValueError("Cannot reconcile a missing predecessor")
                outstanding += sum(result == "applied" for _, result in results)
                after = missing[-1][1:]
    with transaction(dsn, state) as cur:
        verify_stage(cur, state, digest)
        # Seal under a short local write fence. A transaction already inside the
        # recipient commits before these comparisons; later claims see 'verified'.
        cur.execute("SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE")
        phase = cur.fetchone()[0]
        if phase not in ("exiting", "verified"):
            raise ValueError(f"Cannot verify receipts in phase {phase}")
        verify_decisions(cur, "delivery_bridge")
        cur.execute("UPDATE delivery_bridge.control SET phase='verified' WHERE phase='exiting'")
    return outstanding


def install(dsn, state, digest):
    with transaction(dsn) as cur:
        # Force deferred effects to run before checking the installed relations.
        cur.execute("SET CONSTRAINTS ALL IMMEDIATE")
        source = inbound.validate_source(cur, state)
        verify_stage(cur, state, digest)
        cur.execute("""SELECT adoption,proof,slot_released,fenced_at FROM delivery_bridge.control
                       WHERE singleton AND phase='verified'""")
        expected_gate = cur.fetchone()
        if expected_gate is None:
            raise ValueError("Exit requires a verified recipient")
        # No client has read/write authority in exit until this transaction commits.
        cur.execute("LOCK TABLE delivery_exit.route_plan,delivery_exit.receipts,delivery_exit.effects IN ACCESS EXCLUSIVE MODE")
        check_storage(cur)
        cur.execute("TRUNCATE delivery_exit.route_plan,delivery_exit.receipts,delivery_exit.effects")
        cur.execute("INSERT INTO delivery_exit.route_plan SELECT id,route,stops FROM delivery_stage.plans")
        cur.execute("INSERT INTO delivery_exit.receipts SELECT * FROM delivery_stage.receipts")
        cur.execute("""INSERT INTO delivery_exit.effects SELECT DISTINCT ON (id) id,command_id,version
                       FROM delivery_stage.receipts ORDER BY id DESC,version DESC""")
        inbound.lock_exit_plans(cur, source)
        # LOGICAL subscribers can supply planning changes with replica trigger
        # semantics. Both mirror triggers must run for those writes after exit.
        cur.execute("""SELECT count(*) FROM pg_trigger
            WHERE tgrelid='public.route_plan'::regclass AND tgenabled='A'
              AND tgqual IS NULL AND tgattr=''::int2vector AND tgnargs=0 AND tgconstraint=0
              AND tgfoid='delivery_bridge.mirror_plan()'::regprocedure
              AND (tgname,tgtype) IN (('delivery_plan_mirror',29),('delivery_plan_truncate',32))""")
        if cur.fetchone()[0] != 2:
            raise ValueError("Restore both ENABLE ALWAYS planning mirror triggers with setup before cutover")
        cur.execute("SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE")
        if cur.fetchone()[0] != "verified":
            raise ValueError("Exit requires a verified recipient")
        cur.execute("SELECT removed,changed FROM delivery_bridge.merge_exit_plans()")
        removed, changed = cur.fetchone()
        cur.execute("""UPDATE delivery_bridge.control SET phase='postgres_exit',opened_at=clock_timestamp()
                       WHERE singleton AND phase='verified'""")
        if cur.rowcount != 1:
            raise ValueError("PostgreSQL authority did not open")
        cur.execute("""SELECT adoption,proof,slot_released,fenced_at FROM delivery_bridge.control
                       WHERE singleton AND phase='postgres_exit' AND opened_at IS NOT NULL""")
        if cur.fetchone() != expected_gate:
            raise ValueError("Unexpected change to the PostgreSQL authority record")
        cur.execute("""SELECT 1 FROM public.route_plan p FULL JOIN delivery_exit.route_plan e USING(id)
            WHERE (p.id,p.route,p.stops) IS DISTINCT FROM (e.id,e.route,e.stops) LIMIT 1""")
        if cur.fetchone():
            raise ValueError("Final PostgreSQL plans diverge from live planning")
        # Verify the installed destination itself. Server-side insert rules or
        # triggers can silently rewrite or suppress a receipt without an SQL error.
        verify_decisions(cur, "delivery_exit")
    return {"live_plans_removed": removed, "live_plans_updated_or_added": changed}


def release_slot(dsn, flower, owner):
    inbound.cleanup(dsn, flower, owner=owner)
    # This same session just validated the retired boundary and handled its slot.
    # A newly routed connection could mark a different exit as cleaned.
    with owner.cursor() as cur:
        cur.execute("""UPDATE delivery_bridge.control SET slot_released=true WHERE phase='postgres_exit'
                       RETURNING CASE WHEN current_setting('synchronous_commit')='off'
                                      THEN set_config('synchronous_commit','on',true) END""")
        if cur.rowcount != 1:
            raise ValueError("PostgreSQL authority changed during slot cleanup")


def cutover(dsn, flower, path, after_fence=None):
    with inbound.exclusive(dsn) as owner, owner.cursor() as status:
        status.execute("SET row_security=off")
        gate = read_control(status)
        if gate["phase"] == "postgres_exit":
            if not gate["slot_released"]:
                release_slot(dsn, flower, owner)
            return read_control(status)
        if gate["phase"] not in ("flower", "exiting", "verified"):
            raise ValueError(f"Cannot cut over in PostgreSQL phase {gate['phase']}")
        state = flower.query("status")
        inbound.validate_source(status, state)
        check_storage(status)
        require_adoption(state, gate["adoption"])
        proof = gate["proof"]
        if state["authority"] == "flower":
            proof = reference(dsn, flower, owner)
            with transaction(dsn, state) as cur:
                cur.execute("""UPDATE delivery_bridge.control SET phase='exiting',proof=%s,
                    fenced_at=clock_timestamp() WHERE phase IN ('flower','exiting') AND adoption=%s""",
                            (Json(proof), gate["adoption"]))
                if not cur.rowcount:
                    raise ValueError("PostgreSQL authority changed during cutover")
            require_committed_gate(dsn, state, "exiting", gate["adoption"], proof)
            flower.mutate("fence", {"generation": proof["generation"], "position": proof["position"],
                                     "epoch": state["epoch"]})
            state = flower.query("status")
        if (state["authority"] not in ("fenced", "retired") or not proof or
                (proof["generation"], proof["position"]) != (state["generation"], state["position"])):
            raise ValueError("Frozen generation and independent planning proof must match")
        if after_fence:
            after_fence()
        started = time.monotonic()
        digest = export(flower, path, state)
        loaded = logical.load(dsn, path)
        if loaded["sha256"] != digest:
            raise ValueError("Artifact changed after export")
        outstanding = reconcile_frozen(dsn, state, proof, digest)
        reconciliation = time.monotonic() - started
        require_committed_gate(dsn, state, "verified", gate["adoption"], proof)
        if state["authority"] == "fenced":
            flower.mutate("retire", {k: state[k] for k in ("epoch", "generation")})
        installed = install(dsn, state, digest)
        release_slot(dsn, flower, owner)
        return {**read_control(status), **installed, "reconciled_receipts": outstanding,
                "reconciliation_seconds": reconciliation,
                "artifact": loaded}


def reconcile(dsn, flower, path):
    with inbound.exclusive(dsn) as owner:
        state = flower.query("status")
        if state["authority"] != "postgres":
            require_adoption(state, control(dsn)["adoption"])
        if state["authority"] in ("fenced", "retired"):
            proof = control(dsn)["proof"]
        else:
            proof = reference(dsn, flower, owner)
            state = flower.query("status")
        digest = export(flower, path, state)
        loaded = logical.load(dsn, path)
        actual = compare_plans(dsn, state, proof, digest)
        with transaction(dsn) as cur:
            verify_stage(cur, state, digest)
            cur.execute("""SELECT
                  count(*) FILTER (WHERE s.command_id IS NOT NULL AND
                      (s.id,s.version) IS DISTINCT FROM (b.id,b.version)),
                  count(*) FILTER (WHERE s.command_id IS NULL)
                FROM delivery_stage.receipts s FULL JOIN delivery_bridge.receipts b USING(command_id)""")
            pending, extra = cur.fetchone()
        return {**loaded, "verified_plans": actual, "recipient_missing_or_different": pending,
                "recipient_outside_snapshot": extra}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("setup", "adopt", "status"):
        sub.add_parser(name)
    for name in ("cutover", "reconcile", "export", "import"):
        sub.add_parser(name).add_argument("path", type=Path)
    pg = sub.add_parser("pg-deliver")
    pg.add_argument("command_id")
    pg.add_argument("id")
    worker = sub.add_parser("worker")
    worker.add_argument("--once", action="store_true")
    worker.add_argument("--lease-ms", type=int, default=30000)
    worker.add_argument("--coalesce-ms", type=int, default=DEFAULT_COALESCE_MS,
                        help="Wait after a partial batch before polling again (0–1000 ms, default %(default)s)")
    args = parser.parse_args()
    action = args.action
    dsn = os.environ.get("PG_DSN", "")
    if action == "setup":
        result = setup(dsn)
    elif action == "pg-deliver":
        result = pg_deliver(dsn, args.command_id, args.id)
    elif action == "status":
        result = control(dsn)
    elif action == "import":
        result = logical.load(dsn, args.path)
    else:
        token = os.environ.get("FLOWER_WORKER_TOKEN") if action == "worker" else None
        with Flower(token=token) as flower:
            if action == "worker":
                result = run_worker(dsn, flower, once=args.once, lease_ms=args.lease_ms, coalesce_ms=args.coalesce_ms)
            elif action == "adopt":
                result = adopt(dsn, flower)
            elif action == "reconcile":
                result = reconcile(dsn, flower, args.path)
            elif action == "export":
                result = {"sha256": export(flower, args.path)}
            elif action == "cutover":
                result = cutover(dsn, flower, args.path)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, psycopg2.Error) as exc:
        raise SystemExit(str(exc))
