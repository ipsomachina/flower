"""Profile durable delivery writes on disposable Flower and PostgreSQL processes."""

import argparse
import hashlib
import http.client
import json
import math
import os
import platform
import sys
import time
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
from threading import Event
from unittest.mock import patch

import inbound
import logical
import outbound
import rehearsal
from flower import Flower
from processes import flower_node, postgres

MODES = ("off", "idle", "worker", "inbound", "mixed")
# A single voter flushes the Raft log before acknowledgment. Applied state
# keeps the release default and recovers from that durable log after a crash.
FLOWER_STORAGE = {"FLOWER_FSYNC": "on", "FLOWER_APPLY_FLUSH_MS": "1000"}


class TimedHTTPConnection(http.client.HTTPConnection):
    """Retain the server's own phase measurements on the normal delivery connection."""

    timing = None

    def getresponse(self):
        reply = super().getresponse()
        self.timing = reply.getheader("Server-Timing")
        return reply


class CountedFlower(Flower):
    """Count background HTTP calls, independent of the worker's batching policy."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.calls = defaultdict(list)
        self.applied_changes = []
        self.chained_claims = []
        self.claimed_commands = {}
        self.acknowledged_commands = {}

    def _post(self, path, body, **kwargs):
        start = time.perf_counter_ns()
        result = super()._post(path, body, **kwargs)
        name = path.removeprefix("/v1/")
        if name in ("mutate", "query"):
            name += "/" + body["name"]
        done = time.perf_counter_ns()
        if name in ("queue/complete", "queue/complete-batch"):
            settled = body["claims"] if name == "queue/complete-batch" else [body]
            for claim in settled:
                command = self.claimed_commands.pop((claim["id"], claim["token"]))
                self.acknowledged_commands[command] = done
            if "next" in body:
                name += "+claim"
                self.chained_claims.append((done, len(result["items"])))
        if name == "queue/poll" or name.endswith("+claim"):
            for item in result["items"]:
                self.claimed_commands[item["id"], item["token"]] = item["payload"]["receipt"]["command_id"]
        self.calls[name].append((done, (done - start) / 1e6))
        if name == "mutate/apply":
            self.applied_changes.append((done, len(body["args"]["changes"])))
        return result


def durations(header):
    if not header:
        raise RuntimeError("The durable write returned no Server-Timing header")
    phases = {}
    for entry in header.split(","):
        name, _, value = entry.strip().partition(";dur=")
        if value:
            phases[name] = float(value)
    if "total" not in phases or "commit" not in phases:
        raise RuntimeError(f"Expected a committed Flower request, received {header!r}")
    return phases


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(p * len(ordered) / 100) - 1] for p in (50, 95, 99)}


def summarize(samples):
    columns = defaultdict(list)
    for sample in samples:
        for name, value in sample.items():
            columns[name].append(value)
    return {name: {"n": len(values), **percentiles(values)} for name, values in columns.items()}


def single_round(args, mode, directory):
    directory.mkdir()
    with (patch.dict(os.environ, FLOWER_STORAGE), postgres(directory) as dsn,
          flower_node(args.node, args.wasm, directory), ExitStack() as stack):
        pg = rehearsal.provision(dsn)
        # Match the published release's 512-row plan cardinality by default.
        rehearsal.sql(pg.planner, """INSERT INTO public.route_plan
            SELECT 'seed-' || i, NULL, 0 FROM generate_series(1,%s) i
            UNION ALL SELECT 'parcel-load', NULL, 0 UNION ALL SELECT 'planning-live', NULL, 0""", (args.rows - 2,))
        operator = stack.enter_context(CountedFlower())
        app = stack.enter_context(Flower("delivery"))
        worker = stack.enter_context(CountedFlower(token=os.environ["FLOWER_WORKER_TOKEN"]))
        inbound.bootstrap(pg.operator, operator)
        outbound.adopt(pg.operator, operator)
        http = TimedHTTPConnection(app.url.hostname, app.url.port, timeout=30)
        app.local.connection = http
        for n in range(args.warmup):
            receipt = rehearsal.mark(app, "parcel-load", f"warm-{n:08}")
            assert receipt["version"] == n + 1
        rehearsal.drain(pg.worker, worker)
        operator.calls.clear()
        operator.applied_changes.clear()
        worker.calls.clear()
        plan_commits = []
        worker.chained_claims.clear()
        assert not worker.claimed_commands
        worker.acknowledged_commands.clear()
        active_worker = mode in ("mixed", "worker")
        receiver_done = Event()

        def plan():
            rehearsal.sql(pg.planner, "UPDATE public.route_plan SET stops=stops+1 WHERE id='planning-live'")
            plan_commits.append(time.perf_counter_ns())
            time.sleep(.025)

        def poll_idle():
            assert not worker.poll("latency_empty", "recipient", outbound.PAGE, 30000)
            time.sleep(args.worker_interval_ms / 1000)

        # On the original release worker_once() has no chaining parameter.
        options = {"chain": args.coalesce_ms == 0} if hasattr(outbound, "worker_delay") else {}

        def receive(connection):
            try:
                batch = outbound.worker_once(pg.worker, worker, "recipient", connection=connection, **options)
            except BaseException:
                receiver_done.set()
                raise
            if len(worker.acknowledged_commands) == args.samples:
                receiver_done.set()
            delay = args.worker_interval_ms / 1000
            if args.coalesce_ms is not None:
                delay = outbound.worker_delay(batch["claimed"], idle_ms=args.worker_interval_ms,
                                              coalesce_ms=args.coalesce_ms if worker.batch_complete else 0)
            if delay:
                time.sleep(delay)

        def catch_up():
            inbound.resume(pg.operator, operator)
            time.sleep(.025)

        samples = []
        headers = []
        submissions = []
        with ExitStack() as jobs:
            jobs.enter_context(rehearsal.activity(plan))
            if mode == "idle":
                jobs.enter_context(rehearsal.activity(poll_idle, transport=worker))
            if active_worker:
                conn = jobs.enter_context(logical.session(pg.worker))
                jobs.enter_context(rehearsal.activity(receive, conn, transport=worker))
            if mode in ("inbound", "mixed"):
                if args.inbound_mode == "follow":
                    jobs.enter_context(rehearsal.following(pg.operator, operator))
                else:
                    jobs.enter_context(rehearsal.activity(catch_up, transport=operator))
            start = time.perf_counter_ns()
            for n in range(args.samples):
                if args.rate:
                    deadline = start + round(n * 1e9 / args.rate)
                    delay = (deadline - time.perf_counter_ns()) / 1e9
                    if delay > 0:
                        time.sleep(delay)
                http.timing = None
                command = f"sample-{n:08}"
                sent = time.perf_counter_ns()
                receipt = rehearsal.mark(app, "parcel-load", command)
                done = time.perf_counter_ns()
                assert receipt == {"id": "parcel-load", "command_id": command, "version": args.warmup + n + 1}
                sample = {"wall_ms": (done - sent) / 1e6}
                if args.rate:
                    sample["scheduled_ms"] = (done - deadline) / 1e6
                samples.append(sample)
                headers.append(http.timing)
                submissions.append((command, sent))
            # Retain exactly the same worker cadence, planner and CDC traffic for
            # commands still in flight. All foreground counters end at "done".
            if active_worker and not receiver_done.wait(120):
                raise TimeoutError("Timed delivery commands did not reach recipient acknowledgment")
        # A background call crossing either edge counts when its reply is observed.
        calls = {}
        for client in (operator, worker):
            for name, events in client.calls.items():
                values = [ms for end, ms in events if start <= end <= done]
                if values:
                    calls[name] = {"n": len(values), **percentiles(values)}
        for sample, header in zip(samples, headers, strict=True):
            for name, ms in durations(header).items():
                sample[name + "_ms"] = ms
            # Server phases overlap. total is server wall time, rounded to 0.1 ms.
            sample["client_minus_server_ms"] = sample["wall_ms"] - sample["total_ms"]
        if active_worker:
            assert len(worker.acknowledged_commands) == args.samples
            late = sum(t > done for t in worker.acknowledged_commands.values())
            drain = {"policy": "continued_worker", "receipts": late,
                     "last_reply_to_last_ack_ms": max(0, max(worker.acknowledged_commands.values()) - done) / 1e6}
            for sample, (command, sent) in zip(samples, submissions, strict=True):
                # The receipt and its business effect share the PostgreSQL commit
                # preceding this Flower completion reply, including the measured tail.
                sample["pg_visible_by_ack_ms"] = (worker.acknowledged_commands[command] - sent) / 1e6
        else:
            drain = {"policy": "recovery_after_worker_outage", **rehearsal.drain(pg.worker, worker)}
        assert not worker.claimed_commands
        resumed = inbound.resume(pg.operator, operator)
        final, = rehearsal.sql(pg.admin, """SELECT count(*),max(version),bool_and(command_id =
            CASE WHEN version<=%s THEN 'warm-' || lpad((version-1)::text,8,'0')
            ELSE 'sample-' || lpad((version-%s-1)::text,8,'0') END)
            FROM delivery_bridge.receipts WHERE id='parcel-load'""", (args.warmup, args.warmup))
        expected = args.warmup + args.samples
        assert final == (expected, expected, True)
        state = operator.query("status")
        plan_row = next(row for row in outbound.pages(operator, state, "rows") if row["id"] == "planning-live")
        assert int(plan_row["stops"]) == len(plan_commits)
        # Both views are conservative at a boundary: an in-flight call may have
        # committed before its response. Final drain checks every command and plan.
        return samples, {"round_seconds": (done - start) / 1e9, "background_calls": calls,
                         "plans_committed_by_last_reply": sum(t <= done for t in plan_commits),
                         "plans_applied_by_last_reply": sum(n for t, n in operator.applied_changes if t <= done),
                         "receipts_acknowledged_by_last_reply": sum(t <= done for t in worker.acknowledged_commands.values()),
                         "items_from_chained_claims_by_last_reply": sum(n for t, n in worker.chained_claims if t <= done),
                         "post_round_drain": drain, "post_round_catchup_changes": resumed["changes"],
                         "plans_committed_after_last_reply": sum(t > done for t in plan_commits),
                         "verified_plan_updates": len(plan_commits), "verified_receipts": expected}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", required=True, type=Path)
    parser.add_argument("--wasm", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--samples", type=int, default=250, help="Timed writes per mode and round")
    parser.add_argument("--rounds", type=int, default=2, help="Reverse the mode order on alternate rounds")
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--modes", default=",".join(MODES), help="Comma-separated off,idle,worker,inbound,mixed")
    parser.add_argument("--inbound-mode", choices=("auto", "resume", "follow"), default="auto",
                        help="Use continuous replication if available, or select a specific inbound loop")
    parser.add_argument("--worker-interval-ms", type=float, default=5,
                        help="Empty-poll delay, also used after a nonempty poll in legacy mode (release: 5 ms)")
    parser.add_argument("--coalesce-ms", default="auto", metavar="auto|legacy|0..1000",
                        help="After a partial batch use the checkout default, original fixed cadence, or an explicit delay")
    parser.add_argument("--rate", type=float, default=0, help="Offered writes/s, or 0 for one closed-loop writer")
    args = parser.parse_args()
    modes = args.modes.split(",")
    if args.inbound_mode == "auto":
        args.inbound_mode = "follow" if hasattr(rehearsal, "following") else "resume"
    if args.inbound_mode == "follow" and not hasattr(rehearsal, "following"):
        parser.error("This checkout does not provide the continuous inbound follower")
    if len(set(modes)) != len(modes) or any(mode not in MODES for mode in modes):
        parser.error("Choose distinct supported modes")
    if not __debug__ or min(args.samples, args.warmup, args.rounds) < 1 or args.rows < 2:
        parser.error("Enable assertions, choose positive sample, warmup and round counts and at least two rows")
    if not math.isfinite(args.worker_interval_ms) or args.worker_interval_ms < 0:
        parser.error("Choose a finite, nonnegative worker interval")
    if args.coalesce_ms == "auto":
        args.coalesce_ms = getattr(outbound, "DEFAULT_COALESCE_MS", None)
    elif args.coalesce_ms == "legacy":
        args.coalesce_ms = None
    else:
        try:
            args.coalesce_ms = int(args.coalesce_ms)
        except ValueError:
            parser.error("Choose auto, legacy or an integer coalescing interval from 0 to 1000 ms")
        if not 0 <= args.coalesce_ms <= 1000 or not hasattr(outbound, "worker_delay"):
            parser.error("Explicit coalescing requires a compatible worker and an interval from 0 to 1000 ms")
    if not math.isfinite(args.rate) or args.rate < 0:
        parser.error("Choose a finite, nonnegative arrival rate")
    args.node = args.node.resolve(strict=True)
    args.wasm = args.wasm.resolve(strict=True)
    args.output_dir.mkdir(parents=True, exist_ok=False)
    pg2 = inbound.psycopg2
    sql_driver = {"package": "psycopg2", "version": pg2.__version__.split()[0],
                  "libpq_runtime": pg2.extensions.libpq_version()}
    replication_driver = sql_driver
    if hasattr(inbound, "psycopg"):
        pg3 = inbound.psycopg
        replication_driver = {"package": "psycopg", "version": pg3.__version__,
                              "libpq_runtime": pg3.pq.version()}
    report = {"environment": {"platform": platform.platform(), "python": sys.version.split()[0],
                              "logical_cpus": os.cpu_count(), "postgres": "17.12",
                              "sql_driver": sql_driver, "replication_driver": replication_driver},
              "settings": {"samples": args.samples, "warmup": args.warmup, "rounds": args.rounds,
                           "rows": args.rows, "modes": modes, "offered_writes_per_s": args.rate,
                           "inbound_mode": args.inbound_mode, "worker_interval_ms": args.worker_interval_ms,
                           "coalesce_ms": args.coalesce_ms, "flower_storage": FLOWER_STORAGE,
                           "writer_successor_wait_us": int(os.getenv("FLOWER_WRITER_SUCCESSOR_WAIT_US", "0")),
                           "writer_preparation_workers": os.getenv("FLOWER_WRITER_PREPARATION_WORKERS", "member default"),
                           "worker_policy": "fixed_after_each_poll" if args.coalesce_ms is None else "adaptive_batch"},
              "runs": []}
    for path in (args.node, args.wasm):
        with path.open("rb") as stream:
            report["environment"][path.name + "_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    collected = defaultdict(list)
    for n in range(args.rounds):
        for mode in modes if n % 2 == 0 else reversed(modes):
            directory = args.output_dir / f"{n + 1}-{mode}"
            samples, metrics = single_round(args, mode, directory)
            with (directory / "samples.jsonl").open("w") as stream:
                for sample in samples:
                    print(json.dumps(sample, separators=(",", ":"), allow_nan=False), file=stream)
            stats = summarize(samples)
            report["runs"].append({"round": n + 1, "mode": mode, **metrics, "timings_ms": stats})
            collected[mode].extend(samples)
            report["timings_ms"] = {key: summarize(values) for key, values in collected.items()}
            (args.output_dir / "latency.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
            print(f"Round {n + 1} {mode}: {stats['wall_ms']}", flush=True)


if __name__ == "__main__":
    main()
