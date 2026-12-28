#!/usr/bin/env python3
"""Exercise real Flower members and the external-transactions Rust guest over HTTP."""
import argparse
import contextlib
import ctypes
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import random
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import threading

CLOCK = time.monotonic
NANO = time.monotonic_ns
MODULE = "bank"

if not __debug__:
    raise SystemExit("Run the recovery tests with Python assertions enabled")


def until(label, action, timeout=30):
    end = CLOCK() + timeout
    last = None
    while CLOCK() < end:
        try:
            result = action()
            if result:
                return result
        except (OSError, RuntimeError, http.client.HTTPException) as error:
            last = error
        time.sleep(0.08)
    raise RuntimeError(f"{label} timed out: {last}")


def ports(n):
    held = []
    try:
        # Keep all bound while selecting the set. Stay outside ephemeral ports.
        for port in random.SystemRandom().sample(range(22000, 32000), 10000):
            candidate = socket.socket()
            try:
                candidate.bind(("127.0.0.1", port))
            except OSError:
                candidate.close()
                continue
            held.append(candidate)
            if len(held) == n:
                return [s.getsockname()[1] for s in held]
        raise RuntimeError("no test ports available")
    finally:
        for s in held:
            s.close()


def command(argv, env, timeout=120):
    result = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{argv[1]} exited {result.returncode}: {result.stderr[-2000:]}")
    return result.stdout


class Members:
    def __init__(self, binary, root, size, serve_options=(), restored=False):
        self.binary = str(binary)
        self.root = root
        self.root.mkdir()
        selected = ports(2 * size)
        self.http, self.raft = selected[:size], selected[size:]
        self.options = [str(x) for x in serve_options]
        self.env = dict(os.environ, FLOWER_ADMIN_TOKEN=secrets.token_hex(32),
                        FLOWER_PEER_TOKEN=secrets.token_hex(32), RUST_LOG="warn")
        self.children = {}
        self.size = size
        self.restored = restored

    def url(self, i):
        return f"http://127.0.0.1:{self.http[i]}"

    def peers(self):
        return {str(i + 1): f"127.0.0.1:{port}" for i, port in enumerate(self.raft)}

    def directory(self, i):
        return self.root / f"n{i + 1}"

    def launch(self, i):
        args = [self.binary, "serve", "--id", str(i + 1), "--dir", self.directory(i),
                "--http", f"127.0.0.1:{self.http[i]}", "--raft", f"127.0.0.1:{self.raft[i]}",
                *self.options]
        if i == 0 and not self.restored:
            for node, peer in self.peers().items():
                args.extend(["--bootstrap", f"{node}={peer}"])
        with (self.root / f"server-{i}.log").open("ab") as log:
            self.children[i] = subprocess.Popen(args, stdin=subprocess.DEVNULL, env=self.env,
                                                stdout=log, stderr=log)

    def start(self):
        for i in range(self.size):
            self.launch(i)
        def ready():
            for i, child in self.children.items():
                if child.poll() is not None:
                    raise ValueError((self.root / f"server-{i}.log").read_text()[-2000:])
                self.api("/health/ready", member=i)
            return True
        until("member readiness", ready, 45)
        return self

    def stop(self):
        for child in self.children.values():
            if child.poll() is None:
                child.kill()
        for child in self.children.values():
            child.wait()
        self.children.clear()

    def api(self, path, body=None, member=0, binary=False):
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.http[member], timeout=10)) as conn:
            conn.request("GET" if body is None else "POST", path,
                         None if body is None else json.dumps(body),
                         {"Content-Type": "application/json",
                          "Authorization": "Bearer " + self.env["FLOWER_ADMIN_TOKEN"]})
            response = conn.getresponse()
            raw = response.read()
            if response.status >= 300:
                raise RuntimeError(f"{path} on member {member + 1}: {response.status} {raw[:500]!r}")
            return raw if binary else json.loads(raw)

    def create(self, groups, wasm):
        # The second group's missing voter 1 exercises public forwarding and
        # makes an accidentally re-founded all-member topology observable.
        for i in range(groups):
            group = f"g{i}"
            voters = list(range(1, self.size + 1)) if i % 2 == 0 else list(range(2, self.size + 1))
            self.api("/v1/admin/groups", {"operation": "create", "group": group,
                     "members": voters, "op": f"create-{group}"})
            for voter in voters:
                def hosted():
                    return any(x["name"] == group and x["status"] == "active" and
                               x["hosted"] and x.get("leader")
                               for x in self.api("/v1/admin/groups", member=voter - 1)["groups"])
                until(f"active group {group} on {voter}", hosted)
        for i in range(max(groups, 2)):
            db = f"bank{i}"
            if groups:
                group = f"g{i % groups}"
                self.api("/v1/admin/partitions", {"operation": "create", "group": group,
                         "partition": db, "op": f"place-{db}"})
                until(f"owner of {db}", lambda: any(
                    x["name"] == db and x["owner"] == group and x["status"] == "active"
                    for x in self.api("/v1/admin/partitions")["partitions"]))
            until(f"deploy {db}", lambda: command([self.binary, "deploy", "--endpoint", self.url(0),
                  "--db", db, "--module", MODULE, "--wasm", wasm], self.env) or True)

    def applied(self, groups):
        indices = {}
        for group, member in [("root", 0), *((f"g{i}", i % 2) for i in range(groups))]:
            raft = self.api(f"/v1/admin/raft?group={group}", member=member)["raft"]
            indices[group] = raft["last_applied"]["index"]
        return indices


    def work_counts(self, groups):
        """Sum per-replica counters so leadership placement cannot hide work."""
        fields = {
            "writer": ("batches", "writes", "decided", "stale"),
            "reads": ("lease_reads", "quorum_rounds", "remote_fences", "fences_served", "forwards"),
            "retention": ("defaults", "advances", "collections", "deleted"),
            "log_purge": ("transactions", "deleted"),
        }
        layouts = {"root": range(self.size)}
        layouts.update({f"g{i}": range(i % 2, self.size) for i in range(groups)})
        total = {}
        for group, voters in layouts.items():
            for member in voters:
                m = self.api(f"/v1/metrics?group={group}", member=member)
                counters = {f"{family}.{key}": m[family][key]
                            for family, keys in fields.items() for key in keys}
                counters["queries.watch_evaluations"] = m["queries"]["watch_evaluations"]
                counters["queries.cache_misses"] = m["queries"]["cache"]["misses"]
                counters["queries.cache_hits"] = m["queries"]["cache"]["hits"]
                counters["authorization.evaluations"] = m["authorization"]["decisions"]["evaluations"]
                for key, value in counters.items():
                    total[key] = total.get(key, 0) + value
        return total


    def mutate(self, db, name, args, identity, member=0):
        return self.api("/v1/mutate", {"db": db, "module": MODULE, "name": name, "args": args,
                        "idempotency_key": identity}, member)

    def query(self, db, name, args, member=0):
        return self.api("/v1/query", {"db": db, "module": MODULE, "name": name, "args": args},
                        member)["value"]

    @staticmethod
    def transfer_body(key, amount):
        return {"idempotency_key": key, "steps": [
            {"db": f"bank{i}", "module": MODULE, "method": "add",
             "args": {"name": "balance", "by": delta}} for i, delta in enumerate([-amount, amount])
        ]}

    def transfer(self, key, amount, member=0):
        return self.api("/v1/transaction", self.transfer_body(key, amount), member)

    def transfer_lost_reply(self, key, amount):
        # A one-call loopback relay drops a committed response between the
        # server and the caller. Closing the caller socket before the server
        # finishes could instead cancel an uncommitted transaction.
        evidence = []
        cluster = self
        class Relay(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                evidence.append(cluster.api(self.path, body))
                self.close_connection = True

            def log_message(self, _format, *args):
                pass

        with http.server.HTTPServer(("127.0.0.1", 0), Relay) as relay:
            thread = threading.Thread(target=relay.handle_request, daemon=True)
            thread.start()
            with contextlib.closing(http.client.HTTPConnection(*relay.server_address, timeout=15)) as conn:
                conn.request("POST", "/v1/transaction", json.dumps(self.transfer_body(key, amount)))
                try:
                    conn.getresponse()
                except http.client.RemoteDisconnected:
                    pass
                else:
                    raise AssertionError("client received the response scheduled to be lost")
            thread.join(15)
        assert len(evidence) == 1 and not evidence[0].get("duplicate")
        return evidence[0]

    def watch(self, db, key, member=0):
        """One new public watch, up to and including its initial snapshot."""
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", self.http[member], timeout=5)) as conn:
            conn.request("POST", "/v1/watch", json.dumps({
                "db": db, "module": MODULE, "name": "counter", "args": key,
            }), {"Content-Type": "application/json",
                 "Authorization": "Bearer " + self.env["FLOWER_ADMIN_TOKEN"]})
            response = conn.getresponse()
            if response.status != 200:
                raise RuntimeError(response.read(400))
            for line in response:
                if line.startswith(b"data:"):
                    return json.loads(line[5:])["value"]
            raise RuntimeError("watch ended before its initial snapshot")


def summary(samples):
    ordered = sorted(samples)
    def percentile(p):
        return round(ordered[math.ceil(p * len(ordered)) - 1] / 1e6, 3)
    return dict(n=len(samples), p50_ms=percentile(.5), p95_ms=percentile(.95),
                p99_ms=percentile(.99), max_ms=percentile(1))


def timed(samples, name, fn):
    start = NANO()
    result = fn()
    samples.setdefault(name, []).append(NANO() - start)
    return result


def bytes_below(directory):
    return sum(f.stat().st_size for f in directory.rglob("*") if f.is_file())


@contextlib.contextmanager
def unavailable_archive(path):
    """Atomically exchange the live test directory with a regular file."""
    libc = ctypes.CDLL(None, use_errno=True)
    name = {"darwin": "renameatx_np", "linux": "renameat2"}.get(sys.platform)
    exchange = getattr(libc, name, None) if name else None
    if exchange is None:
        raise RuntimeError("storage outage requires atomic rename exchange on macOS or Linux")
    blocker = path.with_name("store-blocker")
    blocker.touch(exist_ok=False)
    directory = os.open(path.parent, os.O_RDONLY)
    def swap():
        # Both Darwin RENAME_SWAP and Linux RENAME_EXCHANGE use flag 2.
        if exchange(directory, os.fsencode(path.name), directory, os.fsencode(blocker.name), 2):
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(path))
    try:
        swap()
        try:
            try:
                (path / ".outage-probe").touch(exist_ok=False)
            except NotADirectoryError:
                pass
            else:
                raise RuntimeError("archive accepted a new object during the injected outage")
            yield
        finally:
            swap()
    finally:
        os.close(directory)
        if blocker.is_file():
            blocker.unlink()


def process_sample(pids):
    """Cumulative kernel CPU and disk counters, plus current process RSS."""
    if sys.platform == "darwin":
        class RUsageV2(ctypes.Structure):
            _fields_ = [("uuid", ctypes.c_uint8 * 16),
                        ("fields", ctypes.c_uint64 * 18)]

        class Timebase(ctypes.Structure):
            _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]

        system = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        timebase = Timebase()
        if system.mach_timebase_info(ctypes.byref(timebase)):
            raise OSError("mach_timebase_info")
        cpu = rss = read = written = 0
        for pid in pids:
            info = RUsageV2()
            if system.proc_pid_rusage(pid, 2, ctypes.byref(info)):
                raise OSError(f"proc_pid_rusage({pid})")
            v = info.fields
            cpu += (v[0] + v[1]) * timebase.numer / timebase.denom / 1e6
            rss += v[6]
            read += v[16]
            written += v[17]
        return dict(cpu_ms=cpu, rss_bytes=rss, disk_read_bytes=read, disk_write_bytes=written)
    if sys.platform.startswith("linux"):
        cpu = rss = read = written = 0
        for pid in pids:
            proc = Path("/proc") / str(pid)
            fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
            cpu += 1000 * (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
            rss += int(fields[21]) * os.sysconf("SC_PAGESIZE")
            io = dict(item.split(": ") for item in (proc / "io").read_text().splitlines())
            read += int(io["read_bytes"])
            written += int(io["write_bytes"])
        return dict(cpu_ms=cpu, rss_bytes=rss, disk_read_bytes=read, disk_write_bytes=written)
    return {}


def bench(args, root):
    files = root / "legacy"
    files.mkdir()
    kek, keys = root / "kek", root / "keys"
    kek.write_bytes(secrets.token_bytes(32))
    store = ["--backup-dir", files, "--keystore", keys, "--kek-file", kek]
    if args.archive_interval_ms or args.capture_idle:
        from drill import Archive
    opts = [*store, "--backup-archive-ms", "250"] if args.legacy_backup else []
    cluster = Members(args.server, root / "members", 3 if args.groups else 1, opts)
    result, samples, tx_times, add_times = {}, {}, [], []
    archive = collector = None
    outage = contextlib.ExitStack()
    try:
        if args.archive_interval_ms or args.capture_idle:
            archive = Archive(args.server, root, cluster.env)
            cluster.options.extend(["--multi-group-recovery", "--backup-dir", str(archive.objects),
                                    "--keystore", str(archive.key), "--kek-file", str(archive.kek),
                                    "--backup-archive-ms", "250"])
        cluster.start()
        cluster.create(args.groups, args.guest)
        if archive and not args.capture_idle:
            point = timed(samples, "initial_base", lambda: archive.run(
                "create", "--endpoint", cluster.url(0), "--point", secrets.token_hex(16)))
            result["initial_base_ms"] = summary(samples.pop("initial_base"))["p50_ms"]
            result["initial_base_token"] = point["token"]
            if "pin" in point:
                result["pin"] = point["pin"]
            with (root / "collector.log").open("w") as log:
                collector = subprocess.Popen(archive.argv("watch", "--endpoint", cluster.url(0),
                        "--interval-ms", str(args.archive_interval_ms), "--base-ms", str(args.base_ms)),
                        env=cluster.env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        outage_start = returned_at = None
        caught_up = {}
        caught_up_event = threading.Event()
        outage_positions = {}
        previous_transfer = None
        online_point = {}
        online_thread = None
        def online_base():
            online_point["start"] = CLOCK()
            try:
                online_point["capture"] = archive.run(
                    "create", "--endpoint", cluster.url(0), "--point", secrets.token_hex(16))
            except Exception as error:
                online_point["error"] = str(error)
            finally:
                online_point["end"] = CLOCK()

        groups = max(args.groups, 2)
        pids = [child.pid for child in cluster.children.values()]
        initial_indices = cluster.applied(args.groups)
        initial_work = cluster.work_counts(args.groups)
        initial = process_sample(pids)
        archive_initial = process_sample([collector.pid]) if collector else {}
        archive_peak_rss = archive_initial.get("rss_bytes", 0)
        peak_rss = initial.get("rss_bytes", 0)
        late_ns = []
        started = CLOCK()
        for i in range(args.count):
            if args.online_base and i == args.count // 3:
                online_thread = threading.Thread(target=online_base, daemon=True)
                online_thread.start()
            if archive and args.storage_outage and i == args.count // 3:
                outage.enter_context(unavailable_archive(archive.objects))
                outage_start = CLOCK()
            if archive and args.storage_outage and i == 2 * args.count // 3:
                outage.close()
                returned_at = CLOCK()
                # The last transfer confirmed while writes to the archive path
                # failed gives an unambiguous catch-up goal on both groups.
                outage_positions = previous_transfer["positions"]
                assert all(outage_positions[g] > 0 for g in ("g0", "g1"))
                def observed():
                    try:
                        def find():
                            if collector.poll() is not None:
                                raise ValueError(f"archive daemon stopped: {collector.returncode}")
                            return next((r for r in archive.run("list") if all(
                                r["positions"].get(g, -1) >= pos for g, pos in outage_positions.items())), None)
                        covered = until("retained all transfer positions after storage returned", find)
                        caught_up.update(token=covered["token"], ms=(CLOCK()-returned_at)*1000)
                    except Exception as error:
                        caught_up["error"] = str(error)
                    finally:
                        caught_up_event.set()
                threading.Thread(target=observed, daemon=True).start()
                result["store_outage_ms"] = (returned_at-outage_start)*1000
                result["confirmed_transfers_during_outage"] = i - args.count // 3
            due = started + i / args.rate
            if (wait := due - CLOCK()) > 0:
                time.sleep(wait)
            late_ns.append(round(max(0, CLOCK() - due) * 1e9))
            if i % 4 == 0:
                peak_rss = max(peak_rss, process_sample(pids).get("rss_bytes", 0))
                if collector and collector.poll() is None:
                    archive_peak_rss = max(archive_peak_rss, process_sample([collector.pid]).get("rss_bytes", 0))
            db = f"bank{i % groups}"
            assert timed(samples, "rust_add", lambda: cluster.mutate(
                db, "add", {"name": "local", "by": 1}, f"local-{i}"))["value"] == i // groups + 1
            add_times.append(CLOCK())
            assert timed(samples, "fresh_query", lambda: cluster.query(
                db, "counter", "local")) == i // groups + 1
            tx = timed(samples, "transfer", lambda: cluster.transfer(f"wire-{i}", 1))
            previous_transfer = tx
            tx_times.append(CLOCK())
            assert tx["value"] == [-i - 1, i + 1] and not tx.get("duplicate")
            # Watch a hosted replica from its public endpoint.
            if i % 4 == 0:
                assert timed(samples, "watch_snapshot", lambda: cluster.watch(
                    "bank0", "balance", 0)) == -i - 1
        elapsed = CLOCK() - started
        final = process_sample(pids)
        if archive_initial and collector.poll() is None:
            archive_final = process_sample([collector.pid])
            result["collector_resources"] = {
                k: round(archive_final[k]-archive_initial[k], 3) for k in archive_final if k != "rss_bytes"
            }
            result["collector_resources"]["sampled_peak_rss_bytes"] = max(archive_peak_rss, archive_final["rss_bytes"])
        if final:
            result["server_resources"] = {
                k: round(final[k] - initial[k], 3) for k in final if k != "rss_bytes"
            }
            result["server_resources"]["sampled_peak_rss_bytes"] = max(peak_rss, final["rss_bytes"])
        if online_thread:
            online_thread.join(125)
            if online_thread.is_alive() or "capture" not in online_point:
                raise RuntimeError(f"online base failed: {online_point.get('error', 'timeout')}")
            start, end = online_point["start"], online_point["end"]
            result["online_base"] = dict(
                duration_ms=(end-start)*1000, pin=online_point["capture"]["pin"],
                transfers_acknowledged=sum(start <= when <= end for when in tx_times),
                additions_acknowledged=sum(start <= when <= end for when in add_times))
        result["offer_lateness"] = summary(late_ns)
        final_work = cluster.work_counts(args.groups)
        result["server_counter_deltas"] = {k: v-initial_work[k] for k, v in final_work.items()}
        final_indices = cluster.applied(args.groups)
        result["applied_index_deltas"] = {g: final_indices[g] - n for g, n in initial_indices.items()}
        assert cluster.transfer("wire-0", 1)["duplicate"] is True
        assert [cluster.query(f"bank{i}", "counter", "balance") for i in range(2)] == [-args.count, args.count]
        calls = sum(map(len, samples.values()))
        result.update(useful_calls=calls, elapsed_s=round(elapsed, 4), calls_per_s=round(calls / elapsed, 2),
                      latency={key: summary(value) for key, value in samples.items()})
        if args.legacy_backup:
            result["legacy_base"] = timed(samples, "legacy_base", lambda: cluster.api("/v1/admin/backup", {}))
            result["legacy_base_ms"] = summary(samples["legacy_base"])["p50_ms"]
            command([str(args.server), "backup", "list", *store], cluster.env)
            if not args.groups:
                restored = Members(args.server, root / "restored", 1)
                try:
                    timed(samples, "legacy_restore", lambda: command([str(args.server), "backup", "restore",
                          *store, "--dir", restored.directory(0)], cluster.env))
                    result["legacy_restore_ms"] = summary(samples["legacy_restore"])["p50_ms"]
                    restored.start()
                    assert restored.query("bank0", "counter", "balance") == -args.count
                finally:
                    restored.stop()
            result["legacy_bytes"] = bytes_below(files)
        if archive and not args.capture_idle:
            if returned_at is not None:
                assert caught_up_event.wait(40), "no archive progress after store returned"
                if "error" in caught_up:
                    raise RuntimeError(caught_up["error"])
                result.update(catchup_checked_ms=caught_up["ms"], catchup_token=caught_up["token"],
                              catchup_positions=outage_positions)
            # Stop the publisher first so no new cut can be acknowledged after source loss.
            stop = CLOCK()
            already_exited = collector.poll() is not None
            collector.kill()
            exit_code = collector.wait(timeout=10)
            expected = -signal.SIGKILL if os.name == "posix" else 1
            if already_exited or exit_code != expected:
                with (root / "collector.log").open("rb") as log:
                    size = log.seek(0, os.SEEK_END)
                    log.seek(max(0, size - 2000))
                    detail = log.read().decode(errors="replace").strip()
                raise RuntimeError(f"collector exited before source loss ({exit_code}): {detail}")
            failure = CLOCK()
            result["collector_shutdown_ms"] = (failure - stop) * 1000
            failure_utc_ms = time.time_ns() // 1_000_000
            cluster.stop()
            status = archive.run("status")
            result["coverage_status"] = status
            result["failure_utc_ms"] = failure_utc_ms
            lo, hi = status["latest"]["observed_ms"]
            result["latest_cut_age_at_failure_ms"] = [failure_utc_ms-hi, failure_utc_ms-lo]
            result["targets_published_under_load"] = sum(
                token != result["initial_base_token"] for token in status["admissible"])
            result["archive_bytes"] = bytes_below(archive.objects)
            result["sampled_unarchived_entries"] = {
                group: max(0, n-status["latest"]["positions"][group]) for group, n in final_indices.items()
            }
            if args.base_ms == 3600000:
                result["entries_since_initial_base"] = {
                    group: index-point["positions"][group] for group, index in status["latest"]["positions"].items()
                }
            destination = Members(args.server, root / "fresh", cluster.size, restored=True)
            plan = root / "plan.json"
            peers = root / "peers.json"
            peers.write_text(json.dumps(destination.peers()))
            try:
                begin = CLOCK()
                archive.run("plan", "--latest", "--peers", peers, "--out", plan)
                result["plan_ms"] = (CLOCK() - begin) * 1000
                begin = CLOCK()
                result["verification"] = archive.measure("verify", "--plan", plan)
                result["verify_ms"] = (CLOCK() - begin) * 1000
                begin = CLOCK()
                result["member_installations"] = []
                for i in range(destination.size):
                    result["member_installations"].append(archive.measure(
                        "restore", "--plan", plan, "--member", str(i+1), "--dir", destination.directory(i)))
                result["install_ms"] = (CLOCK() - begin) * 1000
                begin = CLOCK()
                destination.start()
                result["bootstrap_ms"] = (CLOCK() - begin) * 1000
                recovered = int(destination.query("bank1", "counter", "balance"))
                assert 0 <= recovered <= args.count
                assert destination.query("bank0", "counter", "balance") == -recovered
                if recovered:
                    assert destination.transfer(f"wire-{recovered-1}", 1)["duplicate"]
                first = destination.transfer("first-new", 1)
                assert first["value"] == [-recovered-1, recovered+1] and not first.get("duplicate")
                result.update(end_to_end_rto_ms=(CLOCK()-failure)*1000,
                              recovered_transfer_count=recovered,
                              last_recovered_transfer=f"wire-{recovered-1}" if recovered else None,
                              lost_confirmed_transfers=args.count-recovered,
                              recovered_transfer_ack_age_ms=(failure-tx_times[recovered-1])*1000 if recovered else None)
                # Query after taking the RTO measurement. The test guest performs
                # monotone round-robin additions and single-client transfers.
                # Independent groups may contain different-length local prefixes.
                local_counts = [destination.query(f"bank{g}", "counter", "local") for g in range(groups)]
                retained, lost = [], []
                for i in range(args.count):
                    for key, when, included in (
                            (f"local-{i}", add_times[i], i // groups < local_counts[i % groups]),
                            (f"wire-{i}", tx_times[i], i < recovered)):
                        (retained if included else lost).append((when, key))
                last = max(retained, default=None)
                result.update(recovered_additions_by_group=local_counts,
                              last_recovered_write=last[1] if last else None,
                              recovered_write_ack_age_ms=(failure-last[0])*1000 if last else None,
                              lost_confirmed_write_ids=[key for when, key in lost])
            finally:
                destination.stop()
        return result
    finally:
        try:
            outage.close()
        finally:
            if collector is not None and collector.poll() is None:
                collector.kill()
                collector.wait()
            cluster.stop()



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path, help="external_transactions.wasm")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--online-base", action="store_true",
                        help="create a named base concurrently with fixed traffic in --capture-idle mode")
    parser.add_argument("--groups", type=int, default=2, choices=[0, 2, 8])
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--rate", type=float, default=12, help="offered iterations per second")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--legacy-backup", action="store_true")
    modes.add_argument("--capture-idle", action="store_true",
                       help="identical fsync-enabled source/store as continuous mode with no collector")
    modes.add_argument("--archive-interval-ms", type=int, help="continuous checkpoint interval")
    parser.add_argument("--storage-outage", action="store_true", help="unmount test archive for middle third of offered iterations")
    parser.add_argument("--base-ms", type=int, default=3600000, help="full base cadence")
    args = parser.parse_args()
    if args.count < 1 or args.rate <= 0 or not math.isfinite(args.rate):
        parser.error("count and rate must be positive")
    if args.online_base and (not args.capture_idle or args.count < 3 or not args.groups):
        parser.error("--online-base requires --capture-idle, data groups and at least three iterations")
    if args.storage_outage and (not args.archive_interval_ms or args.count < 6):
        parser.error("storage outage requires continuous mode and at least six iterations")
    if args.archive_interval_ms is not None and (args.archive_interval_ms <= 0 or args.base_ms <= 0 or args.groups == 0):
        parser.error("continuous archive requires positive intervals and at least two data groups")
    args.server, args.guest = args.server.resolve(strict=True), args.guest.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="flower-recovery-") as tmp:
        result = bench(args, Path(tmp))
    result.update(archive_interval_ms=args.archive_interval_ms, capture_idle=args.capture_idle, server_sha256=hashlib.sha256(args.server.read_bytes()).hexdigest(),
                  guest_sha256=hashlib.sha256(args.guest.read_bytes()).hexdigest(), groups=args.groups,
                  legacy_backup=args.legacy_backup, iterations=args.count, offered_hz=args.rate)
    report = json.dumps(result, indent=2)
    if args.out:
        args.out.write_text(report + "\n")
    print(report)


if __name__ == "__main__":
    main()
