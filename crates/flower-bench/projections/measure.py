#!/usr/bin/env python3
"""Measure a fixed number of acknowledged changes on disposable release members."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import secrets
import select
import socket
import tempfile
import time
from time import monotonic_ns as NANO
from uuid import uuid4

from members import Members, command, until

APP = dict(db="bench", module="routes")
ROUTE = dict(APP, name="route", args={"driver": "Alice"})


def request(conn, method, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    conn.request("POST", "/v1/" + method, json.dumps(body), headers)
    response = conn.getresponse()
    if response.status != 200:
        raise RuntimeError(f"{method}: {response.status} {response.read(500)!r}")
    return response


def event(response):
    frame = bytearray()
    while line := response.readline():
        frame.extend(line)
        if line == b"\n":
            return bytes(frame)
    raise RuntimeError("stream ended early")


def summary(samples):
    ordered = sorted(samples)
    return dict(n=len(samples), **{
        name: round(ordered[math.ceil(p * len(ordered)) - 1] / 1e6, 3)
        for name, p in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99), ("max_ms", 1))
    })


def heap(nodes):
    report = command(["heap", "-q", str(nodes.children[0].pid)], nodes.env)
    count, size = re.search(r"All zones: (\d+) nodes \((\d+) bytes\)", report).groups()
    return dict(blocks=int(count), bytes=int(size))


def measure(nodes, args, mode, size):
    leader = nodes.api("/v1/status")["leader"] - 1
    command([nodes.binary, "deploy", "--endpoint", nodes.url(leader), "--db", APP["db"],
             "--module", APP["module"], "--wasm", args.guest], nodes.env)
    until("history", lambda: int(nodes.api("/v1/retry?db=bench", member=leader)["incarnation"], 16))
    writer = nodes.connection(leader)
    admin = nodes.env["FLOWER_ADMIN_TOKEN"]

    def mutate(name, params):
        body = dict(APP, name=name, args=params, idempotency_key=str(uuid4()),
                    principal={"subject": "dispatcher"})
        raw = request(writer, "mutate", body, admin).read()
        assert json.loads(raw)["ok"], raw

    def grant(driver):
        token = secrets.token_hex(16)
        mutate("grant", dict(driver=driver, digest=hashlib.sha256(token.encode()).hexdigest()))
        return token

    def assign(start, count, label):
        parcels = [f"{i:06d}" for i in range(start, start + count)]
        mutate("assign_batch", dict(parcels=parcels, driver="Alice", label=label))

    alice = grant("Alice")
    for start in range(0, size, 100):
        assign(start, min(100, size - start), "seed")

    reader = nodes.connection(leader)
    spec = dict(ROUTE, version=1, projection_version=1, credentials=alice, limit=256)
    unrelated = []
    for i in range(args.others):
        driver = f"driver-{i}"
        client = nodes.connection(leader)
        body = dict(spec, args=dict(driver=driver), credentials=grant(driver), live=True)
        response = request(client, "projection", body)
        assert not json.loads(event(response).split(b"data: ")[1])["changes"]
        unrelated.append((client, response))
    if args.slow:
        stalled = nodes.connection(leader)
        stalled.connect()
        stalled.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        backlog = request(stalled, "projection", dict(spec, live=True))

    stream = cursor = None
    examined = 0

    def receive(label=None):
        nonlocal stream, cursor, examined
        initial = label is None
        if mode == "write":
            return 0
        if mode in ("snapshot", "patch"):
            if initial:
                stream = request(reader, "watch", dict(ROUTE, deltas=mode == "patch", credentials=alice))
            frame = event(stream)
            assert frame.startswith(b"event: snapshot") or (
                not initial and mode == "patch" and frame.startswith(b"event: patch")
            ), frame[:500]
            if initial:
                assert len(json.loads(frame.split(b"data: ")[1])["value"]) == size
                examined = size
            return len(frame)
        if mode == "live" and initial:
            stream = request(reader, "projection", dict(spec, live=True))
        total = count = 0
        while True:
            if stream:
                frame = event(stream)
                raw = frame.split(b"data: ")[1]
                total += len(frame)
            else:
                raw = request(reader, "projection", dict(spec, cursor=cursor)).read()
                total += len(raw)
            page = json.loads(raw)
            assert page["kind"] == ("bootstrap" if initial else "delta"), page
            assert page["base"] == cursor
            expected = label or "seed"
            if "keys" in page:
                assert initial and "changes" not in page and page["shared"]["label"] == expected
                count += len(page["keys"])
            else:
                assert all(row["label"] == expected for _, row in page["changes"])
                count += len(page["changes"])
            cursor = page["cursor"]
            examined += page["examined"]
            if page["complete"]:
                break
        assert count == (size if initial else args.changed), (count, page)
        if not stream:
            reader.close()
        if args.capture and not initial and not args.capture.exists():
            assert count == len(page["changes"]), "capture expects one complete delta"
            args.capture.write_bytes(raw.strip())
        return total

    usage = nodes.usage

    def counts():
        metrics = nodes.api("/v1/metrics", member=leader)
        return dict(writes=metrics["writer"]["writes"],
                    evaluations=metrics["queries"]["watch_evaluations"],
                    file_bytes=sum(f.stat().st_size for f in nodes.root.rglob("*") if f.is_file()))

    before = usage()
    start = NANO()
    boot_bytes = receive()
    boot_ms = (NANO() - start) / 1e6
    init = usage()
    record = dict(mode=mode, rows=size, changed=args.changed, others=args.others, slow=args.slow,
                  boot_examined=examined, boot_ms=round(boot_ms, 3),
                  boot_bytes=boot_bytes, boot_cpu_ms=round(init["cpu_ms"] - before["cpu_ms"], 3),
                  rss_before_boot=before["rss_bytes"], boot_rss_change=init["rss_bytes"] - before["rss_bytes"])
    if mode == "failover":
        assign((size - args.changed) // 2, args.changed, "offline")
        start = NANO()
        victim = nodes.children.pop(leader)
        victim.kill()
        victim.wait()
        voter = next(iter(nodes.children))

        def election():
            found = nodes.api("/v1/status", member=voter)["leader"]
            return found if found and found - 1 in nodes.children else None

        reader = nodes.connection(until("new leader", election) - 1)
        first = usage()
        resume = NANO()
        delivered = receive("offline")
        end = NANO()
        last = usage()
        return dict(**record, failover_ms=(end-start)/1e6, resume_ms=(end-resume)/1e6,
                    body_bytes=delivered, examined=examined - record["boot_examined"],
                    cpu_ms=last["cpu_ms"] - first["cpu_ms"], rss=last["rss_bytes"],
                    disk_write_bytes=last["disk_write_bytes"] - first["disk_write_bytes"])

    writes, deliveries, payload, samples = [], [], [], []
    for step in range(-args.warmup, args.samples):
        if step == 0:
            examined = 0
            baseline, first = counts(), usage()
        start = NANO()
        label = f"step-{step % 10000:04d}"
        assign((size - args.changed) // 2, args.changed, label)
        ack = NANO()
        sent = receive(label)
        end = NANO()
        if step >= 0:
            writes.append(ack - start)
            deliveries.append(end - ack)
            payload.append(sent)
            samples.append(usage()["rss_bytes"])
    last, after = usage(), counts()
    if mode in ("snapshot", "patch"):
        # The guest materializes every matching stop on every evaluation.
        examined = size * (after["evaluations"] - baseline["evaluations"])
    if args.heap:
        record["heap"] = heap(nodes)
    if unrelated:
        record["other_readable"] = len(select.select([c.sock for c, _ in unrelated], [], [], 0)[0])
        for client, response in unrelated:
            response.close()
            client.close()
    if args.slow:
        backlog.close()
        stalled.close()
    if stream:
        stream.close()
    reader.close()
    writer.close()
    time.sleep(.05)
    if args.heap:
        record["heap_closed"] = heap(nodes)
    record.update(warmup=args.warmup, write=summary(writes), ack_to_body=summary(deliveries), body_bytes=sum(payload),
                  submit_to_body=summary([w + d for w, d in zip(writes, deliveries)]),
                  examined=examined,
                  rss=last["rss_bytes"], rss_max=max(samples), rss_closed=usage()["rss_bytes"],
                  cpu_ms=round(last["cpu_ms"] - first["cpu_ms"], 3),
                  disk_write_bytes=last["disk_write_bytes"] - first["disk_write_bytes"],
                  **{k: after[k] - baseline[k] for k in baseline})
    return record


def main():
    if not __debug__:
        raise SystemExit("Run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server")
    parser.add_argument("guest")
    parser.add_argument("--modes", nargs="+", default=["write", "snapshot", "patch"],
                        choices=["write", "snapshot", "patch", "live", "resume", "failover"])
    parser.add_argument("--rows", nargs="+", type=int, default=[100, 10000])
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=4)
    parser.add_argument("--changed", type=int, default=1)
    parser.add_argument("--others", type=int, default=0, help="idle drivers watching empty routes")
    parser.add_argument("--slow", action="store_true", help="add one Alice stream that never reads")
    parser.add_argument("--capture", type=Path, help="save first complete delta to a new file")
    parser.add_argument("--heap", action="store_true", help="macOS diagnostic, separate from timings")
    args = parser.parse_args()
    if args.warmup < 0 or not 0 < args.changed <= min(args.rows) or min(args.trials, args.samples) < 1:
        parser.error("invalid sample or row count")
    if args.capture and args.capture.exists():
        parser.error("choose a new path for the wire capture")
    for trial in range(args.trials):
        for size in args.rows:
            for mode in args.modes[::1 if trial % 2 == 0 else -1]:
                with tempfile.TemporaryDirectory() as root:
                    nodes = Members(args.server, Path(root), 3 if mode == "failover" else 1)
                    if mode in ("live", "resume", "failover"):
                        nodes.env["FLOWER_PROJECTION_KEY"] = secrets.token_hex(32)
                    try:
                        result = measure(nodes.start(), args, mode, size)
                        print(json.dumps(dict(trial=trial + 1, **result)), flush=True)
                    finally:
                        nodes.stop()


if __name__ == "__main__":
    main()
