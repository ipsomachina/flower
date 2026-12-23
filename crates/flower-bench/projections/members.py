"""Disposable loopback voters and cumulative kernel counters for measure.py."""
from contextlib import ExitStack, closing
import ctypes
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time


def until(label, action, timeout=30):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            if result := action():
                return result
        except (OSError, RuntimeError, http.client.HTTPException) as error:
            last = error
        time.sleep(.08)
    raise RuntimeError(f"{label} timed out: {last}")


def command(argv, env):
    return subprocess.check_output(argv, env=env, text=True, timeout=120)


if sys.platform == "darwin":
    system = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
    timebase = (ctypes.c_uint32 * 2)()
    if system.mach_timebase_info(ctypes.byref(timebase)):
        raise OSError("mach_timebase_info")
    tick_ms = timebase[0] / timebase[1] / 1e6

    def counters(pid):
        # Darwin rusage_info_v2 starts with a 16-byte UUID, then 18 uint64_t fields.
        info = (ctypes.c_uint64 * 20)()
        if system.proc_pid_rusage(pid, 2, ctypes.byref(info)):
            raise OSError(f"proc_pid_rusage({pid})")
        return (info[2] + info[3]) * tick_ms, info[8], info[19]
elif sys.platform.startswith("linux"):
    def counters(pid):
        proc = Path("/proc") / str(pid)
        stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        io = dict(item.split(": ") for item in (proc / "io").read_text().splitlines())
        cpu = 1000 * (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")
        return cpu, int(stat[21]) * os.sysconf("SC_PAGESIZE"), int(io["write_bytes"])
else:
    raise SystemExit("Server counters require macOS or Linux")


class Members:
    def __init__(self, binary, root, size):
        self.binary, self.root = binary, root
        tuning = {"FLOWER_APPLY_FLUSH_MS", "FLOWER_PROJECTION_MAX_STREAMS"}
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("FLOWER_") or k in tuning}
        self.env.update(FLOWER_ADMIN_TOKEN=secrets.token_hex(32),
                        FLOWER_PEER_TOKEN=secrets.token_hex(32), RUST_LOG="warn")
        self.children = {}
        with ExitStack() as stack:
            sockets = [stack.enter_context(socket.socket()) for _ in range(size * 2)]
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            ports = [sock.getsockname()[1] for sock in sockets]
        self.http, self.raft = ports[:size], ports[size:]

    def url(self, i):
        return f"http://127.0.0.1:{self.http[i]}"

    def connection(self, i):
        return http.client.HTTPConnection("127.0.0.1", self.http[i], timeout=15)

    def api(self, path, member=0):
        with closing(self.connection(member)) as conn:
            auth = "Bearer " + self.env["FLOWER_ADMIN_TOKEN"]
            conn.request("GET", path, headers={"Authorization": auth})
            response = conn.getresponse()
            if response.status >= 300:
                raise RuntimeError(f"{path}: {response.status} {response.read(500)!r}")
            return json.load(response)

    def start(self):
        for i, port in enumerate(self.raft):
            args = [self.binary, "serve", "--id", str(i + 1), "--dir", self.root / f"n{i + 1}",
                    "--http", f"127.0.0.1:{self.http[i]}", "--raft", f"127.0.0.1:{port}"]
            if i == 0:
                for voter, peer in enumerate(self.raft, 1):
                    args.extend(["--bootstrap", f"{voter}=127.0.0.1:{peer}"])
            with (self.root / f"server-{i}.log").open("wb") as log:
                self.children[i] = subprocess.Popen(args, env=self.env, stdout=log, stderr=log)

        def ready():
            for i, child in self.children.items():
                if child.poll() is not None:
                    raise ValueError((self.root / f"server-{i}.log").read_text()[-2000:])
                self.api("/health/ready", member=i)
            return True

        until("member readiness", ready, 45)
        return self

    def usage(self):
        cpu, rss, written = zip(*(counters(p.pid) for p in self.children.values()))
        return dict(cpu_ms=sum(cpu), rss_bytes=sum(rss), disk_write_bytes=sum(written))

    def stop(self):
        for child in self.children.values():
            child.kill()
        for child in self.children.values():
            child.wait()
