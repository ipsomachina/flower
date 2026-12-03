"""Private PostgreSQL and Flower processes for the integration rehearsal."""

import json
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch
from urllib.request import urlopen


def pg_bin():
    bindir = os.getenv("PG_BINDIR")
    if not bindir:
        config = shutil.which("pg_config")
        if config:
            bindir = subprocess.check_output([config, "--bindir"], text=True).strip()
        elif Path("/opt/homebrew/opt/postgresql@17/bin/postgres").is_file():
            bindir = "/opt/homebrew/opt/postgresql@17/bin"
        else:
            raise RuntimeError("Set PG_BINDIR to the PostgreSQL 17.12 bin directory")
    version = subprocess.check_output([f"{bindir}/postgres", "--version"], text=True)
    if version.split()[2] != "17.12":
        raise RuntimeError(f"Expected PostgreSQL 17.12; found {version.strip()}")
    return Path(bindir)


@contextmanager
def postgres(logs):
    bin_dir = pg_bin()
    with tempfile.TemporaryDirectory(prefix="flower-pg-", dir="/tmp") as tmp:
        data = Path(tmp) / "data"
        with (logs / "initdb.log").open("w") as log:
            subprocess.run([bin_dir / "initdb", "-D", data, "-U", "rehearsal", "-E", "UTF8",
                            "--no-locale", "-A", "trust"], stdout=log, stderr=log, check=True)
        with (data / "postgresql.conf").open("a") as conf:
            conf.write(f"\nlisten_addresses = ''\nunix_socket_directories = '{tmp}'\n"
                       "wal_level = logical\nmax_slot_wal_keep_size = '64MB'\n")
        ctl = [bin_dir / "pg_ctl", "-D", data, "-w"]
        subprocess.run(ctl + ["-l", logs / "postgres.log", "start"], check=True,
                       stdout=subprocess.DEVNULL)
        try:
            yield f"host={tmp} user=rehearsal dbname=postgres"
        finally:
            subprocess.run(ctl + ["-m", "fast", "stop"], check=True, stdout=subprocess.DEVNULL)


class PrivateNode:
    def __init__(self, binary, data, listener, log):
        self.binary = binary
        self.data = data
        self.listener = listener
        self.log = log
        self.process = None

    def start(self):
        address = f"127.0.0.1:{self.listener.getsockname()[1]}"
        fd = self.listener.fileno()
        self.process = subprocess.Popen(
            [self.binary, "serve", "--dir", self.data, "--bootstrap", "1", "--id", "1",
             "--fsync", "on", "--apply-flush-ms", "1000",
             "--http", address, "--listen-fd", str(fd), "--raft", "127.0.0.1:0"],
            pass_fds=(fd,), stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline and self.process.poll() is None:
            try:
                with urlopen(f"http://{address}/health/ready", timeout=1) as response:
                    if json.load(response)["ok"]:
                        return
            except OSError:
                pass
            time.sleep(.05)
        raise RuntimeError(f"Flower failed to become ready; see {self.log.name}")

    def crash_and_restart(self):
        self.process.kill()
        self.process.wait(15)
        self.start()

    def stop(self):
        self.listener.close()
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


@contextmanager
def flower_node(binary, wasm, logs):
    with tempfile.TemporaryDirectory(prefix="flower-node-") as data, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        endpoint = f"http://127.0.0.1:{listener.getsockname()[1]}"
        token = secrets.token_urlsafe()
        with patch.dict(os.environ, FLOWER_URL=endpoint, FLOWER_ENDPOINT=endpoint,
                        FLOWER_TOKEN=token, FLOWER_ADMIN_TOKEN=token, FLOWER_DB="deliveries",
                        FLOWER_MODULE="delivery", FLOWER_WORKER_TOKEN=secrets.token_urlsafe()), \
                (logs / "flower.log").open("wb") as log:
            node = PrivateNode(binary, data, listener, log)
            try:
                node.start()
                subprocess.run([binary, "deploy", "--db", "deliveries", "--module", "delivery",
                                "--wasm", wasm], check=True, stdout=log, stderr=log)
                yield node
            finally:
                node.stop()
