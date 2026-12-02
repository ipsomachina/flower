#!/usr/bin/env python3
r"""Compare two release builds of the reactive join benchmark.

Use the same toolchain and benchmark source, with separate Cargo target
directories. Copy the benchmark into checkouts that lack it.
    cargo test --release --locked -p flower-server --test reactive_join_bench --no-run
    python3 scripts/bench-reactive-joins.py --a /path/old --b /path/new \
        --method-b joined --output comparison.jsonl
The JSONL records request timings, configuration, process CPU and peak RSS
including setup, and pre-run machine load.
"""
import argparse
import datetime
import hashlib
import json
import os
import pathlib
import platform
import re
import subprocess
import sys
import tempfile
import time


def digest(binary):
    with open(binary, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run(output, case, width, pair, arm, binary, method, config):
    env = dict(os.environ, FLOWER_JOIN_METHOD=method, FLOWER_JOIN_N=str(config.n),
               FLOWER_JOIN_TICKS=str(config.ticks), FLOWER_JOIN_WIDTH=str(width),
               FLOWER_JOIN_MATCHES=str(config.matches),
               FLOWER_JOIN_SUBSCRIPTION_PARENTS=str(config.subscription_parents),
               FLOWER_JOIN_PERIOD_US=str(config.period_us))
    env["RUST_LOG"] = "warn"
    load = os.getloadavg()
    processes = subprocess.check_output(["ps", "-A", "-o", "pcpu=,comm="], text=True)
    top = sorted(((float(cpu), pathlib.Path(command).name) for cpu, command in
                  (line.strip().split(None, 1) for line in processes.splitlines() if line.strip())),
                 reverse=True)[:5]
    start = time.monotonic()
    with tempfile.TemporaryFile() as log:
        command = [binary, "--ignored", "--exact", case, "--nocapture", "--test-threads", "1"]
        if sys.platform == "darwin":
            command = ["/usr/bin/time", "-lp", *command]
        proc = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        _, status, usage = os.wait4(proc.pid, 0)
        proc.returncode = os.waitstatus_to_exitcode(status)
        log.seek(0)
        lines = log.read().decode().splitlines()
    elapsed = time.monotonic() - start
    if proc.returncode:
        print("\n".join(lines), file=sys.stderr)
        raise SystemExit(f"{binary} {case} exited with {proc.returncode}")
    info = {"pair": pair, "arm": arm, "binary": binary.name, "method": method,
            "load": load, "other_process_cpu_before": top, "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "process_wall_s": elapsed, "process_user_s": usage.ru_utime,
            "process_system_s": usage.ru_stime, "process_maxrss_bytes":
            usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)}
    for line in lines:
        counter = re.fullmatch(r"\s*(\d+)\s+(instructions retired|cycles elapsed|peak memory footprint)", line)
        if counter:
            info["process_" + counter[2].replace(" ", "_")] = int(counter[1])
    measurements = []
    for line in lines:
        if "FLOWER_SAMPLE " in line:
            measurements.append(json.loads(line.split("FLOWER_SAMPLE ", 1)[1]))
    if not measurements:
        raise ValueError(f"{case} produced no timings")
    for record in measurements:
        if not record["ns"]:
            raise ValueError(f"{binary} {record['case']} produced an empty sample")
        output.write(json.dumps({**record, **info}, separators=(",", ":")) + "\n")
    output.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--a", type=pathlib.Path, required=True)
    parser.add_argument("--b", type=pathlib.Path, required=True)
    parser.add_argument("--method-a", default="manual", choices=["manual", "joined", "manual_left", "left_joined"])
    parser.add_argument("--method-b", default="manual", choices=["manual", "joined", "manual_left", "left_joined"])
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--pairs", type=int, default=7)
    parser.add_argument("--n", type=int, default=128)
    parser.add_argument("--matches", type=int, choices=[0, 50, 100], default=100,
                        help="percentage of tasks with a visible parent")
    parser.add_argument("--subscription-parents", type=int, choices=[1, 10, 100], default=10)
    parser.add_argument("--ticks", type=int, default=48)
    parser.add_argument("--period-us", type=int, default=10000)
    parser.add_argument("--widths", type=int, nargs="+", default=[0, 1, 4, 16])
    parser.add_argument("--cases", nargs="+", choices=["historical", "indexed_parents", "subscriptions"],
                        default=["historical", "indexed_parents", "subscriptions"])
    config = parser.parse_args()
    if config.pairs < 1 or config.n < 1:
        parser.error("--pairs and --n must be positive")
    if "subscriptions" in config.cases:
        if config.ticks < 2:
            parser.error("--ticks must include at least one shared and one unrelated rename")
        if config.period_us < 1 or any(width < 0 for width in config.widths):
            parser.error("--period-us must be positive and --widths must be nonnegative")
    binaries = {"A": (config.a.resolve(), config.method_a), "B": (config.b.resolve(), config.method_b)}
    print(json.dumps({"platform": platform.platform(), "python": sys.version, "args": vars(config),
                      "binaries_sha256": {arm: digest(binary) for arm, (binary, _) in binaries.items()}},
                     default=str), flush=True)
    with config.output.open("x", encoding="utf-8") as output:
        for i in range(config.pairs):
            order = ["A", "B"] if i % 2 == 0 else ["B", "A"]
            for case in config.cases:
                for width in config.widths if case == "subscriptions" else [0]:
                    for arm in order:
                        binary, method = binaries[arm]
                        run(output, case, width, i, arm, binary, method, config)
            print(f"completed pair {i + 1}/{config.pairs}", flush=True)


if __name__ == "__main__":
    main()
