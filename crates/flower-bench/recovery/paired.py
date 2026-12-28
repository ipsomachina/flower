#!/usr/bin/env python3
"""Alternate two release servers at fixed work. Pass the same binary twice for A/A."""
import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def host_cpu(child=None):
    """External % of a logical core, worst process and compiler/other Flower CPU."""
    text = subprocess.check_output(["ps", "-Ao", "pid,ppid,pcpu,comm"], text=True)
    records = [row.strip().split(None, 3) for row in text.splitlines()[1:] if row.strip()]
    excluded = {str(child)} if child else set()
    while True:
        descendants = {pid for pid, parent, _, _ in records if parent in excluded}
        if descendants <= excluded:
            break
        excluded.update(descendants)
    total = worst = related = 0.0
    for pid, _, usage, command in records:
        if pid in excluded:
            continue
        cpu = float(usage)
        total += cpu
        if any(s in command for s in ("rustc", "cargo-flower", "clippy-driver",
                                      "flower-bench", "faults-e8", "faults-56", "-server")):
            related += cpu
        if "CodexCLI" not in command:
            worst = max(worst, cpu)
    return [round(x, 1) for x in (total, worst, related)]


def local_now():
    return datetime.datetime.now().astimezone().isoformat(timespec="milliseconds")


def run_variant(args, pair, groups, legacy, variant):
    stem = f"{args.label}-{groups}-{int(legacy)}-{pair}-{variant}"
    output = args.out / (stem + ".json")
    if output.exists():
        raise FileExistsError(f"refusing to mix this run with existing {output}")
    server = args.baseline if variant == "A" else args.candidate
    command = [sys.executable, Path(__file__).with_name("exercise.py"), "--server", server,
               "--guest", args.guest, "--count", str(args.count), "--rate", str(args.rate),
               "--groups", str(groups), "--out", output]
    if legacy:
        command.append("--legacy-backup")
    rejected = 0
    while True:
        with args.lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            load = host_cpu()
            available = (not args.quiet or (load[0] < 170 and load[1] < 40 and load[2] < 4))
            if available and not (args.reservation and args.reservation.exists()):
                started = local_now()
                log = args.out / (stem + ".log")
                with log.open("w") as stream:
                    proc = subprocess.Popen(command, stdout=stream, stderr=stream)
                    samples = [load]
                    while proc.poll() is None:
                        time.sleep(1)
                        samples.append(host_cpu(proc.pid))
                info = args.out / (stem + ".host")
                noisy = max(s[0] for s in samples) >= 200 or max(s[2] for s in samples) >= 12
                info.write_text(json.dumps(dict(started=started, ended=local_now(),
                    external_cpu_percent=samples, logical_cpus=os.cpu_count(),
                    exceeded_quiet_threshold=noisy)) + "\n")
                if proc.returncode:
                    raise RuntimeError(f"{stem} failed with {proc.returncode}, see {log}")
                print(f"{stem} external CPU peak {max(s[0] for s in samples)}%", flush=True)
                if not args.quiet or not noisy or rejected >= args.noise_retries:
                    return
                rejected += 1
                archive = args.out / "contended"
                archive.mkdir(exist_ok=True)
                for file in (output, log, info):
                    file.rename(archive / f"{stem}.{rejected}{file.suffix}")
        time.sleep(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "guest", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--label", default="pair")
    parser.add_argument("--pairs", type=int, default=2)
    parser.add_argument("--groups", type=int, choices=(0, 2), nargs="+", default=[0, 2])
    parser.add_argument("--legacy", choices=("both", "on", "off"), default="both")
    parser.add_argument("--count", type=int, default=72)
    parser.add_argument("--rate", type=float, default=12)
    parser.add_argument("--lock", type=Path, help="machine-wide reservation shared with other jobs")
    parser.add_argument("--reservation", type=Path, help="defer while this external marker exists")
    parser.add_argument("--quiet", action="store_true", help="wait for a low-load window before each run")
    parser.add_argument("--noise-retries", type=int, default=2)
    args = parser.parse_args()
    if min(args.pairs, args.count, args.rate) <= 0 or args.noise_retries < 0:
        parser.error("pairs, count and rate must be positive and noise-retries nonnegative")
    if not args.label or not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error("label must consist of letters, digits, hyphens or underscores")
    args.out.mkdir(parents=True, exist_ok=True)
    args.lock = args.lock or args.out / ".bench.lock"
    backup_modes = [False, True] if args.legacy == "both" else [args.legacy == "on"]
    for i in range(args.pairs):
        for groups in args.groups:
            for legacy in backup_modes:
                for variant in ("AB" if i % 2 == 0 else "BA"):
                    run_variant(args, i, groups, legacy, variant)


if __name__ == "__main__":
    main()
