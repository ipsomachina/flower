#!/usr/bin/env python3
"""Measure a named restore and two replay lengths from one source archive."""
import argparse
import hashlib
import json
from pathlib import Path
import secrets
import shutil
import tempfile

from drill import Archive
from exercise import CLOCK, Members


def restore(binary, archive, root, label, selector, expected, base):
    members = Members(binary, root / label, 3, restored=True)
    peers = root / f"{label}-peers.json"
    peers.write_text(json.dumps(members.peers()))
    plan = root / f"{label}.plan"
    start = CLOCK()
    resolved = archive.run("plan", *selector, "--peers", peers, "--out", plan)["resolved"]
    planned = CLOCK()
    verified = archive.measure("verify", "--plan", plan)
    checked = CLOCK()
    installs = []
    try:
        for i in range(3):
            installs.append(archive.measure("restore", "--plan", plan, "--member", str(i + 1),
                                            "--dir", members.directory(i)))
        installed = CLOCK()
        members.start()
        ready = CLOCK()
        balances = [members.query(f"bank{i}", "counter", "balance", member=i) for i in range(2)]
        assert balances == [-expected, expected], (label, balances)
        receipt = members.transfer(f"wire-{expected - 1}", 1)
        assert receipt["value"] == balances and receipt["duplicate"]
        fresh = members.transfer("post-restore", 1)
        assert fresh["value"] == [-expected - 1, expected + 1] and not fresh["duplicate"]
        end = CLOCK()
        route = verified["result"]["resolved"]
        assert route["positions"] == resolved["positions"]
        assert route["base_indices"] == base and route["previous_base_indices"] is None
        return dict(target=label, positions=resolved["positions"], transfers=expected,
                    replay_entries=sum(n - route["base_indices"][g] for g, n in route["positions"].items()),
                    plan_ms=1000 * (planned - start), verify_ms=1000 * (checked - planned),
                    install_ms=1000 * (installed - checked), bootstrap_ms=1000 * (ready - installed),
                    recovery_start_to_new_transfer_ms=1000 * (end - start),
                    verify=verified, installations=installs)
    finally:
        members.stop()


def profile(binary, guest, groups, root):
    source = Members(binary, root / "source", 3)
    archive = Archive(binary, root, source.env)
    source.options.extend(["--multi-group-recovery", "--backup-dir", str(archive.objects),
                           "--keystore", str(archive.key), "--kek-file", str(archive.kek)])
    point = secrets.token_hex(16)
    cuts = []
    try:
        source.start()
        source.create(groups, guest)
        previous = 0
        for label, count in (("named", 1), ("short", 4), ("long", 25)):
            for i in range(previous, count):
                receipt = source.transfer(f"wire-{i}", 1)
                assert receipt["value"] == [-i - 1, i + 1] and not receipt["duplicate"]
            previous = count
            if label == "named":
                named = archive.run("create", "--endpoint", source.url(0), "--point", point)
                base = named["positions"]
                selector = ["--point", point]
            else:
                tick = archive.run("tick", "--endpoint", source.url(0))
                selector = ["--token", tick["token"]]
            cuts.append((label, selector, count))
    finally:
        source.stop()
    shutil.rmtree(source.root)
    trials = [restore(binary, archive, root, label, selector, count, base)
              for label, selector, count in cuts]
    named, short, long = [row["replay_entries"] for row in trials]
    assert 0 == named < short < long
    return dict(groups=groups, base_positions=base, trials=trials,
                guest_sha256=hashlib.sha256(guest.read_bytes()).hexdigest(),
                server_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    parser.add_argument("--groups", type=int, choices=[2, 8], default=2)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-replay-cost-") as tmp:
        result = profile(args.server.resolve(strict=True), args.guest.resolve(strict=True),
                         args.groups, Path(tmp))
    report = json.dumps(result, indent=2)
    if args.out:
        args.out.write_text(report + "\n")
    else:
        print(report)


if __name__ == "__main__":
    main()
