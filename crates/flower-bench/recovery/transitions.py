#!/usr/bin/env python3
"""Cut a completed 2PC decision and partition move on either side from object storage."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shutil
import tempfile

from drill import Archive, owners
from exercise import Members, until


def event(archive, token, group, kind):
    timeline = archive.run("timeline", "--token", token, "--group", group)
    matches = [e["index"] for e in timeline["events"] if e["kind"] == kind]
    assert len(matches) == 1, (kind, timeline)
    return f"{group}@{matches[0]}"


def exercise(binary, guest, root):
    source = Members(binary, root / "source", 3)
    archive = Archive(binary, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", str(archive.objects),
                       "--keystore", str(archive.key), "--kek-file", str(archive.kek)]
    try:
        source.start()
        source.create(2, guest)
        source.mutate("bank0", "add", {"name":"balance","by":100}, "deposit")
        archive.run("create", "--endpoint", source.url(0), "--point", "d" * 32)
        assert source.transfer("between", 17)["value"] == [83,17]
        transfer = archive.run("tick", "--endpoint", source.url(0))["token"]
        source.api("/v1/admin/partitions", {"operation":"move","partition":"bank1",
                                           "group":"g0","op":"relocate"})
        until("cutover", lambda: owners(source).get("bank1") == ("g0",2))
        move = archive.run("tick", "--endpoint", source.url(0))["token"]
    finally:
        source.stop()
    shutil.rmtree(source.root)
    decision = event(archive, transfer, "g0", "decide")
    cutover = event(archive, move, "root", "cutover")
    output = {}
    for name, token, boundary, value, balances, owner in [
        ("before-decision", transfer, "--before", decision, [100, 0], ("g1",1)),
        ("after-decision", transfer, "--through", decision, [83, 17], ("g1",1)),
        ("before-cutover", move, "--before", cutover, [83, 17], ("g1",1)),
        ("after-cutover", move, "--through", cutover, [83, 17], ("g0",2)),
    ]:
        dest = Members(binary, root/name, 3, restored=True)
        peers = dest.root / "peers.json"
        peers.write_text(json.dumps(dest.peers()))
        plan = dest.root / "plan.json"
        selected = archive.run("plan","--token",token,boundary,value,"--peers",peers,"--out",plan)
        checked = archive.run("verify","--plan",plan)
        assert selected["resolved"] == checked["resolved"]
        def install(i):
            archive.run("restore","--plan",plan,"--member",str(i+1),"--dir",dest.directory(i))
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(install, range(3)))
        try:
            dest.start()
            actual = [dest.query(f"bank{i}","counter","balance",1) for i in range(2)]
            assert actual == balances, (name,actual)
            assert owners(dest)["bank1"] == owner
            assert dest.transfer("fresh",3)["value"] == [balances[0]-3,balances[1]+3]
            output[name] = dict(positions=selected["resolved"]["positions"],balances=actual,owner=owner)
            print(name, "passed", flush=True)
        finally:
            dest.stop()
    return output


if __name__ == "__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--server", required=True, type=Path)
    cli.add_argument("--guest", required=True, type=Path)
    cli.add_argument("--out", type=Path)
    args=cli.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-transitions-") as tmp:
        results=exercise(args.server.resolve(),args.guest.resolve(),Path(tmp))
    report=json.dumps(results,indent=2)
    if args.out:
        args.out.write_text(report+"\n")
    print(report)
