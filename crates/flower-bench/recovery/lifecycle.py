#!/usr/bin/env python3
"""Exercise the creation and retirement of an archived Raft group after source loss."""
import argparse
import json
from pathlib import Path
import secrets
import shutil
import tempfile

from drill import Archive
from exercise import Members, command, until


def group(cluster):
    return next((g for g in cluster.api("/v1/admin/groups")["groups"] if g["name"] == "temporary"), {})


def capture(server, guest, root):
    source = Members(server, root / "source", 1)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    try:
        source.start()
        source.create(0, guest)
        source.mutate("bank0", "add", {"name": "retained", "by": 2}, "fund-root")
        online = ["--endpoint", source.url(0)]
        before = archive.run("create", *online, "--point", secrets.token_hex(16))
        source.api("/v1/admin/groups", {"operation": "create", "group": "temporary",
                   "members": [1], "op": "temporary-create"})
        def founded():
            g = group(source)
            return g.get("status") == "active" and g.get("hosted") and g.get("leader")
        until("new group active", founded)
        source.api("/v1/admin/partitions", {"operation": "create", "group": "temporary",
                   "partition": "seasonal", "op": "seasonal-create"})
        until("new partition active", lambda: any(
            p["name"] == "seasonal" and p["status"] == "active" and p["owner"] == "temporary"
            for p in source.api("/v1/admin/partitions")["partitions"]))
        until("deploy on new group", lambda: command([server, "deploy", "--endpoint", source.url(0),
              "--db", "seasonal", "--module", "bank", "--wasm", guest], source.env) or True)
        source.mutate("seasonal", "add", {"name": "retained", "by": 9}, "fund-seasonal")
        active = until("new group included in a tick", lambda: archive.run("tick", *online))
        assert "created" in active["gaps_before"]["temporary"]
        uid = group(source)["uid"]
        source.api("/v1/admin/partitions", {"operation": "retire", "partition": "seasonal",
                                            "op": "seasonal-retire"})
        until("retire empty group", lambda: source.api("/v1/admin/groups", {
              "operation": "remove", "group": "temporary", "op": "temporary-remove"}))
        until("replica closed", lambda: group(source).get("hosted") is False)
        after = until("retired group excluded", lambda: archive.run("tick", *online))
        assert "retired" in after["gaps_before"]["temporary"]
    finally:
        source.stop()
    shutil.rmtree(source.root)
    for name, point in [("before", before), ("active", active), ("removed", after)]:
        expected = {"root", "temporary"} if name == "active" else {"root"}
        assert set(point["positions"]) == expected, point
        dest = Members(server, root / name, 1, restored=True)
        peers, plan = root / f"{name}-peers.json", root / f"{name}-plan.json"
        peers.write_text(json.dumps(dest.peers()))
        archive.run("plan", "--token", point["token"], "--peers", peers, "--out", plan)
        archive.run("verify", "--plan", plan)
        archive.run("restore", "--plan", plan, "--member", "1", "--dir", dest.directory(0))
        try:
            dest.start()
            assert dest.query("bank0", "counter", "retained") == 2
            g = group(dest)
            if name == "active":
                assert g["uid"] == uid and g["hosted"] and g["status"] == "active", g
                assert dest.query("seasonal", "counter", "retained") == 9
            elif name == "removed":
                assert g["uid"] == uid and not g["hosted"] and g["status"] == "removed", g
            else:
                assert not g, g
            assert (dest.directory(0) / "groups" / "temporary" / "group.id").exists() == (name == "active")
        finally:
            dest.stop()
    return {"before": ["root"], "active": ["root", "temporary"], "removed": ["root"],
            "restored_active_value": 9, "retired_catalog_identity_preserved": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-lifecycle-") as tmp:
        report = capture(args.server.resolve(strict=True), args.guest.resolve(strict=True), Path(tmp))
    print(json.dumps(report))


if __name__ == "__main__":
    main()
