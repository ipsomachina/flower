#!/usr/bin/env python3
"""Verify certified coordinator retirement before and after complete source loss."""
import argparse
import json
from pathlib import Path
import shutil
import tempfile

from drill import Archive, owners
from exercise import Members, until


def exercise(server, guest, root):
    source = Members(server, root / "source", 3)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]

    def entry(cluster, group):
        return next(g for g in cluster.api("/v1/admin/groups")["groups"] if g["name"] == group)

    def remove(group):
        return source.api("/v1/admin/groups", {"operation": "remove", "group": group,
                          "op": "retire-" + group}, member=2)

    def move(to):
        source.api("/v1/admin/partitions", {"operation": "move", "partition": "bank0",
                   "group": to, "op": "bank0-to-" + to})
        until("bank0 active on " + to, lambda: owners(source).get("bank0", (None,))[0] == to)

    try:
        source.start()
        source.create(2, guest)
        original = source.transfer_lost_reply("retain", 7)
        assert original["value"] == [-7, 7]
        for name in ("empty", "history"):
            source.api("/v1/admin/groups", {"operation": "create", "group": name,
                       "members": [1, 2, 3], "op": "create-" + name})
            until(name + " running", lambda: entry(source, name)["status"] == "active"
                  and entry(source, name).get("leader"))
        move("empty")
        move("history")
        unkeyed = source.transfer_body(None, 3)
        del unkeyed["idempotency_key"]
        assert source.api("/v1/transaction", unkeyed)["value"] == [-10, 10]
        move("g1")
        try:
            remove("g0")
        except RuntimeError as err:
            assert "group_receipts_retained" in str(err) and "retained idempotency keys" in str(err), err
        else:
            raise AssertionError("group removal discarded a retained coordinator outcome")
        assert entry(source, "g0")["status"] == "active"
        assert not entry(source, "g0").get("receipt_drain")
        twice = source.transfer("retain", 7)
        assert twice.get("duplicate") and twice["value"] == [-7, 7], twice
        try:
            remove("history")
        except RuntimeError as err:
            assert "group_receipts_retained" in str(err) and "committed coordinator history" in str(err), err
        else:
            raise AssertionError("removal discarded the decision for a surviving commit tombstone")
        retained = entry(source, "history")
        assert retained["status"] == "active" and retained["receipt_drain"].get("terminal") is None
        remove("empty")
        retired = entry(source, "empty")
        proof = retired["receipt_drain"]
        assert retired["status"] == "removed" and proof["uid"] == retired["uid"] and proof["terminal"] > 0
        assert source.transfer("fresh-after-drain", 1)["value"] == [-11, 11]
        point = archive.run("create", "--endpoint", source.url(0), "--point", "d" * 32)
    finally:
        source.stop()
    shutil.rmtree(source.root)

    restored = Members(server, root / "replacement", 3, restored=True)
    peers = root / "peers.json"
    peers.write_text(json.dumps(restored.peers()))
    plan = root / "plan.json"
    archive.run("plan", "--token", point["token"], "--peers", peers, "--out", plan)
    for i in range(3):
        archive.run("restore", "--plan", plan, "--member", str(i+1), "--dir", restored.directory(i))
    try:
        restored.start()
        assert entry(restored, "empty")["receipt_drain"] == proof
        assert entry(restored, "history")["status"] == "active"
        assert not entry(restored, "history").get("receipt_drain")
        again = restored.transfer("retain", 7)
        assert again.get("duplicate") and again["value"] == [-7, 7], again
        assert restored.transfer("fresh-after-restore", 2)["value"] == [-13, 13]
        assert [restored.query("bank" + str(i), "counter", "balance") for i in range(2)] == [-13, 13]
    finally:
        restored.stop()
    return {"retained_group": "active", "refused": "group_receipts_retained", "removed": "empty",
            "proof": proof, "restored_duplicate": again["value"], "retained_unkeyed_commit": True, "fresh_balances": [-13, 13]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-retirement-") as tmp:
        print(json.dumps(exercise(args.server.resolve(strict=True), args.guest.resolve(strict=True), Path(tmp))))
