#!/usr/bin/env python3
"""Exercise a restored Rust timer and a worker with an external idempotent sink."""
import argparse
import json
from pathlib import Path
import secrets
import shutil
import sqlite3
import tempfile

from drill import Archive
from exercise import Members, command, until


def execute(server, bank_guest, task_guest, root):
    key = root / "wrapping.key"
    key.touch(mode=0o600)
    key.write_bytes(secrets.token_bytes(32))
    source = Members(server, root/"source", 3, ["--timer-sweep-ms", "100", "--key-wrapping-file", key])
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    queue = {"db": "bank1", "queue": "email"}
    with sqlite3.connect(root/"independent-delivery-service.sqlite") as external:
        external.execute("CREATE TABLE delivered (item_id TEXT PRIMARY KEY, message TEXT)")
        def deliver_once(item):
            with external:
                inserted = external.execute(
                    "INSERT OR IGNORE INTO delivered VALUES (?, ?)", (item["id"], item["payload"]))
            return inserted.rowcount
        def settle(cluster, item):
            return cluster.api("/v1/queue/complete", dict(queue, id=item["id"], token=item["token"]))
        def claim(cluster):
            return cluster.api("/v1/queue/poll", dict(queue, limit=1, lease_ms=10000,
                               owner="test-worker"))["items"]
        try:
            source.start()
            source.create(2, bank_guest)
            # Issue only the two HTTP aliases consumed by this exercise.
            manifest = root/"worker-manifest.json"
            methods = ["send_email", "remind_me"]
            manifest.write_text(json.dumps({
                "collections": [], "triggers": [], "queues": [{"name": "email"}],
                "definitions": [{"name": name, "kind": "mutation", "args": {"type": "json"}} for name in methods],
                "http": [{"alias": name, "definition": name} for name in methods],
            }))
            command([str(server), "deploy", "--endpoint", source.url(0), "--db", "bank1",
                     "--module", "dispatch", "--wasm", task_guest, "--manifest", manifest], source.env)
            archive.run("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16))
            def mutation(name, args, identity):
                return source.api("/v1/mutate", {"db":"bank1", "module":"dispatch", "name":name,
                                  "args":args, "idempotency_key":identity})
            mutation("send_email", {"to":"first@example.test"}, "first")
            [old] = claim(source)
            assert old["payload"] == "first@example.test" and deliver_once(old) == 1
            mutation("remind_me", {"id":"scheduled", "to":"later@example.test", "delay_ms":6000}, "timer")
            token = archive.run("tick", "--endpoint", source.url(0))["token"]
            stats = source.api("/v1/queue/stats?db=bank1&queue=email")
            assert (stats["pending"], stats["claimed"]) == (0, 1), stats
            assert settle(source, old)["ok"]
        finally:
            source.stop()
        shutil.rmtree(source.root)
        restored = Members(server, root/"fresh", 3, ["--timer-sweep-ms", "100",
                           "--key-wrapping-file", key], restored=True)
        peers, plan = root/"peers", root/"plan"
        peers.write_text(json.dumps(restored.peers()))
        archive.run("plan", "--token", token, "--peers", peers, "--out", plan)
        for i in range(3):
            archive.run("restore", "--plan", plan, "--member", str(i+1), "--dir", restored.directory(i))
        try:
            restored.start()
            stale = settle(restored, old)
            assert stale["ok"] is False, stale
            received = {}
            for _ in range(2):
                [item] = until("queue delivery or due timer", lambda: claim(restored))
                received[item["payload"]] = deliver_once(item)
                if item["payload"] == old["payload"]:
                    assert item["id"] == old["id"] and item["token"] != old["token"]
                assert settle(restored, item)["ok"]
            assert received == {"first@example.test": 0, "later@example.test": 1}, received
            assert claim(restored) == []
            counts = dict(external.execute("SELECT message, COUNT(*) FROM delivered GROUP BY message"))
            assert counts == {"first@example.test": 1, "later@example.test": 1}
            return {"old_claim_refusal": stale.get("code"), "external_deliveries": counts,
                    "restored_item_reused_external_key": True, "timer_fired_once": True}
        finally:
            restored.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path, help="external_transactions.wasm")
    parser.add_argument("--task-guest", required=True, type=Path, help="flower_guest_test.wasm")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-effects-") as tmp:
        result = execute(args.server.resolve(strict=True), args.guest.resolve(strict=True),
                         args.task_guest.resolve(strict=True), Path(tmp))
        print(json.dumps(result))


if __name__ == "__main__":
    main()
