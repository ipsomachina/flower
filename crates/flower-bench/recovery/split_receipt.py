#!/usr/bin/env python3
"""Retry the original transaction across both colocated and distributed routes."""
import argparse
import json
from pathlib import Path
import shutil
import tempfile
import uuid

from drill import Archive, owners, rejected
from exercise import MODULE, Members, command, until


def exercise(server, guest, root, local_first, legacy_server=None):
    root.mkdir()
    source = Members(legacy_server or server, root / "source", 3)
    archive = Archive(legacy_server or server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    endpoint = ["--endpoint", source.url(0)]
    details = {}

    def move(db, to):
        source.api("/v1/admin/partitions", {"operation": "move", "partition": db,
                   "group": to, "op": uuid.uuid4().hex})
        until(f"{db} active in {to}", lambda: owners(source).get(db, (None,))[0] == to)
    try:
        source.start()
        source.create(2, guest)
        if local_first:
            move("bank1", "g0")
        first = source.transfer_lost_reply("carry", 7)
        assert first["value"] == [-7, 7] and not first.get("duplicate")
        move("bank1", "g1" if local_first else "g0")
        if not legacy_server and local_first:
            live = source.transfer("carry", 7)
            assert live["duplicate"] and live["value"] == first["value"], live
            move("bank0", "g1")
            move("bank1", "g0")
            live = source.transfer("carry", 7)
            assert live["duplicate"] and live["value"] == first["value"], live
        if not legacy_server and not local_first:
            # First the second DB moves; then the first DB takes the
            # coordinator's old receipt to a different routing arrangement.
            for destination in (None, "g1"):
                if destination:
                    move("bank0", destination)
                    move("bank1", destination)
                live = source.transfer("carry", 7)
                assert live.get("duplicate") and live["value"] == first["value"], (live, first)
                assert (live["revision"], live["position"]) == (first["revision"], first["position"])
            move("bank0", "g0")
            move("bank1", "g0")
        point = archive.run("create", *endpoint, "--point", "a" * 32)
        if legacy_server:
            # Older sources can accept two outcomes across a route change.
            second = source.transfer("carry", 7)
            assert second["value"] == [-14, 14] and not second.get("duplicate"), second
            source.stop()
            source.binary = str(server)
            source.start()
            archive.binary = str(server)
            diagnostic = rejected(archive.argv("tick", *endpoint), source.env, "local and 2PC collision")
            assert "retained local and distributed outcomes" in diagnostic, diagnostic
            assert archive.run("status")["admissible"] == [point["token"]]
            details["upgrade"] = dict(legacy_second_value=second["value"],
                                      refusal=diagnostic, prior_token=point["token"])
    finally:
        source.stop()
    shutil.rmtree(source.root)

    restored = Members(server, root / "fresh", 3, ["--raft-read-lease-ms", "0"], restored=True)
    peers = root / "peers.json"
    peers.write_text(json.dumps(restored.peers()))
    plan = root / "plan.json"
    archive.run("plan", "--latest", "--peers", peers, "--out", plan)
    for i in range(3):
        archive.run("restore", "--plan", plan, "--member", str(i+1), "--dir", restored.directory(i))
    try:
        restored.start()
        if local_first:
            # bank2 owns a *different* logical caller key even though it has
            # the same caller bytes and current coordinator as bank0. Exercise
            # both reply paths before retrying the original bank0 transfer.
            coordinator = owners(restored)["bank0"][0]
            restored.api("/v1/admin/partitions", {"operation": "create", "group": coordinator,
                         "partition": "bank2", "op": "place-bank2"})
            until("bank2 active", lambda: owners(restored).get("bank2", (None,))[0] == coordinator)
            until("deploy bank2", lambda: command([server, "deploy", "--endpoint", restored.url(0),
                  "--db", "bank2", "--module", MODULE, "--wasm", guest], restored.env) or True)
            unrelated = restored.transfer_body("carry", 1)
            unrelated["steps"][0]["db"] = "bank2"
            for step in unrelated["steps"]:
                step["args"]["name"] = "unrelated"
            saved = restored.api("/v1/transaction", unrelated)
            assert saved["value"] == [-1, 1] and not saved.get("duplicate")
            wrong_steps = dict(unrelated, steps=[*unrelated["steps"], dict(unrelated["steps"][0], db="bank0")])
            try:
                restored.api("/v1/transaction", wrong_steps)
            except RuntimeError as err:
                assert "idempotency_mismatch" in str(err), err
            else:
                raise AssertionError("coordinator replay accepted a different step list")
        reply = restored.transfer("carry", 7)
        assert reply["duplicate"] and reply["value"] == first["value"], (reply, first)
        assert (reply["revision"], reply["position"]) == (first["revision"], first["position"])
        assert [restored.query(f"bank{i}", "counter", "balance") for i in (0, 1)] == [-7, 7]
        assert restored.transfer("fresh", 4)["value"] == [-11, 11]
        if not local_first and not legacy_server:
            def relocate(db, to):
                restored.api("/v1/admin/partitions", {"operation": "move", "partition": db,
                             "group": to, "op": uuid.uuid4().hex})
                until(f"{db} active in {to}", lambda: owners(restored).get(db, (None,))[0] == to)
            def stop_third():
                third = restored.children.pop(2)
                third.kill()
                third.wait()
            def resume_third():
                restored.launch(2)
                until("third member ready", lambda: restored.api("/health/ready", member=2))
                until("g1 has quorum", lambda: any(g["name"] == "g1" and g.get("leader")
                      for g in restored.api("/v1/admin/groups", member=2)["groups"]))

            # The restored epoch covers the old g1 history. Fresh business on
            # g0 needs no quorum of g1 until the first DB visits g1 again.
            assert owners(restored)["bank0"][0] == owners(restored)["bank1"][0] == "g0"
            stop_third()
            independent = restored.transfer_body("known-epoch", 1)
            for step in independent["steps"]:
                step["args"]["name"] = "independent"
            independent_reply = restored.api("/v1/transaction", independent)
            assert independent_reply["value"] == [-1, 1]
            resume_third()
            relocate("bank0", "g1")
            new = restored.transfer_lost_reply("after-restore", 3)
            assert new["value"] == [-14, 14] and not new.get("duplicate"), new
            relocate("bank0", "g0")
            stop_third()
            until("current group commits without historical quorum", lambda: restored.mutate(
                "bank0", "add", {"name": "quorum-check", "by": 1}, "quorum-check"))
            try:
                restored.transfer("after-restore", 3)
            except (OSError, RuntimeError) as error:
                refusal = str(error)
            else:
                raise AssertionError("an unavailable historical coordinator answered the retry")
            assert [restored.query(f"bank{i}", "counter", "balance") for i in (0, 1)] == [-14, 14]
            resume_third()
            replayed = until("restored historical coordinator", lambda: restored.transfer("after-restore", 3))
            assert replayed.get("duplicate") and replayed["value"] == new["value"], (replayed, new)
            assert (replayed["revision"], replayed["position"]) == (new["revision"], new["position"])
            final = restored.transfer("fresh-after-move", 2)
            assert final["value"] == [-16, 16]
            details["replacement_move"] = dict(
                confirmed_after_restore=new, replay=replayed,
                old_quorum_unavailable=refusal, unaffected_at_restore=independent_reply["value"],
                balances_while_quorum_unavailable=[-14, 14], fresh_transfer=final)
        return dict(original_route="local" if local_first else "distributed",
                    recovered=reply["value"], duplicate=reply["duplicate"], fresh=[-11, 11],
                    ambiguous_increment_refused=bool(legacy_server),
                    live_retry_after_move=not legacy_server, original_revision=first["revision"],
                    original_position=first["position"], recovered_revision=reply["revision"],
                    recovered_position=reply["position"], **details)
    finally:
        restored.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    parser.add_argument("--legacy-server", type=Path, help="Recovery protocol v1 source for the upgrade scenarios")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-split-receipt-") as tmp:
        for legacy in [None] + ([args.legacy_server.resolve()] if args.legacy_server else []):
            for local_first in (True, False):
                case = Path(tmp) / f"{bool(legacy)}-{local_first}"
                result = exercise(args.server.resolve(), args.guest.resolve(), case, local_first, legacy)
                print(json.dumps(result), flush=True)
