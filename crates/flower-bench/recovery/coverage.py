#!/usr/bin/env python3
"""Remove real archive components after source loss and check CLI reachability."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import shutil
import tempfile
import subprocess
import time

from drill import Archive, rejected
from exercise import Members, until


def exercise(server, guest, root):
    source = Members(server, root / "source", 1)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    view_dir = archive.objects / "flower-recovery" / "v1" / "view"
    sealed = []
    views = []
    try:
        source.start()
        source.create(0, guest)
        for i in range(3):
            previous = set(view_dir.glob("*"))
            source.mutate("bank0", "add", {"name": "balance", "by": 1}, f"deposit-{i}")
            point = secrets.token_hex(16)
            sealed.append(archive.run("create", "--endpoint", source.url(0), "--point", point))
            created = set(view_dir.glob("*")) - previous
            assert created
            views.append(next(iter(created)))
        # A warm collector may authenticate the old bytes once and then use
        # version checks, but cannot extend a broken base. Use the same
        # length for the first corruption so a length check cannot pass it.
        old = views[-1].read_bytes()
        damaged = bytearray(old)
        damaged[len(old) // 2] ^= 1
        views[-1].write_bytes(damaged)
        source.mutate("bank0", "add", {"name": "balance", "by": 1}, "after-corruption")
        detail = rejected(archive.argv("tick", "--endpoint", source.url(0)), archive.env,
                          "advanced coverage after an existing object changed")
        assert views[-1].name in detail, detail
        views[-1].unlink()
        detail = rejected(archive.argv("tick", "--endpoint", source.url(0)), archive.env,
                          "advanced coverage after an inherited view disappeared")
        assert views[-1].name in detail, detail
        slots = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
        assert len(list(slots.iterdir())) == 3
        views[-1].write_bytes(old)

        # Manufacture a second authentic manifest with the same name and slot
        # on a divergent archive. Keep the original encrypted name binding.
        name = sealed[-1]["point"]
        marker = archive.objects / "flower-recovery" / "v1" / "point" / archive.generation / name
        tip = slots / f"{3:020}"
        original_slot, original_binding = tip.read_bytes(), marker.read_bytes()
        tip.unlink()
        marker.unlink()
        alternate = archive.run("create", "--endpoint", source.url(0), "--point", name)
        assert alternate["token"] != sealed[-1]["token"]
        assert alternate["positions"]["root"] > sealed[-1]["positions"]["root"]
        divergent_slot = tip.read_bytes()
        marker.write_bytes(original_binding)
        tip.write_bytes(original_slot)

    finally:
        source.stop()
    shutil.rmtree(source.root)

    first, middle, last = (record["token"] for record in sealed)
    peers = root / "members.json"
    peers.write_text(json.dumps(source.peers()))
    receipt = root / "restore.json"
    plan = lambda *selection: archive.argv("plan", *selection, "--peers", peers, "--out", receipt)
    current_plan = root / "current.plan"
    fallback_plan = root / "fallback.plan"
    archive.run("plan", "--token", last, "--peers", peers, "--out", current_plan)
    plans = archive.objects / "flower-recovery" / "v1" / "plan" / archive.generation
    published_plans = set(plans.iterdir())
    repeated = archive.run("plan", "--token", last, "--peers", peers, "--out", current_plan)
    assert repeated["operation"] == json.loads(current_plan.read_text())["operation"]
    refused = rejected(archive.argv("plan", "--token", first, "--peers", peers, "--out", current_plan),
                       archive.env, "occupied plan path with a different token")
    assert "already exists" in refused and set(plans.iterdir()) == published_plans
    shared = root / "race.plan"
    def plan_shared(_):
        return subprocess.run(archive.argv("plan", "--token", last, "--peers", peers, "--out", shared),
                              env=archive.env, capture_output=True, text=True, timeout=30)
    with ThreadPoolExecutor(max_workers=2) as pool:
        contenders = list(pool.map(plan_shared, range(2)))
    succeeded = [json.loads(c.stdout)["operation"] for c in contenders if c.returncode == 0]
    assert set(succeeded) == {json.loads(shared.read_text())["operation"]}, contenders
    assert len(set(plans.iterdir()) - published_plans) == 1
    archive.run("verify", "--plan", shared)
    beyond = sealed[-1]["positions"]["root"] + 1
    refused = rejected(plan("--token", last, "--before", f"root@{beyond}"), archive.env,
                       "unarchived entry")
    assert "beyond the archived target" in refused and not receipt.exists()
    alarm = subprocess.run(archive.argv("status", "--max-age-ms", "60000"),
                           env=archive.env, capture_output=True, text=True, timeout=30)
    summary = json.loads(alarm.stdout)
    assert alarm.returncode and summary["rpo_exceeded"] and summary["age_ms"] is None
    assert "clock error bound" in summary["age_error"]
    publications = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
    later = publications / f"{3:020}"
    clean = later.read_bytes()
    try:
        later.write_bytes(clean[:-1])
        repeated = archive.run("create", "--endpoint", source.url(0), "--point", sealed[0]["point"])
        assert repeated["token"] == first
        refused = rejected(archive.argv("create", "--endpoint", source.url(0),
                                       "--point", secrets.token_hex(16)), archive.env,
                           "new named point with an unreadable publication")
        assert "cannot exclude an existing point" in refused
    finally:
        later.write_bytes(clean)
    for replacement, expected in [(None, "bound to unavailable slot"),
                                  (clean[:-1], "bound to unavailable slot"),
                                  (divergent_slot, "no longer contains its bound manifest")]:
        if replacement is None:
            later.unlink()
            unknown = rejected(archive.argv("create", "--endpoint", source.url(0),
                                            "--point", secrets.token_hex(16)), archive.env,
                               "new name across lost archive tail")
            assert "has no listed manifest" in unknown, unknown
        else:
            later.write_bytes(replacement)
        for command in [archive.argv("create", "--endpoint", source.url(0), "--point", name),
                        plan("--point", name)]:
            detail = rejected(command, archive.env, "bound point lost or replaced")
            assert expected in detail and not receipt.exists(), detail
    later.write_bytes(clean)
    marker.write_bytes(original_binding[:-1])
    try:
        detail = rejected(plan("--point", name), archive.env, "corrupt point binding")
        assert "cannot read binding" in detail and not receipt.exists(), detail
    finally:
        marker.write_bytes(original_binding)
    intact = views[2].read_bytes()
    views[2].write_bytes(intact[:-1])
    status = archive.run("status")
    assert status["admissible"] == [first, middle, last], status
    assert status["latest"]["token"] == last
    assert any(g["slot"] == 3 and views[2].name in g["reason"]
               for g in status["degraded_routes"]), status
    repeated = archive.run("create", "--endpoint", source.url(0), "--point", sealed[-1]["point"])
    assert repeated["token"] == last
    rejected(archive.argv("verify", "--plan", current_plan), archive.env, "missing sealed primary")
    fallback = archive.run("plan", "--latest", "--peers", peers, "--out", fallback_plan)
    assert fallback["resolved"]["token"] == last and fallback["route"] == "previous_base", fallback
    archive.run("verify", "--plan", fallback_plan)

    # Reversing which base is readable must never switch a previously issued plan.
    previous = views[1].read_bytes()
    views[2].write_bytes(intact)
    views[1].unlink()
    archive.run("verify", "--plan", current_plan)
    timeline = archive.run("timeline", "--token", last, "--group", "root")
    assert timeline["route"] == "current_base" and views[1].name in timeline["previous_route_error"]
    assert timeline["from"] == sealed[-1]["base_indices"]["root"]
    rejected(archive.argv("verify", "--plan", fallback_plan), archive.env, "missing sealed predecessor")
    # Break both routes to the last token. The middle token still has its own predecessor.
    views[2].write_bytes(intact[:-1])
    status = archive.run("status")
    assert status["admissible"] == [first, middle], status
    assert status["latest"]["token"] == middle
    assert any(g.get("slot") == 3 and views[2].name in g["reason"] for g in status["gaps"])
    detail = rejected(plan("--token", last), archive.env, "both latest routes corrupt")
    assert views[2].name in detail and views[1].name in detail and not receipt.exists(), detail
    selected = archive.run("plan", "--latest", "--peers", peers, "--out", receipt)
    assert selected["resolved"]["token"] == middle
    assert selected["oldest"] == first and selected["latest"] == middle, selected
    archive.run("verify", "--plan", receipt)

    # Restore the views and remove the middle publication itself.
    views[1].write_bytes(previous)
    views[2].write_bytes(intact)
    directory = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
    second = directory / f"{2:020}"
    assert second.is_file()
    second.unlink()
    status = archive.run("status")
    assert status["admissible"] == [first, last] and status["latest"]["token"] == last
    assert {"missing_slots": [2, 2]} in status["gaps"], status
    receipt.unlink()
    rejected(plan("--token", middle), archive.env, "missing publication")
    assert not receipt.exists()
    # Simulate legacy manifests on either side of the gap. A known name
    # backfills offline through create or plan; a missing name cannot be allocated.
    points = marker.parent
    (points / sealed[0]["point"]).unlink()
    def retry_legacy(_):
        return archive.run("create", "--endpoint", source.url(0), "--point", sealed[0]["point"])
    with ThreadPoolExecutor(max_workers=2) as pool:
        repeated = list(pool.map(retry_legacy, range(2)))
    assert all(r["token"] == first for r in repeated) and (points / sealed[0]["point"]).exists()
    marker.unlink()
    chosen = archive.run("plan", "--point", name, "--peers", peers, "--out", receipt)
    assert chosen["within_token"] == last and marker.exists()
    refused = rejected(archive.argv("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16)),
                       archive.env, "allocate a name across an unindexed hole")
    assert "cannot exclude an existing point in missing slots 2..2" in refused, refused
    before_reseal = marker.read_bytes()
    archive.run("rotate", "--group", "root")
    archive.run("reseal", "--group", "root", "--budget", "128")
    assert marker.read_bytes() != before_reseal
    known = archive.run("create", "--endpoint", source.url(0), "--point", name)
    assert known["token"] == last
    return {"binding_survived_reseal": True, "bound_name_refused_missing_corrupt_or_reused_tip": True,
            "corrupt_name_binding_refused": True, "unknown_name_refused_across_missing_tail": True,
            "legacy_named_create_and_plan_backfilled_across_gap": True,
            "concurrent_offline_backfills_returned_same_point": True,
            "unknown_name_refused_across_interior_gap": True,
            "named_retry_across_unreadable_publication": True, "unknown_utc_bound_refused": True,
            "future_entry_refused": True, "single_publication_for_shared_locator": True,
            "changed_old_view_blocks_tick": True, "missing_old_view_blocks_tick": True,
            "latest_via_previous_base": 3, "sealed_routes_did_not_switch": True,
            "named_retry_survived_primary_loss": True, "timeline_reported_shorter_route": True,
            "both_routes_damaged_fallback": 2,
            "missing_publication": 2, "independent_points_available": [1, 3]}


def warm_collector(server, guest, root):
    root.mkdir()
    source = Members(server, root / "source", 1)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    global_dir = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
    views = archive.objects / "flower-recovery" / "v1" / "view"
    watcher = None
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        try:
            source.start()
            source.create(0, guest)
            point = archive.run("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16))
            binding_dir = archive.objects / "flower-recovery" / "v1" / "point" / archive.generation
            # A crash after slot creation leaves precisely this disk state.
            (binding_dir / point["point"]).unlink()
            watcher = subprocess.Popen(archive.argv("watch", "--endpoint", source.url(0),
                                       "--interval-ms", "1200"), stdout=output, stderr=errors, env=archive.env)
            until("first healthy incremental target", lambda: len(list(global_dir.iterdir())) >= 2)
            assert (binding_dir / point["point"]).exists()
            view = next(views.iterdir())
            healthy = view.read_bytes()
            # Flip a byte while preserving the original object length.
            view.write_bytes(bytes([healthy[0] ^ 1]) + healthy[1:])
            source.mutate("bank0", "add", {"name": "balance", "by": 1}, "while-corrupt")
            def reported():
                # Read through a separate file descriptor to keep the child's
                # shared file offset at the end on append.
                return view.name.encode() in os.pread(errors.fileno(), 65536, 0)
            until("warm collector reports changed old view", reported)
            n = len(list(global_dir.iterdir()))
            time.sleep(2.5)
            assert len(list(global_dir.iterdir())) == n and watcher.poll() is None
            view.write_bytes(healthy)
            until("same collector catches up", lambda: len(list(global_dir.iterdir())) > n)
            assert archive.run("status")["latest"]["positions"]["root"] > point["positions"]["root"]
            watcher.kill()
            watcher.wait()
            # Start another watch with a due full base and inspect its first announcement.
            rotated = subprocess.Popen(archive.argv("watch", "--endpoint", source.url(0),
                                       "--interval-ms", "1200", "--base-ms", "1"), stdout=output,
                                       stderr=errors, env=archive.env)
            watcher = rotated
            def named_output():
                lines = os.pread(output.fileno(), 131072, 0).splitlines()
                return next((r for line in lines if (r := json.loads(line))["point"]), None)
            named = until("watch confirmed its named base", named_output)
            assert (binding_dir / named["point"]).exists()
            return {"blocked": True, "resumed_same_process": True,
                    "interrupted_binding_backfilled": True, "announced_base_has_binding": True}
        finally:
            if watcher is not None:
                watcher.kill()
                watcher.wait()
            source.stop()


def incompatible_learner(source, binary, enabled, directory):
    # A fresh v1 peer would otherwise pass the compatibility and empty-dir
    # checks. Confirm the refusal precedes its learner entry and log transfer.
    candidate = Members(binary, directory, 4, enabled)
    candidate.env = source.env
    candidate.launch(3)
    try:
        until("uninitialized candidate serves status", lambda: candidate.api("/v1/status", member=3))
        members = source.peers()
        members["4"] = candidate.peers()["4"]
        old = source.api("/v1/admin/membership")["membership"]
        try:
            source.api("/v1/admin/membership", {"members": members})
        except RuntimeError as error:
            assert "node 4" in str(error) and "recovery protocol v2" in str(error), error
        else:
            raise AssertionError("the old learner was admitted")
        new = source.api("/v1/admin/membership")["membership"]
        assert old["nodes"] == new["nodes"] and old["log_id"] == new["log_id"]
    finally:
        candidate.stop()


def mixed_rollout(server, legacy, guest, root, recovery_v1=False):
    root.mkdir()
    source = Members(server, root / "source", 3)
    archive = Archive(server, root, source.env)
    shared = ["--backup-dir", archive.objects, "--keystore", archive.key, "--kek-file", archive.kek]
    enabled = [*shared, "--multi-group-recovery"]
    point = secrets.token_hex(16)
    initial = None
    try:
        if recovery_v1:
            # Establish the signed predecessor with the real v1 collector and
            # three v1 writers. Its sealed record lacks the fence attestation.
            source.binary, source.options = str(legacy), enabled
            source.start()
            source.create(0, guest)
            archive.binary = str(legacy)
            initial = archive.run("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16))
            archive.binary = str(server)
            refused = rejected(archive.argv("tick", "--endpoint", source.url(0)), archive.env, "v1 leader")
            assert "leader did not confirm recovery protocol v2" in refused, refused
            source.stop()
        source.binary, source.options = str(server), enabled
        source.launch(0)
        source.launch(1)
        source.binary, source.options = str(legacy), enabled if recovery_v1 else shared
        source.launch(2)
        source.binary, source.options = str(server), enabled
        for member in range(3):
            until("mixed member ready", lambda: source.api("/health/ready", member=member))
        if not recovery_v1:
            source.create(0, guest)
        if source.api("/v1/status")["leader"] == 3:
            source.api("/v1/admin/leadership", {"to": 1})
        until("updated leader", lambda: source.api("/v1/status")["leader"] in [1, 2])
        assert source.api("/v1/admin/recovery/probe", {})["recovery_protocol"] == 2
        for args in [["create", "--endpoint", source.url(0), "--point", point]] + (
                [["tick", "--endpoint", source.url(0)]] if recovery_v1 else []):
            detail = rejected(archive.argv(*args), archive.env, "capture on mixed fleet")
            assert "member 3" in detail and "--multi-group-recovery" in detail, detail
        assert source.api("/v1/admin/backup", {}, member=2)["backup_id"]
        put = source.mutate("bank0", "add", {"name": "balance", "by": 3}, "mixed-write", member=2)
        assert put["value"] == 3
        slots = [p for p in (archive.objects / "flower-recovery" / "v1" / "global").rglob("*") if p.is_file()]
        assert len(slots) == int(recovery_v1), slots
        old = source.children[2]
        old.kill()
        old.wait()
        source.launch(2)
        until("upgraded voter ready", lambda: source.api("/health/ready", member=2))
        proof = until("upgraded fleet attestation", lambda: source.api("/v1/admin/recovery/probe?attest_members=true", {}))
        assert proof["recovery_protocol"] == 2 and proof["members_attested"]
        if initial:
            assert archive.run("status")["latest"]["token"] == initial["token"]
            tick = archive.run("tick", "--endpoint", source.url(0))
            assert tick["positions"]["root"] > initial["positions"]["root"]
            incompatible_learner(source, legacy, enabled, root / "old-candidate")
        ready = until("new point after rollout", lambda: archive.run(
            "create", "--endpoint", source.url(0), "--point", point))
    finally:
        source.stop()
    assert archive.run("status")["latest"]["token"] == ready["token"]
    result = {"old_voter": 3, "refused_generation": True, "legacy_backup": True,
              "upgraded_generation": True}
    if initial:
        result.update(v1_leader_refused=True, v1_voter_refused_increment=True,
                      v1_record_readable=True, v1_learner_refused_before_log=True, first_upgraded_increment=tick["positions"],
                      v1_positions=initial["positions"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    parser.add_argument("--legacy-server", type=Path, help="exercise a voter predating distributed recovery")
    parser.add_argument("--v1-server", type=Path, help="exercise a recovery-enabled v1 writer and its existing signed archive")
    parser.add_argument("--mixed-only", action="store_true", help="run only the specified rolling upgrade scenarios")
    args = parser.parse_args()
    if args.mixed_only and not (args.legacy_server or args.v1_server):
        parser.error("--mixed-only requires --legacy-server or --v1-server")
    with tempfile.TemporaryDirectory(prefix="flower-coverage-") as tmp:
        server, guest = args.server.resolve(strict=True), args.guest.resolve(strict=True)
        result = {}
        if not args.mixed_only:
            result = exercise(server, guest, Path(tmp))
            result["warm_collector"] = warm_collector(server, guest, Path(tmp) / "warm")
        if args.legacy_server:
            result["mixed_rollout"] = mixed_rollout(server, args.legacy_server.resolve(strict=True),
                                                   guest, Path(tmp) / "rollout")
        if args.v1_server:
            result["v1_rollout"] = mixed_rollout(server, args.v1_server.resolve(strict=True),
                                                 guest, Path(tmp) / "v1-rollout", recovery_v1=True)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
