#!/usr/bin/env python3
"""Source-loss drill. Requires a recovery-enabled cargo-flower and external_transactions.wasm."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import socket
from pathlib import Path
import secrets
import subprocess
import shutil
import tempfile
import time

from exercise import CLOCK, Members, bytes_below, command, until


class Archive:
    def __init__(self, binary, root, env, backup_url=None):
        self.binary = str(binary)
        self.root = root
        self.env = env
        self.generation = secrets.token_hex(16)
        self.kek = root / "archive.kek"
        self.key = root / "archive.keys"
        self.objects = root / "objects"
        self.kek.write_bytes(secrets.token_bytes(32))
        self.store_args = ["--backup-url", backup_url] if backup_url else ["--backup-dir", self.objects]
        if not backup_url:
            self.objects.mkdir()

    def argv(self, *args):
        return [self.binary, "recovery", *self.store_args, "--keystore", self.key,
                "--kek-file", self.kek, "--generation", self.generation, *args]

    def run(self, *args):
        raw = command(self.argv(*args), self.env)
        return json.loads(raw) if raw.strip() else None

    def measure(self, *args):
        """RSS and logical scratch high-water sampled during one offline command."""
        from exercise import process_sample
        peak_rss = peak_tmp = peak_stage = peak_total = 0
        dest = Path(args[args.index("--dir")+1]) if "--dir" in args else None
        stage = dest.parent/f".{dest.name}.flower-restore" if dest else None
        with tempfile.TemporaryDirectory(dir=self.root, prefix="cli-tmp-") as tmp:
            env = dict(self.env, TMPDIR=tmp, TMP=tmp, TEMP=tmp)
            with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as error:
                proc = subprocess.Popen(self.argv(*args), env=env, stdin=subprocess.DEVNULL,
                                        stdout=output, stderr=error)
                try:
                    deadline = CLOCK() + 180
                    while proc.poll() is None:
                        if CLOCK() > deadline:
                            raise TimeoutError(f"{args[0]} timed out")
                        try:
                            peak_rss = max(peak_rss, process_sample([proc.pid]).get("rss_bytes", 0))
                            scratch = bytes_below(Path(tmp))
                            staging = bytes_below(stage) if stage and stage.exists() else 0
                            peak_tmp = max(peak_tmp, scratch)
                            peak_stage = max(peak_stage, staging)
                            peak_total = max(peak_total, scratch+staging)
                        except (FileNotFoundError, ProcessLookupError, OSError):
                            # Scratch can vanish during a final successful rename.
                            pass
                        time.sleep(.025)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
                if proc.returncode:
                    error.seek(0)
                    raise RuntimeError(f"{args[0]} exited {proc.returncode}: {error.read()[-2000:]!r}")
                output.seek(0)
                data = output.read()
        return dict(sampled_peak_rss_bytes=peak_rss, sampled_temporary_bytes=peak_tmp,
                    sampled_destination_staging_bytes=peak_stage, sampled_scratch_plus_stage_bytes=peak_total,
                    result=json.loads(data) if data else None)



def rejected(argv, env, why):
    result = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0, f"{why} was accepted"
    assert result.stderr.strip(), f"{why} lacked a diagnostic"
    return result.stderr.strip()


def open_port(port):
    with socket.create_connection(("127.0.0.1", port), timeout=.5):
        return True


def owners(cluster):
    res = cluster.api("/v1/admin/partitions")
    return {p["name"]: (p["owner"], p["epoch"]) for p in res["partitions"]
            if p["status"] == "active" and not p.get("movement")}


def target_token(result):
    return result["token"]


def verify_bank(cluster, expected, member=0):
    balances = [cluster.query(f"bank{i}", "counter", "balance", member) for i in range(2)]
    assert balances == expected, (balances, expected)


def validate_docs(cluster, deleted):
    for i in range(3):
        work = cluster.query("bank0", "words.pending", "victim", i)
        if deleted:
            assert work is None, work
        else:
            assert work["input"] == {"text": "retain this exact text"}, work
        assert cluster.query("bank1", "words.pending", "legitimate", i)["input"] == {
            "text": "audited entry"
        }


def client_history(cluster):
    retry = [cluster.binary, "retry", "--endpoint", cluster.url(0), "--db", "bank0"]
    scoped = command([*retry, "id", "--intent", "must-stay-in-old-history"], cluster.env).strip()
    session = json.loads(command([*retry, "open", "--module", "bank"], cluster.env))["session"]
    session_id = command([*retry, "session-id", "--module", "bank", "--session", session,
                          "--sequence", "1"], cluster.env).strip()
    assert scoped.startswith("f1:") and session_id.startswith("f2:")
    return [scoped, session_id], sync_history(cluster)


def sync_history(cluster):
    histories = {}
    for g, member in [("root", 0), ("g0", 0), ("g1", 1)]:
        batch = cluster.api(f"/v1/sync?group={g}&since=0&limit=1", member=member, binary=True)
        helper = Path(cluster.binary).parent / "examples" / "recovery_history"
        histories[g] = int(subprocess.check_output([helper], input=batch, timeout=15))
        assert histories[g] != 0
    return histories


def assert_history_changed(cluster, source_history):
    identities, old = source_history
    restored = sync_history(cluster)
    assert all(restored[g] != history for g, history in old.items())
    for key in identities:
        try:
            cluster.mutate("bank0", "add", {"name": "forbidden", "by": 1}, key)
        except RuntimeError as err:
            assert "wrong_history" in str(err), err
        else:
            raise AssertionError("an old scoped identity was accepted")
    assert cluster.query("bank0", "counter", "forbidden") == 0
    return restored


def bootstrap_target(args, archive, root, name, selection, failed_at, expected,
                     deleted, original_owners, source_history):
    destination = Members(args.server, root / name, 3, restored=True)
    peers = root / f"{name}-peers.json"
    peers.write_text(json.dumps(destination.peers()))
    plan = root / f"{name}-plan.json"
    start = CLOCK()
    archive.run("plan", *selection, "--peers", peers, "--out", plan)
    planned = CLOCK()
    archive.run("verify", "--plan", plan)
    verified = CLOCK()
    assert all(not destination.directory(i).exists() for i in range(3))
    def install(i):
        return archive.run("restore", "--plan", plan, "--member", str(i+1),
                           "--dir", destination.directory(i))
    # Interrupt the procedure after the first member is installed.
    # An explicit repeat must recover that very same plan.
    install(0)
    if name == "named":
        # Crash member 1 while the remaining members have yet to activate.
        destination.launch(0)
        try:
            until("first member bound its Raft port",
                  lambda: open_port(destination.raft[0]), 8)
            try:
                destination.api("/v1/query", {"db": "bank0", "module": "bank",
                                "name": "counter", "args": "balance"})
            except (OSError, RuntimeError, http.client.HTTPException):
                pass
            else:
                raise AssertionError("traffic opened on the only replacement member")
        finally:
            destination.stop()
        foreign = root / "foreign"
        foreign.mkdir()
        (foreign / "owner").write_bytes(b"keep")
        rejected(archive.argv("restore", "--plan", plan, "--member", "1", "--dir", foreign),
                 archive.env, "foreign destination")
        assert list(foreign.iterdir()) == [foreign / "owner"] and (foreign / "owner").read_bytes() == b"keep"
        saved = archive.kek.read_bytes()
        archive.kek.write_bytes(secrets.token_bytes(32))
        try:
            rejected(archive.argv("verify", "--plan", plan), archive.env, "wrong key")
        finally:
            archive.kek.write_bytes(saved)
    install(0)
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(install, (1, 2)))
    installed = CLOCK()
    try:
        destination.start()
        ready = CLOCK()
        for i in range(3):
            verify_bank(destination, expected, i)
        restored_histories = assert_history_changed(destination, source_history)
        assert owners(destination) == original_owners
        assert destination.query("rootdb", "counter", "root-row") == 11
        if name != "named":
            validate_docs(destination, deleted)
            duplicate = destination.transfer("lost-reply", 17)
            assert duplicate["value"] == expected and duplicate.get("duplicate") is True
            verify_bank(destination, expected)
        fresh = destination.transfer("after-restore", 3)
        assert fresh["value"] == [expected[0] - 3, expected[1] + 3] and not fresh.get("duplicate")
        first = CLOCK()
        destination.stop()
        destination.start()
        verify_bank(destination, fresh["value"])
        # Group 1 has voters 2/3 only. Removing member 1 leaves both groups quorate.
        offline = destination.children.pop(0)
        offline.kill()
        offline.wait()
        new = until("new transfer after member loss", lambda: destination.transfer("while-down", 2, 1))
        assert new["value"] == [expected[0] - 5, expected[1] + 5]
        destination.launch(0)
        def caught_up():
            return all(destination.query(f"bank{i}", "counter", "balance") == value
                       for i, value in enumerate(new["value"]))
        until("returning member public reads", caught_up)
        return dict(plan_seconds=planned-start, verify_seconds=verified-planned,
                    install_seconds=installed-verified, bootstrap_seconds=ready-installed,
                    restore_to_first_transfer_seconds=first-start, source_loss_to_first_transfer_seconds=first-failed_at,
                    restored_balance=expected, sync_incarnations=restored_histories, retained_bytes=bytes_below(archive.objects))
    finally:
        destination.stop()


def drill(args, root):
    source = Members(args.server, root / "source", 3)
    archive = Archive(args.server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", str(archive.objects),
                       "--keystore", str(archive.key), "--kek-file", str(archive.kek)]
    named, second = secrets.token_hex(16), secrets.token_hex(16)
    try:
        source.start()
        source.create(2, args.guest)
        command([str(args.server), "deploy", "--endpoint", source.url(0), "--db", "rootdb",
                 "--module", "bank", "--wasm", args.guest], source.env)
        source.mutate("rootdb", "add", {"name": "root-row", "by": 11}, "unpartitioned-root")
        source.mutate("bank0", "add", {"name": "balance", "by": 100}, "deposit")
        source.mutate("bank0", "put", {"id": "victim", "text": "retain this exact text"}, "victim")
        source_history = client_history(source)
        locations = owners(source)
        first = ("create", "--endpoint", source.url(0), "--point", named)
        with ThreadPoolExecutor(2) as pool:
            responses = list(pool.map(lambda _: archive.run(*first), range(2)))
        assert target_token(responses[0]) == target_token(responses[1])
        assert target_token(archive.run(*first)) == target_token(responses[0])
        if args.named_only:
            assert source.transfer("unarchived", 1)["value"] == [99, 1]
        else:
            lost = source.transfer_lost_reply("lost-reply", 17)
            assert lost["value"] == [83, 17]
            until("lost reply has committed once", lambda: source.query("bank0", "counter", "balance") == 83)
            verify_bank(source, [83, 17])
            source.mutate("bank1", "put", {"id": "legitimate", "text": "audited entry"}, "legitimate")
            predelete = archive.run("tick", "--endpoint", source.url(0), "--clock-error-ms", "1")
            # Two observations of an unchanged vector bound a real UTC plateau.
            time.sleep(.10)
            other = archive.run("tick", "--endpoint", source.url(0), "--clock-error-ms", "1")
            assert predelete["positions"] == other["positions"]
            utc_target = (predelete["observed_ms"][1] + other["observed_ms"][0]) // 2
            before = target_token(other)
            deletion = source.mutate("bank0", "remove", "victim", "accidental-delete")
            deleting_position = f"g0@{deletion['position']}"
            after = target_token(archive.run("tick", "--endpoint", source.url(0)))
            assert before != after, (before, after)
            source.api("/v1/admin/partitions", {"operation": "move", "partition": "bank1",
                       "group": "g0", "op": "move-bank1"})
            until("bank1 ownership transfer", lambda: owners(source).get("bank1") == ("g0", 2))
            moved = target_token(archive.run("tick", "--endpoint", source.url(0)))
            moved_locations = owners(source)
            archive.run("create", "--endpoint", source.url(0), "--point", second)
            # One subsequent acknowledged transfer is deliberately outside every
            # requested cut. No archive collector is running during this mutation.
            assert source.transfer("unarchived", 1)["value"] == [82, 18]
        failed_at = CLOCK()
    finally:
        source.stop()
    # Even an accidental attempt to borrow a live database or a Raft log fails.
    shutil.rmtree(source.root)
    archive.run("list")
    archive.run("status")
    results = {}
    if not args.named_only:
        peers = root / "date-peers.json"
        peers.write_text(json.dumps({str(i+1): f"127.0.0.1:{port}"
                                    for i, port in enumerate(source.raft)}))
        date = archive.run("plan", "--peers", peers, "--out", root/"date-plan",
                           "--at-ms", str(utc_target))
        assert date["resolved"]["positions"] == predelete["positions"]
        rejected(archive.argv("plan", "--peers", peers, "--out", root/"ambiguous-plan",
                              "--at-ms", "0"), archive.env, "uncertified UTC date")
        rejected(archive.argv("plan", "--peers", peers, "--out", root/"missing-plan",
                              "--token", "missing"), archive.env, "unavailable exact token")
        assert not (root/"ambiguous-plan").exists() and not (root/"missing-plan").exists()
        results["civil_time"] = dict(utc_ms=utc_target, resolved_positions=date["resolved"]["positions"])
    targets = [("named", ["--point", named], [100, 0], False, locations)]
    if not args.named_only:
        targets.extend([
            ("before-delete", ["--token", after, "--before", deleting_position], [83, 17], False, locations),
            ("after-delete", ["--token", after, "--through", deleting_position], [83, 17], True, locations),
            ("after-move", ["--token", moved], [83, 17], True, moved_locations)])
    for name, selection, expected, deleted, placement in targets:
        results[name] = bootstrap_target(args, archive, root, name, selection, failed_at,
                                         expected, deleted, placement, source_history)
        print(f"{name} passed", flush=True)
        if args.out:
            args.out.write_text(json.dumps(results, indent=2) + "\n")
    for group in source_history[1]:
        ids = [r["sync_incarnations"][group] for r in results.values() if "sync_incarnations" in r]
        assert len(set(ids)) == len(ids), f"independent operations reused {group} history"
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--named-only", action="store_true", help="exercise only named-point recovery")
    args = parser.parse_args()
    args.server, args.guest = args.server.resolve(strict=True), args.guest.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="flower-drill-") as tmp:
        result = drill(args, Path(tmp))
    report = json.dumps(result, indent=2)
    if args.out:
        args.out.write_text(report + "\n")
    print(report)


if __name__ == "__main__":
    main()
