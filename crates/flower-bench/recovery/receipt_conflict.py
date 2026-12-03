#!/usr/bin/env python3
"""A retained key on two source coordinators must never advance coverage."""
import argparse
import json
from pathlib import Path
import secrets
import tempfile

from drill import Archive, owners, rejected
from exercise import Members, until


def execute(server, guest, root):
    source = Members(server, root / "source", 3)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    try:
        source.start()
        source.create(3, guest)
        source.mutate("bank0", "add", {"name": "balance", "by": 100}, "deposit")
        key = "retry-after-moving-first"
        first = source.transfer(key, 3)
        assert not first.get("duplicate") and first["value"] == [97, 3], first
        # The existing live coordinator binds an ordinary key to its own
        # group. The new first owner has never seen the old coordinator's key.
        source.api("/v1/admin/partitions", {"operation": "move", "partition": "bank0",
                   "group": "g2", "op": "move-bank0"})
        until("first database on its new owner", lambda: owners(source).get("bank0") == ("g2", 2))
        online = ["--endpoint", source.url(0)]
        point = archive.run("create", *online, "--point", secrets.token_hex(16))
        second = source.transfer(key, 3)
        assert not second.get("duplicate") and second["value"] == [94, 6], second
        refusal = rejected(archive.argv("tick", *online), source.env, "two distinct receipt outcomes")
        assert "caller key identifies two retained outcomes" in refusal, refusal
        status = archive.run("status")
        assert status["admissible"] == [point["token"]], status
        return {"source_replies": [first["value"], second["value"]],
                "publication_refused": True, "certified_slots": len(status["admissible"])}
    finally:
        source.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-duplicate-coordinators-") as directory:
        print(json.dumps(execute(args.server.resolve(strict=True), args.guest.resolve(strict=True),
                                 Path(directory))))


if __name__ == "__main__":
    main()
