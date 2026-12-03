#!/usr/bin/env python3
"""Check that a full base cannot rewind a previously archived data group."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from drill import Archive
from exercise import Members


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    args = parser.parse_args()
    binary, guest = args.server.resolve(), args.guest.resolve()
    with tempfile.TemporaryDirectory(prefix="flower-volume-rollback-") as tmp:
        root = Path(tmp)
        source = Members(binary, root / "source", 1)
        archive = Archive(binary, root, source.env)
        source.options += ["--multi-group-recovery", "--backup-dir", str(archive.objects),
                           "--keystore", str(archive.key), "--kek-file", str(archive.kek)]
        endpoint = source.url(0)
        volume = source.directory(0) / "groups" / "g0"
        try:
            source.start()
            source.create(1, guest)
            source.mutate("bank0", "add", {"name": "balance", "by": 1}, "initial")
            archive.run("create", "--endpoint", endpoint, "--point", "1" * 32)
            source.stop()
            earlier = root / "earlier-voter"
            shutil.copytree(volume, earlier)
            source.start()
            for n in range(12):
                source.mutate("bank0", "add", {"name": "balance", "by": 1}, f"next-{n}")
            tip = archive.run("tick", "--endpoint", endpoint)
            source.stop()
            volume.rename(root / "latest-voter")
            earlier.rename(volume)
            source.start()
            assert source.query("bank0", "counter", "balance") == 1
            attempt = subprocess.run(archive.argv("create", "--endpoint", endpoint,
                                     "--point", "2" * 32), env=archive.env,
                                     capture_output=True, text=True, timeout=60)
            assert attempt.returncode and "g0" in attempt.stderr and "regressed" in attempt.stderr, (
                tip["positions"], attempt.stdout, attempt.stderr)
            assert archive.run("status")["latest"]["token"] == tip["token"]
            print(json.dumps({"archived": tip["positions"], "refusal": attempt.stderr.strip(),
                              "latest_preserved": True}))
        finally:
            source.stop()


if __name__ == "__main__":
    main()
