#!/usr/bin/env python3
"""Exercise restore/resume on a dedicated, small destination filesystem."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

from drill import Archive
from exercise import Members


def run(server, guest, volume):
    # The fixture writes real blocks. Never run it on a general-purpose disk.
    if not os.path.ismount(volume) or shutil.disk_usage(volume).total > 128 << 20:
        raise ValueError("--volume requires a dedicated mounted filesystem of at most 128 MiB")
    with tempfile.TemporaryDirectory(prefix="flower-enospc-") as source_tmp, \
         tempfile.TemporaryDirectory(dir=volume, prefix="flower-enospc-") as dest_tmp:
        root = Path(source_tmp)
        source = Members(server, root / "source", 1)
        dest = Members(server, Path(dest_tmp) / "replacement", 1, restored=True)
        archive = Archive(server, root, source.env)
        source.options += ["--multi-group-recovery", "--backup-dir", str(archive.objects),
                           "--keystore", str(archive.key), "--kek-file", str(archive.kek)]
        try:
            source.start()
            source.create(0, guest)
            source.mutate("bank0", "add", {"name": "balance", "by": 19}, "fund")
            archive.run("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16))
        finally:
            source.stop()
        shutil.rmtree(source.root)
        peers = root / "peers.json"
        peers.write_text(json.dumps(dest.peers()))
        plan = root / "point.plan"
        archive.run("plan", "--latest", "--peers", peers, "--out", plan)

        pad = Path(dest_tmp) / "fill"
        with pad.open("xb") as file:
            remaining = shutil.disk_usage(volume).free - (128 << 10)
            block = secrets.token_bytes(256 << 10)
            while remaining > 0:
                count = min(remaining, len(block))
                file.write(block[:count])
                remaining -= count
            file.flush()
            os.fsync(file.fileno())
        args = ["--plan", plan, "--member", "1", "--dir", dest.directory(0)]
        result = subprocess.run(archive.argv("restore", *args), capture_output=True,
                                text=True, env=archive.env, timeout=120)
        assert result.returncode and ("os error 28" in result.stderr or
                                      "no space left" in result.stderr.lower()), result.stderr
        assert not dest.directory(0).exists()
        pad.unlink()
        archive.run("resume", *args)
        try:
            dest.start()
            new = dest.mutate("bank0", "add", {"name": "balance", "by": 2}, "fresh")
            assert new["value"] == 21, new
            print(json.dumps({"failure": "ENOSPC", "published_on_failure": False,
                              "same_plan_resumed": True, "confirmed_value": new["value"]}))
        finally:
            dest.stop()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--volume", type=Path, required=True)
    cli.add_argument("--server", type=Path, required=True)
    cli.add_argument("--guest", type=Path, required=True)
    args = cli.parse_args()
    run(args.server.resolve(), args.guest.resolve(), args.volume.resolve())
