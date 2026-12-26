#!/usr/bin/env python3
"""Exercise the release archives with stand-ins for the native binaries."""

from contextlib import chdir
import hashlib
from importlib import import_module
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


release = import_module("release-binaries")
TAG = "v1.2.3-rc.4"


class ReleaseTests(unittest.TestCase):
    def test_packages_and_smokes_extracted_contents(self):
        with TemporaryDirectory() as work, chdir(work):
            guest = Path("target/release-guest/wasm32-unknown-unknown/release/goblin_pizza.wasm")
            files = [guest, Path("LICENSE"), Path("README.md")]
            for fork in ("redb", "openraft"):
                for notice in ("LICENSE-APACHE", "LICENSE-MIT"):
                    files.append(Path("vendor") / fork / notice)
            for file in files:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(b"fixture")
            output = Path("dist")
            for target in release.TARGETS:
                suffix = ".exe" if "windows" in target else ""
                server, bench = "cargo-flower" + suffix, "flower-bench" + suffix
                for binary in (server, bench):
                    Path(binary).write_bytes(binary.encode())

                def smoke(command, *, cwd, check, timeout):
                    self.assertTrue(check)
                    self.assertEqual(command[0], cwd / bench)
                    self.assertEqual(command[command.index("--server-binary") + 1], cwd / server)
                    self.assertEqual(command[command.index("--guest-wasm") + 1], cwd / guest.name)
                    for binary in (server, bench):
                        self.assertEqual((cwd / binary).read_bytes(), binary.encode())
                        if not suffix:
                            self.assertTrue(os.access(cwd / binary, os.X_OK))
                    for file in [guest.name, *files[1:]]:
                        self.assertEqual((cwd / file).read_bytes(), b"fixture")

                with patch("subprocess.run", side_effect=smoke) as run:
                    release.pack(TAG, target, Path.cwd(), output)
                    run.assert_called_once()

            release.checksums(TAG, output)
            lines = (output / "SHA256SUMS").read_text().splitlines()
            self.assertEqual(len(lines), 6)
            for line in lines:
                digest, name = line.split("  ")
                self.assertEqual(digest, hashlib.sha256((output / name).read_bytes()).hexdigest())

    def test_checksums_require_the_exact_matrix(self):
        with TemporaryDirectory() as work:
            output = Path(work)
            (output / "unexpected").touch()
            with self.assertRaisesRegex(ValueError, "Missing.*Unexpected.*unexpected"):
                release.checksums(TAG, output)
            self.assertFalse((output / "SHA256SUMS").exists())


if __name__ == "__main__":
    unittest.main()
