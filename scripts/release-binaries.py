#!/usr/bin/env python3
"""Package a native Flower build or checksum the complete release matrix."""

import argparse
import hashlib
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory


TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
    "aarch64-pc-windows-msvc",
)


def archive_name(tag, target):
    extension = "zip" if "windows" in target else "tar.gz"
    return f"flower-{tag}-{target}.{extension}"


def pack(tag, target, bin_dir, output):
    suffix = ".exe" if "windows" in target else ""
    server, bench = "cargo-flower" + suffix, "flower-bench" + suffix
    guest = Path("target/release-guest/wasm32-unknown-unknown/release/goblin_pizza.wasm")
    name = f"flower-{tag}-{target}"
    with TemporaryDirectory() as work:
        package = Path(work) / name
        package.mkdir()
        for binary in (server, bench):
            shutil.copyfile(bin_dir / binary, package / binary)
            (package / binary).chmod(0o755)
        shutil.copyfile(guest, package / guest.name)
        for file in ("LICENSE", "README.md"):
            shutil.copyfile(file, package / file)
        for fork in ("redb", "openraft"):
            directory = Path("vendor") / fork
            (package / directory).mkdir(parents=True)
            for notice in ("LICENSE-MIT", "LICENSE-APACHE"):
                shutil.copyfile(directory / notice, package / directory / notice)
        archive = shutil.make_archive(
            str(output / name), "zip" if suffix else "gztar", work, name,
            owner="root", group="root",
        )

    # Simulate a user without a Cargo workspace. The benchmark starts the
    # packaged server, deploys the included guest and audits the results.
    with TemporaryDirectory() as work:
        shutil.unpack_archive(archive, work, filter=None if suffix else "data")
        package = Path(work) / name
        subprocess.run([
            package / bench, "--preset", "smoke",
            "--server-binary", package / server, "--guest-wasm", package / guest.name,
            "--json", "smoke.json", "--html", "smoke.html",
        ], cwd=package, check=True, timeout=180)
    print(archive)


def checksums(tag, output):
    expected = {archive_name(tag, target) for target in TARGETS}
    actual = {file.name for file in output.iterdir()} - {"SHA256SUMS"}
    if expected != actual:
        raise ValueError(f"Missing: {sorted(expected - actual)}. Unexpected: {sorted(actual - expected)}.")
    lines = []
    for name in sorted(expected):
        with (output / name).open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        lines.append(f"{digest}  {name}\n")
    (output / "SHA256SUMS").write_text("".join(lines), encoding="ascii", newline="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="command")
    build = commands.add_parser("pack")
    for command in (build, commands.add_parser("checksums")):
        command.add_argument("tag")
        command.add_argument("--output", type=Path, default=Path("dist"))
    build.add_argument("target", choices=TARGETS)
    build.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    args = parser.parse_args()
    if not re.fullmatch(r"v[0-9][0-9A-Za-z.+-]*", args.tag):
        parser.error("Expected a vVERSION release tag")
    if args.command == "pack":
        pack(args.tag, args.target, args.bin_dir, args.output)
    else:
        checksums(args.tag, args.output)


if __name__ == "__main__":
    main()
