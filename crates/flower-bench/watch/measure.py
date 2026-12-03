"""Measure the checked-out sender against the pinned base on identical inputs."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

here = Path(__file__).resolve().parent
repo = here.parents[2]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--base", required=True, help="effective integration commit")
args = parser.parse_args()
source = "crates/flower-server/src/json_patch.rs"
packages = tomllib.loads((repo / "Cargo.lock").read_text())["package"]
versions = {p["name"]: p["version"] for p in packages}

with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    manifest = f"""[package]
name = "flower-watch-measure"
version = "0.1.0"
edition = "2024"
[features]
count-allocations = []
candidate = ["serde_json/float_roundtrip", "serde_json/unbounded_depth"]
[dependencies]
serde = {{ version = "={versions['serde']}", features = ["derive"] }}
serde_json = {{ version = "={versions['serde_json']}", features = ["raw_value"] }}
libc = "={versions['libc']}"
flower-sdk = {{ path = {json.dumps(str(repo / 'crates/flower-sdk'))} }}
"""
    (root / "Cargo.toml").write_text(manifest)
    src = root / "src"
    src.mkdir()
    with (src / "baseline.rs").open("wb") as out:
        subprocess.run(["git", "show", f"{args.base}:{source}"], cwd=repo, stdout=out, check=True)
    shutil.copyfile(repo / source, src / "candidate.rs")
    shutil.copyfile(here / "measure.rs", src / "main.rs")
    shutil.copyfile(here / "allocations.rs", src / "allocations.rs")
    shutil.copyfile(repo / "Cargo.lock", root / "Cargo.lock")
    # Build each sender with its release parser. A separate allocator build
    # keeps the counting instrumentation out of the CPU measurements.
    for build in ([], ["candidate"]):
        for instrumentation in ([], ["count-allocations"]):
            features = build + instrumentation
            options = ["--features", ",".join(features)] if features else []
            subprocess.run(["cargo", "run", "--release", "--offline", "--quiet", *options], cwd=root, check=True)
