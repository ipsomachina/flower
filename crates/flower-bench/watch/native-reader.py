"""Measure identical live watch frames on one or two Flower checkouts."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

here = Path(__file__).resolve().parent


def build(checkout, directory, allocations):
    lock = checkout / "Cargo.lock"
    versions = {p["name"]: p["version"] for p in tomllib.loads(lock.read_text())["package"]}
    package = directory / "package"
    src = package / "src"
    src.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(here / "native-reader.rs", src / "main.rs")
    shutil.copyfile(here / "allocations.rs", src / "allocations.rs")
    shutil.copyfile(lock, package / "Cargo.lock")
    (package / "Cargo.toml").write_text(f"""[package]
name = "flower-watch-native-reader"
version = "0.1.0"
edition = "2024"
[features]
count-allocations = []
[dependencies]
flower-client = {{ path = {json.dumps(str(checkout / "crates/flower-client"))} }}
serde_json = "={versions['serde_json']}"
libc = "={versions['libc']}"
tokio = {{ version = "={versions['tokio']}", features = ["rt", "time"] }}
""")
    features = ["--features", "count-allocations"] if allocations else []
    output = subprocess.check_output(
        ["cargo", "build", "--release", "--offline", "--message-format=json", *features], cwd=package
    )
    executable = next(m["executable"] for line in output.splitlines()
                      if (m := json.loads(line)).get("executable"))
    binary = directory / ("allocations" if allocations else "cpu")
    shutil.copy2(executable, binary)
    return binary


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("checkout", type=Path)
parser.add_argument("candidate", type=Path, nargs="?")
args = parser.parse_args()
with tempfile.TemporaryDirectory() as work:
    cases = []
    for label, checkout in (("before", args.checkout), ("after", args.candidate)):
        if checkout:
            location = Path(work) / label
            cpu, allocs = (build(checkout.resolve(), location, flag) for flag in (False, True))
            cases.append((label, cpu, allocs))
    for trial in range(5):
        for label, cpu, _ in (cases if trial % 2 == 0 else reversed(cases)):
            print(f"{label} cpu trial {trial + 1}", flush=True)
            subprocess.run([cpu], check=True)
    for label, _, allocs in cases:
        print(f"{label} allocation pass", flush=True)
        subprocess.run([allocs], check=True)
