#!/usr/bin/env python3
"""Build equivalent release drivers and write alternating, per-pass observations as JSONL."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
BASE = "eac0596448e9284400c21ad27fc2dd9b8927d4a9"


def build(tree, target, binary, dest):
    command = [
        "cargo", "test", "--locked", "--release", "-p", "flower-engine", "--test",
        binary, "--no-run", "--message-format=json-render-diagnostics",
    ]
    completed = subprocess.run(command, cwd=tree, env={**os.environ, "CARGO_TARGET_DIR": str(target)},
                               check=True, stdout=subprocess.PIPE, text=True)
    records = map(json.loads, completed.stdout.splitlines())
    executable = next(r["executable"] for r in records
                      if r.get("executable") and r["target"]["name"] == binary)
    # Cargo can reuse an executable path for the next checkout.
    shutil.copy2(executable, dest)
    return dest


def measure(label, binary, case, count, index, details):
    completed = subprocess.run(
        [binary, case, "--exact", "--ignored", "--nocapture", "--test-threads=1"],
        check=True, stdout=subprocess.PIPE, text=True, timeout=600,
    )
    samples = [json.loads(line.split("ENTITY_BENCH ", 1)[1])
               for line in completed.stdout.splitlines() if "ENTITY_BENCH " in line]
    if len(samples) != count:
        raise ValueError(f"{binary} {case}: expected {count} observations, got {len(samples)}")
    print(f"Pass {index + 1}: {label} {case}, {count} workloads", flush=True)
    return [dict(build=label, run=index, **details[binary], **sample) for sample in samples]


def alternating(drivers, passes, details):
    samples = []
    for index in range(passes):
        for driver in drivers if index % 2 == 0 else reversed(drivers):
            samples.extend(measure(*driver, index, details))
    return samples


def save(path, samples):
    # Publish only complete runs. Preserve an earlier output if a driver fails.
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as output:
        for sample in samples:
            print(json.dumps(sample, separators=(",", ":")), file=output)
    os.replace(output.name, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--controls-out", type=Path,
                        help="Write seven alternating warm-read passes and one allocation pass.")
    parser.add_argument("--bulk-only", action="store_true",
                        help="Measure the warmed batch case and adjacent point-write control only.")
    parser.add_argument("--passes", type=int)
    parser.add_argument("--target", type=Path,
                        default=Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")),
                        help="Candidate Cargo target directory.")
    parser.add_argument("--base-target", type=Path,
                        help="Independent baseline target cache (default: TARGET/entity-baseline).")
    parser.add_argument("--binaries", type=Path, nargs=4, metavar=("BASE","CANDIDATE","GUARD","LAYOUT"),
                        help="Measure previously built optimized executables.")
    args = parser.parse_args()
    if args.passes is None:
        args.passes = 7 if args.bulk_only else 3
    if args.bulk_only and args.controls_out:
        parser.error("--controls-out is for the main matrix")
    if args.passes < 2:
        parser.error("Use at least two passes to estimate repeatability")
    if args.controls_out and args.controls_out.resolve() == args.out.resolve():
        parser.error("The primary matrix and controls require different output paths")
    with tempfile.TemporaryDirectory(prefix="flower-edit-bench-") as directory:
        tmp = Path(directory)
        details = {}
        if args.binaries:
            base, candidate, guard, layout = [p.resolve(strict=True) for p in args.binaries]
            executables = (base, candidate) if args.bulk_only else (base, candidate, guard, layout)
        else:
            revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
            dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT))
            tree = tmp / "baseline"
            subprocess.run(["git", "clone", "--quiet", "--shared", "--no-checkout", str(ROOT), str(tree)],
                           check=True)
            subprocess.run(["git", "checkout", "--quiet", "--detach", BASE], cwd=tree, check=True)
            tests = Path("crates/flower-engine/tests")
            shutil.copytree(ROOT/tests/"entity_bench", tree/tests/"entity_bench")
            shutil.copy2(ROOT/tests/"entity_edit_bench.rs", tree/tests)
            target = args.target.resolve()
            # Workspace crates have the same names/versions across trees. Cargo
            # can otherwise reuse the historical proc-macro for the candidate.
            base_target = (args.base_target or target / "entity-baseline").resolve()
            if base_target == target:
                parser.error("The baseline and candidate need independent build directories")
            base = build(tree, base_target, "entity_edit_bench", tmp/"base")
            candidate = build(ROOT, target, "entity_edit_bench", tmp/"candidate")
            executables = (base, candidate)
            if not args.bulk_only:
                guard = build(ROOT, target, "entity_guard_bench", tmp/"guard")
                layout = build(ROOT, target, "entity_layout_bench", tmp/"layout")
                executables += (guard, layout)
            for binary in executables:
                details[binary] = dict(engine_revision=BASE if binary == base else revision,
                                       driver_revision=revision, driver_tree_dirty=dirty)
        for binary in executables:
            with binary.open("rb") as stream:
                details.setdefault(binary, {})["binary_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        if args.bulk_only:
            case = "bulk_control::warm_bulk_control"
            save(args.out, alternating([("base", base, case, 2), ("candidate", candidate, case, 2)],
                                       args.passes, details))
            return
        matrix = [("base", base, "edit_cost", 24), ("candidate", candidate, "edit_cost", 24),
                  ("candidate", guard, "guarded_edit_cost", 8), ("layout", layout, "physical_layouts", 12)]
        samples = alternating(matrix, args.passes, details)
        if args.controls_out:
            warm = [("base", base, "warm_point_read_cost", 1),
                    ("candidate", candidate, "warm_point_read_cost", 1)]
            allocations = [("base", base, "allocation_cost", 8), ("candidate", candidate, "allocation_cost", 8),
                           ("candidate", guard, "allocation_cost", 3)]
            controls = alternating(warm, 7, details) + alternating(allocations, 1, details)
            save(args.controls_out, controls)
        save(args.out, samples)


if __name__ == "__main__":
    main()
