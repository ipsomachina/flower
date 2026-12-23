#!/usr/bin/env python3
"""Compare release record layouts or engine operations using independent build caches."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from measure import ROOT, alternating, build, save


def engine_digest(tree):
    digest = hashlib.sha256()
    for path in sorted((tree / "crates/flower-engine/src").rglob("*.rs")):
        data = path.read_bytes()
        digest.update(f"{path.relative_to(tree)}\0{len(data)}\0".encode())
        digest.update(data)
    return digest.hexdigest()


def checkout(directory, revision):
    subprocess.run(
        ["git", "clone", "--quiet", "--shared", "--no-checkout", str(ROOT), str(directory)],
        check=True,
    )
    subprocess.run(["git", "checkout", "--quiet", "--detach", revision], cwd=directory, check=True)


def snapshot_candidate(directory, revision):
    checkout(directory, revision)
    changed = subprocess.check_output(["git", "diff", "--name-only", "-z", "HEAD"], cwd=ROOT)
    untracked = subprocess.check_output(["git", "ls-files", "-o", "--exclude-standard", "-z"], cwd=ROOT)
    for name in set((changed + untracked).split(b"\0")) - {b""}:
        path = Path(os.fsdecode(name))
        original, copy = ROOT / path, directory / path
        if original.exists() or original.is_symlink():
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.unlink(missing_ok=True)
            shutil.copy2(original, copy, follow_symlinks=False)
        else:
            copy.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--bulk-only", action="store_true", help="Compare the ordinary 32-row batch and adjacent point-write controls.")
    modes.add_argument("--guard-only", action="store_true", help="Compare authorized reads, scoped saves, receipt replay and allocations.")
    modes.add_argument("--cpu-only", action="store_true", help="Run the longer in-memory batch/point-write control.")
    parser.add_argument("--base", required=True, help="Compare against a revision supporting the selected operation or layout.")
    parser.add_argument("--cpu-out", type=Path, help="Also write the in-memory control from the same binaries.")
    parser.add_argument("--target", type=Path, default=Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")))
    parser.add_argument("--base-target", type=Path)
    parser.add_argument("--pairs", type=int, default=7, help="Alternating pairs per operation control.")
    parser.add_argument("--disk-passes", type=int, default=3)
    args = parser.parse_args()
    target = args.target.resolve()
    old_target = (args.base_target or target / "base-envelope").resolve()
    if old_target == target or min(args.pairs, args.disk_passes) < 2:
        parser.error("Use separate build caches and at least two passes")
    if args.cpu_out and (args.cpu_only or args.guard_only or args.cpu_out.resolve() == args.out.resolve()):
        parser.error("--cpu-out needs a separate file and a disk or layout comparison")
    baseline = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", args.base + "^{commit}"], cwd=ROOT, text=True,
    ).strip()
    labels = ("base", "candidate")
    with tempfile.TemporaryDirectory(prefix="flower-envelopes-") as directory:
        tmp = Path(directory)
        old, candidate = tmp / "base", tmp / "candidate"
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT))
        checkout(old, baseline)
        snapshot_candidate(candidate, revision)
        tests = Path("crates/flower-engine/tests")
        # Only the test drivers are overlaid. The previous codec stays untouched.
        shutil.copytree(candidate / tests / "entity_bench", old / tests / "entity_bench", dirs_exist_ok=True)
        for name in ("entity_edit_bench.rs", "entity_layout_bench.rs", "entity_guard_bench.rs"):
            shutil.copy2(candidate / tests / name, old / tests / name)
        drivers = {}
        details = {}
        for label, src, cache, rev in ((labels[0], old, old_target, baseline), (labels[1], candidate, target, revision)):
            codec = src / "crates/flower-engine/src/storage/codec.rs"
            codec_hash = hashlib.sha256(codec.read_bytes()).hexdigest()
            source_hash = engine_digest(src)
            binaries = [("guard", "entity_guard_bench")] if args.guard_only else [("bulk", "entity_edit_bench")]
            if not (args.bulk_only or args.cpu_only or args.guard_only):
                binaries.append(("layout", "entity_layout_bench"))
            for kind, test in binaries:
                exe = build(src, cache, test, tmp / f"{label}-{kind}")
                drivers[label, kind] = exe
                with exe.open("rb") as binary:
                    digest = hashlib.file_digest(binary, "sha256").hexdigest()
                details[exe] = dict(engine_revision=rev, driver_revision=revision, driver_tree_dirty=dirty,
                                    engine_source_sha256=source_hash, codec_sha256=codec_hash, binary_sha256=digest)
        def pair(kind, case, count):
            return [(label, drivers[label, kind], case, count) for label in labels]
        if args.guard_only:
            samples = []
            for case, count in (("scoped_edit_cost", 2), ("warm_versioned_reads", 1), ("allocation_cost", 3)):
                samples += alternating(pair("guard", case, count), args.pairs, details)
            save(args.out, samples)
            return
        memory = pair("bulk", "bulk_control::memory_bulk_control", 2)
        if args.cpu_only:
            save(args.out, alternating(memory, args.pairs, details))
            return
        if args.bulk_only:
            case = pair("bulk", "bulk_control::warm_bulk_control", 2)
            save(args.out, alternating(case, args.pairs, details))
            if args.cpu_out:
                save(args.cpu_out, alternating(memory, args.pairs, details))
            return
        samples = alternating(pair("layout", "envelope::header_widths", 1), 1, details)
        disk = pair("layout", "envelope::native_disk", 1)
        disk.append(("reference", drivers["candidate", "layout"], "envelope::dedicated_disk", 1))
        samples += alternating(disk, args.disk_passes, details)
        for case, regime in (("warm_bulk_control", "ordinary"), ("late_revision_bulk_control", "full-width")):
            runs = alternating(pair("bulk", "bulk_control::" + case, 2), args.pairs, details)
            samples.extend(dict(regime=regime, **r) for r in runs)
        save(args.out, samples)
        if args.cpu_out:
            save(args.cpu_out, alternating(memory, args.pairs, details))


if __name__ == "__main__":
    main()
