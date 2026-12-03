"""Measure thread CPU and wall time inside the live release server's watch refresh.

The source is HEAD of the specified checkout. The current harness deploys the
same guest for all runs. Use --archive to select the SDK. The current archive
exercises both senders' active diff path on the same small integer, text and
boolean fixture. Use the browser
test prerequisites and a Unix CLOCK_THREAD_CPUTIME_ID. Only the disposable
source copy and its executable contain the timing probes.
"""
import argparse
import csv
import json
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import tempfile

repo = Path(__file__).resolve().parents[3]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("checkout", type=Path)
parser.add_argument("--archive", type=Path)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()

# Both boundaries lie on the same synchronous evaluation-pool thread.
clock = """
                fn stamp() -> (std::time::Instant, u64) {
                    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
                    // SAFETY: ts is initialized, writable storage for one timespec.
                    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
                    assert_eq!(status, 0, "thread CPU clock unavailable");
                    (std::time::Instant::now(), ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64)
                }
                let begin = stamp();
"""
report = """
                let done = stamp();
                if name == "watch_rows" {
                    use std::io::Write;
                    let args = String::from_utf8(render(args).unwrap()).unwrap();
                    let mut out = std::fs::OpenOptions::new().create(true).append(true)
                        .open(std::env::var_os("FLOWER_STAGE_TRACE").unwrap()).unwrap();
                    writeln!(out, "{}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}",
                        args, query_done.1 - begin.1, render_done.1 - query_done.1, done.1 - render_done.1,
                        (query_done.0 - begin.0).as_nanos(), (render_done.0 - query_done.0).as_nanos(),
                        (done.0 - render_done.0).as_nanos()).unwrap();
                }
"""
with tempfile.TemporaryDirectory(prefix="flower-watch-stage-") as tmp:
    temp = Path(tmp)
    source = temp / "source"
    archive = temp / "source.tar"
    subprocess.run(["git", "archive", "HEAD", "-o", str(archive)], cwd=args.checkout, check=True)
    shutil.unpack_archive(archive, source)
    # Keep an ordinary release CLI in a shared Cargo target available to callers.
    cli_manifest = source / "crates/cargo-flower/Cargo.toml"
    original_bin = '[[bin]]\nname = "cargo-flower"'
    assert cli_manifest.read_text().count(original_bin) == 1
    cli_manifest.write_text(cli_manifest.read_text().replace(original_bin, '[[bin]]\nname = "flower-watch-stage"'))
    manifest = source / "crates/flower-server/Cargo.toml"
    manifest.write_text(manifest.read_text().replace("[dependencies]", '[dependencies]\nlibc = "0.2"', 1))
    watch = source / "crates/flower-server/src/watch.rs"
    text = watch.read_text()
    query = "                let (value, certificate) = view\n                    .query_certified(db,"
    assert text.count(query) == 1
    text = text.replace(query, clock + query)
    render = "                let value = render(&value).map_err(engine_error)?;"
    assert text.count(render) == 1
    text = text.replace(render, "                let query_done = stamp();\n" + render +
                        "\n                let render_done = stamp();")
    pattern = r"                (Some|Ok)\(Evaluation \{\n                    delta: (self\b.*?\.and_then\(\|previous\| delta\(previous, &value\)\)),"
    text, count = re.subn(pattern, lambda m: "                let delta = " + m[2] + ";\n" +
                          report + "                " + m[1] + "(Evaluation {\n                    delta,", text, flags=re.S)
    assert count == 1
    watch.write_text(text)
    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(Path(env.get("CARGO_TARGET_DIR", temp / "target")).resolve())
    # The disposable manifest adds only a direct edge to already locked libc.
    subprocess.run(["cargo", "build", "--release", "--offline", "-p", "cargo-flower"], env=env, cwd=source, check=True)
    cli = temp / "cli"
    shutil.copy2(Path(env["CARGO_TARGET_DIR"]) / "release/flower-watch-stage", cli)
    trace = temp / "timings.tsv"
    browser_results = temp / "browser.json"
    env.update(FLOWER_STAGE_TRACE=str(trace), FLOWER_TEST_CLI=str(cli),
               FLOWER_BENCH_OUTPUT=str(browser_results), FLOWER_BENCH_FILE="integration/live-delta-benchmark.mjs")
    env["FLOWER_BENCH_TRIALS"] = "1"
    env.pop("FLOWER_TEST_ARCHIVE", None)
    if args.archive:
        env["FLOWER_TEST_ARCHIVE"] = str(args.archive.resolve())
    subprocess.run(["bash", "sdk/typescript/integration/run.sh", "--watch-deltas"], cwd=repo, env=env, check=True)
    groups = {}
    with trace.open() as stream:
        for arg, *nanos in csv.reader(stream, delimiter="\t"):
            groups.setdefault(json.loads(arg)["parcel"], []).append([int(n) for n in nanos])
    # The browser runs each group serially with one fresh parcel. Mixed fan-out
    # has two browser result records and one shared server evaluation per write.
    browser = json.loads(browser_results.read_text())
    counts = {}
    for row in browser["results"]:
        label = (row["scenario"], row["mode"])
        counts[label] = counts.get(label, 0) + int(row["deltaEnabled"])
    warmups = browser["warmups"]
    rows = []
    for (scenario, mode), samples in zip(counts, groups.values(), strict=True):
        assert len(samples) == warmups + browser["iterations"], f"Unexpected rounds for {scenario}/{mode}"
        timings = [statistics.median(column) / 1000 for column in zip(*samples[warmups:], strict=True)]
        rows.append([scenario, mode, counts[(scenario, mode)], *[round(t, 2) for t in timings]])
    with args.output.open("w") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["scenario", "mode", "delta_subscribers", "query_cpu_us", "render_cpu_us", "diff_cpu_us",
                         "query_wall_us", "render_wall_us", "diff_wall_us"])
        writer.writerows(rows)
