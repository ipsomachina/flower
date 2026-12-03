// Merge independently collected release runs and print the single-subscriber
// comparison. Each cell is the median of the per-trial statistic.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";

const [, , basePath, candidatePath, outputPath] = process.argv;
if (!basePath || !candidatePath || !outputPath) {
  throw new Error("Usage: node compare-live.mjs base.json candidate.json output.json");
}
const [base, candidate] = await Promise.all(
  [basePath, candidatePath].map(async (path) => JSON.parse(await readFile(path, "utf8"))),
);
for (const key of ["browser", "guestWasmSha256", "trials", "iterations", "warmups", "rows"]) {
  assert.deepEqual(base[key], candidate[key], `Incomparable ${key}`);
}
for (const run of [base, candidate]) {
  for (const hash of ["guestWasmSha256", "serverBinarySha256", "archiveSha256"]) {
    assert.match(run[hash], /^[0-9a-f]{64}$/);
  }
  assert.equal(run.results.length, run.trials * 12);
  // The pinned browser SDK always requested full snapshots.
  for (const row of run.results) assert.equal(row.deltaEnabled, run === candidate && row.deltas);
  assert.equal(run.offlineCopyTimesMs.length, run.iterations);
}

const metrics = [
  "meanSseBytes",
  "callbackP50Ms",
  "callbackP95Ms",
  "replayRendererCpuMsPerFrame",
  "replaySampledAllocationBytesPerFrame",
];
console.log(["scenario", ...metrics.flatMap((m) => [`base_${m}`, `candidate_${m}`])].join("\t"));
for (const scenario of ["sparse", "reorder", "dense"]) {
  const values = metrics.flatMap((metric) =>
    [base, candidate].map((run) => {
      const rows = run.results.filter((r) => r.scenario === scenario && r.mode === "delta");
      assert.equal(new Set(rows.map((r) => r.trial)).size, run.trials);
      const sorted = rows.map((r) => r[metric]).sort((a, b) => a - b);
      const middle = Math.floor(sorted.length / 2);
      return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }),
  );
  console.log([scenario, ...values.map((v) => v.toFixed(3))].join("\t"));
}
await writeFile(outputPath, `${JSON.stringify({ base, candidate }, null, 2)}\n`);
