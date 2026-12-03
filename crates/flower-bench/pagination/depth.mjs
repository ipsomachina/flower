// The scan control uses Flower's ordinary SQL evaluator and then slices its
// materialized result at the client. The engine benchmark isolates index work.
import assert from "node:assert/strict";
import { percentiles } from "./stats.mjs";
import { writeFile } from "node:fs/promises";
import { provision, org } from "../../../examples/sql-pagination/node.mjs";
const repeats = Number(process.env.FLOWER_BENCH_REPEATS || 30);
const size = Number(process.env.FLOWER_BENCH_ROWS || 2000);
assert.ok(Number.isSafeInteger(repeats) && repeats > 0, "repeat count must be a positive integer");
assert.ok(
  Number.isSafeInteger(size) && size >= 0 && size <= 10000,
  "fixture row count must be in 0..10000",
);
const rowsPerPage = 25;
const n = await provision({ count: size });
const result = [];
const args = { driver: "Alice", org };
const request = {
  name: "route",
  credentials: n.tokens.Alice,
  args,
};
const pages = Math.max(1, Math.ceil(size / rowsPerPage));
const depth = [...new Set([1, Math.max(1, Math.floor(pages / 2)), pages])];
const diagnostic = { "x-flower-page-explain": "1" };
try {
  const oracle = await n.call("query", { ...request, name: "reference" });
  assert.equal(oracle.status, 200);
  assert.equal(oracle.data.value.length, size);
  const pos = new Map();
  let cursor;
  for (let i = 1; i <= depth.at(-1); i++) {
    if (depth.includes(i)) pos.set(i, cursor);
    const p = await n.call("page", {
      ...request,
      mode: "moving",
      page_size: rowsPerPage,
      ...(cursor && { cursor }),
    });
    assert.equal(p.status, 200, JSON.stringify(p.data));
    assert.equal(p.data.done, i === pages);
    cursor = p.data.cursor;
  }
  for (const page of depth) {
    for (const mode of ["numbered", "moving", "scan"]) {
      const samples = [];
      let details, bytes, producedBytes;
      for (let i = 0; i < repeats; i++) {
        const start = performance.now();
        const r =
          mode === "scan"
            ? await n.call("query", { ...request, name: "reference" })
            : await n.call(
                "page",
                {
                  ...request,
                  mode,
                  page_size: rowsPerPage,
                  ...(mode === "numbered" ? { page } : pos.get(page) && { cursor: pos.get(page) }),
                },
                true,
                diagnostic,
              );
        if (r.status !== 200)
          assert.fail(`HTTP ${r.status}: ${JSON.stringify(r.data).slice(0, 200)}`);
        const rows =
          mode === "scan"
            ? r.data.value.slice((page - 1) * rowsPerPage, page * rowsPerPage)
            : r.data.rows;
        samples.push(performance.now() - start);
        assert.deepEqual(
          rows,
          oracle.data.value.slice((page - 1) * rowsPerPage, page * rowsPerPage),
        );
        details = r.data.diagnostics;
        bytes = Buffer.byteLength(JSON.stringify(r.data));
        producedBytes = Buffer.byteLength(JSON.stringify(rows));
      }
      result.push({
        mode,
        page,
        samples: repeats,
        latencyMs: percentiles(samples),
        jsonBytes: bytes,
        producedBytes,
        ...(details && { details }),
      });
    }
  }
  const json = JSON.stringify({ size, rowsPerPage, result }, null, 2) + "\n";
  if (process.env.FLOWER_BENCH_OUT) await writeFile(process.env.FLOWER_BENCH_OUT, json);
  else console.log(json);
} finally {
  await n.close();
}
