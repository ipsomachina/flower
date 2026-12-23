// Sample actual production threads while bounded queries run without watches or cursors.
// Run on macOS with the same CLI and guest used for the timing comparison.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import {
  org,
  fixtureParcel,
  provision,
} from "../../../examples/sql-pagination/node.mjs";

const variant = process.argv[2];
assert.ok(["base", "unranked", "ranked"].includes(variant));
const n = await provision({ ranked: variant === "ranked", count: 2000 });
const tmp = await mkdtemp(join(tmpdir(), "flower-sample-"));
try {
  const file = join(tmp, "process.txt");
  const sampled = promisify(execFile)("sample", [
    String(n.pid),
    "4",
    "1",
    "-file",
    file,
  ]);
  const start = performance.now();
  let calls = 0;
  while (performance.now() - start < 4800) {
    const row = fixtureParcel(1);
    row.parcel.label = `Edit ${calls}`;
    await n.update([row]);
    await Promise.all(
      Array.from({ length: 4 }, async () => {
        const body = {
          credentials: n.tokens.Alice,
          args: { org, driver: "Alice" },
        };
        if (variant === "ranked") {
          const reply = await n.call("page", {
            ...body,
            name: "route",
            mode: "numbered",
            page: 40,
            page_size: 25,
          });
          assert.equal(reply.data.rows.length, 25);
        } else {
          const reply = await n.call("query", { ...body, name: "reference" });
          assert.equal(reply.data.value.length, 2000);
        }
      }),
    );
    calls += 4;
  }
  await sampled;
  const text = await readFile(file, "utf8");
  const lines = text.split("\n");
  const rankFrames = lines.filter((x) =>
    /flower_engine.*(?:storage(?:::|4)rank|execute_page)|storage4rank\d|execute_page/.test(
      x,
    ),
  ).length;
  const sqlFrames = lines.filter((x) =>
    /flower_sql|flower_engine.*host.*sql/.test(x),
  ).length;
  const json =
    JSON.stringify(
      {
        variant,
        durationSeconds: 4,
        intervalMs: 1,
        calls,
        sqlSymbolLines: sqlFrames,
        rankedSymbolLines: rankFrames,
        workload:
          variant === "ranked"
            ? "four numbered pages per projected-field update"
            : "four bounded SQL queries per projected-field update; zero watches",
        representativeSqlFrames: lines
          .filter((x) => /flower_sql|flower_engine.*host.*sql/.test(x))
          .slice(0, 8)
          .map((x) => x.replace(/\s*\(in cargo-flower\).*$/, "").trim()),
      },
      null,
      2,
    ) + "\n";
  if (process.env.FLOWER_BENCH_OUT)
    await writeFile(process.env.FLOWER_BENCH_OUT, json);
  else console.log(json);
} finally {
  await n.close();
  await rm(tmp, { recursive: true, force: true });
}
