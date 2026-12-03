// Run each variant in a fresh directory, with the same keys, payloads and schedule.
import assert from "node:assert/strict";
import { percentiles, processStats } from "./stats.mjs";
import { readdir, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import {
  org,
  fixtureParcel,
  provision,
} from "../../../examples/sql-pagination/node.mjs";

const variant = process.argv[2];
assert.ok(["base", "unranked", "ranked"].includes(variant));
const sizes = (process.env.FLOWER_BENCH_SIZES || "201,2000")
  .split(",")
  .map(Number);
const repeats = Number(process.env.FLOWER_BENCH_REPEATS || 30);
assert.ok(sizes.every((n) => Number.isSafeInteger(n) && n >= 4 && n <= 10000),
  "four-writer fixtures require 4..10000 rows");
assert.ok(Number.isSafeInteger(repeats) && repeats > 0, "repeat count must be a positive integer");
const results = [];
async function disk(path) {
  const entries = await readdir(path, { withFileTypes: true });
  const bytes = await Promise.all(
    entries.map((e) =>
      e.isDirectory()
        ? disk(join(path, e.name))
        : stat(join(path, e.name)).then((x) => x.blocks * 512),
    ),
  );
  return bytes.reduce((a, b) => a + b, 0);
}
for (const size of sizes) {
  const n = await provision({ ranked: variant === "ranked", count: size });
  try {
    async function read(name = "reference") {
      const { data } = await n.call("query", {
        name,
        args: { driver: "Alice", org },
        credentials: n.tokens.Alice,
      });
      if (!data.ok) assert.fail(JSON.stringify(data).slice(0, 200));
      return data.value;
    }
    const before = await disk(n.data);
    for (const [workload, concurrency] of [
      ["payload", 1],
      ["move", 1],
      ["move", 4],
    ]) {
      const latencies = [];
      const start = processStats(n.pid);
      const begin = performance.now();
      for (let i = 0; i < repeats; i++) {
        await Promise.all(
          Array.from({ length: concurrency }, async (_, j) => {
            const id = 1 + j;
            const item = fixtureParcel(id);
            if (workload === "move") item.parcel.priority = i % 2 ? id : size;
            item.parcel.label = `Edit ${i}`;
            const t = performance.now();
            await n.update([item]);
            latencies.push(performance.now() - t);
          }),
        );
      }
      const elapsed = performance.now() - begin;
      const end = processStats(n.pid);
      results.push({
        variant,
        size,
        workload,
        concurrency,
        samples: latencies.length,
        writerMs: percentiles(latencies),
        writesPerSecond: Math.round((1000 * latencies.length) / elapsed),
        serverCpuMs: end.cpuMs - start.cpuMs,
        serverRssKiB: end.rssKiB,
        seedAllocatedBytes: before,
      });
    }
    // Ordinary bounded call, both cached and invalidated; bytes include JSON row output.
    for (const cache of ["hot", "invalidated"]) {
      const values = [];
      let bytes = 0;
      if (cache === "hot") assert.equal((await read()).length, size);
      for (let i = 0; i < repeats; i++) {
        if (cache === "invalidated") {
          const changed = fixtureParcel(1);
          changed.parcel.label = `Invalidate ${i}`;
          await n.update([changed]);
        }
        const start = performance.now();
        const value = await read();
        values.push(performance.now() - start);
        bytes = Buffer.byteLength(JSON.stringify(value));
        assert.equal(value.length, size);
      }
      results.push({
        variant,
        size,
        workload: "ordinary_query",
        cache,
        readMs: percentiles(values),
        rowPayloadBytes: bytes,
      });
    }
  } finally {
    await n.close();
  }
}
const json =
  JSON.stringify(
    {
      node: process.version,
      platform: process.platform,
      arch: process.arch,
      repeats,
      results,
    },
    null,
    2,
  ) + "\n";
if (process.env.FLOWER_BENCH_OUT)
  await writeFile(process.env.FLOWER_BENCH_OUT, json);
else console.log(json);
