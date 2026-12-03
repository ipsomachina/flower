// One release node per case. Every writer submits exactly the same 32-row
// transaction. Vary only the count and equality of the numbered watches.
import assert from "node:assert/strict";
import { percentiles, processStats } from "./stats.mjs";
import { writeFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { fixtureParcel, org, provision } from "../../../examples/sql-pagination/node.mjs";

const samples = Number(process.env.FLOWER_FANOUT_SAMPLES ?? 30);
assert.ok(Number.isSafeInteger(samples) && samples > 0, "sample count must be a positive integer");
const pageSize = 25;
const partitions = 32;
const count = pageSize * partitions;
const results = [];

async function counters(node) {
  const metrics = JSON.parse((await node.operator(["metrics"])).stdout);
  const { watch_evaluations: evaluated, watch_reserved_bytes: reserved } = metrics.queries;
  assert.ok(Number.isSafeInteger(reserved), "release CLI includes page reservation metrics");
  return { evaluated, reserved };
}

async function open(node, number) {
  const controller = new AbortController();
  const response = await fetch(node.endpoint + "/v1/watch-page", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      db: "dispatch",
      module: "parcels",
      name: "route",
      args: { org, driver: "Alice" },
      credentials: node.tokens.Alice,
      mode: "numbered",
      page_size: pageSize,
      page: number,
      deltas: true,
      watch_envelope: 2,
    }),
    signal: controller.signal,
  });
  if (!response.ok) return { error: await response.json(), status: response.status };
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  async function next() {
    // All clients are drained before the next write, so this measures fan-out
    // without conflating it with reconnection or slow-client shedding.
    const timeout = setTimeout(() => controller.abort(), 10000).unref();
    try {
      for (;;) {
        const boundary = pending.indexOf("\n\n");
        if (boundary < 0) {
          const { value, done } = await reader.read();
          assert.ok(!done, "subscription ended before delivery");
          pending += decoder.decode(value, { stream: true });
          continue;
        }
        const frame = pending.slice(0, boundary + 2);
        pending = pending.slice(boundary + 2);
        const data = frame.split("\n").find((line) => line.startsWith("data: "));
        if (!data) continue;
        assert.ok(!frame.includes("event: error"), frame);
        return { revision: JSON.parse(data.slice(6)).revision, bytes: Buffer.byteLength(frame) };
      }
    } finally {
      clearTimeout(timeout);
    }
  }
  await next();
  return { next, close: () => controller.abort() };
}

for (const [subscribers, sharing] of [
  [0, "none"],
  [1, "same"],
  [8, "same"],
  [32, "same"],
  [8, "distinct"],
  [32, "distinct"],
]) {
  const node = await provision({ count });
  const streams = [];
  try {
    const baseline = processStats(node.pid);
    const openStart = performance.now();
    for (let i = 0; i < subscribers; i++) {
      const stream = await open(node, sharing === "distinct" ? i + 1 : 1);
      assert.equal(stream.error, undefined);
      streams.push(stream);
    }
    const openMs = performance.now() - openStart;
    async function run(round) {
      const batch = Array.from({ length: partitions }, (_, k) => {
        const change = fixtureParcel(1 + k * pageSize);
        change.parcel.label = `Round ${round}`;
        return change;
      });
      const { revision } = await node.update(batch);
      const frames = await Promise.all(streams.map((stream) => stream.next()));
      assert.ok(frames.every((frame) => frame.revision === revision));
      return frames.reduce((sum, frame) => sum + frame.bytes, 0);
    }
    for (let i = -4; i < 0; i++) await run(i);
    const start = await counters(node);
    const before = processStats(node.pid);
    const elapsed = [];
    let bytes = 0;
    for (let i = 0; i < samples; i++) {
      const t = performance.now();
      bytes += await run(i);
      elapsed.push(performance.now() - t);
    }
    const after = processStats(node.pid);
    const end = await counters(node);
    const evaluations = end.evaluated - start.evaluated;
    const expected = sharing === "same" ? 1 : subscribers;
    assert.equal(evaluations, samples * expected);
    const stats = percentiles(elapsed);
    const result = {
      subscribers,
      sharing,
      samples,
      refreshEvaluations: evaluations,
      frameCount: samples * subscribers,
      frameBytes: bytes,
      reservedBytes: end.reserved,
      openMs: +openMs.toFixed(2),
      rssBeforeOpenKiB: baseline.rssKiB,
      rssAfterWarmupKiB: before.rssKiB,
      rssAfterTrialKiB: after.rssKiB,
      serverCpuMs: Math.round(after.cpuMs - before.cpuMs),
      writeAndDeliveryP50Ms: stats.p50,
      writeAndDeliveryP95Ms: stats.p95,
      writeAndDeliveryP99Ms: stats.p99,
    };
    if (subscribers === 32 && sharing === "same") {
      for (let i = 0; i < 40; i++) {
        const next = await open(node, 1);
        if (next.error) {
          assert.equal(next.status, 503);
          assert.equal(next.error.code, "overloaded");
          result.subscribersAtRefusal = streams.length;
          result.reservedBytesAtRefusal = (await counters(node)).reserved;
          assert.ok(result.reservedBytesAtRefusal <= 64 * 1024 * 1024);
          break;
        }
        streams.push(next);
      }
      assert.ok(result.subscribersAtRefusal);
    }
    results.push(result);
  } finally {
    for (const stream of streams) stream.close();
    await sleep(20);
    await node.close();
  }
}
const json =
  JSON.stringify(
    {
      node: process.version,
      platform: process.platform,
      arch: process.arch,
      count,
      pageSize,
      rowsPerWrite: partitions,
      results,
    },
    null,
    2,
  ) + "\n";
if (process.env.FLOWER_BENCH_OUT) await writeFile(process.env.FLOWER_BENCH_OUT, json);
else console.log(json);
