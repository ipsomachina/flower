import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";
import { watchWire } from "./live-delta-wire.mjs";

const iterations = 20;
const warmups = 4;
const trials = Number(process.env.FLOWER_BENCH_TRIALS ?? 3);
assert.ok(Number.isInteger(trials) && trials > 0);
const modes = { snapshots: [false], delta: [true], mixed: [false, true] };

function quantile(values, q) {
  const sorted = values.toSorted((a, b) => a - b);
  return sorted[Math.ceil(sorted.length * q) - 1];
}

async function evaluations() {
  const response = await fetch(new URL("/v1/metrics", process.env.FLOWER_ENDPOINT), {
    headers: { authorization: `Bearer ${process.env.FLOWER_TEST_METRICS_TOKEN}` },
  });
  assert.equal(response.status, 200);
  return (await response.json()).queries.watch_evaluations;
}

// Browser realm. The transparent stream forwards the original Uint8Array
// chunks. Timing in onSnapshot precedes assertions and application work.
async function connect({ parcel, token, options }) {
  const { createClient } = await import("/sdk/index.js");
  const base = { db: "sdk", module: "routes", credentials: () => token };
  const writer = createClient({ ...base, endpoint: location.origin });
  const slots = [];
  const originalClone = globalThis.structuredClone;
  let copies = 0;
  globalThis.structuredClone = (...args) => {
    copies++;
    return originalClone(...args);
  };
  async function assign(driver) {
    const reply = await writer.mutate("assign", { parcel, driver });
    if (!reply.ok) throw new Error(reply.error.message);
  }
  await assign("original");
  let subscriptions = [];
  for (const [i, deltas] of options.entries()) {
    const slot = { first: undefined, last: undefined, next: Promise.withResolvers() };
    slots.push(slot);
    const client = createClient({
      ...base,
      endpoint: `${location.origin}/slot${i}`,
      async fetch(url, init) {
        const response = await fetch(url, init);
        if (!response.ok) return response;
        return new Response(
          response.body.pipeThrough(
            new TransformStream({
              transform(chunk, controller) {
                const now = performance.now();
                slot.first ??= now;
                slot.last = now;
                controller.enqueue(chunk);
              },
            }),
          ),
          { headers: response.headers, status: response.status },
        );
      },
    });
    subscriptions.push(
      client.watch(
        "watch_rows",
        { parcel },
        {
          deltas,
          onSnapshot(snapshot) {
            slot.next.resolve({
              callback: performance.now(),
              firstChunk: slot.first,
              lastChunk: slot.last,
              value: snapshot.value,
            });
          },
          onError(error) {
            slot.next.reject(new Error(error.message));
          },
        },
      ),
    );
    const first = await slot.next.promise;
    if (first.value.length !== 1024) throw new Error("Missing initial rows");
  }
  window.step = async (driver) => {
    for (const slot of slots) {
      slot.next = Promise.withResolvers();
      slot.first = undefined;
    }
    const before = copies;
    const start = performance.now();
    const [replies] = await Promise.all([
      Promise.all(slots.map((s) => s.next.promise)),
      assign(driver),
    ]);
    return replies.map(({ callback, firstChunk, lastChunk, value }) => {
      // Check the completed result after timestamping entry to the callback.
      if (value.length !== 1024) throw new Error("Missing updated rows");
      for (const index of [0, 512, 1023]) {
        const expectedId = driver === "reorder" ? 1023 - index : index;
        const delivered = driver === "dense" || (driver === "sparse" && index === 512);
        if (value[index].id !== expectedId || value[index].delivered !== delivered) {
          throw new Error("Unexpected row in the updated result");
        }
      }
      return {
        callback: callback - start,
        firstToLastChunk: lastChunk - firstChunk,
        lastChunkToCallback: callback - lastChunk,
        // Across all subscriptions in this commit.
        copies: copies - before,
      };
    });
  };
  window.cancelLive = () => {
    for (const s of subscriptions) s.cancel();
    subscriptions = [];
    globalThis.structuredClone = originalClone;
  };
}

// Replay the captured complete SSE frames on an open connection. Bootstrap and
// UTF-8 encoding happen outside measurement. The installed receiver still runs
// its real byte parser, JSON validation, reconstruction and observer delivery.
async function prepareReplay({ frames, deltas }) {
  const { createClient } = await import("/sdk/index.js");
  const encoder = new TextEncoder();
  const bytes = frames.map((text) => encoder.encode(text));
  let controller;
  const body = new ReadableStream({
    start(c) {
      controller = c;
    },
  });
  const client = createClient({
    endpoint: location.origin,
    db: "sdk",
    module: "routes",
    fetch: async () => new Response(body, { headers: { "content-type": "text/event-stream" } }),
  });
  let next = Promise.withResolvers();
  const watch = client.watch(
    "watch_rows",
    { parcel: "replay" },
    {
      deltas,
      onSnapshot: () => next.resolve(),
      onError: (e) => next.reject(new Error(e.message)),
    },
  );
  controller.enqueue(bytes[0]);
  await next.promise;
  window.replay = async () => {
    for (let i = 1; i < bytes.length; i++) {
      next = Promise.withResolvers();
      controller.enqueue(bytes[i]);
      await next.promise;
    }
  };
  window.stopReplay = () => {
    watch.cancel();
    delete window.replay;
    delete window.stopReplay;
  };
}

async function replayCost(page, cdp, frames, deltas) {
  const args = { frames: frames.map((f) => f.text), deltas };
  const count = frames.length - 1;
  async function cpu() {
    const { metrics } = await cdp.send("Performance.getMetrics");
    return metrics.find((m) => m.name === "TaskDuration").value * 1_000;
  }
  await page.evaluate(prepareReplay, args);
  const before = await cpu();
  await page.evaluate(() => window.replay());
  const cpuMs = ((await cpu()) - before) / count;
  await page.evaluate(() => window.stopReplay());
  await page.evaluate(prepareReplay, args);
  await cdp.send("HeapProfiler.startSampling", {
    samplingInterval: 4096,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
  await page.evaluate(() => window.replay());
  const { profile } = await cdp.send("HeapProfiler.stopSampling");
  await page.evaluate(() => window.stopReplay());
  return {
    replayRendererCpuMsPerFrame: cpuMs,
    replaySampledAllocationBytesPerFrame:
      profile.samples.reduce((sum, s) => sum + s.size, 0) / count,
  };
}

// Browser realm. Observe explicit copies during confirmed IndexedDB delivery.
// The storage engine's internal structured serialization is outside this probe.
async function offlineCopies({ parcel, token, warmups, iterations }) {
  const { createClient } = await import("/sdk/index.js");
  const app = createClient({
    endpoint: location.origin,
    db: "sdk",
    module: "routes",
    credentials: () => token,
  });
  let next = Promise.withResolvers();
  const sub = app.watchOffline(
    "watch_rows",
    { parcel },
    {
      scope: { account: "benchmark" },
      version: "1",
      deltas: true,
      onState(view) {
        if (view.kind === "confirmed") next.resolve(view.snapshot.value);
      },
      onError: (error) => next.reject(new Error(error.message)),
      onStorageError: (error) => next.reject(error),
    },
  );
  const clone = globalThis.structuredClone;
  const times = [];
  const updates = [];
  try {
    await next.promise;
    globalThis.structuredClone = (value, ...args) => {
      if (typeof value?.revision !== "bigint" || value.value?.length !== 1024)
        return clone(value, ...args);
      const start = performance.now();
      const result = clone(value, ...args);
      times.push(performance.now() - start);
      return result;
    };
    for (let i = 0; i < warmups + iterations; i++) {
      const sparse = i % 2 === 0;
      next = Promise.withResolvers();
      const reply = await app.mutate("assign", { parcel, driver: sparse ? "sparse" : "original" });
      if (!reply.ok) throw new Error(reply.error.message);
      const rows = await next.promise;
      if (rows.length !== 1024 || rows[512].delivered !== sparse)
        throw new Error("Unexpected offline confirmation");
      const sample = times.splice(0);
      if (i >= warmups) updates.push(sample);
    }
    return updates;
  } finally {
    sub.cancel();
    globalThis.structuredClone = clone;
  }
}

test(
  "release Flower and installed browser SDK live-watch benchmark",
  { timeout: 600_000 },
  async (t) => {
    const wire = watchWire(true);
    const endpoint = process.env.FLOWER_ENDPOINT;
    const proxy = await harness(
      t,
      { "": endpoint, "/slot0": endpoint, "/slot1": endpoint },
      undefined,
      wire.observe,
    );
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const results = [];
    const cases = ["sparse", "reorder", "dense"].flatMap((scenario) =>
      Object.entries(modes).map(([mode, options]) => ({ scenario, mode, options })),
    );
    for (let trial = 1; trial <= trials; trial++) {
      for (const { scenario, mode, options } of trial % 2 ? cases : cases.toReversed()) {
        const page = await browser.newPage();
        await page.goto(proxy.url);
        const cdp = await page.context().newCDPSession(page);
        await cdp.send("Performance.enable", { timeDomain: "threadTicks" });
        const firstStream = wire.streams.length;
        await page.evaluate(connect, {
          parcel: randomUUID(),
          token: JSON.parse(process.env.FLOWER_ROUTE_TOKENS).dispatcher,
          options,
        });
        const streams = wire.streams.slice(firstStream);
        assert.equal(streams.length, options.length);
        const events = [];
        let startEvaluations;
        let peakUsed = 0;
        for (let i = 0; i < warmups + iterations; i++) {
          if (i === warmups) {
            await cdp.send("HeapProfiler.collectGarbage");
            startEvaluations = await evaluations();
          }
          const sample = await page.evaluate(
            (driver) => window.step(driver),
            i % 2 ? "original" : scenario,
          );
          if (i >= warmups) {
            events.push(sample);
            peakUsed = Math.max(peakUsed, (await cdp.send("Runtime.getHeapUsage")).usedSize);
          }
        }
        const reevaluations = (await evaluations()) - startEvaluations;
        assert.equal(reevaluations, iterations, "The hub should evaluate once per changed result");
        await cdp.send("HeapProfiler.collectGarbage");
        const steadyUsed = (await cdp.send("Runtime.getHeapUsage")).usedSize;
        await page.evaluate(() => window.cancelLive());
        for (const [i, stream] of streams.entries()) {
          assert.equal(stream.frames.length, 1 + warmups + iterations);
          const frames = stream.frames.slice(1 + warmups);
          const kinds = Object.fromEntries(
            ["snapshot", "patch"].map((kind) => [
              kind,
              frames.filter((frame) => frame.kind === kind).length,
            ]),
          );
          const requested = options[i];
          const active = stream.deltas;
          assert.equal(typeof active, "boolean");
          if (!requested) assert.equal(active, false);
          assert.equal(kinds.patch, active && scenario === "sparse" ? iterations : 0);
          assert.equal(kinds.snapshot + kinds.patch, iterations);
          const samples = events.map((e) => e[i]);
          const cost = await replayCost(page, cdp, stream.frames, options[i]);
          const row = {
            trial,
            scenario,
            mode,
            deltaEnabled: active,
            deltas: requested,
            reevaluations,
            ...kinds,
            meanSseBytes: frames.reduce((sum, f) => sum + f.bytes, 0) / iterations,
            callbackP50Ms: quantile(
              samples.map((s) => s.callback),
              0.5,
            ),
            callbackP95Ms: quantile(
              samples.map((s) => s.callback),
              0.95,
            ),
            chunkSpanP50Ms: quantile(
              samples.map((s) => s.firstToLastChunk),
              0.5,
            ),
            lastChunkToCallbackP50Ms: quantile(
              samples.map((s) => s.lastChunkToCallback),
              0.5,
            ),
            fullCloneCallsPerCommit: samples.reduce((sum, s) => sum + s.copies, 0) / iterations,
            peakSampledUsedHeapBytes: peakUsed,
            steadyUsedHeapBytes: steadyUsed,
            ...cost,
          };
          results.push(row);
          t.diagnostic(JSON.stringify(row));
        }
        await page.close();
        wire.streams.length = 0;
      }
    }
    if (process.env.FLOWER_BENCH_OUTPUT) {
      let copyTimes;
      if (!process.env.FLOWER_STAGE_TRACE) {
        const page = await browser.newPage();
        await page.goto(proxy.url);
        copyTimes = await page.evaluate(offlineCopies, {
          parcel: randomUUID(),
          token: JSON.parse(process.env.FLOWER_ROUTE_TOKENS).dispatcher,
          warmups,
          iterations,
        });
        const [stream] = wire.streams;
        const kinds = stream.frames.map((frame) => frame.kind);
        assert.deepEqual(kinds, [
          "snapshot",
          ...Array(warmups + iterations).fill(stream.deltas ? "patch" : "snapshot"),
        ]);
        await page.close();
      }
      await writeFile(
        process.env.FLOWER_BENCH_OUTPUT,
        `${JSON.stringify(
          {
            browser: browser.version(),
            archiveSha256: process.env.FLOWER_TEST_ARCHIVE_SHA,
            serverBinarySha256: process.env.FLOWER_TEST_CLI_SHA,
            guestWasmSha256: process.env.FLOWER_TEST_GUEST_SHA,
            trials,
            iterations,
            warmups,
            rows: 1024,
            offlineCopyTimesMs: copyTimes,
            results,
          },
          null,
          2,
        )}\n`,
      );
    }
  },
);
