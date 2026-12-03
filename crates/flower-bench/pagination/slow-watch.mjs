// The SDK reads through real HTTP/2 streams. Pausing an individual reader
// with a small receive window exercises flow control without blocking writers.
import assert from "node:assert/strict";
import { percentiles, processStats } from "./stats.mjs";
import { writeFile } from "node:fs/promises";
import http2 from "node:http2";
import { setTimeout as sleep } from "node:timers/promises";
import { createClient } from "../../../sdk/typescript/dist/index.js";
import {
  fixtureParcel,
  org,
  provision,
} from "../../../examples/sql-pagination/node.mjs";

const rows = 2000,
  alice = 200,
  samples = Number(process.env.FLOWER_BENCH_REPEATS ?? 80);
assert.ok(Number.isSafeInteger(samples) && samples > 0, "sample count must be a positive integer");
const labelBytes = 8192,
  receiveWindow = 16384;
const layouts = [
  [],
  [{ driver: "Alice", page: 1, slow: true }],
  [{ driver: "Karim", page: 1, slow: true }],
  [
    { driver: "Alice", page: 1, slow: true },
    { driver: "Alice", page: 1, slow: true },
    { driver: "Alice", page: 1, slow: true },
    { driver: "Alice", page: 1, slow: false },
  ],
  [
    { driver: "Alice", page: 1, slow: true },
    { driver: "Alice", page: 2, slow: true },
    { driver: "Karim", page: 1, slow: false },
    { driver: "Karim", page: 2, slow: false },
  ],
];
function deadline(p, label, timeout = 15000) {
  let timer;
  return Promise.race([
    p,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(label)), timeout);
      timer.unref();
    }),
  ]).finally(() => clearTimeout(timer));
}
function reader(node, layout) {
  let gate,
    opens = 0,
    wire = 0,
    live = 0,
    offline = 0,
    peakBuffered = 0,
    lane;
  let latest,
    waiter = Promise.withResolvers();
  const session = http2.connect(node.endpoint, {
    settings: { initialWindowSize: receiveWindow, enablePush: false },
  });
  const fetch = async (url, init) => {
    ++opens;
    const stream = session.request({
      ":method": "POST",
      ":path": new URL(url).pathname,
      "content-type": "application/json",
    });
    lane = stream;
    const headers = new Promise((resolve, reject) => {
      stream.once("response", resolve);
      stream.once("error", reject);
    });
    const cancel = () => stream.close(http2.constants.NGHTTP2_CANCEL);
    init.signal.addEventListener("abort", cancel, { once: true });
    stream.once("close", () =>
      init.signal.removeEventListener("abort", cancel),
    );
    stream.end(init.body);
    const h = await headers,
      iterator = stream[Symbol.asyncIterator]();
    return new Response(
      new ReadableStream(
        {
          async pull(controller) {
            try {
              if (gate) await gate.promise;
              const part = await iterator.next();
              if (gate) await gate.promise;
              if (part.done) {
                controller.close();
                return;
              }
              wire += part.value.byteLength;
              controller.enqueue(part.value);
            } catch (e) {
              controller.error(e);
            }
          },
          cancel,
        },
        { highWaterMark: 0 },
      ),
      { status: h[":status"], headers: { "content-type": h["content-type"] } },
    );
  };
  const client = createClient({
    endpoint: node.endpoint,
    db: "dispatch",
    module: "parcels",
    credentials: () => node.tokens[layout.driver],
    fetch,
  });
  const watch = client.watchPage(
    "route",
    { driver: layout.driver, org },
    { page: layout.page, pageSize: 25 },
    (state) => {
      if (state.status === "live") {
        latest = {
          page: state.value,
          at: performance.timeOrigin + performance.now(),
        };
        live++;
        const prev = waiter;
        waiter = Promise.withResolvers();
        prev.resolve();
      } else if (state.status === "offline") offline++;
      else if (state.status === "error" || state.status === "denied")
        waiter.reject(new Error(state.error.message));
    },
  );
  return {
    async until(rev = 0) {
      while (!latest || latest.page.revision < BigInt(rev))
        await deadline(waiter.promise, "page convergence timeout");
      return latest;
    },
    pause() {
      gate = Promise.withResolvers();
    },
    resume() {
      const old = gate;
      gate = undefined;
      old?.resolve();
    },
    reset() {
      wire = 0;
      live = 0;
    },
    sample() {
      peakBuffered = Math.max(peakBuffered, lane?.readableLength ?? 0);
    },
    stats() {
      return {
        ...layout,
        deliveredStates: live,
        opens,
        offline,
        receivedSseBytes: wire,
        peakNodeReadableBytes: peakBuffered,
      };
    },
    close() {
      this.resume();
      watch.cancel();
      session.destroy();
    },
  };
}
const results = [];
for (const layout of layouts) {
  const node = await provision({ count: 0, trace: true });
  const screens = [];
  try {
    for (let i = 1; i <= rows; i += 32)
      await node.update(
        Array.from({ length: Math.min(32, rows - i + 1) }, (_, j) =>
          fixtureParcel(i + j, i + j <= alice ? "Alice" : "Karim"),
        ),
      );
    const beforeScreens = processStats(node.pid);
    for (const entry of layout) screens.push(reader(node, entry));
    await Promise.all(screens.map((s) => s.until()));
    for (let i = 0; i < screens.length; i++) {
      screens[i].reset();
      if (layout[i].slow) screens[i].pause();
    }
    const evals = async () =>
      JSON.parse((await node.operator(["metrics"])).stdout).queries
        .watch_evaluations;
    const evaluations = await evals();
    const before = processStats(node.pid);
    let peakRss = before.rssKiB,
      peakClient = process.memoryUsage().rss;
    const writes = [];
    let receipt;
    const started = performance.now();
    const prefix = (i) => String(i).padStart(6, "0");
    for (let i = 0; i < samples; i++) {
      const label = prefix(i).padEnd(
        labelBytes,
        String.fromCharCode(65 + (i % 26)),
      );
      const batch = [1, 26, 201, 226].map((id) => {
        const item = fixtureParcel(id, id <= alice ? "Alice" : "Karim");
        item.parcel.label = label;
        return item;
      });
      const t = performance.now();
      receipt = await node.update(batch);
      writes.push(performance.now() - t);
      if (i % 8 === 7) {
        peakRss = Math.max(peakRss, processStats(node.pid).rssKiB);
        peakClient = Math.max(peakClient, process.memoryUsage().rss);
        for (const screen of screens) screen.sample();
      }
    }
    const burstMs = performance.now() - started;
    const { revision } = receipt;
    const beforeResume = screens.map((s) => s.stats());
    for (const state of beforeResume)
      if (state.slow) assert.equal(state.deliveredStates, 0, "paused stream applied an update");
    const resumedAt = performance.now();
    for (const s of screens) s.resume();
    const last = await Promise.all(screens.map((s) => s.until(revision)));
    const resumedMs = performance.now() - resumedAt;
    for (let i = 0; i < last.length; i++) {
      const { page } = last[i];
      assert.equal(page.revision, BigInt(revision));
      assert.equal(
        page.total,
        layout[i].driver === "Alice" ? alice : rows - alice,
      );
      assert.equal(page.page, layout[i].page);
      assert.ok(page.rows[0].label.startsWith(prefix(samples - 1)));
    }
    const commit = await node.appliedAt(receipt);
    const end = processStats(node.pid);
    const cell = {
      screens: layout.length,
      writerLatencyMs: percentiles(writes),
      writesPerSecond: +((1000 * samples) / burstMs).toFixed(2),
      serverCpuMs: Math.round(end.cpuMs - before.cpuMs),
      rssBeforeScreensKiB: beforeScreens.rssKiB,
      rssAfterOpenKiB: before.rssKiB,
      serverPeakSampleRssKiB: peakRss,
      peakClientProcessRssBytes: peakClient,
      sharedRefreshEvaluations: (await evals()) - evaluations,
      allScreensConvergedAfterResumeMs: +resumedMs.toFixed(3),
      clients: screens.map((s, i) => ({
        ...s.stats(),
        statesWhilePaused: beforeResume[i].deliveredStates,
        lastCommitToSdkMs: +(last[i].at - commit).toFixed(3),
      })),
    };
    results.push(cell);
  } finally {
    for (const s of screens) s.close();
    await node.close();
  }
  await sleep(50);
}
const report =
  JSON.stringify(
    {
      platform: process.platform,
      arch: process.arch,
      node: process.version,
      rows,
      alice,
      karim: rows - alice,
      sort: "priority ASC, id ASC",
      pageSize: 25,
      commitsPerCell: samples,
      projectedLabelBytesPerEditedRow: labelBytes,
      editedRowsPerCommit: 4,
      http2StreamReceiveWindowBytes: receiveWindow,
      results,
    },
    null,
    2,
  ) + "\n";
if (process.env.FLOWER_BENCH_OUT)
  await writeFile(process.env.FLOWER_BENCH_OUT, report);
else console.log(report);
