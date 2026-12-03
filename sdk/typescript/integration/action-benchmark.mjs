// Run through integration/run.sh with FLOWER_BENCH_FILE=$PWD/integration/action-benchmark.mjs.
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

function percentile(values, fraction) {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.ceil(sorted.length * fraction) - 1];
}
function instrument() {
  window.cost = { rows: 0, reads: 0, bulk: 0, completed: [] };
  const { cost } = window;
  for (const prototype of [IDBObjectStore.prototype, IDBIndex.prototype]) {
    for (const name of ["get", "getKey", "getAll", "getAllKeys", "openCursor", "openKeyCursor"]) {
      const original = prototype[name];
      prototype[name] = function (...args) {
        const req = original.apply(this, args);
        if ((this.objectStore?.name ?? this.name) !== "records") return req;
        cost.reads++;
        req.addEventListener("success", () => {
          const v = req.result;
          cost.rows += name.startsWith("getAll") ? v.length : Number(v !== undefined && v !== null);
          if (name.startsWith("getAll") && args[1] === undefined) cost.bulk++;
        });
        return req;
      };
    }
  }
  const put = IDBObjectStore.prototype.put;
  IDBObjectStore.prototype.put = function (value, ...rest) {
    const req = put.call(this, value, ...rest);
    if (this.name === "records" && value?.data?.status === "confirmed")
      this.transaction.addEventListener(
        "complete",
        () => cost.completed.push(performance.timeOrigin + performance.now()),
        { once: true },
      );
    return req;
  };
}
async function configure(page, url, token, scope) {
  await page.goto(url);
  return page.evaluate(
    async ({ token, scope }) => {
      const start = performance.now();
      const { createActionQueue } = await import("/sdk/actions.js");
      window.q = createActionQueue({
        endpoint: location.origin,
        module: "routes",
        db: "sdk",
        contract: "routes-v1",
        session: () => ({ account: "alice", organization: scope, credentials: token }),
      });
      window.q.pause();
      const { items } = await window.q.page({ limit: 16 });
      return { ms: performance.now() - start, read: window.cost.rows, count: items.length };
    },
    { token, scope },
  );
}

test(
  "two Chromium tabs drain installed actions against Flower",
  { timeout: 1_800_000 },
  async (t) => {
    const proxy = await harness(t);
    const profiles = await mkdtemp(join(tmpdir(), "flower-actions-bench-"));
    let context;
    t.after(async () => {
      await context?.close();
      await rm(profiles, { recursive: true, force: true });
    });
    async function openProfile(path) {
      context = await chromium.launchPersistentContext(path, {
        executablePath: process.env.CHROME_BIN,
      });
      await context.addInitScript(instrument);
      return context.newPage();
    }
    const tokens = JSON.parse(process.env.FLOWER_ROUTE_TOKENS);
    const { createClient } = await import(process.env.FLOWER_TEST_ENTRY);
    const dispatch = createClient({
      endpoint: process.env.FLOWER_ENDPOINT,
      module: "routes",
      db: "sdk",
      credentials: () => tokens.dispatcher,
    });
    async function count() {
      const r = await dispatch.query("driver_count", { driver: "Alice" });
      assert.ok(r.ok, r.error?.message);
      return Number(r.value);
    }
    const output = [];
    const first = Number(process.env.BENCH_FIRST_PASS ?? 1);
    const passes = Number(process.env.BENCH_PASSES ?? 3);
    assert.ok(Number.isInteger(first) && first >= 1 && Number.isInteger(passes) && passes >= 1);
    for (let pass = first - 1; pass < first - 1 + passes; pass++) {
      const sizes = pass % 2 ? [1000, 100, 1] : [1, 100, 1000];
      for (const n of sizes)
        for (const fault of pass % 2 ? [true, false] : [false, true]) {
          const scope = `bench-${pass}-${n}-${fault}`;
          const parcels = Array.from({ length: n }, (_, i) => `pkg-${scope}-${i}`);
          for (let i = 0; i < n; i += 40) {
            const r = await dispatch.mutate("assign_batch", {
              parcels: parcels.slice(i, i + 40),
              driver: "Alice",
            });
            assert.ok(r.ok, r.error?.message);
          }
          const before = await count();
          const profile = join(profiles, scope);
          const writer = await openProfile(profile);
          await configure(writer, proxy.url, tokens.alice, scope);
          const commits = await writer.evaluate(async (parcels) => {
            const times = [];
            window.cost.rows = 0;
            window.cost.reads = 0;
            for (const parcel of parcels) {
              const start = performance.now();
              await window.q.enqueue(
                "mark_delivered",
                { parcel, intent: parcel },
                { intentId: parcel, orderKey: parcel },
              );
              times.push(performance.now() - start);
            }
            return {
              times,
              rows: window.cost.rows,
              reads: window.cost.reads,
              unbounded: window.cost.bulk,
            };
          }, parcels);
          assert.equal(commits.unbounded, 0);
          assert.ok(commits.rows <= n * 3);
          assert.ok(commits.reads <= 3 * n + 1);
          await context.close();
          const coldStart = performance.now();
          const a = await openProfile(profile);
          const opening = await configure(a, proxy.url, tokens.alice, scope);
          const browserReopenMs = performance.now() - coldStart;
          assert.equal(opening.count, Math.min(n, 16));
          assert.ok(opening.read <= 17);
          const b = await context.newPage();
          await configure(b, proxy.url, tokens.alice, scope);
          const writes = proxy.mutationCount,
            dupes = proxy.duplicateCount,
            probes = proxy.retryCount;
          const lost = fault ? proxy.timeoutNextMutation(tokens.alice) : undefined;
          const start = await a.evaluate(() => performance.timeOrigin + performance.now());
          await Promise.all(
            [a, b].map((p) =>
              p.evaluate(() => {
                void window.q.resume();
              }),
            ),
          );
          let finished = [];
          const deadline = Date.now() + 240_000;
          do {
            await new Promise((resolve) => setTimeout(resolve, 80));
            finished = (
              await Promise.all([a, b].map((p) => p.evaluate(() => window.cost.completed)))
            ).flat();
          } while (finished.length < n && Date.now() < deadline);
          assert.equal(finished.length, n, `drain stalled at ${finished.length} / ${n}`);
          if (lost) {
            const firstSend = await lost;
            assert.equal(firstSend.reply.ok, true);
            assert.equal(firstSend.reply.duplicate, false);
            assert.equal(firstSend.matched, true);
            assert.ok(proxy.replayDelayMs >= 990, "redelivery preceded the gateway retry floor");
          }
          const latencies = finished.map((s) => s - start);
          const duration = Math.max(...latencies);
          // Outside the timed interval, check that each input has its own durable decision.
          const decided = await a.evaluate(async () => {
            const delivered = [];
            let after;
            do {
              const { items, next } = await window.q.page({ after, limit: 100 });
              for (const row of items) {
                if (row.receipt?.state === "confirmed") delivered.push(row.receipt.value.parcel);
              }
              after = next;
            } while (after !== undefined);
            return delivered;
          });
          assert.equal(decided.length, n);
          assert.deepEqual(new Set(decided), new Set(parcels));
          const effects = (await count()) - before;
          assert.equal(effects, n);
          assert.equal(proxy.mutationCount - writes, n + Number(fault));
          assert.equal(proxy.duplicateCount - dupes, Number(fault));
          const row = {
            pass: pass + 1,
            n,
            case: fault ? "backoff" : "nominal",
            enqueueP50Ms: percentile(commits.times, 0.5),
            enqueueP95Ms: percentile(commits.times, 0.95),
            reopenMs: opening.ms,
            browserReopenMs,
            enqueueRows: commits.rows,
            enqueueRequests: commits.reads,
            pageRows: opening.read,
            drainMs: duration,
            completionP50Ms: percentile(latencies, 0.5),
            completionP95Ms: percentile(latencies, 0.95),
            effectsPerSec: (n * 1000) / duration,
            requests: proxy.mutationCount - writes,
            duplicates: proxy.duplicateCount - dupes,
            ...(fault && { replayDelayMs: proxy.replayDelayMs }),
            identityGets: proxy.retryCount - probes,
            effects,
          };
          output.push(row);
          console.log(JSON.stringify(row));
          if (process.env.BENCH_JSON)
            await writeFile(process.env.BENCH_JSON, JSON.stringify(output, null, 2));
          await context.close();
        }
    }
  },
);
