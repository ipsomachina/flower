// node bench/inactive.mjs BASE.tgz CANDIDATE.tgz > inactive-bench.json
// Each pass cold-loads the installed browser entry in a new empty storage context.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { cpus, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { chromium } from "playwright-core";

const archives = { base: process.argv[2], candidate: process.argv[3] };
if (!archives.base || !archives.candidate)
  throw new Error("Specify the BASE and candidate tarballs");
const passes = Number(process.env.BENCH_PASSES ?? 10);
if (!Number.isInteger(passes) || passes < 2)
  throw new RangeError("At least two passes are required");
const temp = await mkdtemp(join(tmpdir(), "flower-inactive-"));
let server, browser;
try {
  const sources = {};
  const builds = {};
  for (const [label, archive] of Object.entries(archives)) {
    const dir = join(temp, label);
    await mkdir(dir);
    await writeFile(join(dir, "package.json"), '{"private":true,"type":"module"}');
    execFileSync(
      "npm",
      [
        "install",
        "--save",
        "--offline",
        "--ignore-scripts",
        "--no-audit",
        "--no-fund",
        resolve(archive),
      ],
      { cwd: dir, stdio: "ignore" },
    );
    const { dependencies } = JSON.parse(await readFile(join(dir, "package.json"), "utf8"));
    const names = Object.keys(dependencies);
    assert.equal(names.length, 1);
    sources[label] = join(dir, "node_modules", names[0], "dist");
    builds[label] = {
      tarballBytes: (await stat(archive)).size,
      sha256: createHash("sha256")
        .update(await readFile(archive))
        .digest("hex"),
    };
  }
  server = createServer(async (req, res) => {
    const m = /^\/(base|candidate)\/(?:([a-z-]+\.js))?$/.exec(req.url);
    if (!m) {
      res.writeHead(404).end();
      return;
    }
    if (!m[2]) {
      res
        .writeHead(200, { "content-type": "text/html", "cache-control": "no-store" })
        .end("<!doctype html><title>Inactive SDK benchmark</title>");
      return;
    }
    try {
      const source = await readFile(join(sources[m[1]], m[2]));
      res
        .writeHead(200, {
          "content-type": "text/javascript",
          "cache-control": "no-store",
          "content-length": source.length,
        })
        .end(source);
    } catch {
      res.writeHead(404).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  async function measure(label) {
    const context = await browser.newContext();
    try {
      const page = await context.newPage();
      await page.goto(`http://127.0.0.1:${server.address().port}/${label}/`);
      return await page.evaluate(async (label) => {
        const stats = {
          opens: {},
          timeouts: 0,
          intervals: 0,
          channels: 0,
          messages: 0,
          mutate: 0,
          watch: 0,
          retry: 0,
        };
        const snapshot = () => structuredClone(stats);
        const open = IDBFactory.prototype.open;
        IDBFactory.prototype.open = function (name, ...args) {
          stats.opens[name] = (stats.opens[name] ?? 0) + 1;
          return open.call(this, name, ...args);
        };
        for (const [fn, key] of [
          ["setTimeout", "timeouts"],
          ["setInterval", "intervals"],
        ]) {
          const original = globalThis[fn];
          globalThis[fn] = (...args) => {
            stats[key]++;
            return original(...args);
          };
        }
        const bc = BroadcastChannel;
        globalThis.BroadcastChannel = new Proxy(bc, {
          construct(target, args) {
            stats.channels++;
            return Reflect.construct(target, args);
          },
        });
        const post = bc.prototype.postMessage;
        bc.prototype.postMessage = function (...args) {
          stats.messages++;
          return post.apply(this, args);
        };
        const unexpected = () => {
          stats.retry++;
          throw new Error("Unexpected network request");
        };
        globalThis.fetch = unexpected;
        const start = performance.now();
        const { createClient } = await import("./index.js");
        const importMs = performance.now() - start;
        const importEffects = snapshot();
        const modules = performance
          .getEntriesByType("resource")
          .filter((r) => r.name.endsWith(".js"));
        const loadBytes = modules.reduce((n, r) => n + r.encodedBodySize, 0);
        const payload = new TextEncoder().encode(
          'event: snapshot\ndata: {"revision":1,"id":1,"value":{"parcel":23}}\n\n',
        );
        const client = createClient({
          endpoint: location.origin,
          db: "sdk",
          module: "routes",
          credentials: () => ({ account: "alice" }),
          fetch: async (url) => {
            if (url.pathname === "/v1/mutate") {
              stats.mutate++;
              return Response.json({ ok: true, value: null, revision: 1, position: 1 });
            }
            if (url.pathname === "/v1/watch") {
              stats.watch++;
              return new Response(
                new ReadableStream({
                  start(c) {
                    c.enqueue(payload);
                  },
                }),
                { headers: { "content-type": "text/event-stream" } },
              );
            }
            return unexpected();
          },
        });
        const iterations = { mutate: 600, watch: 200, watchOffline: 40 };
        let warmed;
        async function loop(name, op) {
          for (let i = 0; i < 5; i++) await op();
          if (name === "watchOffline") warmed = snapshot();
          const start = performance.now();
          for (let i = 0; i < iterations[name]; i++) await op();
          return (performance.now() - start) / iterations[name];
        }
        const mutateMs = await loop("mutate", async () => {
          const r = await client.mutate("mark", { parcel: 23 });
          if (!r.ok || r.revision !== 1n) throw new Error("Invalid mutation result");
        });
        function onceWatch(offline) {
          const { resolve, reject, promise } = Promise.withResolvers();
          const sub = offline
            ? client.watchOffline(
                "route",
                { parcel: 23 },
                {
                  scope: { account: "alice" },
                  version: "1",
                  onState: (s) => {
                    if (s.kind === "confirmed") resolve(s.snapshot);
                  },
                  onError: reject,
                  onStorageError: reject,
                },
              )
            : client.watch("route", { parcel: 23 }, { onSnapshot: resolve, onError: reject });
          return promise
            .then((snapshot) => {
              if (snapshot.value.parcel !== 23) throw new Error("Invalid snapshot");
            })
            .finally(() => sub.cancel());
        }
        const watchMs = await loop("watch", () => onceWatch(false));
        const beforeOffline = snapshot();
        const offlineMs = await loop("watchOffline", () => onceWatch(true));
        const operations = snapshot();
        // Loading the opt-in module without creating a queue is inert too.
        if (label === "candidate") await import("./actions.js");
        return {
          importMs,
          mutateMs,
          watchMs,
          offlineMs,
          importEffects,
          beforeOffline,
          warmed,
          operations,
          afterOptional: snapshot(),
          iterations,
          loadBytes,
          modules: modules.length,
        };
      }, label);
    } finally {
      await context.close();
    }
  }
  const samples = { base: [], candidate: [] };
  const empty = {
    opens: {},
    timeouts: 0,
    intervals: 0,
    channels: 0,
    messages: 0,
    mutate: 0,
    watch: 0,
    retry: 0,
  };
  for (let i = 0; i < passes; i++) {
    const order = i % 2 ? ["candidate", "base"] : ["base", "candidate"];
    for (const label of order) {
      const sample = await measure(label);
      assert.deepEqual(sample.importEffects, empty);
      assert.equal(sample.operations.retry, 0);
      assert.deepEqual(sample.beforeOffline.opens, {});
      // Only the first offline watch can open the shared database and
      // retire the old view store. The ordinary entry must remain inert.
      const legacy = { "flower.offline-views": 1 };
      const unified = { "flower.offline-actions": 1, ...legacy };
      const expected =
        label === "candidate" || sample.warmed.opens["flower.offline-actions"] ? unified : legacy;
      assert.deepEqual(sample.warmed.opens, expected);
      assert.deepEqual(sample.operations.opens, expected);
      assert.deepEqual(sample.afterOptional, sample.operations);
      samples[label].push(sample);
    }
    const [base, candidate] = [samples.base[i], samples.candidate[i]];
    assert.deepEqual(base.beforeOffline, candidate.beforeOffline);
    // Compare steady-state counters separately from database initialization.
    const delta = ({ operations, warmed }) =>
      Object.entries(operations)
        .filter(([name]) => name !== "opens")
        .map(([name, value]) => [name, value - warmed[name]]);
    assert.deepEqual(delta(base), delta(candidate));
  }
  function spread(values) {
    const sorted = values.toSorted((a, b) => a - b);
    const quantile = (q) => {
      const i = (sorted.length - 1) * q;
      const l = Math.floor(i);
      return sorted[l] + (sorted[Math.ceil(i)] - sorted[l]) * (i - l);
    };
    return {
      median: quantile(0.5),
      q1: quantile(0.25),
      q3: quantile(0.75),
      min: sorted[0],
      max: sorted.at(-1),
    };
  }
  const summary = {};
  for (const [label, values] of Object.entries(samples)) {
    summary[label] = {};
    for (const k of ["importMs", "mutateMs", "watchMs", "offlineMs", "loadBytes", "modules"])
      summary[label][k] = spread(values.map((r) => r[k]));
  }
  console.log(
    JSON.stringify(
      {
        version: 1,
        test: "inactive",
        passes,
        order: "alternating AB/BA",
        chrome: browser.version(),
        cpu: cpus()[0]?.model,
        builds,
        summary,
        samples,
      },
      null,
      2,
    ),
  );
} finally {
  if (browser) await browser.close();
  if (server) {
    server.closeAllConnections();
    server.close();
  }
  await rm(temp, { recursive: true, force: true });
}
