import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { profile } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

const { loadOfflineModel } = await import(process.env.FLOWER_TEST_ENTRY);
const { defaultTransitions } = await import(
  new URL("./offline-transitions.js", process.env.FLOWER_TEST_ENTRY)
);

test("two tabs share a model download when one login closes early", {
  timeout: 20_000,
}, async (t) => {
  const module = await readFile(process.env.FLOWER_ROUTE_MODEL);
  const joined = Promise.withResolvers();
  const release = Promise.withResolvers();
  let downloads = 0;
  const proxy = await harness(t, {}, async (request, response) => {
    if (request.url === "/model-worker.js") {
      // Observe the second subscriber at the worker before cancelling the first.
      response.writeHead(200, { "content-type": "text/javascript" }).end(`
        import "/sdk/shared-worker.js";
        let readers = 0;
        addEventListener("connect", ({ports}) => ports[0].addEventListener("message", ({data}) => {
          if (data.type === "model" && ++readers === 2) fetch("/joined");
        }));
      `);
    } else if (request.url === "/joined") {
      joined.resolve();
      response.end();
    } else if (request.url === "/download.wasm") {
      downloads++;
      await release.promise;
      response.writeHead(200, { "content-type": "application/wasm" }).end(module);
    } else return false;
    return true;
  });
  const { page } = await profile(t, proxy.url);
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  const load = (tab) =>
    tab.evaluate(async () => {
      const { loadWorkerModel } = await import("/sdk/index.js");
      // A correct worker path never compiles or instantiates Wasm on the UI thread.
      WebAssembly.compile = WebAssembly.instantiate = () => {
        throw new Error("Unexpected main-thread Wasm");
      };
      window.login = new AbortController();
      try {
        const model = await loadWorkerModel(new URL("/download.wasm", location.href), {
          sharedWorker: new URL("/model-worker.js", location.href),
          signal: window.login.signal,
        });
        if (!model.worker) throw new Error("Missing Wasm worker");
        return await model.evaluate({
          snapshot: { driver: "Alice", parcels: ["parcel"], complete: true },
          actions: [],
          query: { prefix: "" },
        });
      } catch (error) {
        return error.name;
      }
    });
  const first = load(page);
  const second = load(peer);
  await joined.promise;
  await page.evaluate(() => window.login.abort());
  assert.equal(await first, "AbortError");
  release.resolve();
  assert.deepEqual(await second, { remaining: ["parcel"], pending: [], complete: true });
  assert.equal(downloads, 1);
});

test("the installed Wasm and fallback agree on revision order and action settlement", async () => {
  const module = await WebAssembly.compile(await readFile(process.env.FLOWER_ROUTE_MODEL));
  // Neither transition should need space in the projection buffers.
  const { transitions } = await loadOfflineModel(module, { maxBytes: 1 });
  assert.ok(transitions);
  assert.notEqual(transitions, defaultTransitions);
  const history = { group: "routes", incarnation: "1" };
  const moved = { ...history, incarnation: "2" };
  const high = (1n << 64n) - 2n;
  const views = [
    {},
    { history: null, revision: 1n },
    { history: moved, revision: 1n },
    { history, revision: 0n },
    { history, revision: high, coverage: 1 },
    { history, revision: high, coverage: 2 },
    { history, revision: high, missing: true },
    { history, revision: high + 1n },
  ];
  for (const previous of views) {
    for (const next of views.slice(1)) {
      assert.equal(
        transitions.newerInHistory(next, previous),
        defaultTransitions.newerInHistory(next, previous),
      );
      for (const reset of [false, true]) {
        const snapshot = { ...next, reset };
        assert.equal(
          transitions.superseded(snapshot, previous),
          defaultTransitions.superseded(snapshot, previous),
        );
      }
    }
  }
  for (const state of ["confirmed", "rejected", "retry", "auth", "verify", "blocked"]) {
    for (const attempts of [1, 4, 5]) {
      for (const renewed of [false, true]) {
        const decision = { state, reason: "test", uncertain: state === "verify" };
        assert.deepEqual(
          transitions.settle(decision, attempts, 5, renewed),
          defaultTransitions.settle(decision, attempts, 5, renewed),
        );
      }
    }
  }
});

test("the SharedWorker compiles once, isolates login memory and recovers after a disconnect", async (t) => {
  let compiles = 0;
  let instances = 0;
  const proxy = await harness(t, {}, async (request, response) => {
    if (request.url === "/runtime.js") {
      response.writeHead(200, { "content-type": "text/javascript" }).end(`
        import "/sdk/shared-worker.js";
        for (const method of ["compile","instantiate"]) {
          const run = WebAssembly[method].bind(WebAssembly);
          WebAssembly[method] = async (...args) => {
            await fetch("/" + method);
            return run(...args);
          };
        }
      `);
    } else if (request.url === "/compile") {
      compiles++;
      response.end();
    } else if (request.url === "/instantiate") {
      instances++;
      response.end();
    } else return false;
    return true;
  });
  const { page } = await profile(t, proxy.url);
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  const open = (tab, maxBytes) =>
    tab.evaluate(async (maxBytes) => {
      const { loadWorkerModel } = await import("/sdk/index.js");
      window.SharedWorker = class extends SharedWorker {
        constructor(...args) {
          super(...args);
          window.worker = this;
        }
      };
      window.login = new AbortController();
      window.model = await loadWorkerModel(new URL("/sdk/route-model.wasm", location.href), {
        sharedWorker: new URL("/runtime.js", location.href),
        signal: window.login.signal,
        maxBytes,
      });
      window.input = {
        snapshot: { driver: "Alice", parcels: ["a", "b"], complete: true },
        actions: [],
        query: { prefix: "a" },
      };
      return window.model.worker;
    }, maxBytes);
  assert.equal(await open(page, 1024), true);
  assert.equal(await open(peer, 1), true);
  assert.equal(compiles, 1);
  assert.equal(instances, 2);
  assert.equal(
    await peer.evaluate(() => window.model.evaluate(window.input).catch((e) => e.name)),
    "RangeError",
  );
  const expected = { remaining: ["a"], pending: [], complete: true };
  assert.deepEqual(await page.evaluate(() => window.model.evaluate(window.input)), expected);
  // A class's JSON representation can differ from its own enumerable fields.
  // The worker and the synchronous model should run the same query.
  const search = () =>
    page.evaluate(() => {
      class Search {
        toJSON() {
          return { prefix: "a" };
        }
      }
      return window.model.evaluate({ ...window.input, query: new Search() });
    });
  assert.deepEqual(await search(), expected);
  assert.equal(await page.evaluate(() => window.model.worker), true);
  await page.evaluate(() =>
    window.worker.dispatchEvent(new ErrorEvent("error", { cancelable: true })),
  );
  assert.deepEqual(await search(), expected);
  assert.equal(await page.evaluate(() => window.model.worker), false);
  assert.equal(
    await peer.evaluate(async () => {
      window.login.abort();
      return window.model.evaluate(window.input).catch((e) => e.name);
    }),
    "AbortError",
  );
});
