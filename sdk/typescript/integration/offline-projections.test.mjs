import assert from "node:assert/strict";
import test from "node:test";
import { enqueue, profile, startQueue } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

async function open(page, options = {}, follower = false) {
  await page.evaluate(async (options) => {
    const { watchProjection } = await import("/sdk/projections.js");
    window.events = [];
    window.requests = [];
    window.errors = [];
    window.progress = [];
    window.storageErrors = 0;
    window.listen = () => {
      window.subscription?.cancel();
      window.subscription = watchProjection({
        endpoint: location.origin,
        db: "delivery",
        module: "routes",
        scope: { account: "Alice" },
        name: "route",
        args: { driver: "Alice" },
        version: 1,
        visibility: "driver",
        ...options,
        signal: new AbortController().signal,
        credentials: () => "driver-token",
        async fetch(url, request) {
          if (url.pathname.endsWith("/v1/protocol"))
            return Response.json({
              version: 1,
              capabilities: ["causal_read_ack", "projection_v1"],
            });
          window.pageSize = JSON.parse(request.body).limit;
          window.requests.push(JSON.parse(request.body).cursor);
          const body = new ReadableStream({
            start(controller) {
              window.stream = controller;
            },
            cancel() {
              window.closedCount = (window.closedCount ?? 0) + 1;
            },
          });
          return new Response(body, { headers: { "content-type": "text/event-stream" } });
        },
        onProgress(page) {
          window.progress.push(page);
        },
        onState(view) {
          window.events.push(view.kind === "empty" ? null : view.snapshot.value);
        },
        onStorageError() {
          window.storageErrors++;
        },
        onError(error, retry) {
          window.errors.push([error.code ?? error.kind, retry]);
        },
      });
    };
    window.listen();
  }, options);
  if (options.mode === "cached") await page.waitForFunction(() => window.events.length > 0);
  else if (follower) await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  else await page.waitForFunction(() => window.requests.length === 1);
}
async function send(page, frame, type = "projection") {
  await page.evaluate(
    ({ type, frame }) => {
      const data = JSON.stringify({ version: 1, ...frame });
      window.stream.enqueue(new TextEncoder().encode(`event: ${type}\ndata: ${data}\n\n`));
    },
    { type, frame },
  );
}
const initial = {
  kind: "bootstrap",
  history: { group: "east", incarnation: "7" },
  base: null,
  cursor: "a",
  revision: "3",
  examined: 2,
  changes: [
    ["p", { label: "one", note: "private" }],
    ["q", { label: "two" }],
  ],
  complete: true,
};
const delta = {
  ...initial,
  kind: "delta",
  base: "a",
  cursor: "b",
  revision: "4",
  examined: 1,
  changes: [["p", { label: "one" }]],
  complete: false,
};

test("a cold restart discards partial changes and resumes the last complete cursor", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = browser.page;
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(page, delta);
  await page.evaluate(() => window.stream.close());
  await page.waitForFunction(() => window.requests.length === 2);
  assert.deepEqual(await page.evaluate(() => window.requests), [null, "a"]);
  assert.deepEqual(await page.evaluate(() => window.events.at(-1).rows), initial.changes);
  const next = await browser.open(true);
  await open(next);
  assert.deepEqual(await next.evaluate(() => window.requests), ["a"]);
  assert.deepEqual(await next.evaluate(() => window.events[0].rows), initial.changes);
  await send(next, delta);
  await send(next, { ...delta, cursor: "c", base: "b", changes: [["q", null]], complete: true });
  await next.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  assert.deepEqual(await next.evaluate(() => window.events.map((v) => v?.cursor)), ["a", "c"]);
  assert.deepEqual(await next.evaluate(() => window.events.at(-1).rows), delta.changes);
  const saved = await browser.open(true);
  await open(saved);
  assert.deepEqual(await saved.evaluate(() => window.requests), ["c"]);
  assert.deepEqual(await saved.evaluate(() => window.events[0].rows), delta.changes);
});

test("refusal or reset retires the cache in both tabs and rejects delayed updates", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const first = browser.page;
  for (const reason of ["expired", "scope", "invalid", "denial"]) {
    await open(first);
    await send(first, initial);
    await first.waitForFunction(() => window.events.at(-1)?.cursor === "a");
    const peer = await first.context().newPage();
    await peer.goto(proxy.url);
    await open(peer, {}, true);
    assert.deepEqual(await peer.evaluate(() => window.requests), []);
    await send(first, delta);
    if (reason === "denial") await send(first, { status: 403 }, "error");
    else await send(first, { kind: "reset", reason });
    await peer.waitForFunction(() => window.events.at(-1) === null);
    await first.waitForFunction(() => window.events.at(-1) === null);
    await peer.close();
    await first.reload();
  }
  await open(first);
  assert.deepEqual(await first.evaluate(() => window.requests), [null]);
});

test("cursor gaps, duplicate keys and history mismatches never replace a saved view", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  for (const invalid of [
    { base: "missing" },
    { changes: [...delta.changes, ...delta.changes], examined: 2 },
    { history: { group: "east", incarnation: "8" } },
    { revision: "2" },
    { revision: "3" },
    { cursor: "a" },
  ]) {
    await send(page, { ...delta, complete: true, ...invalid });
    await page.waitForFunction(() => window.errors.length > 0);
    assert.deepEqual(await page.evaluate(() => window.events.at(-1).rows), initial.changes);
    await page.reload();
    await open(page);
    assert.deepEqual(await page.evaluate(() => window.requests), ["a"]);
  }
});

test("an idle heartbeat advances the chain without rewriting the same cut", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(page, { ...delta, complete: true, revision: "3", examined: 0, changes: [] });
  await send(page, { ...delta, base: "b", cursor: "c", complete: true });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  assert.deepEqual(await page.evaluate(() => window.events.map((v) => v?.cursor)), [
    undefined,
    "a",
    "c",
  ]);
});

test("row and byte budgets bound staging as well as a cold restore", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  const maxBytes = new TextEncoder().encode(JSON.stringify(initial.changes)).byteLength;
  await open(page, { maxBytes });
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  for (const budget of [{ maxRows: 1 }, { maxBytes: maxBytes - 1 }]) {
    await page.reload();
    await open(page, budget);
    assert.deepEqual(await page.evaluate(() => window.requests), [null]);
    await send(page, { ...initial, complete: false });
    await page.waitForFunction(() => window.errors.length > 0);
    assert.deepEqual(await page.evaluate(() => window.events), [null]);
  }
});

test("saved projections use the normalized full mount", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = await browser.open(true);
  const endpoint = new URL("/a", proxy.url).href;
  await open(page, { endpoint, mode: "once" });
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await open(page, { endpoint: `${endpoint}/`, mode: "cached" });
  assert.equal(await page.evaluate(() => window.events.at(-1)?.cursor), "a");
  await open(page, { endpoint: new URL("/b", proxy.url).href, mode: "cached" });
  assert.deepEqual(await page.evaluate(() => window.events), [null]);
});

test("reject an incompatible preview without erasure guards", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = await browser.open(true);
  await page.evaluate(async () => {
    await new Promise((resolve, reject) => {
      const request = indexedDB.open("flower.offline-views", 1);
      request.onupgradeneeded = () => {
        request.result.createObjectStore("leases");
        request.result.createObjectStore("views");
      };
      request.onerror = () => reject(request.error);
      request.onsuccess = () => {
        request.result.close();
        resolve();
      };
    });
  });
  await open(page, { mode: "cached" });
  assert.ok(await page.evaluate(() => window.storageErrors > 0));
  assert.deepEqual(await page.evaluate(() => window.events), [null]);
});

test("upgrading v1 keeps an ordinary view and a pending action through projection erasure", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = await browser.open(true);
  await startQueue(page);
  await page.evaluate(() => window.q.pause());
  const action = await enqueue(page, "box", "held");
  await page.evaluate(async () => {
    const { scopeKey } = await import("/sdk/offline-key.js");
    window.ordinaryScope = scopeKey(new URL(location.origin), "delivery", "routes", {
      account: "Alice",
    });
    await new Promise((resolve, reject) => {
      const request = indexedDB.open("flower.offline-views", 1);
      request.onupgradeneeded = () => {
        const db = request.result;
        db.createObjectStore("guards").put("1-2-3-4:5", "latest");
        db.createObjectStore("leases").put({ generation: "active", history: null }, [
          window.ordinaryScope,
          "view",
        ]);
        const views = db.createObjectStore("views");
        views.createIndex("confirmations", "confirmedAt");
        views.put({ confirmedAt: 12, snapshot: { revision: 1n, reset: true, value: "saved" } }, [
          window.ordinaryScope,
          "view",
        ]);
      };
      request.onerror = () => reject(request.error);
      request.onsuccess = () => {
        request.result.close();
        resolve();
      };
    });
  });
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(page, { status: 403 }, "error");
  await page.waitForFunction(() => window.errors.length > 0);
  assert.deepEqual(
    await page.evaluate(async (id) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      let order;
      const lease = await offlineStore.claim(window.ordinaryScope, "view", {
        fence: undefined,
        observeOrder(value) {
          order = value;
        },
      });
      return [
        order,
        lease.generation,
        (await offlineStore.read(lease))?.snapshot.value,
        (await window.q.get("mark_delivered", id))?.certainty,
      ];
    }, action.id),
    ["1-2-3-4:6", "active", "saved", "never-sent"],
  );
});

async function storedParts(page) {
  return page.evaluate(async () => {
    function get(request) {
      return new Promise((resolve, reject) => {
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    }
    const db = await get(indexedDB.open("flower.offline-actions"));
    const parts = await get(db.transaction("viewParts").objectStore("viewParts").getAll());
    db.close();
    return parts;
  });
}

test("a saved route for the wrong driver clears a peer's projection in the same scope", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = browser.page;
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  assert.ok((await storedParts(page)).length);

  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await peer.evaluate(async () => {
    const { createPagingClient } = await import("/sdk/client.js");
    const { scopeKey, viewKey } = await import("/sdk/offline-key.js");
    const { offlineStore } = await import("/sdk/offline-store.js");
    const endpoint = new URL(location.origin);
    const scope = { account: "Alice" };
    const lease = await offlineStore.claim(
      scopeKey(endpoint, "delivery", "routes", scope),
      viewKey("v1", "route_page", JSON.stringify({ args: {} })),
    );
    await offlineStore.save(lease, {
      confirmedAt: 12,
      snapshot: { revision: 1n, reset: true, value: { driver: "Bob" } },
    });
    const app = createPagingClient({ endpoint, db: "delivery", module: "routes" });
    app.watchOfflinePages("route_page", () => ({}), {
      scope,
      version: "v1",
      cacheArgs: {},
      requireCredentials: true,
      matchesScope: (value) => value.driver === "Alice",
      onState(view) {
        if (view.kind !== "empty") window.disclosed = true;
      },
      onError(error) {
        window.denied = error.code;
      },
    });
  });
  await peer.waitForFunction(() => window.denied === "client_page_scope_changed");
  assert.equal(await peer.evaluate(() => !!window.disclosed), false);
  await page.waitForFunction(() => window.events.at(-1) === null);
  assert.deepEqual(await storedParts(page), []);
  const cold = await browser.open(true);
  await open(cold, { mode: "cached" });
  assert.deepEqual(await cold.evaluate(() => window.events), [null]);
});

test("a scalar edit survives a restart and withdrawing a field removes both old copies", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  await open(browser.page);
  await send(browser.page, initial);
  await browser.page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(browser.page, {
    ...delta,
    complete: true,
    changes: [["p", { label: "one", note: "amended" }]],
  });
  await browser.page.waitForFunction(() => window.events.at(-1)?.cursor === "b");

  const fresh = await browser.open(true);
  await open(fresh);
  assert.deepEqual(await fresh.evaluate(() => [window.requests, window.events.at(-1).get("p")]), [
    ["b"],
    { label: "one", note: "amended" },
  ]);
  assert.deepEqual(
    (await storedParts(fresh)).filter((part) => typeof part[0] === "string"),
    [["p", { label: "one", note: "amended" }]],
  );
  await send(fresh, { ...delta, base: "b", cursor: "c", revision: "5", complete: true });
  await fresh.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  assert.doesNotMatch(JSON.stringify(await storedParts(fresh)), /private|amended/);
  const cold = await browser.open(true);
  await open(cold, { mode: "cached" });
  assert.deepEqual(await cold.evaluate(() => window.events.at(-1).get("p")), { label: "one" });
});

test("one edit rewrites one bucket and an aborted save cannot restore a masked field", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = browser.page;
  await open(page);
  const changes = Array.from({ length: 100 }, (_, i) => [String(i), { note: "private" }]);
  await send(page, { ...initial, examined: 100, changes });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await page.evaluate(() => {
    const put = IDBObjectStore.prototype.put;
    window.parts = [];
    IDBObjectStore.prototype.put = function (value, ...keys) {
      const result = put.call(this, value, ...keys);
      if (this.name === "viewParts") {
        window.parts.push(Array.isArray(value[0]) ? value.length : 1);
        if (window.failSave) this.transaction.abort();
      }
      return result;
    };
  });
  await send(page, { ...delta, complete: true, changes: [["1", { label: "one" }]] });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  assert.deepEqual(await page.evaluate(() => window.parts), [1]);
  await page.evaluate(() => {
    window.failSave = true;
  });
  await send(page, {
    ...delta,
    base: "b",
    cursor: "c",
    revision: "5",
    complete: true,
    changes: [["2", { label: "two" }]],
  });
  await page.waitForFunction(() => window.storageErrors === 1 && window.events.at(-1) === null);
  const fresh = await browser.open(true);
  await open(fresh);
  assert.deepEqual(await fresh.evaluate(() => window.requests), [null]);
  assert.equal(
    await fresh.evaluate(async () => {
      const get = (req) =>
        new Promise((resolve) => {
          req.onsuccess = () => resolve(req.result);
        });
      const db = await get(indexedDB.open("flower.offline-actions"));
      const count = await get(db.transaction("viewParts").objectStore("viewParts").count());
      db.close();
      return count;
    }),
    0,
  );
});

test("two tabs share one stream and transfer ownership from the last durable cursor", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await open(peer, {}, true);
  await peer.evaluate(() => {
    const getAll = IDBObjectStore.prototype.getAll;
    window.reads = 0;
    IDBObjectStore.prototype.getAll = function (...args) {
      if (this.name === "viewParts" && args[0]?.lower?.length !== 3) window.reads++;
      return getAll.apply(this, args);
    };
  });
  await send(page, { ...delta, complete: true });
  await peer.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  assert.deepEqual(await peer.evaluate(() => window.requests), []);
  assert.deepEqual(
    await peer.evaluate(() => window.events.at(-1).rows.find(([k]) => k === "p")[1]),
    { label: "one" },
  );
  assert.equal(await peer.evaluate(() => window.reads), 0);
  await page.close();
  await peer.waitForFunction(() => window.requests.length === 1);
  assert.deepEqual(await peer.evaluate(() => window.requests), ["b"]);
});

test("a cache-only tab polls the journal and adopts a peer's withdrawal without a stream", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const idle = await page.context().newPage();
  await idle.goto(proxy.url);
  await idle.evaluate(() => {
    window.BroadcastChannel = undefined;
  });
  await open(idle, { mode: "cached" });
  await idle.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const queue = createActionQueue({
      endpoint: location.origin,
      module: "routes",
      db: "delivery",
      contract: "routes-v1",
      session: () => ({ account: "Alice" }),
    });
    queue.pause();
    const getAll = IDBObjectStore.prototype.getAll;
    window.partReads = [];
    IDBObjectStore.prototype.getAll = function (...args) {
      if (this.name === "viewParts") window.partReads.push(args[0]?.lower?.length);
      return getAll.apply(this, args);
    };
    await new Promise((resolve) => {
      window.stopPoll = queue.observeProjection(["p"], 3n, () => resolve());
    });
  });
  assert.deepEqual(await idle.evaluate(() => window.partReads), []);
  await send(page, { ...delta, complete: true });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  await idle.evaluate(() => window.dispatchEvent(new Event("focus")));
  await idle.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  assert.deepEqual(
    await idle.evaluate(() => [window.requests, window.partReads, window.events.at(-1).get("p")]),
    [[], [3], { label: "one" }],
  );
  await send(page, { kind: "reset", reason: "scope" });
  await idle.waitForFunction(() => window.events.at(-1) === null);
  await idle.evaluate(() => window.stopPoll());
});

test("one complete download supports local pages and the shared Rust preview after restart", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  await open(browser.page, { mode: "once" });
  const changes = ["é", "aa", "a", "🪴", "a\n"].map((k, i) => [
    k,
    { label: `Oak ${k}`, rank: i % 2, ...(i % 2 ? { note: null } : {}) },
  ]);
  await send(browser.page, { ...initial, changes, examined: 5 });
  await browser.page.waitForFunction(
    () => window.events.at(-1)?.count === 5 && window.closedCount === 1,
  );
  const page = await browser.open(true);
  await open(page, { mode: "cached" });
  const result = await page.evaluate(async () => {
    const { loadOfflineModel } = await import("/sdk/index.js");
    const model = await loadOfflineModel(new URL("/sdk/route-model.wasm", location.href));
    const view = window.events.at(-1);
    const parcels = view.read().map(([id]) => id);
    const snapshot = { driver: "Alice", parcels, complete: true };
    const actions = [
      { driver: "Alice", parcel: "aa", intent: "ours" },
      { driver: "Karim", parcel: "a", intent: "other" },
    ];
    return {
      parcels,
      requests: window.requests,
      frozen: Object.isFrozen(view.get("a")),
      page: view
        .read({
          search: { field: "label", text: "oak" },
          orderBy: "rank",
          direction: "desc",
          offset: 1,
          limit: 2,
        })
        .map(([id]) => id),
      presentNull: view.read({ where: { note: null } }).map(([id]) => id),
      preview: model.evaluate({ snapshot, actions, query: { prefix: "a" } }),
    };
  });
  assert.deepEqual(result, {
    requests: [],
    parcels: ["a", "aa", "é", "a\n", "🪴"],
    frozen: true,
    page: ["🪴", "a"],
    presentNull: ["aa", "🪴"],
    preview: { remaining: ["a", "a\n"], pending: ["aa"], complete: true },
  });
});

test("lookup, local pages and full enumeration expose only immutable rows", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  await open(browser.page);
  const changes = ["a", "b", "c"].map((k) => [k, { label: k, items: [{ name: k }] }]);
  await send(browser.page, { ...initial, examined: 3, changes });
  await browser.page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  async function check(page) {
    assert.equal(
      await page.evaluate(() => {
        const view = window.events.at(-1);
        const frozen = (row) =>
          Object.isFrozen(row) && Object.isFrozen(row.items) && Object.isFrozen(row.items[0]);
        const byKey = view.get("a");
        const [pair] = view.read({ where: { label: "b" }, limit: 1 });
        if (!frozen(byKey) || !Object.isFrozen(pair) || !frozen(pair[1])) return false;
        const all = view.rows;
        return (
          Object.isFrozen(all) &&
          all.length === 3 &&
          all.every((entry) => Object.isFrozen(entry) && frozen(entry[1]))
        );
      }),
      true,
    );
  }
  await check(browser.page);
  const cold = await browser.open(true);
  await open(cold, { mode: "cached" });
  await check(cold);
});

test("memory-only updates leave no durable cut and never mutate a prior result", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await open(page, { storage: "memory" });
  await send(page, initial);
  await send(page, { ...delta, complete: true });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  assert.deepEqual(
    await page.evaluate(() => window.events.filter(Boolean).map((view) => view.get("p"))),
    [{ label: "one", note: "private" }, { label: "one" }],
  );
  assert.equal(
    await page.evaluate(async () =>
      (await indexedDB.databases()).some((db) => db.name === "flower.offline-actions"),
    ),
    false,
  );
  await page.reload();
  await open(page, { mode: "cached" });
  assert.deepEqual(await page.evaluate(() => window.events), [null]);
});

test("only a complete memory refresh retires the saved mask and reports work without private rows", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const disk = browser.page;
  await open(disk);
  await send(disk, initial);
  await disk.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const memory = await disk.context().newPage();
  await memory.goto(proxy.url);
  await open(memory, { storage: "memory" });
  await send(memory, { ...initial, changes: delta.changes, examined: 1, complete: false });
  await memory.waitForFunction(() => window.progress.length);
  assert.deepEqual(await memory.evaluate(() => [window.events, window.progress]), [
    [],
    [{ phase: "bootstrap", examined: 1 }],
  ]);
  assert.equal(await disk.evaluate(() => window.events.at(-1).get("p").note), "private");
  // Even an equal revision may have a narrower set of authorized fields.
  await send(memory, {
    ...initial,
    changes: [initial.changes[1]],
    examined: 1,
    cursor: "c",
    base: "a",
  });
  await memory.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  await disk.waitForFunction(() => window.events.at(-1) === null);
  assert.deepEqual(await memory.evaluate(() => window.events.at(-1).get("p")), { label: "one" });
  await send(memory, { ...delta, base: "c", cursor: "d", complete: true });
  await memory.waitForFunction(() => window.events.at(-1)?.cursor === "d");
  const reopened = await browser.open(true);
  await open(reopened, { mode: "cached" });
  assert.deepEqual(await reopened.evaluate(() => window.events), [null]);
});

test("a delayed memory response cannot retire a newer saved revision or another history", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const disk = browser.page;
  await open(disk);
  await send(disk, initial);
  await disk.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const memory = await disk.context().newPage();
  await memory.goto(proxy.url);
  await open(memory, { storage: "memory" });
  await send(disk, { ...delta, complete: true });
  await disk.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  await send(memory, initial);
  await memory.waitForFunction(() => window.events.length);
  assert.deepEqual(await memory.evaluate(() => window.events), [null]);
  await open(memory, { storage: "memory" });
  await send(memory, { ...initial, revision: "9", history: { group: "old", incarnation: "8" } });
  await memory.waitForFunction(() => window.events.length);
  assert.deepEqual(await memory.evaluate(() => window.events), [null]);
  const reopened = await browser.open(true);
  await open(reopened, { mode: "cached" });
  assert.deepEqual(await reopened.evaluate(() => window.events.at(-1).get("p")), { label: "one" });
});

test("an older in-flight durable bootstrap cannot restore a retired field before peer notifications", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const disk = browser.page;
  await disk.evaluate(() => {
    window.BroadcastChannel = undefined;
    window.addEventListener("storage", (event) => event.stopImmediatePropagation(), true);
  });
  await open(disk);
  const memory = await disk.context().newPage();
  await memory.goto(proxy.url);
  await open(memory, { storage: "memory" });
  await send(memory, { ...initial, changes: delta.changes, revision: "4" });
  await memory.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(disk, initial);
  await disk.waitForFunction(() => window.events.length > 1);
  assert.deepEqual(await disk.evaluate(() => window.events), [null, null]);
  const reopened = await browser.open(true);
  await open(reopened, { mode: "cached" });
  assert.deepEqual(await reopened.evaluate(() => window.events), [null]);
});

test("purging during open erases only this projection and survives immediate cancellation", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  for (const visibility of ["other", "driver"]) {
    await open(page, { visibility, mode: "once" });
    await send(page, initial);
    await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  }
  await page.evaluate(async () => {
    window.listen();
    const removal = window.subscription.purge();
    window.subscription.cancel();
    await removal;
  });
  const reopened = await browser.open(true);
  await open(reopened, { mode: "cached" });
  assert.deepEqual(await reopened.evaluate(() => window.events), [null]);
  await open(reopened, { mode: "cached", visibility: "other" });
  assert.deepEqual(await reopened.evaluate(() => window.events.at(-1).rows), initial.changes);
});

test("scalar scrubbing removes earlier packed values and survives transfer to another writer", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await open(page);
  await send(page, initial);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(page, {
    ...delta,
    complete: true,
    changes: [["p", { label: "one", note: "amended" }]],
  });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  assert.match(JSON.stringify(await storedParts(page)), /private/);
  // Turn on strict scrubbing with an unchanged cut. Prior keyed edits must
  // be folded into the new base even though the revision stayed the same.
  await open(page, { mode: "once", scrubReplacements: true });
  await send(page, { ...delta, base: "b", cursor: "c", complete: true, changes: [], examined: 0 });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  assert.doesNotMatch(JSON.stringify(await storedParts(page)), /private/);
  const next = await browser.open(true);
  await open(next);
  await send(next, {
    ...delta,
    base: "c",
    cursor: "d",
    revision: "5",
    complete: true,
    changes: [["p", { label: "one", note: "redacted" }]],
  });
  await next.waitForFunction(() => window.events.at(-1)?.cursor === "d");
  const physical = JSON.stringify(await storedParts(next));
  assert.doesNotMatch(physical, /private|amended/);
  assert.match(physical, /redacted/);
});

test("concurrent saves enforce scope and origin row budgets from headers and purge releases space", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const first = browser.page;
  const second = await first.context().newPage();
  await second.goto(proxy.url);
  const pages = [first, second];
  const budget = { scopeRows: 3, totalRows: 4 };
  for (const [i, page] of pages.entries()) {
    await page.evaluate(() => {
      const read = IDBObjectStore.prototype.getAll;
      window.payloadReads = 0;
      IDBObjectStore.prototype.getAll = function (...args) {
        if (this.name === "views" || this.name === "viewParts") window.payloadReads++;
        return read.apply(this, args);
      };
    });
    await open(page, { mode: "once", budget, visibility: `driver-${i}` });
  }
  async function commit(page) {
    await send(page, initial);
    await page.waitForFunction(
      () => window.events.at(-1)?.cursor === "a" || window.storageErrors > 0,
    );
    return page.evaluate(() => window.storageErrors);
  }
  const results = await Promise.all(pages.map(commit));
  assert.deepEqual([...results].sort(), [0, 1]);
  const winner = pages[results.indexOf(0)];
  const other = pages[results.indexOf(1)];
  await open(other, { mode: "once", budget, scope: { account: "Bob" } });
  assert.equal(await commit(other), 0);
  await open(other, { mode: "once", budget, scope: { account: "Carol" } });
  assert.equal(await commit(other), 1);
  await winner.evaluate(() => window.subscription.purge());
  await open(other, { mode: "once", budget, scope: { account: "Carol" } });
  assert.equal(await commit(other), 0);
  for (const page of pages) assert.equal(await page.evaluate(() => window.payloadReads), 0);
});

test("a delayed membership increase uses the latest saved quota", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = await browser.open(true);
  const budget = { scopeRows: 2, totalRows: 2 };
  await open(page, { mode: "once", budget });
  await send(page, { ...initial, changes: [initial.changes[0]], examined: 1 });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const other = await page.context().newPage();
  await other.goto(proxy.url);
  await open(other, { mode: "once", budget, visibility: "other" });
  await send(other, initial);
  await other.waitForFunction(() => window.storageErrors === 1);
  // A new one-row view would fit now. Another writer expands its saved
  // membership first, while this refresh waits for the last page.
  await open(other, { mode: "once", budget, visibility: "third" });
  await send(other, { ...initial, complete: false, changes: [initial.changes[0]], examined: 1 });
  await other.waitForFunction(() => window.progress.length);
  await open(page, { mode: "once", budget });
  assert.deepEqual(await page.evaluate(() => window.requests), ["a"]);
  await send(page, { ...delta, complete: true, changes: [initial.changes[1]] });
  await page.waitForFunction(() => window.events.at(-1)?.count === 2);
  await send(other, { ...initial, base: "a", cursor: "c", changes: [], examined: 0 });
  await other.waitForFunction(() => window.storageErrors === 1);
  const fresh = await browser.open(true);
  await open(fresh, { mode: "cached", budget });
  assert.equal(await fresh.evaluate(() => window.events.at(-1).cursor), "b");
});

async function privatePrefix(page, options = {}, expected = 1, reverse = false) {
  await open(page, options);
  await page.evaluate(async (reverse) => {
    const db = await new Promise((resolve, reject) => {
      const request = indexedDB.open("flower.offline-actions");
      request.onerror = () => reject(request.error);
      request.onsuccess = () => resolve(request.result);
    });
    db.onversionchange = () => db.close();
    window.disk = async () => {
      const stores = ["views", "viewParts", "leases"];
      const tx = db.transaction(stores);
      const [views, parts, leases] = await Promise.all(
        stores.map(
          (name) =>
            new Promise((resolve, reject) => {
              const read = tx.objectStore(name).getAll();
              read.onerror = () => reject(read.error);
              read.onsuccess = () => resolve(read.result);
            }),
        ),
      );
      return {
        views: views.length,
        parts: parts.length,
        pending: leases.filter((l) => l.staging).length,
      };
    };
    for (let i = 0; i < 12; i++) {
      const changes = Array.from({ length: 100 }, (_, j) => {
        const n = reverse ? 1199 - i * 100 - j : i * 100 + j;
        return [
          String(n).padStart(6, "0"),
          { label: `stop${n}`, ...(n < 2 ? { note: "withdrawn" } : {}) },
        ];
      });
      const data = JSON.stringify({
        version: 1,
        kind: "bootstrap",
        history: { group: "east", incarnation: "7" },
        base: i ? `s${i}` : null,
        cursor: `s${i + 1}`,
        revision: "3",
        examined: 100,
        changes,
        complete: false,
      });
      window.stream.enqueue(new TextEncoder().encode(`event: projection\ndata: ${data}\n\n`));
    }
  }, reverse);
  await page.waitForFunction(
    async (expected) => window.progress.length === 12 && (await window.disk()).pending === expected,
    expected,
  );
  assert.deepEqual(await page.evaluate(() => window.events), [null]);
}

const finishPrefix = {
  ...initial,
  base: "s12",
  revision: "4",
  changes: [
    ["000000", null],
    ["000001", { label: "one" }],
  ],
};
test("the private prefix publishes repairs, ordered pages and sparse peer edits only on completion", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await page.evaluate(() => {
    Object.defineProperty(crypto, "randomUUID", { value: undefined });
  });
  await privatePrefix(page);
  assert.equal(await page.evaluate(() => window.pageSize), 256);
  await send(page, finishPrefix);
  await page.waitForFunction(() => window.events.at(-1)?.count === 1199);
  assert.doesNotMatch(JSON.stringify(await storedParts(page)), /withdrawn|000000/);
  await page.evaluate(() => {
    window.kept = window.events.at(-1);
  });
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await open(peer, {}, true);
  await send(page, {
    ...delta,
    revision: "5",
    changes: [["000100", { label: "new" }]],
    complete: true,
  });
  await peer.waitForFunction(() => window.events.at(-1)?.get("000100")?.label === "new");
  await send(page, {
    ...delta,
    base: "b",
    cursor: "c",
    revision: "6",
    changes: [["000000", { label: "back" }]],
    complete: true,
  });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  await send(page, {
    ...delta,
    base: "c",
    cursor: "d",
    revision: "7",
    complete: true,
    examined: 2,
    changes: [
      ["000003", { label: "replaced" }],
      ["000004", null],
    ],
  });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "d");
  assert.deepEqual(
    await page.evaluate(() => [
      window.kept.get("000000"),
      window.kept.get("000003"),
      window.kept.get("000004"),
      window.kept.read({ offset: 2, limit: 2 }).map(([, row]) => row.label),
      window.kept.get("000100"),
      window.events.at(-1).get("000003"),
      window.events.at(-1).get("000004"),
    ]),
    [
      undefined,
      { label: "stop3" },
      { label: "stop4" },
      ["stop3", "stop4"],
      { label: "stop100" },
      { label: "replaced" },
      undefined,
    ],
  );
  const check = () => {
    const view = window.events.at(-1);
    return [
      view.get("000001"),
      view.get("000100"),
      view.read({ limit: 3 }).map(([k]) => k),
      view.read({ orderBy: "label", limit: 2 }).map(([k]) => k),
    ];
  };
  const expected = [
    { label: "one" },
    { label: "new" },
    ["000000", "000001", "000002"],
    ["000000", "000100"],
  ];
  assert.deepEqual(await page.evaluate(check), expected);
  const restart = await browser.open(true);
  await open(restart, { mode: "cached" });
  assert.deepEqual(await restart.evaluate(check), expected);
});

test("cancel, denial, aborted publication and restart discard incomplete projection rows", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  for (const incident of ["cancel", "denial", "abort"]) {
    await privatePrefix(page, { limit: 100 });
    assert.equal(await page.evaluate(() => window.pageSize), 100);
    if (incident === "cancel") await page.evaluate(() => window.subscription.cancel());
    else if (incident === "denial") await send(page, { status: 403 }, "error");
    else {
      await page.evaluate(() => {
        const put = IDBObjectStore.prototype.put;
        IDBObjectStore.prototype.put = function (...args) {
          const wr = put.apply(this, args);
          if (this.name === "views") {
            IDBObjectStore.prototype.put = put;
            this.transaction.abort();
          }
          return wr;
        };
      });
      await send(page, finishPrefix);
      await page.waitForFunction(() => window.storageErrors > 0);
    }
    await page.waitForFunction(async () => !(await window.disk()).parts);
    assert.deepEqual(await page.evaluate(() => window.disk()), { views: 0, parts: 0, pending: 0 });
  }
  await privatePrefix(page);
  const restart = await browser.open(true);
  await open(restart, { mode: "cached" });
  assert.deepEqual(await restart.evaluate(() => window.events), [null]);
  assert.deepEqual(await storedParts(restart), []);
});

test("a missing staged block cannot advance an incomplete cut; cancellation at commit leaves only the complete view", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await privatePrefix(page, { mode: "once" });
  await page.evaluate(async () => {
    const db = await new Promise((resolve) => {
      const req = indexedDB.open("flower.offline-actions");
      req.onsuccess = () => resolve(req.result);
    });
    const tx = db.transaction("viewParts", "readwrite");
    const parts = tx.objectStore("viewParts");
    const keys = parts.getAllKeys(undefined, 1);
    keys.onsuccess = () => parts.delete(keys.result[0]);
    await new Promise((resolve) => (tx.oncomplete = resolve));
    db.close();
    const put = IDBObjectStore.prototype.put;
    IDBObjectStore.prototype.put = function (...args) {
      const wr = put.apply(this, args);
      if (this.name === "views") window.subscription.cancel();
      return wr;
    };
  });
  await send(page, finishPrefix);
  await page.waitForFunction(async () => (await window.disk()).views === 1);
  assert.equal(await page.evaluate(async () => (await window.disk()).pending), 0);
  const next = await browser.open(true);
  await open(next, { mode: "cached" });
  assert.equal(await next.evaluate(() => window.events.at(-1).count), 1199);
});

test("late staged completion cannot erase a newly admitted session before notices arrive", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await page.evaluate(() => {
    window.BroadcastChannel = undefined;
    window.addEventListener("storage", (event) => event.stopImmediatePropagation(), true);
  });
  await privatePrefix(page);
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await peer.evaluate(async () => {
    const { createClient } = await import("/sdk/index.js");
    const app = createClient({ endpoint: location.origin, db: "delivery", module: "routes" });
    await app.invalidateOfflineScope({ account: "Alice" });
  });
  await open(peer, { mode: "once" });
  await send(peer, { ...initial, revision: "9", cursor: "new" });
  await peer.waitForFunction(() => window.events.at(-1)?.cursor === "new");
  await send(page, finishPrefix);
  await page.waitForFunction(() => window.events.length === 2);
  assert.deepEqual(await page.evaluate(() => window.events), [null, null]);
  const next = await browser.open(true);
  await open(next, { mode: "cached" });
  assert.equal(await next.evaluate(() => window.events.at(-1)?.cursor), "new");
});

test("inserting into a dense key interval preserves canonical order and bounded replacements", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await privatePrefix(page);
  await send(page, finishPrefix);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  const keys = Array.from({ length: 110 }, (_, i) => String(110 - i).padStart(5, "0"));
  await send(page, {
    ...delta,
    revision: "5",
    complete: true,
    examined: keys.length,
    changes: keys.map((k) => [k, { label: "same" }]),
  });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  await send(page, {
    ...delta,
    base: "b",
    cursor: "c",
    revision: "6",
    complete: true,
    changes: [["00024", null]],
  });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "c");
  const expected = keys
    .filter((k) => k !== "00024")
    .sort()
    .slice(10, 65);
  const local = () =>
    window.events
      .at(-1)
      .read({ search: { field: "label", text: "same" }, offset: 10, limit: 55 })
      .map(([k]) => k);
  assert.deepEqual(await page.evaluate(local), expected);
  const cold = await browser.open(true);
  await open(cold, { mode: "cached" });
  assert.deepEqual(await cold.evaluate(local), expected);
});

test("an equal cursor from a concurrent download does not imply matching block boundaries", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await privatePrefix(page);
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await privatePrefix(peer, { mode: "once" }, 1, true);
  await send(page, finishPrefix);
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  await send(peer, finishPrefix);
  await peer.waitForFunction(() => window.events.at(-1)?.cursor === "a");
  // The alternative layout is now on disk. A removal must target its
  // actual block or replace the entire view, even with an equal base cursor.
  await send(page, { ...delta, revision: "5", changes: [["000003", null]], complete: true });
  await page.waitForFunction(() => window.events.at(-1)?.cursor === "b");
  const cold = await browser.open(true);
  await open(cold, { mode: "cached" });
  assert.deepEqual(
    await cold.evaluate(() => [window.events.at(-1)?.count, window.events.at(-1)?.get("000003")]),
    [1198, undefined],
  );
});

test("incomplete downloads are bounded and expired prefixes are reclaimed across keys", async (t) => {
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const { page } = browser;
  await privatePrefix(page);
  for (let i = 2; i <= 5; i++) {
    const other = await page.context().newPage();
    await other.goto(proxy.url);
    await privatePrefix(other, { visibility: String(i) }, Math.min(i, 4));
    if (i === 5) {
      await send(other, finishPrefix);
      await other.waitForFunction(() => window.events.at(-1)?.cursor === "a");
    }
  }
  assert.deepEqual(await page.evaluate(() => window.disk()), { views: 1, parts: 121, pending: 4 });
  const fresh = await page.context().newPage();
  await fresh.goto(proxy.url);
  await fresh.evaluate(() => {
    const now = Date.now();
    Date.now = () => now + 65_000;
  });
  await privatePrefix(fresh, { visibility: "fresh" });
  assert.deepEqual(await fresh.evaluate(() => window.disk()), { views: 1, parts: 49, pending: 1 });
});
