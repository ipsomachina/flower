import assert from "node:assert/strict";
import test from "node:test";
import { createClient } from "@ipsomachina/flower-browser";
import { createPagingClient } from "../dist/client.js";
import { sharedWatch } from "../dist/coordinator.js";
import { defaultMaxWatchEventBytes } from "../dist/sse.js";
import { startWatch } from "../dist/watch.js";

// Use real message ports so the worker consumes the whole SSE chunk before
// the client can acknowledge the first update.
const worker = new EventTarget();
let activeWorker;
globalThis.addEventListener = worker.addEventListener.bind(worker);
globalThis.SharedWorker = class {
  constructor() {
    const { port1, port2 } = new MessageChannel();
    activeWorker = this;
    this.port = port1;
    worker.dispatchEvent(new MessageEvent("connect", { ports: [port2] }));
  }
};
await import("../dist/shared-worker.js");

function watchFixture(t) {
  const fetches = t.mock.method(globalThis, "fetch", async () => {
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode('event: snapshot\ndata: {"revision":1,"value":"ok"}\n\n'),
        );
      },
    });
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  });
  function subscribe(maxWatchEventBytes) {
    const app = createClient({
      endpoint: "https://example.test/",
      db: "db",
      module: "test",
      sharedWorker: true,
      maxWatchEventBytes,
    });
    const result = Promise.withResolvers();
    const watch = app.watch(
      "view",
      {},
      {
        onSnapshot: (snapshot) => result.resolve(snapshot.value),
        onError: (error) => result.resolve(error.kind),
      },
    );
    t.after(() => watch.cancel());
    return result.promise;
  }
  return { fetches, subscribe };
}

test("shared watches respect each client's event byte budget", { timeout: 5000 }, async (t) => {
  const { fetches, subscribe } = watchFixture(t);
  assert.equal(await subscribe(128), "ok");
  assert.equal(await subscribe(128), "ok");
  assert.equal(await subscribe(8), "invalid-response");
  assert.equal(fetches.mock.callCount(), 2);
});

test("a tab enforces a custom watch limit locally with an older worker", {
  timeout: 5000,
}, async (t) => {
  const original = globalThis.SharedWorker;
  t.after(() => {
    globalThis.SharedWorker = original;
  });
  globalThis.SharedWorker = class {
    constructor() {
      const { port1, port2 } = new MessageChannel();
      this.port = port1;
      port2.onmessage = ({ data }) => {
        if (data.type === "watch") {
          port2.postMessage({ type: "snapshot", snapshot: { revision: 1n, value: "shared" } });
        }
      };
      port2.postMessage({ type: "ready" });
    }
  };
  const { fetches, subscribe } = watchFixture(t);
  assert.equal(await subscribe(), "shared");
  assert.equal(await subscribe(8), "invalid-response");
  assert.equal(fetches.mock.callCount(), 1);
});

test("older tabs can share a default-sized watch with a newer tab", {
  timeout: 5000,
}, async (t) => {
  const { fetches } = watchFixture(t);
  const controller = new AbortController();
  t.after(() => controller.abort());
  const request = { type: "watch", scope: "", payload: "{}", url: "https://example.test/" };
  for (const options of [{}, { maxWatchEventBytes: defaultMaxWatchEventBytes }]) {
    const remote = await sharedWatch(
      true,
      { ...request, ...options },
      controller.signal,
      assert.fail,
    );
    const result = Promise.withResolvers();
    remote.consume(result.resolve).then(result.reject);
    assert.equal((await result.promise).value, "ok");
  }
  assert.equal(fetches.mock.callCount(), 1);
});

async function retrySharedPage(t, staleVersion) {
  let fetches = 0;
  let continuations = 0;
  const ready = { group: "routes", incarnation: "12" };
  t.mock.method(globalThis, "fetch", async (url) => {
    if (new URL(url).pathname === "/v1/query") {
      continuations++;
      return Response.json({
        ok: true,
        value: { version: "v2", cursor: null },
        read_token: { ...ready, version: 1, database: "db", revision: "2", position: "3" },
      });
    }
    const revision = ++fetches;
    const history = revision === 1 && !staleVersion ? null : ready;
    const value = { version: `v${revision}`, cursor: staleVersion ? "next" : null };
    const frame = JSON.stringify({ history, revision, value });
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(`event: snapshot\ndata: ${frame}\n\n`));
      },
    });
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  });
  const app = createPagingClient({
    endpoint: "https://example.test/",
    db: "db",
    module: "test",
    sharedWorker: true,
  });
  const view = { scope: { account: "alice" }, version: "1" };
  const started = Promise.withResolvers();
  const peer = app.watchOffline(
    "route",
    {},
    {
      ...view,
      onState(state) {
        if (state.kind === "confirmed") started.resolve();
      },
    },
  );
  t.after(() => peer.cancel());
  await started.promise;
  const done = Promise.withResolvers();
  const errors = [];
  const paged = app.watchOfflinePages("route", () => ({}), {
    ...view,
    cacheArgs: {},
    pageTimeoutMs: 1000,
    retryDelayMs: 10,
    maxRetryDelayMs: 100,
    collect: async (first, next) => (first.cursor ? next({ cursor: first.cursor }) : first),
    onState(state) {
      if (state.kind === "confirmed") done.resolve(state.snapshot.history);
    },
    onError(error, reconnecting) {
      errors.push([error.message, reconnecting]);
      if (!reconnecting || errors.length > 1) done.resolve();
    },
  });
  t.after(() => paged.cancel());
  assert.deepEqual(await done.promise, ready);
  assert.deepEqual(errors, [
    [staleVersion ? "The view changed during pagination" : "Watch history is not ready", true],
  ]);
  assert.equal(continuations, staleVersion ? 2 : 0);
  assert.equal(fetches, 2);
  assert.deepEqual(peer.latest.snapshot.history, staleVersion ? ready : null);
  assert.equal(peer.latest.snapshot.value.version, "v1");
}

test(
  "a paged startup retry obtains a history while a peer holds the old stream",
  {
    timeout: 5000,
  },
  (t) => retrySharedPage(t, false),
);

test(
  "a changed continuation bypasses a peer's stale first page on retry",
  {
    timeout: 5000,
  },
  (t) => retrySharedPage(t, true),
);

test("a worker that starts but loses each watch cannot trap reconnects", {
  timeout: 5000,
}, async (t) => {
  const original = globalThis.SharedWorker;
  t.after(() => {
    globalThis.SharedWorker = original;
  });
  let connections = 0;
  globalThis.SharedWorker = class {
    constructor() {
      connections++;
      const { port1, port2 } = new MessageChannel();
      this.port = port1;
      port2.onmessage = ({ data }) => {
        if (data.type === "watch") port2.close();
      };
      port2.postMessage({ type: "ready" });
    }
  };
  const local = t.mock.method(
    globalThis,
    "fetch",
    async () =>
      new Response('event: snapshot\ndata: {"revision":1,"value":"local"}\n\n', {
        headers: { "content-type": "text/event-stream" },
      }),
  );
  const app = createClient({
    endpoint: "https://example.test/",
    db: "db",
    module: "test",
    sharedWorker: true,
  });
  const done = Promise.withResolvers();
  const failures = [];
  const watch = app.watch(
    "view",
    {},
    {
      onSnapshot(snapshot) {
        watch.cancel();
        done.resolve(snapshot);
      },
      onError(error, retry) {
        failures.push([error.kind, retry]);
        if (failures.length > 1 || !retry) done.resolve();
      },
    },
  );
  t.after(() => watch.cancel());
  assert.deepEqual(await done.promise, { value: "local", revision: 1n, reset: true });
  assert.deepEqual(failures, [["transport", true]]);
  assert.equal(connections, 1);
  assert.equal(local.mock.callCount(), 1);
});

test("throttled tabs ping a live worker before declaring it lost", { timeout: 5000 }, async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
  let tick;
  t.mock.method(globalThis, "setInterval", (callback) => {
    tick = callback;
  });
  let source;
  const body = new ReadableStream({
    start(controller) {
      source = controller;
    },
  });
  const send = (text) => source.enqueue(new TextEncoder().encode(text));
  t.mock.method(
    globalThis,
    "fetch",
    async () => new Response(body, { headers: { "content-type": "text/event-stream" } }),
  );
  const controller = new AbortController();
  t.after(() => controller.abort());
  const request = { type: "watch", scope: "", payload: "{}", url: "https://example.test/" };
  const remote = await sharedWatch(true, request, controller.signal, assert.fail);
  const first = Promise.withResolvers();
  const ended = remote.consume(first.resolve);
  send('event: snapshot\ndata: {"revision":1,"value":"first"}\n\n');
  await first.promise;
  const port = activeWorker.port;
  // The worker still receives heartbeats, but a hidden tab only runs its
  // interval once a minute, with some scheduling jitter.
  for (let minute = 0; minute < 2; minute++) {
    for (let i = 0; i < 2; i++) {
      t.mock.timers.tick(33_000);
      send(": heartbeat\n\n");
      await new Promise(setImmediate);
    }
    const pong = Promise.withResolvers();
    port.addEventListener("message", (e) => pong.resolve(e.data.type), { once: true });
    tick();
    assert.equal(await Promise.race([pong.promise, ended]), "pong");
  }
  // A genuinely unanswered ping still triggers recovery.
  t.mock.method(port, "postMessage", () => {});
  tick();
  t.mock.timers.tick(31_000);
  tick();
  assert.equal((await ended).kind, "transport");
});

async function watchBurst(t, ending = "") {
  const chunk =
    'event: snapshot\ndata: {"revision":1,"value":"first"}\n\n' +
    'event: reset\ndata: {"revision":2,"value":"reset"}\n\n' +
    'event: snapshot\ndata: {"revision":3,"value":"last"}\n\n' +
    ending;
  t.mock.method(
    globalThis,
    "fetch",
    async () => new Response(chunk, { headers: { "content-type": "text/event-stream" } }),
  );
  const app = createClient({
    endpoint: "https://example.test/",
    db: "db",
    module: "test",
    sharedWorker: true,
  });
  const updates = [];
  const done = Promise.withResolvers();
  const subscription = app.watch(
    "view",
    {},
    {
      onSnapshot: ({ value, reset }) => updates.push([value, reset]),
      onError: ({ kind }, retry) =>
        done.resolve({ updates, kind, retry, latest: subscription.latest?.value }),
    },
  );
  t.after(() => subscription.cancel());
  return done.promise;
}

test("the shared watch delivers the last coalesced snapshot before disconnecting", async (t) => {
  assert.deepEqual(await watchBurst(t), {
    updates: [
      ["first", true],
      ["last", true],
    ],
    kind: "transport",
    retry: true,
    latest: "last",
  });
});

test("a shared watch drops pending snapshots when access is revoked", async (t) => {
  const denial = 'event: error\ndata: {"code":"forbidden","message":"denied"}\n\n';
  assert.deepEqual(await watchBurst(t, denial), {
    updates: [["first", true]],
    kind: "authorization",
    retry: false,
    latest: undefined,
  });
});

test("losing the worker after denial headers cannot restart a refused watch", async (t) => {
  const body = new ReadableStream();
  t.mock.method(globalThis, "fetch", async () => new Response(body, { status: 403 }));
  const request = { type: "watch", scope: "", payload: "{}", url: "https://example.test/" };
  const done = Promise.withResolvers();
  const subscription = startWatch(
    (signal) => sharedWatch(true, request, signal, assert.fail),
    new AbortController().signal,
    {
      onSnapshot: assert.fail,
      onError: (error, retry) => done.resolve({ status: error.status, retry }),
    },
    () => activeWorker.onerror(new Event("error")),
  );
  t.after(() => subscription.cancel());
  assert.deepEqual(await done.promise, { status: 403, retry: false });
});
