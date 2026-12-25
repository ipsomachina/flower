import assert from "node:assert/strict";
import test from "node:test";
import { createClient } from "@flower-local/browser";
import { sharedWatch } from "../dist/coordinator.js";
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

test("a hidden tab keeps a healthy shared watch and drops an unresponsive one", async (t) => {
  t.mock.method(
    globalThis,
    "fetch",
    async () =>
      new Response(new ReadableStream(), { headers: { "content-type": "text/event-stream" } }),
  );
  // Browsers can run a hidden tab's timers once a minute. The worker keeps
  // its own clock, so watch for either side giving up.
  let tick;
  const { setInterval: startInterval } = globalThis;
  t.mock.method(globalThis, "setInterval", (callback, delay) => {
    if (delay !== 10_000) return startInterval(callback, delay);
    tick = callback;
    return startInterval(() => {}, 1 << 30);
  });
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const expiries = [];
  const { setTimeout: startTimeout } = globalThis;
  t.mock.method(globalThis, "setTimeout", (callback, delay, ...args) => {
    if (callback.name === "close") expiries.push(delay);
    return startTimeout(callback, delay, ...args);
  });
  const controller = new AbortController();
  t.after(() => controller.abort());
  const request = { type: "watch", scope: "", payload: "{}", url: "https://example.test/" };
  const remote = await sharedWatch(true, request, controller.signal, assert.fail);
  let ended;
  void remote.consume(assert.fail, assert.fail).then((error) => {
    ended = error;
  });
  const settle = () => new Promise((resolve) => startTimeout(resolve, 20));
  for (let minute = 0; minute < 10; minute++) {
    now += 60_000;
    tick();
    await settle();
    assert.equal(ended, undefined, `minute ${minute}`);
  }
  assert.ok(expiries.length > 1);
  assert.ok(expiries.every((delay) => delay > 2 * 60_000));
  // Three unanswered pings end the watch at the next tick.
  activeWorker.port.onmessage = null;
  for (let i = 0; i < 3; i++) tick();
  await settle();
  assert.equal(ended, undefined);
  tick();
  await settle();
  assert.equal(ended.kind, "transport");
});
