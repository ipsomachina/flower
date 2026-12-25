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
