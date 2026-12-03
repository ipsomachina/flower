import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { createClient } from "@flower-local/browser";
import { readEvents } from "../dist/sse.js";
import { startWatch } from "../dist/watch.js";
import { materializedBytes } from "../dist/watch-patch.js";

const encoder = new TextEncoder();
const headers = { "content-type": "text/event-stream; charset=utf-8" };
const snapshot = (revision, value) =>
  `event: snapshot\ndata: ${JSON.stringify({ revision, id: revision, history: null, value })}\n\n`;

function stream(contentType = headers["content-type"]) {
  let controller;
  let canceled = false;
  const body = new ReadableStream({
    start(streamController) {
      controller = streamController;
    },
    cancel() {
      canceled = true;
    },
  });
  return {
    response: new Response(body, { headers: { "content-type": contentType } }),
    send: (text) => controller.enqueue(typeof text === "string" ? encoder.encode(text) : text),
    close: () => controller.close(),
    fail: () => controller.error(new TypeError("connection lost")),
    get canceled() {
      return canceled;
    },
  };
}

function observe(open, signal = new AbortController().signal, deltas = false) {
  const values = [];
  const errors = [];
  const sub = startWatch(open, signal, {
    deltas,
    onSnapshot: (value) => values.push(value),
    onError: (error, reconnecting) => errors.push({ error, reconnecting }),
  });
  return { sub, values, errors };
}

function refusal(code, message) {
  const scopeChanged = code === "watch_scope_changed";
  const problem = {
    code,
    message,
    status: scopeChanged ? 503 : 403,
    origin: scopeChanged ? "host" : "authorization",
    execution: "not_started",
    retryable: scopeChanged,
  };
  return `event: error\ndata: ${JSON.stringify({ ok: false, code, message, problem })}\n\n`;
}

function jsonError(status, code) {
  return Response.json({ ok: false, code, message: code }, { status });
}

test("cancelling after one frame stops decoding the rest of the same chunk", async () => {
  const source = stream();
  const controller = new AbortController();
  source.send(Uint8Array.of(...encoder.encode(`${snapshot(1, "first")}data: `), 0xff, 10, 10));
  const frames = [];
  for await (const frame of readEvents(source.response.body, controller.signal)) {
    frames.push(frame.type);
    controller.abort();
  }
  assert.deepEqual(frames, ["snapshot"]);
  assert.equal(source.canceled, true);
});

test("decodes fragmented UTF-8, multiple data lines, comments, BOM, and SSE line endings", async () => {
  const source = stream();
  const { sub, values, errors } = observe(async () => source.response);
  const text =
    '\ufeff: watching\r\n\r\nevent: snapshot\rdata: {"revision":9,"id":0,"history":null,\r\ndata: "value":"été 🪴"}\n\revent: later\ndata: ignored\n\nevent:snapshot\r\ndata:{"revision":10,"id":1,"history":null,"value":null}\r\n\r\n';
  for (const byte of encoder.encode(text)) source.send(Uint8Array.of(byte));
  await settled();
  assert.deepEqual(values, [
    { revision: 9n, id: 0n, history: null, value: "été 🪴", reset: true },
    { revision: 10n, id: 1n, history: null, value: null, reset: false },
  ]);
  assert.equal(sub.latest, values[1]);
  assert.deepEqual(errors, []);
  sub.cancel();
  assert.equal(sub.latest, undefined);
  assert.equal(source.canceled, true);
});

test("validates published history fixtures and preserves large snapshot counters", async () => {
  const fixtures = JSON.parse(
    await readFile(
      new URL("../../../web/docs/assets/protocol/v1.fixtures.json", import.meta.url),
      "utf8",
    ),
  );
  for (const fixture of fixtures.filter((entry) => entry.kind === "history")) {
    const source = stream();
    const { sub, values, errors } = observe(async () => source.response);
    source.send(
      `event: snapshot\ndata: {"history":${JSON.stringify(fixture.payload)},"revision":9007199254740993,"id":18446744073709551615,"value":{"revision":2}}\n\n`,
    );
    await settled();
    if (fixture.valid) {
      assert.deepEqual(
        sub.latest,
        {
          revision: 9007199254740993n,
          id: 18446744073709551615n,
          value: { revision: 2 },
          history: fixture.payload,
          reset: true,
        },
        fixture.name,
      );
      assert.deepEqual(errors, []);
    } else {
      assert.equal(errors[0]?.error.kind, "invalid-response", fixture.name);
      assert.deepEqual(values, []);
    }
    sub.cancel();
  }
});

test("stops on a malformed frame, unexpected delta, bad utf-8, or overlong unterminated line", async () => {
  for (const chunk of [
    'event: snapshot\ndata: {"revision":1}\n\n',
    'event: patch\ndata: {"patch":[]}\n\n',
    Uint8Array.of(...encoder.encode("data: "), 255, 10, 10),
    new Uint8Array(16 * 1024 * 1024 + 1).fill(97),
  ]) {
    const source = stream();
    const { errors, values } = observe(async () => source.response);
    source.send(chunk);
    await settled();
    assert.equal(errors[0]?.error.kind, "invalid-response");
    assert.equal(errors[0]?.reconnecting, false);
    assert.deepEqual(values, []);
    assert.equal(source.canceled, true);
  }
});

test("classifies a refusal on open and a declared error after opening", async () => {
  const denied = observe(async () => jsonError(403, "unauthorized"));
  await settled();
  assert.equal(denied.errors[0]?.error.kind, "authorization");
  assert.equal(denied.errors[0]?.error.status, 403);
  assert.equal(denied.errors[0]?.reconnecting, false);

  const source = stream();
  const { values, errors } = observe(async () => source.response);
  const problem = {
    status: 422,
    code: "CLOSED",
    message: "Closed",
    details: { id: 42 },
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  source.send(snapshot(1, true));
  source.send(
    `event: error\ndata: ${JSON.stringify({ ok: false, code: "CLOSED", message: "Closed", problem })}\n\n`,
  );
  await settled();
  assert.equal(values.length, 1);
  assert.equal(errors[0]?.reconnecting, false);
  assert.equal(errors[0]?.error.kind, "business");
  assert.equal(errors[0].error.status, 422);
  assert.deepEqual(errors[0].error.declared("CLOSED").details, { id: 42 });
  assert.equal(source.canceled, true);
});

test("reopens after failures with increasing delay and marks a fresh baseline after EOF", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = stream();
  const second = stream();
  let attempts = 0;
  const { sub, values, errors } = observe(async () => {
    switch (++attempts) {
      case 1:
        throw new TypeError("offline");
      case 2:
        return jsonError(503, "overloaded");
      case 3:
        return first.response;
      default:
        return second.response;
    }
  });
  await settled();
  assert.equal(errors[0]?.error.kind, "transport");
  assert.equal(errors[0]?.reconnecting, true);
  t.mock.timers.tick(249);
  await settled();
  assert.equal(attempts, 1);
  t.mock.timers.tick(1);
  await settled();
  assert.equal(errors[1]?.error.code, "overloaded");
  t.mock.timers.tick(499);
  await settled();
  assert.equal(attempts, 2);
  t.mock.timers.tick(1);
  first.send(snapshot(8, "first"));
  first.send(snapshot(9, "live"));
  first.send(
    'event: snapshot\ndata: {"revision":10,"id":10,"history":null,"value":"undispatched"}',
  );
  first.close();
  await settled();
  assert.equal(sub.latest.value, "live");
  assert.equal(errors[2]?.error.kind, "transport");
  t.mock.timers.tick(250);
  second.send(snapshot(14, "current"));
  await settled();
  assert.equal(attempts, 4);
  assert.deepEqual(
    values.map(({ value, reset }) => [value, reset]),
    [
      ["first", true],
      ["live", false],
      ["current", true],
    ],
  );
  sub.cancel();
});

test("uses native retry advice and cancels while waiting to reconnect", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let attempts = 0;
  const source = stream();
  const { sub, errors } = observe(async () => {
    attempts++;
    return source.response;
  });
  source.send(
    'event: error\ndata: {"ok":false,"code":"shutdown","message":"restart","problem":{"status":503,"code":"shutdown","message":"restart","origin":"host","execution":"unknown","retryable":true,"retry_after_ms":2200}}\n\n',
  );
  await settled();
  assert.equal(errors[0]?.reconnecting, true);
  assert.equal(errors[0]?.error.retryAfterMs, 2200n);
  assert.equal(source.canceled, true);
  t.mock.timers.tick(2199);
  await settled();
  assert.equal(attempts, 1);
  sub.cancel();
  t.mock.timers.tick(30_000);
  await settled();
  assert.equal(attempts, 1);
  assert.equal(errors.length, 1);
});

test("revocation and server-side identity changes clear the last value before reporting", async () => {
  for (const code of ["watch_scope_changed", "unauthorized"]) {
    const source = stream();
    const errors = [];
    const sub = startWatch(async () => source.response, new AbortController().signal, {
      onSnapshot() {},
      onError(error, reconnecting) {
        errors.push({ code: error.code, reconnecting, latest: sub.latest });
      },
    });
    source.send(snapshot(2, "private"));
    await settled();
    assert.equal(sub.latest.value, "private");
    source.send(refusal(code, "ended"));
    await settled();
    assert.deepEqual(errors, [{ code, reconnecting: false, latest: undefined }]);
    assert.equal(source.canceled, true);
  }
});

test("a declared error can share the watch scope-change code", async () => {
  const source = stream();
  const code = "watch_scope_changed";
  const errors = [];
  const sub = startWatch(async () => source.response, new AbortController().signal, {
    onSnapshot() {},
    onError(error, reconnecting) {
      errors.push([error.kind, error.code, reconnecting, sub.latest?.value]);
    },
  });
  source.send(snapshot(2, "cached"));
  const problem = {
    status: 422,
    code,
    message: "Invalid filter",
    details: { filter: "mine" },
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  source.send(
    `event: error\ndata: ${JSON.stringify({ ok: false, code, message: problem.message, problem })}\n\n`,
  );
  await settled();
  assert.deepEqual(errors, [["business", code, false, "cached"]]);
  assert.equal(sub.latest, undefined);
});

test("honors the server's watch forward advice", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = stream();
  const next = stream();
  let attempts = 0;
  const { sub, errors, values } = observe(async () => (++attempts === 1 ? first : next).response);
  first.send(snapshot(19, "last"));
  const problem = {
    status: 503,
    code: "forward",
    message: "leadership moved; leader is None",
    origin: "host",
    execution: "unknown",
    retryable: true,
  };
  first.send(
    `event: error\ndata: ${JSON.stringify({ ok: false, code: problem.code, message: problem.message, problem })}\n\n`,
  );
  await settled();
  assert.equal(errors[0]?.error.status, 503);
  assert.equal(errors[0]?.reconnecting, true);
  assert.equal(first.canceled, true);
  t.mock.timers.tick(250);
  await settled();
  assert.equal(attempts, 2);
  next.send(snapshot(21, "current"));
  await settled();
  assert.equal(values.at(-1).value, "current");
  assert.equal(values.at(-1).reset, true);
  sub.cancel();
});

test("identity invalidation and cancellation interrupt a pending read or open", async (t) => {
  const source = stream();
  const identity = new AbortController();
  const { sub, values, errors } = observe(async () => source.response, identity.signal);
  source.send(snapshot(2, "A"));
  await settled();
  source.send(snapshot(3, "stale"));
  identity.abort();
  assert.equal(sub.latest, undefined);
  await settled();
  assert.equal(source.canceled, true);
  assert.equal(values.length, 1);
  assert.deepEqual(errors, []);

  const user = new AbortController();
  const late = stream();
  const scheduled = t.mock.method(globalThis, "setTimeout");
  const cleared = t.mock.method(globalThis, "clearTimeout");
  let resolve;
  let active;
  const pending = startWatch(
    (signal) => {
      active = signal;
      return new Promise((done) => {
        resolve = done;
      });
    },
    new AbortController().signal,
    {
      signal: user.signal,
      onSnapshot: assert.fail,
      onError: assert.fail,
    },
  );
  await settled();
  const timeout = scheduled.mock.calls.find((call) => call.arguments[1] === 20_000).result;
  user.abort();
  assert.equal(active.aborted, true);
  assert.ok(cleared.mock.calls.some((call) => call.arguments[0] === timeout));
  resolve(late.response);
  await settled();
  assert.equal(late.canceled, true);
  assert.equal(pending.latest, undefined);
});

test("recovers from a stalled connection, counting heartbeat comments as activity", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const source = stream();
  const next = stream();
  let attempts = 0;
  const { sub, errors } = observe(async () => (++attempts === 1 ? source.response : next.response));
  source.send(snapshot(1, "old"));
  await settled();
  t.mock.timers.tick(40_000);
  source.send(": watching\n\n");
  await settled();
  t.mock.timers.tick(44_999);
  source.send(new Uint8Array()); // An empty transport read is not a heartbeat.
  await settled();
  assert.deepEqual(errors, []);
  t.mock.timers.tick(1);
  await settled();
  assert.equal(source.canceled, true);
  assert.equal(errors[0]?.error.kind, "transport");
  assert.equal(errors[0]?.reconnecting, true);
  t.mock.timers.tick(250);
  next.send(snapshot(8, "current"));
  await settled();
  assert.equal(sub.latest.value, "current");
  assert.equal(sub.latest.reset, true);
  sub.cancel();
});

test("retries a gateway outage and a broken stream, but honors a proxy denial", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const source = stream();
  let attempts = 0;
  const { errors } = observe(async () => {
    if (++attempts === 1) return new Response("Bad gateway", { status: 502 });
    if (attempts === 2) return source.response;
    return new Response("Forbidden", { status: 403 });
  });
  await settled();
  assert.equal(errors[0]?.error.status, 502);
  assert.equal(errors[0]?.reconnecting, true);
  t.mock.timers.tick(250);
  source.send(snapshot(1, true));
  await settled();
  source.fail();
  await settled();
  assert.equal(errors[1]?.error.kind, "transport");
  assert.equal(errors[1]?.reconnecting, true);
  t.mock.timers.tick(250);
  await settled();
  assert.equal(errors[2]?.error.status, 403);
  assert.equal(errors[2]?.reconnecting, false);
});

test("rejects an incompatible protocol or media type before reading", async () => {
  for (const invalid of [
    { ...headers, "x-flower-protocol-version": "2" },
    { "content-type": "text/plain" },
    { "content-type": "text/event-stream; flower-envelope=3" },
    { "content-type": "text/event-stream; flower-envelope=2; flower-envelope=2" },
  ]) {
    const source = stream();
    const response = new Response(source.response.body, { headers: invalid });
    const { errors } = observe(async () => response);
    await settled();
    assert.equal(errors[0]?.error.kind, "invalid-response");
    assert.equal(errors[0]?.reconnecting, false);
    assert.equal(source.canceled, true);
  }
});

test("public watch freezes query arguments and invalidates a changed identity before reopening", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const streams = [stream(), stream()];
  const requests = [];
  let credential = { bearer: "user-A" };
  const client = createClient({
    endpoint: "https://example.test/",
    db: "kitchen",
    module: "pizza",
    credentials: () => credential,
    fetch: async (url, init) => {
      assert.equal(url.pathname, "/v1/watch");
      assert.equal(init.method, "POST");
      assert.equal(new Headers(init.headers).get("accept"), "text/event-stream");
      requests.push(JSON.parse(init.body));
      return streams[requests.length - 1].response;
    },
  });
  const args = { after: null };
  const events = [];
  const subscription = client.watch("pizza.world", args, {
    onSnapshot: (s) => events.push(["snapshot", s.value]),
    onError: (error, reconnecting) =>
      events.push([error.code ?? error.kind, reconnecting, subscription.latest?.value]),
  });
  const expected = {
    db: "kitchen",
    module: "pizza",
    name: "pizza.world",
    args: { after: null },
    deltas: false,
    watch_envelope: 2,
    credentials: { bearer: "user-A" },
  };
  args.after = "changed";
  streams[0].send(snapshot(1, "A"));
  streams[0].close();
  await settled();
  t.mock.timers.tick(250);
  streams[1].send(snapshot(2, "A2"));
  streams[1].close();
  await settled();
  assert.deepEqual(requests, [expected, expected]);
  assert.equal(subscription.latest.value, "A2");
  credential = { bearer: "user-B" };
  t.mock.timers.tick(250);
  await settled();
  assert.equal(subscription.latest, undefined);
  assert.equal(requests.length, 2);
  assert.deepEqual(events, [
    ["snapshot", "A"],
    ["transport", true, "A"],
    ["snapshot", "A2"],
    ["transport", true, "A2"],
    ["client_identity_changed", false, undefined],
  ]);
});

test("explicit identity invalidation clears every active watch and drops queued deliveries synchronously", async () => {
  const streams = [stream(), stream(), stream()];
  let opens = 0;
  const client = createClient({
    endpoint: "https://example.test/",
    db: "db",
    module: "test",
    fetch: async () => streams[opens++].response,
  });
  const received = [];
  const options = {
    deltas: true,
    onSnapshot: ({ value }) => received.push(value),
    onError: assert.fail,
  };
  const a = client.watch("private", {}, options);
  const b = client.watch("private", {}, options);
  streams[0].send(snapshot(1, "visible"));
  streams[1].send(identified(1, '"visible"'));
  await settled();
  assert.equal(a.latest.value, "visible");
  assert.equal(b.latest.value, "visible");
  streams[1].send(patch(2, 1, '[{"op":"replace","path":"","value":"stale"}]'));
  client.invalidateIdentity();
  assert.equal(a.latest, undefined);
  assert.equal(b.latest, undefined);
  await settled();
  assert.deepEqual(received, ["visible", "visible"]);
  assert.equal(streams[0].canceled, true);
  assert.equal(streams[1].canceled, true);
  const fresh = client.watch("private", {}, options);
  streams[2].send(snapshot(3, "new account"));
  await settled();
  assert.equal(fresh.latest.value, "new account");
  fresh.cancel();
});

test("times out a watch that never receives response headers and reopens it", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const source = stream();
  const late = stream();
  let firstSignal;
  let releaseFirst;
  let attempts = 0;
  const { sub, values, errors } = observe(async (signal) => {
    if (++attempts > 1) return source.response;
    firstSignal = signal;
    return new Promise((resolve) => {
      releaseFirst = resolve;
    });
  });
  try {
    await settled();
    t.mock.timers.tick(20_000);
    await settled();
    assert.equal(firstSignal.aborted, true);
    assert.equal(errors[0]?.error.kind, "transport");
    assert.equal(errors[0]?.reconnecting, true);
    t.mock.timers.tick(250);
    source.send(snapshot(9, "recovered"));
    await settled();
    assert.equal(sub.latest.value, "recovered");
    late.send(snapshot(2, "stale"));
    releaseFirst(late.response);
    await settled();
    assert.equal(late.canceled, true);
    assert.deepEqual(
      values.map(({ value }) => value),
      ["recovered"],
    );
    t.mock.timers.tick(20_000);
    await settled();
    assert.equal(source.canceled, false);
    assert.equal(attempts, 2);
  } finally {
    sub.cancel();
  }
});

test("honors a gateway's Retry-After and stops on an incompatible version", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let attempts = 0;
  const { sub, errors } = observe(async () => {
    if (++attempts === 1)
      return new Response("Maintenance", { status: 503, headers: { "Retry-After": "3" } });
    return Response.json(
      { ok: false, code: "overloaded", message: "Busy" },
      { status: 503, headers: { "x-flower-protocol-version": "2" } },
    );
  });
  try {
    await settled();
    assert.equal(errors[0]?.reconnecting, true);
    t.mock.timers.tick(2999);
    await settled();
    assert.equal(attempts, 1);
    t.mock.timers.tick(1);
    await settled();
    assert.equal(attempts, 2);
    assert.equal(errors[1]?.error.kind, "invalid-response");
    assert.equal(errors[1]?.reconnecting, false);
  } finally {
    sub.cancel();
  }
});

test("new watch histories establish fresh baselines even within one stream", async () => {
  const source = stream();
  const { sub, values } = observe(async () => source.response);
  const send = (revision, history) =>
    source.send(
      `event: snapshot\ndata: ${JSON.stringify({ revision, id: revision, history, value: true })}\n\n`,
    );
  try {
    send(27, { group: "east", incarnation: "1" });
    send(28, { group: "east", incarnation: "1" });
    send(0, { group: "east", incarnation: "2" });
    send(1, { group: "west", incarnation: "2" });
    send(0, null);
    send(0, null);
    send(2, { group: "west", incarnation: "2" });
    await settled();
    assert.deepEqual(
      values.map(({ reset }) => reset),
      [true, false, true, true, true, false, true],
    );
  } finally {
    sub.cancel();
  }
});

test("multiline data survives empty fields, trailing comments and a late event name", async () => {
  const source = stream();
  const { sub, values, errors } = observe(async () => source.response);
  source.send(
    [
      "ignored",
      "data",
      "data: {",
      'data:"revision": 1, "id": 2, "history": null,',
      ":heartbeat",
      'data:"value": "été"',
      "data:}",
      "data:",
      "event: snapshot",
      "",
      "",
    ].join("\r\n"),
  );
  await settled();
  assert.deepEqual(values, [{ reset: true, revision: 1n, id: 2n, history: null, value: "été" }]);
  assert.deepEqual(errors, []);
  sub.cancel();
});

test("a 403 on reconnect clears the previous snapshot while its body is still arriving", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = stream();
  const denial = stream();
  let attempts = 0;
  const { sub, errors } = observe(async () =>
    ++attempts === 1 ? first.response : new Response(denial.response.body, { status: 403 }),
  );
  try {
    first.send(snapshot(9, "private"));
    first.close();
    await settled();
    assert.equal(sub.latest.value, "private");
    t.mock.timers.tick(250);
    await settled();
    assert.equal(sub.latest, undefined);
    denial.send('{"ok":false,"code":"unauthorized","message":"expired"}');
    denial.close();
    await settled();
    assert.equal(errors.at(-1).error.kind, "authorization");
    assert.equal(errors.at(-1).reconnecting, false);
  } finally {
    sub.cancel();
  }
});

test("invalid UTF-8 in an HTTP refusal cannot become a declared error", async () => {
  const bytes = Uint8Array.of(
    ...encoder.encode('{"ok":false,"code":"CLOSED","message":"'),
    0xff,
    ...encoder.encode('"}'),
  );
  const { errors } = observe(async () => new Response(bytes, { status: 422 }));
  await settled();
  assert.equal(errors[0]?.error.kind, "invalid-response");
  assert.equal(errors[0]?.error.status, 422);
  assert.equal(errors[0]?.reconnecting, false);
});

test("a missing injected fetch response is a terminal decoding error", async () => {
  const { errors } = observe(async () => null);
  await settled();
  assert.equal(errors[0]?.error.kind, "invalid-response");
  assert.equal(errors[0]?.reconnecting, false);
});

test("exposes a fragmented HTTP refusal without giving its observer control over the retry delay", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const refusal = stream();
  const live = stream();
  let attempts = 0;
  let message;
  const sub = startWatch(
    async () =>
      ++attempts === 1 ? new Response(refusal.response.body, { status: 503 }) : live.response,
    new AbortController().signal,
    {
      onSnapshot() {},
      onError(error) {
        message = error.message;
        delete error.retryAfterMs;
      },
    },
  );
  try {
    const bytes = encoder.encode(
      JSON.stringify({
        ok: false,
        code: "overloaded",
        message: "réessayer 🪴",
        retry_after_ms: 2200,
      }),
    );
    for (const byte of bytes) refusal.send(Uint8Array.of(byte));
    refusal.close();
    await settled();
    assert.equal(message, "réessayer 🪴");
    t.mock.timers.tick(2199);
    await settled();
    assert.equal(attempts, 1);
    t.mock.timers.tick(1);
    await settled();
    assert.equal(attempts, 2);
  } finally {
    sub.cancel();
  }
});

test("pre-aborted watches skip credentials, and argument getters cannot revive a retired watch", async () => {
  let reads = 0;
  let opens = 0;
  const app = createClient({
    endpoint: "https://flower.test",
    db: "sdk",
    module: "test",
    credentials() {
      reads++;
      return "old";
    },
    fetch() {
      opens++;
      return stream().response;
    },
  });
  const observer = {
    onSnapshot: () => assert.fail("stale snapshot"),
    onError: () => assert.fail("stale error"),
  };
  const skipped = app.watch(
    "q",
    { toJSON: () => assert.fail("serialized aborted watch") },
    {
      ...observer,
      signal: AbortSignal.abort(),
    },
  );
  skipped.cancel();
  assert.equal(reads, 0);
  const stale = app.watch(
    "q",
    {
      toJSON() {
        app.invalidateIdentity();
        return {};
      },
    },
    observer,
  );
  await settled();
  assert.equal(reads, 1);
  assert.equal(opens, 0);
  assert.equal(stale.latest, undefined);
  stale.cancel();
});

test("a credential provider failure on reconnect retires active watches and reports once", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const first = stream();
  const sibling = stream();
  let requests = 0;
  let peerSnapshot = "callback pending";
  let unavailable = false;
  const app = createClient({
    endpoint: "https://flower.test",
    db: "sdk",
    module: "test",
    credentials() {
      if (unavailable) throw new Error("private provider details");
      return { bearer: "user" };
    },
    fetch: async () => (++requests === 1 ? first.response : sibling.response),
  });

  function trackedWatch() {
    const errors = [];
    const sub = app.watch(
      "private",
      {},
      {
        onSnapshot() {},
        onError(error, reconnecting) {
          if (error.code === "client_credentials_unavailable" && sub === a.sub) {
            peerSnapshot = b.sub.latest;
          }
          errors.push({ error, reconnecting, latest: sub.latest?.value });
        },
      },
    );
    return { sub, errors };
  }

  const a = trackedWatch();
  const b = trackedWatch();
  const left = trackedWatch();
  left.sub.cancel();
  const navigation = new AbortController();
  app.watch(
    "private",
    {},
    { signal: navigation.signal, onSnapshot: assert.fail, onError: assert.fail },
  );
  navigation.abort();

  first.send(snapshot(10, "A"));
  sibling.send(snapshot(10, "B"));
  first.close();
  await settled();
  assert.equal(a.errors[0]?.reconnecting, true);
  assert.equal(a.sub.latest.value, "A");
  assert.equal(b.sub.latest.value, "B");

  unavailable = true;
  t.mock.timers.tick(250);
  await settled();
  t.mock.timers.tick(45_000);
  await settled();
  assert.equal(requests, 2);
  assert.equal(a.errors.length, 2);
  assert.equal(b.errors.length, 1);
  assert.equal(peerSnapshot, undefined);
  assert.deepEqual(left.errors, []);
  for (const { sub, errors } of [a, b]) {
    const { error, reconnecting, latest } = errors.at(-1);
    assert.equal(error.kind, "authorization");
    assert.equal(error.code, "client_credentials_unavailable");
    assert.equal(error.message, "Application credentials are unavailable");
    assert.equal(error.execution, "not_started");
    assert.equal(error.status, undefined);
    assert.equal(error.cause, undefined);
    assert.equal(reconnecting, false);
    assert.equal(latest, undefined);
    assert.equal(sub.latest, undefined);
  }
  assert.equal(sibling.canceled, true);
});

const identified = (id, value) =>
  `event: snapshot\ndata: {"revision":7,"id":${id},"history":{"group":"tasks","incarnation":"1"},"value":${value}}\n\n`;
const patch = (id, base, operations) =>
  `event: patch\ndata: {"revision":7,"id":${id},"base":${base},"patch":${operations.replaceAll("\n", "\ndata: ")}}\n\n`;

test("an observer can apply deltas without retaining the last delivered value", async (t) => {
  const source = stream();
  const deliveries = [];
  const view = startWatch(
    async () => source.response,
    new AbortController().signal,
    {
      deltas: true,
      onSnapshot(snapshot) {
        deliveries.push([...snapshot.value.rows]);
        snapshot.value.rows[0] = "mutated by observer";
      },
    },
    { retainLatest: false },
  );
  t.after(() => view.cancel());
  source.send(identified(1, '{"rows":["A","B"]}'));
  await settled();
  assert.equal(view.latest, undefined);
  source.send(patch(2, 1, '[{"op":"replace","path":"/rows/1","value":"C"}]'));
  await settled();
  assert.deepEqual(deliveries, [
    ["A", "B"],
    ["A", "C"],
  ]);
  assert.equal(view.latest, undefined);
});

test("matches independent full server frames for every retained result", async (t) => {
  const { frames, oracle, terminal } = JSON.parse(
    await readFile(
      new URL("../../../crates/flower-protocol/fixtures/live-watch.json", import.meta.url),
      "utf8",
    ),
  );
  assert.ok(frames.some((frame) => frame.startsWith("event: patch")));
  assert.equal(oracle.length, frames.length);
  const runs = [false, true].map((deltas) => {
    const source = stream();
    const values = [];
    const errors = [];
    const watch = startWatch(async () => source.response, new AbortController().signal, {
      deltas,
      onSnapshot: (s) => values.push(s),
      onError: (error, retry) => errors.push({ error, retry }),
    });
    t.after(() => watch.cancel());
    source.send((deltas ? frames : oracle).join("") + terminal);
    return { values, errors };
  });
  await settled();
  assert.equal(runs[0].values.length, oracle.length);
  assert.deepEqual(runs[1].values, runs[0].values);
  assert.deepEqual(
    runs[1].values.slice(0, 3).map((snapshot) => snapshot.value.boundary),
    [Number.MAX_VALUE, -Number.MAX_VALUE, 1.9999999999999998],
  );
  let expectedDetails = null;
  for (let depth = 0; depth < 128; depth++) expectedDetails = [expectedDetails];
  for (const { errors } of runs) {
    assert.equal(errors.length, 1);
    const [{ error, retry }] = errors;
    assert.equal(retry, false);
    assert.equal(error.status, 422);
    assert.deepEqual(error.declared("QUERY_STOPPED").details, expectedDetails);
  }
});

test("isolates live values and metadata and preserves the snapshot consumer's JSON semantics", async (t) => {
  const source = stream();
  const values = [];
  const watch = startWatch(async () => source.response, new AbortController().signal, {
    deltas: true,
    onSnapshot(s) {
      values.push(s);
      if (s.reset) {
        s.value["a/b"]["~1"][0] = "changed by app";
        s.history.group = "other";
        s.id = 0n;
      }
    },
    onError: assert.fail,
  });
  t.after(() => watch.cancel());
  const first = 9007199254740993n;
  source.send(identified(first, '{"a/b":{"~1":[-0,1.9999999999999998]},"z":null,"🪴":2}'));
  source.send(
    `id: 300\n${patch(
      first + 3n,
      first,
      `[
    {"op":"add","path":"/a~1b/~01/1","value":null},
    {"op":"add","path":"/a~1b/~01/-","value":true},
    {"op":"add","path":"/__proto__","value":{"constructor":1}},
    {"op":"replace","path":"/__proto__/constructor","value":2},
    {"op":"add","path":"/","value":0},
    {"op":"add","path":"/","value":false},
    {"op":"remove","path":"/z"}
  ]`,
    )}`,
  );
  source.send(patch(first + 8n, first + 3n, '[{"op":"remove","path":"/a~1b/~01/2"}]'));
  source.send(
    patch(first + 10n, first + 8n, '[{"op":"replace","path":"","value":null}]').replace(
      '"patch"',
      '"history":{"group":"extension","incarnation":"2"},"patch"',
    ),
  );
  await settled();
  assert.equal(values.length, 4);
  const second = values[1];
  assert.equal(second.reset, false);
  assert.equal(second.id, first + 3n);
  assert.equal(second.revision, 7n);
  assert.equal(second.history.group, "tasks");
  assert.deepEqual(second.value["a/b"]["~1"], [-0, null, 1.9999999999999998, true]);
  assert.deepEqual(Object.keys(second.value), ["", "__proto__", "a/b", "", "🪴"]);
  assert.equal(second.value.__proto__.constructor, 2);
  assert.equal(Object.getPrototypeOf(second.value), Object.prototype);
  assert.deepEqual(values[2].value["a/b"]["~1"], [-0, null, true]);
  assert.equal(values[3].value, null);
  assert.deepEqual(values[3].history, { group: "tasks", incarnation: "1" });
  assert.equal(values[0].value["a/b"]["~1"][0], "changed by app");
});

test("an invalid patch never publishes a partial value and reopens for a fresh snapshot", async () => {
  const first = 9007199254740993n;
  const edited = '{"op":"replace","path":"/rows/0","value":"partial"}';
  const attempts = [
    patch(first + 1n, first - 1n, "[]"),
    patch(first, first, "[]"),
    patch(first + 1n, first, "[]").replace('"revision":7', '"revision":6'),
    patch(first + 1n, first, "{}"),
    patch(first + 1n, first, '[{"op":"replace","op":"add","path":"/new","value":5}]'),
    patch(first + 1n, first, `[${Array(257).fill(edited).join(",")}]`),
    patch(18446744073709551616n, first, "[]"),
    patch(first + 1n, '"9007199254740993"', "[]"),
    ...[
      { op: "move", path: "/rows" },
      { op: "replace", path: "/rows/0" },
      { op: "remove", path: "/absent" },
      { op: "remove", path: "" },
      { op: "remove", path: "/rows/01" },
      { op: "add", path: "/rows/+0", value: 1 },
      { op: "replace", path: "/rows/-", value: "bad" },
      { op: "remove", path: "/rows/1" },
      { op: "remove", path: "/rows/0/0" },
      { op: "remove", path: "/toString" },
      { op: "add", path: "/__proto__/test", value: "bad" },
      { op: "add", path: "/x~", value: false },
      { op: "add", path: "/x~2", value: null },
      { op: "add", path: "#/rows/1", value: null },
      { op: "add", path: `/${"ä".repeat(8192)}`, value: null },
    ].map((op) => patch(first + 1n, first, `[${edited},${JSON.stringify(op)}]`)),
  ];
  for (const invalid of attempts) {
    const sources = [stream(), stream()];
    let opens = 0;
    const values = [];
    const errors = [];
    const watch = startWatch(async () => sources[opens++].response, new AbortController().signal, {
      deltas: true,
      onSnapshot: (value) => values.push(value),
      onError: (error, reconnecting) => errors.push([error.kind, reconnecting]),
    });
    try {
      sources[0].send(
        identified(first, '{"rows":["original"]}') + invalid + identified(103, '"stale"'),
      );
      sources[1].send(identified(1, '"recovered"'));
      await settled();
      assert.equal(opens, 2);
      assert.deepEqual(errors, [["invalid-response", true]]);
      assert.deepEqual(
        values.map(({ value, reset }) => [value, reset]),
        [
          [{ rows: ["original"] }, true],
          ["recovered", true],
        ],
      );
      assert.equal(sources[0].canceled, true);
    } finally {
      watch.cancel();
    }
  }
});

test("negotiates on each public open, resets the gap budget only on a patch and bounds recovery", async (t) => {
  const sources = Array.from({ length: 6 }, () => stream());
  const modes = [];
  const app = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    fetch: async (_url, init) => {
      assert.equal(new Headers(init.headers).has("last-event-id"), false);
      const body = JSON.parse(init.body);
      assert.equal(body.watch_envelope, 2);
      modes.push(body.deltas);
      return sources[modes.length - 1].response;
    },
  });
  const errors = [],
    values = [];
  const watch = app.watch(
    "view",
    {},
    {
      deltas: true,
      onSnapshot: ({ value, reset }) => values.push([value, reset]),
      onError: (error, reconnecting) => errors.push([error.kind, reconnecting]),
    },
  );
  t.after(() => watch.cancel());
  const gap = patch(20, 9, "[]");
  sources[0].send(gap);
  sources[1].send(identified(14, "1") + gap);
  sources[2].send(
    identified(1, "2") + patch(9, 1, '[{"op":"add","path":"","value":3}]') + patch(10, 8, "[]"),
  );
  // The new connection cannot use even an exactly matching ID from the previous stream.
  sources[3].send(gap);
  sources[4].send(gap);
  sources[5].send(snapshot(1, "snapshot only") + gap);
  await settled();
  assert.deepEqual(modes, [true, true, true, true, true, false]);
  assert.deepEqual(values, [
    [1, true],
    [2, true],
    [3, false],
    ["snapshot only", true],
  ]);
  assert.deepEqual(errors, [
    ...Array(5).fill(["invalid-response", true]),
    ["invalid-response", false],
  ]);
});

test("a refusal retires a patched view and ignores buffered frames", async (t) => {
  const source = stream(),
    values = [],
    errors = [];
  const watch = startWatch(async () => source.response, new AbortController().signal, {
    deltas: true,
    onSnapshot: ({ value }) => values.push(value),
    onError: (error, reconnecting) => errors.push([error.kind, reconnecting, watch.latest]),
  });
  t.after(() => watch.cancel());
  source.send(
    identified(1, "null") +
      patch(3, 1, '[{"op":"add","path":"","value":"visible"}]') +
      refusal("unauthorized", "revoked") +
      identified(4, '"stale"'),
  );
  await settled();
  assert.deepEqual(values, [null, "visible"]);
  assert.deepEqual(errors, [["authorization", false, undefined]]);
});

function collectDeltaFrames(t, sources, select) {
  let opens = 0;
  const values = [],
    errors = [];
  const watch = startWatch(async () => sources[opens++].response, new AbortController().signal, {
    deltas: true,
    onSnapshot: (snapshot) => values.push(select(snapshot)),
    onError: (error, reconnecting) => errors.push([error.message, reconnecting]),
  });
  t.after(() => watch.cancel());
  return { values, errors };
}

test("a corrupt delta stream discards buffered events and reopens for an authorized snapshot", async (t) => {
  const sources = [stream(), stream()];
  const { values, errors } = collectDeltaFrames(t, sources, ({ value, reset }) => [value, reset]);
  sources[0].send(identified(10, '"original"'));
  sources[0].send(Uint8Array.of(...encoder.encode('event: patch\ndata: "'), 0xff, 34, 10, 10));
  sources[0].send(identified(20, '"buffered"'));
  sources[1].send(identified(1, '"fresh"'));
  await settled();
  assert.deepEqual(errors, [["Watch event contains invalid UTF-8", true]]);
  assert.deepEqual(values, [
    ["original", true],
    ["fresh", true],
  ]);
  assert.equal(sources[0].canceled, true);
});

test("materialization accounting includes compact punctuation, UTF-8, escaping and signed zero", () => {
  const view = {
    'quoted"key': [`${"x".repeat(4095)}🌳\u0000\n`, -0, 1e20, 1.9999999999999998, true, null],
    "🪴": { "": [] },
  };
  // JS stringify uses one byte for zero. Flower keeps the extra sign.
  assert.equal(materializedBytes(view), encoder.encode(JSON.stringify(view)).length + 1);
});

test("the reconstructed view stays bounded across individually admissible patch frames", async (t) => {
  const sources = [stream(), stream()];
  const { values: counts, errors } = collectDeltaFrames(t, sources, ({ value }) => value.length);
  const piece = "x".repeat(1024 * 1024);
  const five = JSON.stringify(Array(5).fill(piece));
  let id = 1;
  sources[0].send(identified(id, five));
  for (let i = 0; i < 12; i++) {
    sources[0].send(patch(id + 1, id, JSON.stringify([{ op: "add", path: "/-", value: piece }])));
    id++;
  }
  sources[1].send(identified(1, "[]"));
  await settled();
  assert.deepEqual(counts, [5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0]);
  assert.deepEqual(errors, [["Patched watch result exceeds 16 MiB", true]]);
});

test("repeated replacements can exhaust wire charges while the live result remains small", async (t) => {
  const source = stream();
  const { values, errors } = collectDeltaFrames(t, [source], ({ id }) => id);
  source.send(identified(1, '[""]'));
  const piece = '💮"\u0000'.repeat(4096);
  for (let i = 1; i <= 32; i++) {
    source.send(patch(i + 1, i, JSON.stringify([{ op: "replace", path: "/0", value: piece + i }])));
  }
  await settled();
  assert.equal(values.length, 33);
  assert.deepEqual(errors, []);
});

test("a patch cannot join a valid pointer and a valid subtree beyond Flower's maximum depth", async (t) => {
  const sources = [stream(), stream()];
  const { values, errors } = collectDeltaFrames(t, sources, ({ id }) => id);
  const baseDepth = 120;
  const nested = (n) => `${"[".repeat(n)}0${"]".repeat(n)}`;
  sources[0].send(identified(1, nested(baseDepth)));
  const path = "/0".repeat(baseDepth);
  const put = (n) => JSON.stringify([{ op: "replace", path, value: JSON.parse(nested(n)) }]);
  sources[0].send(patch(2, 1, put(8)));
  sources[0].send(patch(3, 2, put(9)));
  sources[1].send(identified(4, "null"));
  await settled();
  assert.deepEqual(values, [1n, 2n, 4n]);
  assert.deepEqual(errors, [["Watch result exceeds Flower's value depth", true]]);
});

test("retiring the subscription while selecting a callback prevents its delivery", async (t) => {
  for (const event of ["snapshot", "error"]) {
    const source = stream();
    const controller = new AbortController();
    const called = [];
    const watch = startWatch(async () => source.response, controller.signal, {
      deltas: true,
      get onSnapshot() {
        if (event === "snapshot") controller.abort();
        return (snapshot) => called.push(snapshot.value);
      },
      get onError() {
        if (event === "error") controller.abort();
        return (error) => called.push(error.code);
      },
    });
    t.after(() => watch.cancel());
    source.send(
      event === "snapshot" ? identified(1, '"retired"') : refusal("unauthorized", "retired"),
    );
    await settled();
    assert.deepEqual(called, [], event);
    assert.equal(watch.latest, undefined);
  }
});

test("aborting a shared application signal closes the watch even when another listener consumes the event", async (t) => {
  const source = stream();
  const controller = new AbortController();
  controller.signal.addEventListener("abort", (event) => event.stopImmediatePropagation());
  const seen = [];
  let request;
  const watch = startWatch(
    async (signal) => {
      request = signal;
      return source.response;
    },
    new AbortController().signal,
    {
      signal: controller.signal,
      deltas: true,
      onSnapshot: (snapshot) => seen.push(snapshot.value),
    },
  );
  t.after(() => watch.cancel());
  source.send(identified(1, '"before"'));
  await settled();
  controller.abort();
  assert.equal(request.aborted, true);
  assert.equal(watch.latest, undefined);
  await settled();
  assert.equal(source.canceled, true);
  assert.deepEqual(seen, ["before"]);
});

test("the client cancels its response reader independently of the fetcher's signal listeners", async (t) => {
  const source = stream();
  const values = [];
  const watch = startWatch(
    async (signal) => {
      signal.addEventListener("abort", (event) => event.stopImmediatePropagation());
      return source.response;
    },
    new AbortController().signal,
    {
      onSnapshot: (snapshot) => values.push(snapshot.value),
    },
  );
  t.after(() => watch.cancel());
  source.send(identified(9, '"visible"'));
  await settled();
  watch.cancel();
  await settled();
  assert.equal(source.canceled, true);
  assert.deepEqual(values, ["visible"]);
});

test("the public watch keeps the callback receiver and suppresses a patch when its getter signs out", async (t) => {
  const source = stream();
  const app = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "test",
    fetch: async () => source.response,
  });
  const values = [];
  let retire = false;
  const options = {
    deltas: true,
    get onSnapshot() {
      if (retire) app.invalidateIdentity();
      return function (snapshot) {
        assert.equal(this, options);
        values.push(snapshot.value);
      };
    },
  };
  const sub = app.watch("view", {}, options);
  t.after(() => sub.cancel());
  source.send(identified(1, '"initial"'));
  await settled();
  retire = true;
  source.send(patch(2, 1, '[{"op":"replace","path":"","value":"retired"}]'));
  await settled();
  assert.deepEqual(values, ["initial"]);
  assert.equal(sub.latest, undefined);
});

test("full snapshots enforce the same value depth in both delivery modes", async (t) => {
  const atLimit = `${"[".repeat(128)}{   }${"]".repeat(128)}`;
  const deep = `${"[".repeat(129)}0${"]".repeat(129)}`;
  for (const deltas of [false, true]) {
    const source = stream();
    const values = [],
      errors = [];
    const watch = startWatch(async () => source.response, new AbortController().signal, {
      deltas,
      onSnapshot: ({ id }) => values.push(id),
      onError: (error, reconnecting) => errors.push([error.message, reconnecting]),
    });
    t.after(() => watch.cancel());
    source.send(identified(1, atLimit));
    source.send(identified(2, deep));
    source.send(identified(3, "null"));
    await settled();
    assert.deepEqual(values, [1n]);
    assert.deepEqual(errors, [["Watch result exceeds Flower's value depth", false]]);
  }
});

test("snapshot-only streams accept v1 snapshots and explicit resets without history", async (t) => {
  const source = stream('text/event-stream; extension="a; flower-envelope=2; b"');
  const { sub, values, errors } = observe(async () => source.response);
  t.after(() => sub.cancel());
  source.send(
    'event: snapshot\ndata: {"revision":1,"id":5,"value":"first"}\n\n' +
      'event: snapshot\ndata: {"revision":2,"value":"next"}\n\n' +
      'event: reset\ndata: {"revision":1,"value":"reset"}\n\n',
  );
  await settled();
  assert.deepEqual(values, [
    { revision: 1n, id: 5n, value: "first", reset: true },
    { revision: 2n, value: "next", reset: false },
    { revision: 1n, value: "reset", reset: true },
  ]);
  assert.deepEqual(errors, []);
});

test("negotiated envelopes require complete snapshots and refusals in both delivery modes", async (t) => {
  for (const [deltas, type] of [
    [false, 'text/event-stream; charset="utf-8"; flower-envelope=2'],
    [true, "text/event-stream; flower-envelope=2"],
    [true, "text/event-stream"],
  ]) {
    for (const data of [
      'snapshot\ndata: {"revision":1,"id":1,"value":null}',
      'snapshot\ndata: {"revision":1,"history":null,"value":null}',
      'error\ndata: {"code":"unauthorized","message":"denied"}',
      'error\ndata: {"ok":false,"code":"unauthorized","message":"denied"}',
      'error\ndata: {"code":"unauthorized","message":"denied","problem":{"status":403}}',
    ]) {
      const source = stream(type);
      const { sub, values, errors } = observe(async () => source.response, undefined, deltas);
      t.after(() => sub.cancel());
      source.send(`event: ${data}\n\n`);
      await settled();
      assert.deepEqual(values, []);
      assert.deepEqual(
        errors.map(({ error, reconnecting }) => [error.kind, reconnecting]),
        [["invalid-response", false]],
      );
      assert.ok(source.canceled);
    }
  }
});
