import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { createClient } from "@ipsomachina/flower-browser";
import { readEvents } from "../dist/sse.js";
import { credentialsChanged, startWatch } from "../dist/watch.js";

const encoder = new TextEncoder();
const headers = { "content-type": "text/event-stream; charset=utf-8" };
const snapshot = (revision, value) =>
  `event: snapshot\ndata: ${JSON.stringify({ revision, value })}\n\n`;

function stream() {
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
    response: new Response(body, { headers }),
    send: (text) => controller.enqueue(typeof text === "string" ? encoder.encode(text) : text),
    close: () => controller.close(),
    fail: () => controller.error(new TypeError("connection lost")),
    get canceled() {
      return canceled;
    },
  };
}

function observe(open, signal = new AbortController().signal) {
  const values = [];
  const errors = [];
  const sub = startWatch(open, signal, {
    onSnapshot: (value) => values.push(value),
    onError: (error, reconnecting) => errors.push({ error, reconnecting }),
  });
  return { sub, values, errors };
}

function jsonError(status, code) {
  return Response.json({ ok: false, code, message: code }, { status });
}

test("rotating credentials in a terminal callback does not report a second failure", async () => {
  const identity = new AbortController();
  const errors = [];
  startWatch(async () => jsonError(401, "unauthorized"), identity.signal, {
    onSnapshot: assert.fail,
    onError(error, retry) {
      errors.push([error.code, retry]);
      identity.abort(credentialsChanged);
    },
  });
  await settled();
  assert.deepEqual(errors, [["unauthorized", false]]);
});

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
    '\ufeff: watching\r\n\r\nevent: snapshot\rdata: {"revision":9,\r\ndata: "value":"été 🪴"}\n\revent: later\ndata: ignored\n\nevent:snapshot\r\ndata:{"revision":10,"id":1,"history":null,"value":null}\r\n\r\n';
  for (const byte of encoder.encode(text)) source.send(Uint8Array.of(byte));
  await settled();
  assert.deepEqual(values, [
    { revision: 9n, value: "été 🪴", reset: true },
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

test("the configured watch event budget counts UTF-8 bytes across chunks and reconnects", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const options = { endpoint: "https://example.test/", db: "db", module: "test" };
  for (const maxWatchEventBytes of [0, -1, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => createClient({ ...options, maxWatchEventBytes }), /maxWatchEventBytes/);
  }
  const streams = [stream(), stream()];
  let opens = 0;
  const first = snapshot(1, "e");
  // The blank dispatch line takes no space in the event buffer.
  const maxWatchEventBytes = encoder.encode(first).length - 1;
  const client = createClient({
    ...options,
    maxWatchEventBytes,
    fetch: async () => streams[opens++].response,
  });
  const events = [];
  client.watch(
    "get",
    {},
    {
      onSnapshot: (s) => events.push(s.value),
      onError: (error, retry) => events.push([error.kind, retry]),
    },
  );
  streams[0].send(first);
  streams[0].close();
  await settled();
  t.mock.timers.tick(250);
  for (const byte of encoder.encode(snapshot(2, "é"))) streams[1].send(Uint8Array.of(byte));
  await settled();
  assert.deepEqual(events, ["e", ["transport", true], ["invalid-response", false]]);
  assert.equal(streams[1].canceled, true);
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
    `event: error\ndata: ${JSON.stringify({ code: "CLOSED", message: "Closed", problem })}\n\n`,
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
  first.send('event: snapshot\ndata: {"revision":10,"value":"undispatched"}');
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

test("a lagging offline stream passes its reset to the first usable value and stops retrying", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const opens = [];
  const updates = [];
  let source;
  const sub = startWatch(
    async (_signal, fresh) => {
      opens.push(fresh);
      source = stream();
      source.send(snapshot(7, "behind"));
      return source.response;
    },
    new AbortController().signal,
    {
      onSnapshot: (frame) => updates.push(frame),
      onError: assert.fail,
      behindView: (frame) => frame.revision < 8n,
    },
  );
  t.after(() => sub.cancel());
  await settled();
  t.mock.timers.tick(250);
  await settled();
  assert.deepEqual(opens, [false, true]);
  t.mock.timers.tick(499);
  await settled();
  assert.deepEqual(updates, []);
  source.send(snapshot(8, "ready") + snapshot(9, "live"));
  await settled();
  t.mock.timers.tick(1000);
  await settled();
  assert.deepEqual(opens, [false, true]);
  assert.deepEqual(
    updates.map(({ value, reset }) => [value, reset]),
    [
      ["ready", true],
      ["live", false],
    ],
  );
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
    'event: error\ndata: {"code":"shutdown","message":"restart","problem":{"status":503,"code":"shutdown","message":"restart","origin":"host","execution":"unknown","retryable":true,"retry_after_ms":2200}}\n\n',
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
    source.send(`event: error\ndata: {"code":"${code}","message":"ended"}\n\n`);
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

for (const status of [500, 503]) {
  test(`honors the server's watch forward advice (status ${status})`, async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const first = stream();
    const next = stream();
    let attempts = 0;
    const { sub, errors, values } = observe(async () => (++attempts === 1 ? first : next).response);
    first.send(snapshot(19, "last"));
    // Older hubs can emit 500 for either a leader transition or a guest
    // failure. Corrected hubs mark the native NodeError::Forward as retryable.
    const problem = {
      status,
      code: "forward",
      message: "leadership moved; leader is None",
      origin: "host",
      execution: "unknown",
      retryable: status === 503,
    };
    first.send(
      `event: error\ndata: ${JSON.stringify({ ok: false, code: problem.code, message: problem.message, problem })}\n\n`,
    );
    await settled();
    assert.equal(errors[0]?.error.status, status);
    assert.equal(errors[0]?.reconnecting, problem.retryable);
    assert.equal(first.canceled, true);
    t.mock.timers.tick(250);
    await settled();
    assert.equal(attempts, status === 503 ? 2 : 1);
    if (status === 503) {
      next.send(snapshot(21, "current"));
      await settled();
      assert.equal(values.at(-1).value, "current");
      assert.equal(values.at(-1).reset, true);
    }
    sub.cancel();
  });
}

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

test("a broken refusal body cannot turn an HTTP 404 into a reconnect loop", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const refusal = stream();
  const open = t.mock.fn(async () => new Response(refusal.response.body, { status: 404 }));
  const { sub, errors } = observe(open);
  t.after(() => sub.cancel());
  await settled();
  refusal.fail();
  await settled();
  assert.equal(errors[0].error.status, 404);
  assert.equal(errors[0].error.retryable, false);
  assert.equal(errors[0].reconnecting, false);
  t.mock.timers.tick(1000);
  await settled();
  assert.equal(open.mock.callCount(), 1);
});

test("rejects an incompatible protocol or media type before reading", async () => {
  for (const invalid of [
    { ...headers, "x-flower-protocol-version": "2" },
    { "content-type": "text/plain" },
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
  const options = { onSnapshot: ({ value }) => received.push(value), onError: assert.fail };
  const a = client.watch("private", {}, options);
  const b = client.watch("private", {}, options);
  streams[0].send(snapshot(1, "visible"));
  streams[1].send(snapshot(1, "visible"));
  await settled();
  assert.equal(a.latest.value, "visible");
  assert.equal(b.latest.value, "visible");
  streams[1].send(snapshot(2, "stale"));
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
    source.send(`event: snapshot\ndata: ${JSON.stringify({ revision, history, value: true })}\n\n`);
  try {
    send(27, { group: "east", incarnation: "1" });
    send(28, { group: "east", incarnation: "1" });
    send(0, { group: "east", incarnation: "2" });
    send(1, { group: "west", incarnation: "2" });
    await settled();
    assert.deepEqual(
      values.map(({ reset }) => reset),
      [true, false, true, true],
    );
  } finally {
    sub.cancel();
  }
});

test("a gap in watch history resets the baseline on both sides", async () => {
  const source = stream();
  const { sub, values } = observe(async () => source.response);
  const history = { group: "east", incarnation: "1" };
  try {
    for (const [revision, id] of [
      [27, history],
      [0, null],
      [1, undefined],
      [28, history],
    ]) {
      const body = JSON.stringify({ revision, history: id, value: true });
      source.send(`event: snapshot\ndata: ${body}\n\n`);
    }
    await settled();
    assert.deepEqual(
      values.map(({ reset }) => reset),
      [true, true, false, true],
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
      'data:"revision": 1,',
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
  assert.deepEqual(values, [{ reset: true, revision: 1n, value: "été" }]);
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
