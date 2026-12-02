import assert from "node:assert/strict";
import test from "node:test";
import { createClient } from "../dist/index.js";

const address = { endpoint: "https://flower.test", db: "db", module: "tasks" };
const success = () => Response.json({ ok: true, value: null, revision: 1, position: 4 });

test("query sends the v1 envelope with the current app credentials and signal", async () => {
  const ac = new AbortController();
  const calls = [];
  let credentials;
  const app = createClient({
    ...address,
    credentials: () => credentials,
    fetch: async (url, init) => {
      assert.equal(String(url), "https://flower.test/v1/query");
      assert.equal(init.method, "POST");
      assert.equal(init.headers["content-type"], "application/json");
      assert.equal(init.signal.aborted, false);
      calls.push(JSON.parse(init.body));
      return success();
    },
  });
  const result = await app.query("count", null, { signal: ac.signal });
  assert.equal(result.ok, true);
  assert.equal(result.value, null);
  credentials = null;
  await app.query("count", { filter: null }, { signal: ac.signal });
  credentials = { bearer: "user" };
  await app.query("count", {}, { signal: ac.signal });
  assert.deepEqual(calls, [
    { db: "db", module: "tasks", name: "count", args: null },
    { db: "db", module: "tasks", name: "count", args: { filter: null }, credentials: null },
    { db: "db", module: "tasks", name: "count", args: {}, credentials: { bearer: "user" } },
  ]);
  await assert.rejects(app.query("count", undefined), /JSON value/);
  await assert.rejects(app.query("count", [NaN]), /JSON value/);
});

test("causal queries forward only the supplied database token and preserve its exact counters", async () => {
  const token = {
    version: 1,
    database: "café",
    group: "東京",
    incarnation: "1",
    revision: "18446744073709551615",
    position: "9007199254740993",
  };
  const sent = [];
  const app = createClient({
    ...address,
    db: token.database,
    fetch: async (_url, init) => {
      const bound = new Headers(init.headers).get("x-flower-at-least");
      sent.push(bound);
      return Response.json(
        { ok: true, value: null },
        {
          headers: {
            ...(bound && { "x-flower-at-least": bound }),
            "x-flower-read-token": Buffer.from(
              JSON.stringify({ ...token, group: "moved", incarnation: "2", position: "0" }),
            ).toString("base64url"),
          },
        },
      );
    },
  });
  assert.equal((await app.query("count", {}, { atLeast: token })).ok, true);
  await app.query("count", {});
  assert.deepEqual(sent, [Buffer.from(JSON.stringify(token)).toString("base64url"), null]);
  for (const invalid of [
    null,
    { ...token, database: "another" },
    { ...token, revision: "01" },
    { ...token, group: "\ud800" },
    { ...token, incarnation: "0" },
    { ...token, group: "é".repeat(4096) },
  ]) {
    await assert.rejects(app.query("count", {}, { atLeast: invalid }), TypeError);
  }
  assert.equal(sent.length, 2);

  const changed = await app.query(
    "count",
    {},
    {
      get atLeast() {
        app.invalidateIdentity();
        return token;
      },
    },
  );
  assert.equal(changed.error.code, "client_identity_changed");
  assert.equal(sent.length, 2);
});

test("causal reads require the exact bound and both comparable counters", async () => {
  const minimum = {
    version: 1,
    database: address.db,
    group: "root",
    incarnation: "1",
    revision: "9007199254740993",
    position: "19",
  };
  const encode = (token) => Buffer.from(JSON.stringify(token)).toString("base64url");
  const bound = encode(minimum);
  const old = { ...minimum, revision: "9007199254740992" };
  const behind = { ...minimum, revision: "9007199254740994", position: "18" };
  for (const [label, observed, ack, ok] of [
    ["position below bound", behind, bound, false],
    ["revision below bound", old, bound, false],
    ["ordinary query", minimum, undefined, false],
    ["another request's bound", minimum, encode(old), false],
    ["missing response token header", undefined, bound, false],
    ["both counters reached", minimum, bound, true],
  ]) {
    const requested = { ...minimum };
    const app = createClient({
      ...address,
      fetch: async () => {
        requested.revision = "0";
        requested.position = "0";
        return Response.json(
          { ok: true, value: null, ...(!observed && { read_token: minimum }) },
          {
            headers: {
              ...(observed && { "x-flower-read-token": encode(observed) }),
              ...(ack && { "x-flower-at-least": ack }),
            },
          },
        );
      },
    });
    const result = await app.query("count", {}, { atLeast: requested });
    assert.equal(result.ok, ok, label);
    if (!ok) assert.equal(result.error.kind, "invalid-response", label);
  }
});

test("prepared intent fixes key and bytes before sending, with explicit replay only", async () => {
  const calls = [];
  const args = { amount: 2 };
  const identity = { bearer: "user" };
  const app = createClient({
    ...address,
    credentials: () => identity,
    fetch: async (url, { body }) => {
      assert.equal(url.pathname, "/v1/mutate");
      calls.push(body);
      if (calls.length === 1) throw new TypeError("connection closed");
      return success();
    },
  });
  const intent = app.prepareMutation("tip", args);
  assert.ok(intent.idempotencyKey);
  assert.equal(calls.length, 0);
  args.amount++;

  const lost = await intent.send();
  assert.equal(lost.ok, false);
  assert.equal(lost.error.kind, "transport");
  assert.equal(lost.error.execution, "unknown");
  assert.equal(lost.idempotencyKey, intent.idempotencyKey);
  assert.equal(calls.length, 1);
  assert.equal((await intent.send()).ok, true);
  assert.equal(calls[0], calls[1]);
  assert.deepEqual(JSON.parse(calls[0]), {
    db: "db",
    module: "tasks",
    name: "tip",
    args: { amount: 2 },
    idempotency_key: intent.idempotencyKey,
    credentials: { bearer: "user" },
  });
  const direct = await app.mutate("tip", args, { idempotencyKey: "chosen" });
  assert.equal(direct.idempotencyKey, "chosen");
  assert.equal(JSON.parse(calls[2]).idempotency_key, "chosen");
  assert.notEqual(app.prepareMutation("tip", args).idempotencyKey, intent.idempotencyKey);
});

test("immediate, prepared and repeated deliveries preserve exact revision preconditions", async () => {
  const bodies = [];
  const app = createClient({
    ...address,
    fetch: async (_url, init) => {
      bodies.push(init.body);
      return success();
    },
  });
  const options = { expectedRevision: 18446744073709551615n, idempotencyKey: "chosen" };
  const prepared = app.prepareMutation("write", {}, options);
  await app.mutate("write", {}, options);
  options.expectedRevision = 0n;
  await prepared.send();
  await prepared.send();
  assert.equal(new Set(bodies).size, 1);
  assert.match(bodies[0], /"expected_revision":18446744073709551615[,}]/);
  await app.mutate("write", {}, options);
  assert.equal(JSON.parse(bodies[3]).expected_revision, 0);
  for (const invalid of [-1n, 1n << 64n, 2, null]) {
    assert.throws(() => app.prepareMutation("write", {}, { expectedRevision: invalid }), TypeError);
    await assert.rejects(app.mutate("write", {}, { expectedRevision: invalid }), TypeError);
  }
  assert.equal(bodies.length, 4);
});

test("abort before dispatch and interruption while reading a response retain certainty", async () => {
  let requests = 0;
  const app = createClient({
    ...address,
    fetch: async () => {
      requests++;
      return new Response(
        new ReadableStream({
          start(c) {
            c.error(new Error("lost body"));
          },
        }),
      );
    },
  });
  const intent = app.prepareMutation("write", {});
  const aborted = await intent.send({ signal: AbortSignal.abort() });
  assert.equal(requests, 0);
  assert.equal(aborted.error.execution, "not_started");
  assert.equal(aborted.error.retryable, false);
  const lost = await intent.send();
  assert.equal(requests, 1);
  assert.equal(lost.error.kind, "transport");
  assert.equal(lost.error.execution, "unknown");
  assert.equal(lost.error.status, 200);
});

test("a prepared write cannot reuse the previous account after logout or a credential change", async () => {
  let count = 0;
  let identity = { tenant: "one", bearer: "a" };
  const app = createClient({
    ...address,
    credentials: () => identity,
    fetch: async () => {
      count++;
      return success();
    },
  });
  const a = app.prepareMutation("tip", { amount: 2 });
  // Object field order does not change Flower credentials.
  identity = { bearer: "a", tenant: "one" };
  assert.equal((await a.send()).ok, true);
  identity.bearer = "b";
  const refused = await a.send();
  assert.equal(refused.error.kind, "authorization");
  assert.equal(refused.error.execution, "not_started");
  assert.equal(refused.error.retryable, false);
  assert.equal(refused.idempotencyKey, a.idempotencyKey);
  const b = app.prepareMutation("tip", { amount: 2 });
  app.invalidateIdentity();
  assert.equal((await b.send()).error.code, "client_identity_changed");
  assert.equal(count, 1);
});

test("one-off mutations snapshot the credentials once and capture local errors before dispatch", async () => {
  let reads = 0;
  const app = createClient({
    ...address,
    credentials: () => ({
      get bearer() {
        return String(++reads);
      },
    }),
    fetch: async (_url, init) => {
      assert.equal(JSON.parse(init.body).credentials.bearer, "1");
      return success();
    },
  });
  assert.equal((await app.mutate("tip", {})).ok, true);
  assert.equal(reads, 1);
  await assert.rejects(app.mutate("tip", {}, { idempotencyKey: null }), /nonempty string/);
  const unavailable = createClient({
    ...address,
    credentials: () => {
      throw new Error("signed out");
    },
  });
  await assert.rejects(unavailable.query("count", {}), /signed out/);
});

test("HTTP(S) endpoint prefixes are preserved and ambiguous URLs are rejected before dispatch", async () => {
  for (const endpoint of ["https://flower.test/proxy", new URL("https://flower.test/proxy/")]) {
    const urls = [];
    const app = createClient({
      ...address,
      endpoint,
      fetch: async (url) => {
        urls.push(url.pathname);
        return success();
      },
    });
    await app.query("list", {});
    await app.mutate("tip", {});
    assert.deepEqual(urls, ["/proxy/v1/query", "/proxy/v1/mutate"]);
  }
  for (const endpoint of [
    "file:///tmp/node",
    "https://user@flower.test",
    "https://flower.test?db=a",
    "https://flower.test/#secret",
  ]) {
    assert.throws(() => createClient({ ...address, endpoint }), /HTTP\(S\) endpoint/);
  }
});

test("invalid UTF-8 cannot turn a damaged server reply into a successful write", async () => {
  const encoder = new TextEncoder();
  const bytes = Uint8Array.from([
    ...encoder.encode('{"ok":true,"revision":3,"position":7,"value":"'),
    0xff,
    ...encoder.encode('"}'),
  ]);
  const app = createClient({ ...address, fetch: async () => new Response(bytes) });
  const result = await app.mutate("write", {});
  assert.equal(result.error.kind, "invalid-response");
  assert.equal(result.error.execution, "unknown");
  assert.equal(result.error.status, 200);
});

test("an already-cancelled call skips credentials and arguments and preserves the mutation key", async () => {
  const app = createClient({
    ...address,
    credentials: () => assert.fail("cancelled call read credentials"),
    fetch: () => assert.fail("cancelled call dispatched"),
  });
  const args = { toJSON: () => assert.fail("cancelled call serialized arguments") };
  const signal = AbortSignal.abort(new Error("user cancelled"));
  const offline = app.watchOffline("list", args, {
    scope: { account: "old" },
    version: "v1",
    signal,
    onState: assert.fail,
  });
  assert.equal(offline.latest, undefined);
  offline.cancel();
  const query = await app.query("list", args, { signal });
  const write = await app.mutate("tip", args, { signal, idempotencyKey: "chosen" });
  const generated = await app.mutate("tip", args, { signal });
  for (const result of [query, write, generated]) {
    assert.equal(result.error.kind, "transport");
    assert.equal(result.error.execution, "not_started");
    assert.equal(result.error.cause, signal.reason);
    assert.equal(result.error.retryable, false);
  }
  assert.equal(write.idempotencyKey, "chosen");
  assert.ok(generated.idempotencyKey);
});

test("invalidation withdraws pending responses and keeps a dispatched write uncertain", async () => {
  let token = "old";
  const pending = [];
  const app = createClient({
    ...address,
    credentials: () => token,
    fetch: (_url, { signal }) => new Promise((resolve) => pending.push({ resolve, signal })),
  });
  const read = app.query("list", {});
  const write = app.mutate("tip", {}, { idempotencyKey: "one-tip" });
  token = "new";
  const current = app.query("list", {});
  assert.equal(pending.length, 3);
  assert.deepEqual(
    pending.map((p) => p.signal.aborted),
    [true, true, false],
  );
  const [oldRead, oldWrite] = await Promise.all([read, write]);
  for (const result of [oldRead, oldWrite]) {
    assert.equal(result.error.kind, "authorization");
    assert.equal(result.error.code, "client_identity_changed");
    assert.equal(result.error.execution, "unknown");
    assert.equal(result.error.retryable, false);
    assert.equal("value" in result, false);
  }
  assert.equal(oldWrite.idempotencyKey, "one-tip");
  let abandoned = 0;
  for (const request of pending.slice(0, 2)) {
    request.resolve(new Response(new ReadableStream({ cancel: () => abandoned++ })));
  }
  pending[2].resolve(success());
  assert.equal((await current).ok, true);
  assert.equal(abandoned, 2);
});

test("caller cancellation reaches a dispatched write while its response body is pending", async () => {
  const caller = new AbortController();
  const reading = Promise.withResolvers();
  let signal;
  let body;
  const cancelled = Promise.withResolvers();
  const app = createClient({
    ...address,
    fetch: async (_url, init) => {
      signal = init.signal;
      body = new ReadableStream(
        {
          pull() {
            reading.resolve();
          },
          cancel(reason) {
            cancelled.resolve(reason);
          },
        },
        { highWaterMark: 0 },
      );
      return new Response(body);
    },
  });
  const pending = app.mutate("tip", {}, { signal: caller.signal, idempotencyKey: "retry-this" });
  await reading.promise;
  caller.abort(new Error("cancelled by caller"));
  const result = await pending;
  assert.equal(await cancelled.promise, caller.signal.reason);
  // pipeThrough releases its source lock after the underlying cancel settles.
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(body.locked, false);
  assert.equal(result.error.status, 200);
  assert.equal(signal.reason, caller.signal.reason);
  assert.equal(result.error.cause, caller.signal.reason);
  assert.equal(result.error.execution, "unknown");
  assert.equal(result.idempotencyKey, "retry-this");
});

test("changing account in a request option cannot send an old action with the next credentials", async (t) => {
  for (const [method, option] of [
    ["query", "signal"],
    ["watch", "signal"],
    ["mutate", "signal"],
    ["mutate", "idempotencyKey"],
    ["prepareMutation", "idempotencyKey"],
    ["prepareMutation", "expectedRevision"],
    ["mutate", "expectedRevision"],
  ]) {
    await t.test(`${method} reads ${option}`, async () => {
      let account = "Alice";
      const sent = [];
      const app = createClient({
        ...address,
        credentials: () => account,
        fetch: async (_url, init) => {
          sent.push(JSON.parse(init.body));
          return success();
        },
      });
      const signal = new AbortController().signal;
      const key = "alice-action";
      const options = { signal, idempotencyKey: key, onSnapshot: assert.fail };
      Object.defineProperty(options, option, {
        get() {
          if (account === "Alice") {
            account = "Karim";
            app.invalidateIdentity();
          }
          if (option === "expectedRevision") return 0n;
          return option === "signal" ? signal : key;
        },
      });

      const action = app[method]("route", { owner: "Alice" }, options);
      let result;
      if (method === "watch") {
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(action.latest, undefined);
        action.cancel();
      } else {
        result = method === "prepareMutation" ? await action.send() : await action;
      }
      assert.deepEqual(sent, []);
      if (result) {
        assert.equal(result.error.kind, "authorization");
        assert.equal(result.error.code, "client_identity_changed");
        assert.equal(result.error.execution, "not_started");
        if (method !== "query") assert.equal(result.idempotencyKey, key);
      }
      assert.equal((await app.query("current", {})).ok, true);
      assert.equal(sent[0].credentials, "Karim");
    });
  }
});

test("identity changes inside JSON hooks cannot relabel a previous account's request", async () => {
  const app = createClient({
    ...address,
    credentials: () => "old",
    fetch: () => assert.fail("stale request dispatched"),
  });
  const args = {
    toJSON() {
      app.invalidateIdentity();
      return {};
    },
  };
  const ordinary = app.watch("list", args, { onSnapshot: assert.fail });
  const offline = app.watchOffline("list", args, {
    scope: { account: "old" },
    version: "v1",
    onState: assert.fail,
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(ordinary.latest, undefined);
  assert.equal(offline.latest, undefined);
  ordinary.cancel();
  offline.cancel();
  const prepared = app.prepareMutation("tip", args);
  for (const result of [
    await prepared.send(),
    await app.query("list", args),
    await app.mutate("tip", args),
  ]) {
    assert.equal(result.error.code, "client_identity_changed");
    assert.equal(result.error.execution, "not_started");
  }
  const reentrant = createClient({
    ...address,
    credentials() {
      reentrant.invalidateIdentity();
      return "old";
    },
    fetch: () => assert.fail("stale credentials dispatched"),
  });
  assert.equal((await reentrant.query("list", {})).error.execution, "not_started");
});

test("an abort listener can switch identity again during credential rotation", async () => {
  let token = "A";
  const sent = [];
  const app = createClient({
    ...address,
    credentials: () => token,
    fetch: async (_url, init) => {
      sent.push(JSON.parse(init.body).credentials);
      if (sent.length === 1) {
        init.signal.addEventListener("abort", () => {
          token = "C";
          app.invalidateIdentity();
        });
        return new Promise(() => {});
      }
      return success();
    },
  });
  const a = app.query("list", {});
  token = "B";
  const b = await app.query("list", {});
  assert.equal(b.error.code, "client_identity_changed");
  assert.equal(b.error.execution, "not_started");
  assert.equal((await a).error.execution, "unknown");
  assert.equal((await app.query("list", {})).ok, true);
  assert.deepEqual(sent, ["A", "C"]);
});

test("an error from a retired provider cannot cancel a healthy request in the new account", async () => {
  let switching = true;
  let healthy;
  const app = createClient({
    ...address,
    credentials() {
      if (!switching) return "new";
      switching = false;
      app.invalidateIdentity();
      healthy = app.query("list", {});
      throw new Error("old provider signed out");
    },
    fetch: async () => success(),
  });
  await assert.rejects(app.query("list", {}), /old provider signed out/);
  assert.equal((await healthy).ok, true);
});

test("a non-stringifiable transport or abort reason still returns the mutation key", async () => {
  const cause = Object.create(null);
  const app = createClient({
    ...address,
    fetch: async () => {
      throw cause;
    },
  });
  const key = "retained-key";
  const interrupted = await app.mutate("tip", {}, { idempotencyKey: key });
  const cancelled = await app.mutate(
    "tip",
    {},
    { idempotencyKey: key, signal: AbortSignal.abort(cause) },
  );
  for (const result of [interrupted, cancelled]) {
    assert.equal(result.ok, false);
    assert.equal(result.idempotencyKey, key);
    assert.equal(result.error.kind, "transport");
    assert.equal(result.error.cause, cause);
    assert.equal(typeof result.error.message, "string");
  }
  assert.equal(interrupted.error.execution, "unknown");
  assert.equal(cancelled.error.execution, "not_started");
});

test("prepared bodies belong to individual handles even across reuse of a key after sign-out", async () => {
  let token = "old";
  const sent = [];
  const app = createClient({
    ...address,
    credentials: () => token,
    fetch: async (_url, init) => {
      sent.push(JSON.parse(init.body));
      return success();
    },
  });
  const { send: retired } = app.prepareMutation(
    "tip",
    { amount: 1 },
    { idempotencyKey: "from-storage" },
  );
  token = "new";
  const { send: active } = app.prepareMutation(
    "tip",
    { amount: 2 },
    { idempotencyKey: "from-storage" },
  );
  assert.equal((await retired()).error.code, "client_identity_changed");
  assert.equal((await active()).ok, true);
  assert.deepEqual(
    sent.map((r) => [r.args.amount, r.credentials]),
    [[2, "new"]],
  );
});

test("non-JSON containers cannot silently replace credentials or mutation arguments with an empty object", async () => {
  const calls = [];
  const config = {
    ...address,
    fetch: async (_url, init) => {
      calls.push(JSON.parse(init.body));
      return success();
    },
  };
  const asynchronous = createClient({ ...config, credentials: async () => ({ bearer: "user" }) });
  await assert.rejects(asynchronous.query("count", {}), /JSON value/);
  const app = createClient(config);
  for (const data of [new Map([["book", 2]]), new Set(["book"]), Promise.resolve("book")]) {
    assert.throws(() => app.prepareMutation("save", { data }), /JSON value/);
    await assert.rejects(app.mutate("save", { data }), /JSON value/);
  }
  assert.equal(calls.length, 0);
  const label = Object.assign(Object.create(null), { form: "book", [Symbol.toStringTag]: "Label" });
  await app.mutate("save", { label, date: new Date("2025-01-02T03:04:05.000Z") });
  assert.deepEqual(calls[0].args, { label: { form: "book" }, date: "2025-01-02T03:04:05.000Z" });
});

test("local JSON validation preserves Unicode scalars and refuses isolated surrogates", async () => {
  const calls = [];
  const app = createClient({
    ...address,
    fetch: async (_url, init) => {
      calls.push(JSON.parse(init.body));
      return success();
    },
  });
  const broken = String.fromCharCode(0xd800);
  await assert.rejects(app.query("list", { [broken]: "value" }), /JSON value/);
  assert.throws(() => app.prepareMutation("save", { text: broken }), /JSON value/);
  assert.throws(
    () => app.prepareMutation("save", { text: JSON.rawJSON(JSON.stringify(broken)) }),
    /JSON value/,
  );
  await assert.rejects(app.query("list", { limit: JSON.rawJSON("1e400") }), /JSON value/);
  await app.mutate("save", { "🌼": "🌱" });
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].args, { "🌼": "🌱" });
});

test("an outcome carrying another database's read token cannot confirm a call", async () => {
  const token = {
    version: 1,
    database: "another-db",
    group: "default",
    incarnation: "1",
    revision: "1",
    position: "4",
  };
  const app = createClient({
    ...address,
    fetch: async (url) => {
      if (url.pathname.endsWith("query")) {
        return Response.json(
          { ok: true, value: "private" },
          {
            headers: {
              "x-flower-read-token": Buffer.from(JSON.stringify(token)).toString("base64url"),
            },
          },
        );
      }
      return Response.json({
        ok: true,
        value: "private",
        revision: 1,
        position: 4,
        read_token: token,
      });
    },
  });
  const result = await app.mutate("tip", {}, { idempotencyKey: "pending" });
  for (const outcome of [result, await app.query("list", {})]) {
    assert.equal(outcome.ok, false);
    assert.equal(outcome.error.kind, "invalid-response");
    assert.equal(outcome.error.execution, "unknown");
    assert.equal("value" in outcome, false);
  }
  assert.equal(result.idempotencyKey, "pending");
});
