import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { setImmediate as tick } from "node:timers/promises";
import { createClient } from "@ipsomachina/flower-browser";

const fixture = JSON.parse(
  await readFile(
    new URL("../../../crates/flower-client/tests/fixtures/sql-pagination.json", import.meta.url),
  ),
);
const client = (fetch) =>
  createClient({ db: "dispatch", module: "parcels", endpoint: "https://flower.test", fetch });
const ok = (value) => Response.json(value);
const refusal = ({ status, body }) => Response.json(body, { status });
const args = { driver: "Alice", org: "north" };
const number = { page: 2, pageSize: 2 };

test("moving tie-breaker, a move before the cursor, empty bounds and safe errors", async () => {
  const calls = [];
  const data = [
    ok(fixture.open),
    ok(fixture.after_move),
    refusal(fixture.expired),
    refusal(fixture.restart),
    ok(fixture.empty),
  ];
  const api = client(async (_url, init) => {
    calls.push(JSON.parse(init.body));
    return data.shift();
  });
  const read = (cursor, mode = "moving") =>
    api.cursorPage("route", args, { pageSize: 2, mode, ...(cursor && { cursor }) });
  const first = (await read()).value;
  assert.deepEqual(
    first.rows.map((x) => x.id),
    ["a", "b"],
  );
  assert.equal(first.done, false);
  const second = (await read(first.cursor)).value;
  assert.deepEqual(
    second.rows.map((x) => x.id),
    ["c"],
  );
  assert.equal(calls[1].cursor, fixture.open.cursor);
  assert.equal(second.done, true);
  for (const key of ["expired", "restart"]) {
    assert.equal((await read(first.cursor, "export")).error.code, fixture[key].body.code);
  }
  assert.deepEqual((await api.numberedPage("route", args, { page: 7, pageSize: 2 })).value, {
    history: fixture.empty.history,
    revision: 30n,
    rows: [],
    total: 0,
    page: 1,
    pageSize: 2,
    pageCount: 0,
    hasPrevious: false,
    hasNext: false,
  });
});

function stream() {
  let writer;
  return {
    response: new Response(
      new ReadableStream({
        start(c) {
          writer = c;
        },
      }),
      { headers: { "content-type": "text/event-stream;flower-envelope=2" } },
    ),
    heartbeat() {
      writer.enqueue(new TextEncoder().encode(": heartbeat\n\n"));
    },
    send(type, body) {
      writer.enqueue(new TextEncoder().encode(`event: ${type}\ndata: ${JSON.stringify(body)}\n\n`));
    },
    snapshot({ history, revision, ...value }, id = 1) {
      this.send("snapshot", { history, revision, id, value });
    },
  };
}
test("a late navigation response cannot overwrite a newer screen, even at a higher revision", async () => {
  const opens = [];
  const fetch = (_url, opt) =>
    new Promise((resolve) => opens.push({ body: JSON.parse(opt.body), resolve }));
  const api = client(fetch),
    states = [];
  const sub = api.watchPage("route", args, number, (s) => states.push(s));
  await tick();
  sub.goTo(1);
  await tick();
  const newest = stream();
  opens[1].resolve(newest.response);
  newest.snapshot(fixture.page1);
  await tick();
  const late = stream();
  late.snapshot({ ...fixture.page2, revision: 900 });
  opens[0].resolve(late.response);
  await tick();
  assert.deepEqual(
    states.filter((s) => s.status === "live").map((s) => s.value.page),
    [1],
  );
  api.invalidateIdentity();
  assert.equal(states.at(-1).status, "denied");
  sub.goTo(2);
  assert.equal(opens.length, 2);
});

test("a snapshot-only page watch stops after a second patch without a base", async () => {
  const sources = [];
  const states = [];
  const api = client(async () => {
    const source = stream();
    sources.push(source);
    return source.response;
  });
  const sub = api.watchPage("route", args, number, (state) => states.push(state));
  await tick();
  for (const source of [0, 1]) {
    sources[source].send("patch", { id: 2, base: 1, revision: 1, patch: [] });
    await tick();
  }
  assert.equal(sources.length, 2);
  assert.equal(states.at(-1).status, "error");
  assert.equal(states.at(-1).error.code, "unexpected_patch");
  sub.cancel();
});

test("reconnect after a missing patch base, clamp then retain the resolved page", async () => {
  const requests = [],
    sources = [],
    states = [];
  const api = client(async (_url, opt) => {
    requests.push(JSON.parse(opt.body));
    const s = stream();
    sources.push(s);
    return s.response;
  });
  const sub = api.watchPage("route", args, number, (s) => states.push(s));
  await tick();
  sources[0].snapshot(fixture.page2);
  sources[0].send("patch", { id: 4, base: 3, revision: 21, patch: [] });
  await tick();
  assert.deepEqual(
    requests.map((r) => r.page),
    [2, 2],
  );
  sources[1].snapshot(fixture.after_delete);
  await tick();
  assert.deepEqual(
    requests.map((r) => r.page),
    [2, 2, 1],
  );
  sources[2].snapshot({ ...fixture.page1, revision: 23 });
  await tick();
  assert.deepEqual(
    states.filter((s) => s.status === "live").map((s) => s.value.page),
    [2, 1, 1],
  );
  sub.resize(3);
  await tick();
  assert.equal(requests.at(-1).page, 1);
  assert.equal(requests.at(-1).page_size, 3);
  sub.cancel();
  assert.equal(states.at(-1).status, "closed");
});

test("export only publishes a fully validated attempt and isolates discarded rows", async () => {
  const first = fixture.open;
  const last = { ...fixture.after_move, revision: first.revision, rows: fixture.page2.rows };
  const items = [ok(first), refusal(fixture.restart), ok(first), ok(last)];
  const api = client(async () => items.shift());
  const attempts = [];
  let published;
  const receipt = await api.exportSql("route", args, {
    pageSize: 2,
    maxAttempts: 2,
    async begin() {
      const staged = [];
      attempts.push(staged);
      return {
        async append(rows) {
          staged.push(...rows.map((r) => r.id));
        },
        async discard() {
          staged.length = 0;
        },
        async publish() {
          published = staged.slice();
        },
      };
    },
  });
  assert.equal(receipt.revision, 20n);
  assert.deepEqual(attempts[0], []);
  assert.deepEqual(published, ["a", "b", "c", "d"]);
});

test("changing the credentials provider fences queued rows and metadata", async () => {
  let driver = "Alice";
  const lane = stream();
  const api = createClient({
    endpoint: "https://flower.test",
    db: "dispatch",
    module: "parcels",
    credentials: () => driver,
    fetch: async () => lane.response,
  });
  const states = [];
  api.watchPage("route", args, number, (s) => states.push(s));
  await tick();
  driver = "Karim";
  lane.snapshot(fixture.page2);
  await tick();
  assert.equal(states.at(-1).status, "denied");
  assert.ok(states.every((s) => !s.value));
});

test("numbered pages reject an unrelated target and do not round the revision", async () => {
  const values = [fixture.page1, fixture.page2];
  const api = client(
    async () =>
      new Response(
        JSON.stringify(values.shift()).replace('"revision":20', '"revision":18446744073709551615'),
      ),
  );
  assert.equal((await api.numberedPage("route", args, number)).error.kind, "invalid-response");
  assert.equal(
    (await api.numberedPage("route", args, number)).value.revision,
    18446744073709551615n,
  );
});

test("cancelling a pending page closes even a transport that ignores abort", async () => {
  const request = Promise.withResolvers();
  let disposed = false;
  const api = client(() => request.promise);
  const cancel = new AbortController();
  const pending = api.cursorPage("route", args, {
    pageSize: 2,
    mode: "moving",
    signal: cancel.signal,
  });
  cancel.abort();
  const result = await pending;
  assert.equal(result.ok, false);
  request.resolve(
    new Response(
      new ReadableStream({
        cancel() {
          disposed = true;
        },
      }),
    ),
  );
  await tick();
  assert.ok(disposed);
});

test("numbered replies use the target and size serialized at dispatch", async () => {
  const delayed = Promise.withResolvers();
  let sent;
  const api = client(async (_url, init) => {
    sent = JSON.parse(init.body);
    return delayed.promise;
  });
  const options = { page: 2, pageSize: 2 };
  const read = api.numberedPage("route", args, options);
  options.page = 1;
  options.pageSize = 25;
  delayed.resolve(ok(fixture.page2));
  assert.deepEqual([sent.page, sent.page_size], [2, 2]);
  assert.equal((await read).value.page, 2);
});

test("page option getters cannot change accounts and dispatch under the new owner", async () => {
  let driver = "Alice";
  let sent = 0;
  const api = createClient({
    endpoint: "https://flower.test",
    db: "dispatch",
    module: "parcels",
    credentials: () => driver,
    fetch: async () => {
      ++sent;
      return ok(fixture.empty);
    },
  });
  const result = await api.numberedPage("route", args, {
    get pageSize() {
      driver = "Karim";
      api.invalidateIdentity();
      return 2;
    },
    page: 1,
  });
  assert.equal(sent, 0);
  assert.equal(result.error.kind, "authorization");
  assert.equal(result.error.retryable, false);
});

test("a previous identity's error body or transport error is never delivered", async () => {
  for (const transport of [false, true]) {
    const delayed = Promise.withResolvers();
    let driver = "Alice";
    const api = createClient({
      endpoint: "https://flower.test",
      db: "dispatch",
      module: "parcels",
      credentials: () => driver,
      fetch: () => delayed.promise,
    });
    const read = api.numberedPage("route", args, number);
    driver = "Karim";
    if (transport) delayed.reject(new Error("Alice-only diagnostic"));
    else
      delayed.resolve(
        refusal({
          status: 403,
          body: { ok: false, code: "custom", message: "Alice-only diagnostic" },
        }),
      );
    const { error } = await read;
    assert.equal(error.kind, "authorization");
    assert.equal(error.code, "client_identity_changed");
    assert.ok(!JSON.stringify(error).includes("Alice"));
  }
});

test("watch refusal diagnostics are fenced after the provider changes", async () => {
  const delayed = Promise.withResolvers();
  let driver = "Alice";
  const api = createClient({
    endpoint: "https://flower.test",
    db: "dispatch",
    module: "parcels",
    credentials: () => driver,
    fetch: () => delayed.promise,
  });
  const states = [];
  api.watchPage("route", args, number, (s) => states.push(s));
  await tick();
  driver = "Karim";
  delayed.resolve(
    refusal({ status: 403, body: { ok: false, code: "custom", message: "Alice-only diagnostic" } }),
  );
  await tick();
  assert.equal(states.at(-1).status, "denied");
  assert.equal(states.at(-1).error.code, "client_identity_changed");
  assert.ok(!JSON.stringify(states).includes("Alice"));
});

test("strict cursor and exact metadata validation covers both response and request", async () => {
  const raw = JSON.stringify(fixture.open);
  const responses = [
    raw.replace('"group":', '"group":"foreign","group":'),
    raw.replace('"done":false', '"done":true,"done":false'),
    JSON.stringify({ ...fixture.open, cursor: "é".repeat(8193) }),
    JSON.stringify({ ...fixture.open, ok: false }),
    raw,
    JSON.stringify(fixture.page2).replace('"total":4', '"total":4.00000000000000001'),
  ];
  const api = client(async () => new Response(responses.shift()));
  for (let i = 0; i < 5; ++i) {
    const res = await api.cursorPage("route", args, {
      mode: "moving",
      pageSize: 2,
      ...(i === 4 && { cursor: fixture.open.cursor }),
    });
    assert.equal(res.error.kind, "invalid-response", `case ${i}`);
  }
  assert.equal((await api.numberedPage("route", args, number)).error.kind, "invalid-response");
  assert.throws(
    () => api.cursorPage("route", args, { mode: "moving", pageSize: 2, cursor: "é".repeat(8193) }),
    /cursor length/,
  );
  assert.throws(
    () => api.cursorPage("route", args, { mode: "arbitrary", pageSize: 2 }),
    /cursor mode/,
  );
});

test("a business error named cursor_restart does not authorize an export retry", async () => {
  let begins = 0;
  let discards = 0;
  const api = client(async () =>
    refusal({
      status: 422,
      body: { ok: false, code: "cursor_restart", message: "custom rejection" },
    }),
  );
  await assert.rejects(
    api.exportSql("route", args, {
      pageSize: 2,
      maxAttempts: 2,
      async begin() {
        ++begins;
        return {
          async append() {
            assert.fail();
          },
          async discard() {
            ++discards;
          },
          async publish() {
            assert.fail();
          },
        };
      },
    }),
    (error) => error.cause.kind === "business",
  );
  assert.equal(begins, 1);
  assert.equal(discards, 1);
});

test("a heartbeat detects a changed provider while the visible query is quiet", async () => {
  let driver = "Alice";
  const lane = stream();
  const api = createClient({
    endpoint: "https://flower.test",
    db: "dispatch",
    module: "parcels",
    credentials: () => driver,
    fetch: async () => lane.response,
  });
  const states = [];
  api.watchPage("route", args, number, (s) => states.push(s));
  await tick();
  lane.snapshot(fixture.page2);
  await tick();
  assert.equal(states.at(-1).status, "live");
  driver = "Karim";
  lane.heartbeat();
  await tick();
  assert.equal(states.at(-1).status, "denied");
  assert.ok(!states.at(-1).value);
});

test("denied HTTP status survives incomplete and malformed page detail bodies", async () => {
  const broken = new ReadableStream({
    start(c) {
      c.error(new Error("broken body"));
    },
  });
  const responses = [
    new Response(broken, { status: 403 }),
    new Response("denied", { status: 401 }),
  ];
  const api = client(async () => responses.shift());
  for (const status of [403, 401]) {
    const { error } = await api.numberedPage("route", args, number);
    assert.equal(error.status, status);
    assert.equal(error.kind, "authorization");
    assert.equal(error.retryable, false);
  }
});

test("late response metadata cannot deliver rows or diagnostics to a retired owner", async () => {
  for (const status of [200, 409]) {
    const reply = status === 200 ? ok(fixture.page2) : refusal(fixture.restart);
    const original = reply.headers;
    let active = true;
    const api = client(async () => reply);
    Object.defineProperty(reply, "headers", {
      get() {
        if (active) {
          active = false;
          api.invalidateIdentity();
        }
        return original;
      },
    });
    const result = await api.numberedPage("route", args, number);
    assert.equal(result.ok, false);
    assert.equal(result.error.code, "client_identity_changed");
    assert.equal(result.error.details, undefined);
  }
});

test("export retries retain the original destination and retire each discarded attempt's signal", async () => {
  const values = [ok(fixture.open), refusal(fixture.restart), ok(fixture.after_move)];
  const api = client(async () => values.shift());
  const opened = [];
  const committed = [];
  const options = {
    pageSize: 2,
    maxAttempts: 2,
    async begin(signal) {
      opened.push(signal);
      assert.equal(this, options);
      options.begin = () => {
        throw new Error("another operation's destination");
      };
      return {
        async append() {},
        async discard() {
          assert.equal(signal.aborted, true);
        },
        async publish() {
          assert.equal(signal.aborted, false);
          committed.push(signal);
        },
      };
    },
  };
  await api.exportSql("route", args, options);
  assert.equal(opened.length, 2);
  assert.notEqual(opened[0], opened[1]);
  assert.equal(opened[0].aborted, true);
  assert.deepEqual(committed, [opened[1]]);
});

test("a sink publish getter can retire the owner before the atomic commit", async () => {
  const api = client(async () => ok(fixture.after_move));
  let published = false,
    discarded = false;
  await assert.rejects(
    api.exportSql("route", args, {
      pageSize: 2,
      async begin() {
        return {
          async append() {},
          async discard() {
            discarded = true;
          },
          get publish() {
            api.invalidateIdentity();
            return async () => {
              published = true;
            };
          },
        };
      },
    }),
    (error) => error.cause?.code === "client_identity_changed",
  );
  assert.equal(published, false);
  assert.equal(discarded, true);
});

test("an explicit overloaded business refusal keeps its details and does not replay", async () => {
  let calls = 0;
  let discarded = false;
  const problem = {
    status: 422,
    code: "overloaded",
    message: "guest reason",
    origin: "application",
    execution: "decided",
    retryable: false,
    details: { id: "example" },
  };
  const api = client(async () => {
    ++calls;
    return refusal({
      status: 422,
      body: { ok: false, code: problem.code, message: problem.message, problem },
    });
  });
  await assert.rejects(
    api.exportSql("route", args, {
      pageSize: 2,
      async begin() {
        return {
          async append() {
            assert.fail();
          },
          async publish() {
            assert.fail();
          },
          async discard() {
            discarded = true;
          },
        };
      },
    }),
    (error) =>
      error.cause.kind === "business" &&
      error.cause.code === "overloaded" &&
      error.cause.details.id === "example",
  );
  assert.equal(calls, 1);
  assert.equal(discarded, true);
});

test("changing account during export backoff reports the identity loss", async () => {
  for (const failed of [
    fixture.restart,
    { status: 503, body: { ok: false, code: "overloaded", message: "busy" } },
  ]) {
    let calls = 0;
    const api = client(async () => {
      ++calls;
      setImmediate(() => api.invalidateIdentity());
      return refusal(failed);
    });
    await assert.rejects(
      api.exportSql("route", args, {
        pageSize: 2,
        async begin() {
          return {
            async append() {
              assert.fail();
            },
            async publish() {
              assert.fail();
            },
            async discard() {},
          };
        },
      }),
      (error) => error.cause?.code === "client_identity_changed",
    );
    assert.equal(calls, 1);
  }
});

test("retiring a request cannot supersede a gesture made by its abort listener", async () => {
  const lanes = [stream(), stream(), stream()];
  const states = [];
  let requests = 0;
  const api = client(async (_url, init) => {
    const index = requests++;
    if (index === 1) init.signal.addEventListener("abort", () => view.goTo(2), { once: true });
    if (index === 2) init.signal.addEventListener("abort", () => view.cancel(), { once: true });
    return lanes[index].response;
  });
  const view = api.watchPage("route", args, number, (state) => states.push(state));
  await tick();
  lanes[0].snapshot(fixture.page2);
  await tick();
  view.goTo(1);
  await tick();
  // Closing this stale stream synchronously requests page two.
  lanes[1].snapshot({ ...fixture.page1, revision: 1 });
  await tick();
  lanes[2].snapshot(fixture.page2);
  await tick();
  assert.equal(states.at(-1).status, "live");
  assert.equal(states.at(-1).value.page, 2);
  // Closing this stream synchronously cancels the entire view.
  view.goTo(1);
  assert.equal(states.at(-1).status, "closed");
  await tick();
  assert.equal(requests, 3);
});

test("HTTP and SSE page_resync clear the screen and open a fresh authorized page", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const problem = {
    status: 503,
    origin: "host",
    code: "page_resync",
    message: "reopen the page",
    execution: "unknown",
    retryable: true,
  };
  const body = { ok: false, code: problem.code, message: problem.message, problem };
  const first = stream(),
    next = stream();
  const responses = [refusal({ status: 503, body }), first.response, next.response];
  const requests = [],
    states = [];
  const api = client(async (_url, init) => {
    requests.push(JSON.parse(init.body));
    return responses.shift();
  });
  const view = api.watchPage("route", args, number, (state) => states.push(state));
  t.after(() => view.cancel());
  function expectOffline() {
    const state = states.at(-1);
    assert.equal(state.status, "offline");
    assert.equal(state.error.code, "page_resync");
    assert.equal(state.error.status, 503);
    assert.equal(state.error.origin, "host");
    assert.equal(state.error.retryable, true);
    assert.equal("value" in state, false);
  }
  await tick();
  expectOffline();
  t.mock.timers.tick(250);
  await tick();
  first.snapshot(fixture.page2);
  await tick();
  assert.equal(states.at(-1).value.revision, 20n);
  first.send("error", body);
  await tick();
  expectOffline();
  t.mock.timers.tick(250);
  await tick();
  next.snapshot({
    ...fixture.page2,
    revision: 23,
    rows: fixture.page2.rows.map((r) => ({ ...r, label: "reauthorized" })),
  });
  await tick();
  assert.deepEqual(
    states.map((s) => s.status),
    ["synchronizing", "offline", "live", "offline", "live"],
  );
  assert.deepEqual(
    requests.map((r) => r.page),
    [2, 2, 2],
  );
  assert.equal(states.at(-1).value.revision, 23n);
  assert.equal(states.at(-1).value.rows[0].label, "reauthorized");
});

test("a failed sink factory retires the private attempt before returning its error", async () => {
  const api = client(async () => assert.fail("a failed begin cannot dispatch a read"));
  let released = false;
  const failure = new Error("local stage failed to open");
  await assert.rejects(
    api.exportSql("route", args, {
      pageSize: 2,
      async begin(signal) {
        signal.addEventListener(
          "abort",
          () => {
            released = true;
          },
          { once: true },
        );
        throw failure;
      },
    }),
    (error) => error === failure,
  );
  assert.equal(released, true);
});

test("the owner sees a staging cleanup failure even after cancelling an export", async () => {
  const api = client(async () => ok(fixture.after_move));
  const cancel = new AbortController();
  const failure = new Error("Cannot remove the provisional destination");
  let published = false;
  await assert.rejects(
    api.exportSql("route", args, {
      pageSize: 2,
      signal: cancel.signal,
      async begin() {
        return {
          async append() {
            cancel.abort();
          },
          async publish() {
            published = true;
          },
          async discard() {
            throw failure;
          },
        };
      },
    }),
    (error) => error === failure,
  );
  assert.equal(published, false);
});

test("ending an export from sink code retires its rows and reports the owning scope", async () => {
  for (const where of ["begin", "append", "discard"]) {
    const api = client(async () =>
      where === "discard" ? refusal(fixture.restart) : ok(fixture.after_move),
    );
    const calls = [];
    await assert.rejects(
      api.exportSql("route", args, {
        pageSize: 2,
        async begin(signal) {
          if (where === "begin") api.invalidateIdentity();
          return {
            async append() {
              calls.push("append");
              if (where === "append") {
                api.invalidateIdentity();
                throw new Error("previous owner's staging diagnostic");
              }
            },
            async publish() {
              assert.fail("a retired destination cannot publish");
            },
            async discard() {
              calls.push("discard");
              assert.equal(signal.aborted, true);
              if (where === "discard") {
                api.invalidateIdentity();
                throw new Error("previous owner's cleanup diagnostic");
              }
            },
          };
        },
      }),
      (error) => error.cause?.code === "client_identity_changed",
    );
    assert.deepEqual(calls, where === "append" ? ["append", "discard"] : ["discard"]);
  }
});
