import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { createPagingClient } from "../dist/client.js";
import { createClient } from "../dist/index.js";
import { refreshProjectedViews } from "../dist/offline-invalidation.js";
import { offlineStore } from "../dist/offline-store.js";

const address = { endpoint: "https://flower.test", db: "db", module: "routes" };
const view = { scope: { account: "local-alice" }, version: "1" };

test("a null credential snapshot opens the saved route without sending watches or proofs", async (t) => {
  const entry = { snapshot: { value: ["saved"], revision: 1n, reset: true }, confirmedAt: 123 };
  t.mock.method(offlineStore, "claim", async (scope, key) => ({ scope, key, generation: "one" }));
  t.mock.method(offlineStore, "read", async () => entry);
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  const send = t.mock.fn(async () => new Response(null, { status: 403 }));
  for (const credentials of [null, { toJSON: () => null }]) {
    const app = createPagingClient({ ...address, credentials: () => credentials, fetch: send });
    const sub = app.watchOfflinePages("route", () => ({}), {
      ...view,
      cacheArgs: {},
      requireCredentials: true,
      scopeChangeCode: "DRIVER_CHANGED",
      onState() {},
    });
    t.after(() => sub.cancel());
    await settled();
    assert.deepEqual(sub.latest, { kind: "cached", ...entry });
    const proof = await app.queryWithCredentials("proof", {}, new AbortController().signal);
    assert.equal(proof.error.code, "client_credentials_unavailable");
    assert.equal(proof.error.execution, "not_started");
    assert.equal(send.mock.callCount(), 0);
  }
});

test("the first page and stream reconnects respect route backoff and Retry-After", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let attempts = 0;
  const app = createPagingClient({
    ...address,
    fetch: async () => {
      attempts++;
      if (attempts === 4) {
        return new Response("Maintenance", { status: 503, headers: { "Retry-After": "2" } });
      }
      if (attempts === 5) {
        // A snapshot followed by EOF resets the next reconnect to the initial delay.
        return new Response(
          'event: snapshot\ndata: {"revision":1,"history":{"group":"routes","incarnation":"12"},"value":{"version":"v1","cursor":null}}\n\n',
          { headers: { "content-type": "text/event-stream" } },
        );
      }
      return new Response("Maintenance", { status: 503 });
    },
  });
  const sub = app.watchOfflinePages("route", () => ({}), {
    ...view,
    cacheArgs: {},
    pageTimeoutMs: 20_000,
    retryDelayMs: 400,
    maxRetryDelayMs: 900,
    collect: async (first) => first,
    onState() {},
  });
  t.after(() => sub.cancel());
  await settled();
  for (const [i, delay] of [400, 800, 900, 2_000, 400].entries()) {
    t.mock.timers.tick(delay - 1);
    await settled();
    assert.equal(attempts, i + 1);
    t.mock.timers.tick(1);
    await settled();
    assert.equal(attempts, i + 2);
  }
});

async function laggingView(t, paged, advance = "open", response = "reopen") {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const history = { group: "routes", incarnation: "12" };
  let saved = advance === "open" ? 8n : 6n;
  let addressScope;
  t.mock.method(offlineStore, "claim", async (scope, key, admission) => {
    addressScope = scope;
    admission.observeView(history, saved);
    return { scope, key, generation: "one" };
  });
  t.mock.method(offlineStore, "read", async (_lease, _prior, observe) => {
    observe(history, saved);
    if (advance === "peer" && saved === 8n) {
      return {
        snapshot: { history, revision: saved, reset: true, value: { version: "v1", cursor: null } },
        confirmedAt: 1,
      };
    }
  });
  t.mock.method(offlineStore, "save", async (_lease, entry, _reset, _coverage, rejected) => {
    // A peer can save a higher revision and lose its payload to eviction
    // between our first frame and the write transaction.
    if (advance === "save") saved = 8n;
    if (entry.snapshot.revision >= saved) return true;
    rejected({ history, revision: saved });
    return false;
  });
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  let attempts = 0;
  let source;
  function send(revision) {
    const frame = JSON.stringify({ history, revision, value: { version: "v1", cursor: null } });
    source.enqueue(new TextEncoder().encode(`event: snapshot\ndata: ${frame}\n\n`));
  }
  const app = createPagingClient({
    ...address,
    fetch: async () => {
      // Only unrelated writes bring this member up to revision 8, so a
      // watch opened at 7 never gets another frame for the same route.
      const revision = ++attempts === 1 ? 7 : 8;
      return new Response(
        new ReadableStream({
          start(controller) {
            source = controller;
            send(revision);
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    },
  });
  const sub = paged
    ? app.watchOfflinePages("route", () => ({}), {
        ...view,
        cacheArgs: {},
        matchesScope: () => true,
        refreshOnProjection: true,
        pageTimeoutMs: 30,
        retryDelayMs: 10,
        maxRetryDelayMs: 100,
        collect: async (first) => first,
        onState() {},
      })
    : app.watchOffline("route", {}, { ...view, onState() {} });
  t.after(() => sub.cancel());
  await settled();
  if (advance === "poll" || advance === "peer") {
    assert.equal(sub.latest.kind, "confirmed");
    saved = 8n;
    await refreshProjectedViews(addressScope);
  }
  if (advance === "peer") {
    t.mock.timers.tick(100);
    await settled();
    assert.equal(sub.latest.kind, "cached");
    assert.equal(sub.latest.snapshot.revision, 8n);
    assert.equal(attempts, 1);
    return;
  }
  assert.equal(sub.latest.kind, "empty");
  assert.equal(attempts, 1);
  const delay = paged ? 10 : 250;
  t.mock.timers.tick(delay - 1);
  await settled();
  assert.equal(attempts, 1);
  if (response === "cancel") sub.cancel();
  if (response === "catch up") send(8);
  if (response === "honor backoff") {
    source.enqueue(
      new TextEncoder().encode(
        'event: error\ndata: {"code":"shutdown","message":"restart","problem":{"status":503,"code":"shutdown","message":"restart","origin":"host","execution":"unknown","retryable":true,"retry_after_ms":2200}}\n\n',
      ),
    );
    await settled();
    t.mock.timers.tick(2199);
    await settled();
    assert.equal(attempts, 1);
  }
  await settled();
  t.mock.timers.tick(1);
  await settled();
  assert.equal(attempts, response === "reopen" || response === "honor backoff" ? 2 : 1);
  if (response === "cancel") return assert.equal(sub.latest, undefined);
  assert.equal(sub.latest.kind, "confirmed");
  assert.equal(sub.latest.snapshot.revision, 8n);
  assert.equal(sub.latest.snapshot.reset, true);
}

test("a quiet first page behind an evicted route reopens at the saved revision", (t) =>
  laggingView(t, true));
test("a poll that receives a peer's newer payload keeps the shared stream", (t) =>
  laggingView(t, true, "peer"));
test("a quiet ordinary watch behind an evicted view reopens at the saved revision", (t) =>
  laggingView(t, false));
test("a poll that discovers a newer evicted route reopens a quiet stream", (t) =>
  laggingView(t, true, "poll"));

for (const kind of ["ordinary", "paged"]) {
  for (const response of ["reopen", "catch up", "cancel", "honor backoff"]) {
    test(`${kind} watches can ${response} after their first save loses to a peer`, (t) =>
      laggingView(t, kind === "paged", "save", response));
  }
}

test("a missing first-page base respects route backoff before falling back to snapshots", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const modes = [];
  const app = createPagingClient({
    ...address,
    fetch: async (_url, init) => {
      modes.push(JSON.parse(init.body).deltas);
      return new Response('event: patch\ndata: {"revision":1,"id":2,"base":1,"patch":[]}\n\n', {
        headers: { "content-type": "text/event-stream" },
      });
    },
  });
  const sub = app.watchOfflinePages("route", () => ({}), {
    ...view,
    cacheArgs: {},
    deltas: true,
    pageTimeoutMs: 20_000,
    retryDelayMs: 400,
    maxRetryDelayMs: 900,
    collect: async (first) => first,
    onState() {},
  });
  t.after(() => sub.cancel());
  await settled();
  for (const [i, delay] of [400, 800, 900].entries()) {
    t.mock.timers.tick(delay - 1);
    await settled();
    assert.equal(modes.length, i + 1);
    t.mock.timers.tick(1);
    await settled();
  }
  assert.deepEqual(modes, [true, true, true, false]);
});

async function stalledPage(t, status, headers) {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const requests = [];
  const errors = [];
  const cancel = t.mock.fn();
  let update;
  let disconnect;
  const event = {
    revision: 0,
    history: { group: "routes", incarnation: "12" },
    value: { version: "v1", cursor: "next" },
  };
  const app = createPagingClient({
    ...address,
    fetch: async (url) => {
      requests.push(url.pathname);
      if (url.pathname === "/v1/query")
        return new Response(new ReadableStream({ cancel }), { status, headers });
      return new Response(
        new ReadableStream({
          start(controller) {
            update = () => {
              event.revision++;
              controller.enqueue(
                new TextEncoder().encode(`event: snapshot\ndata: ${JSON.stringify(event)}\n\n`),
              );
            };
            disconnect = () => controller.close();
            update();
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      );
    },
  });
  const sub = app.watchOfflinePages("route", () => ({}), {
    ...view,
    cacheArgs: {},
    pageTimeoutMs: 30,
    retryDelayMs: 10,
    maxRetryDelayMs: 100,
    collect: (first, next) => next({ cursor: first.cursor }),
    onState() {},
    onError: (error, reconnecting) => errors.push({ error, reconnecting }),
  });
  t.after(() => sub.cancel());
  await settled();
  assert.deepEqual(requests, ["/v1/watch", "/v1/query"]);
  return { requests, errors, cancel, update, disconnect };
}

test("an unsupported page protocol stops without waiting for a stalled body", async (t) => {
  const { requests, errors, cancel } = await stalledPage(t, 503, {
    "x-flower-protocol-version": "2",
  });
  assert.equal(cancel.mock.callCount(), 1);
  assert.equal(errors[0].error.kind, "invalid-response");
  assert.equal(errors[0].reconnecting, false);
  t.mock.timers.tick(1000);
  await settled();
  assert.equal(requests.length, 2);
});

test("timing out while reading a refused page does not retry the whole route", async (t) => {
  const { requests, errors } = await stalledPage(t, 400);
  t.mock.timers.tick(30);
  await settled();
  assert.equal(errors[0].error.status, 400);
  assert.equal(errors[0].error.retryable, false);
  assert.equal(errors[0].reconnecting, false);
  t.mock.timers.tick(1000);
  await settled();
  assert.equal(requests.length, 2);
});

test("a timed-out page body preserves Retry-After before restarting the watch", async (t) => {
  const { requests, errors } = await stalledPage(t, 429, { "Retry-After": "120" });
  t.mock.timers.tick(30);
  await settled();
  assert.equal(errors[0].error.status, 429);
  assert.equal(errors[0].error.retryAfterMs, 120_000n);
  assert.equal(errors[0].reconnecting, true);
  t.mock.timers.tick(119_999);
  await settled();
  assert.equal(requests.length, 2);
  t.mock.timers.tick(1);
  await settled();
  assert.deepEqual(requests, ["/v1/watch", "/v1/query", "/v1/watch", "/v1/query"]);
});

for (const interruption of ["update", "disconnect"]) {
  test(`a watch ${interruption} preserves Retry-After from an unfinished page`, async (t) => {
    const page = await stalledPage(t, 429, { "Retry-After": "120" });
    page[interruption]();
    await settled();
    t.mock.timers.tick(119_999);
    await settled();
    assert.deepEqual(page.requests, ["/v1/watch", "/v1/query"]);
    assert.equal(page.cancel.mock.callCount(), 1);
    assert.equal(page.errors.length, 1);
    assert.equal(page.errors[0].error.retryAfterMs, 120_000n);
    t.mock.timers.tick(1);
    await settled();
    assert.deepEqual(page.requests, ["/v1/watch", "/v1/query", "/v1/watch", "/v1/query"]);
  });
}

test("sign-out while obtaining the old scope cannot open it with the next account", async (t) => {
  const claim = t.mock.method(offlineStore, "claim", async () => ({ generation: "old" }));
  const send = t.mock.fn();
  let bearer = "Alice";
  const client = createClient({ ...address, credentials: () => bearer, fetch: send });
  const sub = client.watchOffline(
    "route",
    {},
    {
      get scope() {
        client.invalidateIdentity();
        bearer = "Karim";
        return { account: "Alice" };
      },
      version: "1",
      onState: assert.fail,
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(sub.latest, undefined);
  assert.equal(claim.mock.callCount(), 0);
  assert.equal(send.mock.callCount(), 0);
});

test("a view keeps the component's original cancellation signal through argument serialization", async (t) => {
  const claim = t.mock.method(offlineStore, "claim", async () => ({ generation: "old" }));
  const send = t.mock.fn(() => new Promise(() => {}));
  const client = createClient({ ...address, fetch: send });
  const states = [];
  let component = new AbortController();
  const args = {
    toJSON() {
      component.abort();
      component = new AbortController();
      return { id: "previous-route" };
    },
  };
  const sub = client.watchOffline("route", args, {
    ...view,
    get signal() {
      return component.signal;
    },
    onState: (state) => states.push(state),
  });
  t.after(() => sub.cancel());
  await settled();
  assert.equal(claim.mock.callCount(), 0);
  assert.equal(send.mock.callCount(), 0);
  assert.equal(sub.latest, undefined);
  assert.deepEqual(states, []);
});

test("cancellation during offline scope selection skips credential and argument hooks", async () => {
  const component = new AbortController();
  const client = createClient({ ...address, credentials: () => assert.fail("read credentials") });
  const sub = client.watchOffline(
    "route",
    { toJSON: () => assert.fail("read arguments") },
    {
      get scope() {
        component.abort();
        return view.scope;
      },
      version: view.version,
      signal: component.signal,
      onState: assert.fail,
    },
  );
  assert.equal(sub.latest, undefined);
  sub.cancel();
});

test("raw numeric arguments select their exact wire view and credentials retain their precision", async (t) => {
  const keys = [];
  t.mock.method(offlineStore, "claim", async (_scope, key) => {
    keys.push(key);
    throw new Error("offline storage unavailable");
  });
  const requests = [];
  let principal = "9007199254740992";
  const client = createClient({
    ...address,
    credentials: () => ({ principal: JSON.rawJSON(principal) }),
    fetch: async (url, init) => {
      requests.push(init.body);
      if (url.pathname.endsWith("/watch")) return new Promise(() => {});
      return Response.json({ ok: true, value: null, revision: 1, position: 4 });
    },
  });
  const previous = client.prepareMutation("write", {});
  for (const id of ["9007199254740992", "9007199254740993"]) {
    principal = id;
    const sub = client.watchOffline("route", { id: JSON.rawJSON(id) }, { ...view, onState() {} });
    await settled();
    sub.cancel();
    assert.equal(keys.at(-1), `["1","route",{"id":${id}}]`);
    assert.ok(requests.at(-1)?.includes(`"args":{"id":${id}}`));
    assert.ok(requests.at(-1)?.includes(`"credentials":{"principal":${id}}`));
  }
  assert.equal((await previous.send()).error.code, "client_identity_changed");
  assert.equal(requests.length, 2);
  const args = { id: JSON.rawJSON(principal) };
  assert.equal((await client.query("route", args)).ok, true);
  assert.equal((await client.mutate("write", args)).ok, true);
  for (const body of requests.slice(2)) {
    assert.ok(body.includes(`"args":{"id":${principal}}`));
    assert.ok(body.includes(`"credentials":{"principal":${principal}}`));
  }
});

test("a credential change while acquiring an offline view prevents the first request and restore", async (t) => {
  const opening = Promise.withResolvers();
  let bearer = "first";
  const send = t.mock.fn();
  const states = [];
  t.mock.method(offlineStore, "claim", () => opening.promise);
  t.mock.method(offlineStore, "read", async () => ({
    snapshot: { value: ["old"], revision: 1n, reset: true },
    confirmedAt: 123,
  }));
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  const client = createClient({ ...address, credentials: () => ({ bearer }), fetch: send });
  const sub = client.watchOffline("route", {}, { ...view, onState: (state) => states.push(state) });
  t.after(() => sub.cancel());
  bearer = "next";
  opening.resolve({ scope: "old", key: "key", generation: "one" });
  await settled();
  assert.equal(send.mock.callCount(), 0);
  assert.deepEqual(states, [{ kind: "empty" }]);
});

test("offline watches recheck the login before revealing a saved driver", async (t) => {
  const send = t.mock.fn(() => new Promise(() => {}));
  const checkDriver = t.mock.fn(() => true);
  t.mock.method(offlineStore, "claim", async (scope, key) => ({ scope, key, generation: "one" }));
  t.mock.method(offlineStore, "read", async () => ({
    snapshot: { value: { driver: "Alice" }, revision: 1n, reset: true },
    confirmedAt: 123,
  }));
  let credential;
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    // Login changed while the database was checking the cached payload.
    credential = "Karim";
    effect();
    return true;
  });
  for (const mode of ["paged", "cache-only", "ordinary"]) {
    credential = mode === "cache-only" ? undefined : "Alice";
    const app = createPagingClient({ ...address, credentials: () => credential, fetch: send });
    const states = [];
    const options = { ...view, onState: (state) => states.push(state) };
    const sub =
      mode === "ordinary"
        ? app.watchOffline("route", {}, options)
        : app.watchOfflinePages("route", () => ({}), {
            ...options,
            cacheArgs: {},
            requireCredentials: true,
            matchesScope: checkDriver,
          });
    t.after(() => sub.cancel());
    await settled();
    assert.deepEqual(states, [{ kind: "empty" }]);
    assert.deepEqual(sub.latest, { kind: "empty" });
    assert.equal(checkDriver.mock.callCount(), 0);
    // Only the ordinary watch races a live request against the cache read.
    assert.equal(send.mock.callCount(), mode === "ordinary" ? 1 : 0);
  }
});

test("a credential provider unavailable on reconnect clears the screen and preserves the saved view", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const entry = { snapshot: { value: ["saved"], revision: 1n, reset: true }, confirmedAt: 123 };
  let saved = entry;
  t.mock.method(offlineStore, "claim", async (scope, key) => ({ scope, key, generation: "one" }));
  t.mock.method(offlineStore, "read", async () => saved);
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  for (const erase of ["invalidateView", "invalidateScope", "invalidateUnleased"]) {
    t.mock.method(offlineStore, erase, async () => {
      saved = undefined;
      return true;
    });
  }
  let available = true;
  let stream;
  const client = createClient({
    ...address,
    credentials() {
      if (!available) throw new Error("private provider detail");
      return { bearer: "user" };
    },
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            stream = controller;
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      ),
  });
  const errors = [];
  const states = [];
  const open = () =>
    client.watchOffline(
      "route",
      {},
      {
        ...view,
        onState: (state) => states.push(state),
        onError: (error, retry) => errors.push({ error, retry }),
      },
    );
  const first = open();
  t.after(() => first.cancel());
  await settled();
  assert.equal(first.latest.kind, "cached");
  available = false;
  stream.close();
  await settled();
  t.mock.timers.tick(250);
  await settled();
  assert.deepEqual(states.at(-1), { kind: "empty" });
  const terminal = errors.filter(({ retry }) => !retry);
  assert.equal(terminal.length, 1);
  assert.equal(terminal[0].error.code, "client_credentials_unavailable");
  assert.doesNotMatch(JSON.stringify(terminal), /private provider detail/);
  assert.equal(saved, entry);
  available = true;
  const restored = open();
  t.after(() => restored.cancel());
  await settled();
  assert.deepEqual(restored.latest, { kind: "cached", ...entry });
});

function mockViewErase(t) {
  t.mock.method(offlineStore, "ifErasureCurrent", async (_fence, effect) => {
    effect();
    return true;
  });
  return t.mock.method(offlineStore, "invalidateView", async (_lease, beforeErase) => {
    beforeErase(true);
    return true;
  });
}

test("HTTP denial fences a pending cache read before the error body arrives", async (t) => {
  const disk = Promise.withResolvers();
  const errors = [];
  const states = [];
  const lease = { scope: "old", key: "key", generation: "one" };
  t.mock.method(offlineStore, "claim", async () => lease);
  t.mock.method(offlineStore, "read", () => disk.promise);
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  const erase = mockViewErase(t);
  let body;
  const client = createClient({
    ...address,
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            body = controller;
          },
        }),
        { status: 403 },
      ),
  });
  const sub = client.watchOffline(
    "route",
    {},
    {
      ...view,
      onState: (state) => states.push(state),
      onError: (error, retry) => errors.push({ error, retry }),
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(erase.mock.callCount(), 1);
  assert.equal(erase.mock.calls[0].arguments[0], lease);
  disk.resolve({ snapshot: { value: ["old"], revision: 1n, reset: true }, confirmedAt: 123 });
  await settled();
  assert.deepEqual(states, [{ kind: "empty" }]);
  assert.equal(errors.length, 0);
  body.enqueue(
    new TextEncoder().encode('{"ok":false,"code":"forbidden","message":"route access revoked"}'),
  );
  body.close();
  await settled();
  assert.equal(errors.length, 1);
  assert.equal(errors[0].error.status, 403);
  assert.equal(errors[0].error.message, "route access revoked");
  assert.equal(errors[0].retry, false);
  assert.equal(erase.mock.callCount(), 1);
  assert.deepEqual(states, [{ kind: "empty" }]);
});

test("an authorization hook's error code cannot revoke sibling views", async (t) => {
  const viewErase = mockViewErase(t);
  const scopeErase = t.mock.method(offlineStore, "invalidateScope", assert.fail);
  t.mock.method(offlineStore, "claim", async (scope, key) => ({ scope, key, generation: "one" }));
  t.mock.method(offlineStore, "read", async () => undefined);
  const client = createClient({
    ...address,
    fetch: async () =>
      new Response(
        'event: error\ndata: {"ok":false,"code":"watch_scope_changed","message":"access denied","problem":{"code":"watch_scope_changed","message":"access denied","status":403,"origin":"authorization","execution":"not_started","retryable":false}}\n\n',
        { headers: { "content-type": "text/event-stream" } },
      ),
  });
  const errors = [];
  const sub = client.watchOffline(
    "route",
    {},
    {
      ...view,
      onState() {},
      onError: (error) => errors.push(error),
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(errors[0]?.kind, "authorization");
  assert.equal(viewErase.mock.callCount(), 1);
  assert.equal(scopeErase.mock.callCount(), 0);
});
