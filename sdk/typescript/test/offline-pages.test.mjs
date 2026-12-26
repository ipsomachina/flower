import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { watchPages } from "../dist/offline-pages.js";
import { decodeCall } from "../dist/protocol.js";

const history = { group: "routes", incarnation: "12" };
const head = (row, cursor = null, changes = {}) => ({
  value: { rows: [row], version: "v1", cursor },
  revision: 8n,
  history,
  id: 17n,
  reset: true,
  ...changes,
});
const page = (row, cursor = null) => ({
  ok: true,
  value: { rows: [row], version: "v1", cursor },
  readToken: { ...history, version: 1, database: "demo", revision: "9", position: "16" },
});
const pageTimeoutMs = 50;
const retryDelayMs = 400;

function open(t, matchesScope, behindView) {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const streams = [];
  const requests = [];
  const snapshots = [];
  const errors = [];
  const syncing = t.mock.fn();
  const subscription = watchPages(
    (observer, fresh) => {
      const stream = { ...observer, fresh, cancel: t.mock.fn() };
      streams.push(stream);
      return stream;
    },
    (args, signal) => {
      const request = Promise.withResolvers();
      requests.push({ ...request, args, signal });
      return request.promise;
    },
    {
      pageTimeoutMs,
      retryDelayMs,
      maxRetryDelayMs: retryDelayMs * 4,
      onSyncing: syncing,
      matchesScope,
      async collect(first, next) {
        const rows = [...first.rows];
        let current = first;
        while (current.cursor !== null) {
          current = await next({ cursor: current.cursor });
          rows.push(...current.rows);
        }
        return rows;
      },
    },
    {
      onSnapshot: (snapshot) => snapshots.push(snapshot),
      onError: (error, reconnecting) => errors.push({ error, reconnecting }),
    },
    behindView,
  );
  t.after(() => subscription.cancel());
  return { streams, requests, snapshots, errors, syncing, subscription };
}

test("only complete traversals replace the last view and keep the first page metadata", async (t) => {
  const { streams, requests, snapshots, syncing, subscription } = open(t);
  streams[0].onSnapshot(head("saved"));
  await settled();
  const prior = subscription.latest;
  assert.deepEqual(prior.value, ["saved"]);
  const first = head("a", "after-a", { revision: 9n, id: 18n, reset: false });
  streams[0].onSnapshot(first);
  await settled();
  assert.deepEqual(requests[0].args, { cursor: "after-a" });
  t.mock.timers.tick(pageTimeoutMs - 1);
  requests[0].resolve(page("b", "after-b"));
  await settled();
  assert.deepEqual(requests[1].args, { cursor: "after-b" });
  assert.equal(subscription.latest, prior);
  assert.deepEqual(snapshots, [prior]);
  // The deadline starts afresh for each page.
  t.mock.timers.tick(pageTimeoutMs - 1);
  assert.equal(requests[1].signal.aborted, false);
  requests[1].resolve(page("c"));
  await settled();
  assert.deepEqual(snapshots, [prior, { ...first, value: ["a", "b", "c"] }]);
  assert.equal(subscription.latest, snapshots[1]);
  assert.equal(syncing.mock.callCount(), 1);
});

test("cancelling an in-flight traversal aborts the read and ignores a late page", async (t) => {
  const { streams, requests, snapshots, errors, subscription } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  await settled();
  subscription.cancel();
  assert.equal(requests[0].signal.aborted, true);
  assert.equal(streams[0].cancel.mock.callCount(), 1);
  requests[0].resolve(page("late", "more"));
  await settled();
  t.mock.timers.tick(10_000);
  assert.equal(requests.length, 1);
  assert.equal(streams.length, 1);
  assert.equal(subscription.latest, undefined);
  assert.deepEqual(snapshots, []);
  assert.deepEqual(errors, []);
});

test("a newer head inherits the interrupted history reset exactly once", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  const stream = streams[0];
  stream.onSnapshot(head("old"));
  await settled();
  const replacement = { ...history, incarnation: "13" };
  stream.onSnapshot(head("partial", "next", { history: replacement, revision: 1n }));
  await settled();
  const newer = head("new", null, { history: replacement, revision: 2n, reset: false });
  stream.onSnapshot(newer);
  await settled();
  assert.equal(requests[0].signal.aborted, true);
  const stale = page("stale");
  stale.readToken.incarnation = replacement.incarnation;
  requests[0].resolve(stale);
  await settled();
  stream.onSnapshot(head("last", null, { history: replacement, revision: 3n, reset: false }));
  await settled();
  assert.deepEqual(
    snapshots.map(({ value, reset }) => [value, reset]),
    [
      [["old"], true],
      [["new"], true],
      [["last"], false],
    ],
  );
  assert.deepEqual(errors, []);
});

test("a lagging reconnect for a different driver stops before following its cursor", async (t) => {
  const { streams, requests, errors, snapshots } = open(t, (value) => value.driver === "Alice");
  const stream = streams[0];
  const first = head("saved");
  first.value.driver = "Alice";
  stream.onSnapshot(first);
  await settled();
  stream.onError({ kind: "transport", retryable: true }, true);
  const behind = head("behind", "more", { revision: 7n });
  behind.value.driver = "Karim";
  stream.onSnapshot(behind);
  await settled();
  assert.equal(errors.at(-1).error.code, "client_page_scope_changed");
  assert.equal(errors.at(-1).reconnecting, false);
  assert.equal(stream.cancel.mock.callCount(), 1);
  assert.deepEqual(requests, []);
  assert.deepEqual(
    snapshots.map((s) => s.value),
    [["saved"]],
  );
});

test("a lagging reconnect keeps its reset until the first usable page", async (t) => {
  const { streams, requests, snapshots } = open(t);
  const stream = streams[0];
  stream.onSnapshot(head("saved"));
  await settled();
  stream.onError({ kind: "transport", retryable: true }, true);
  stream.onSnapshot(head("behind", "more", { revision: 7n }));
  await settled();
  assert.deepEqual(requests, []);
  stream.onSnapshot(head("caught up", null, { reset: false }));
  await settled();
  stream.onSnapshot(head("live", null, { revision: 9n, reset: false }));
  await settled();
  assert.deepEqual(
    snapshots.map(({ value, reset }) => [value, reset]),
    [
      [["saved"], true],
      [["caught up"], true],
      [["live"], false],
    ],
  );
  t.mock.timers.tick(retryDelayMs);
  assert.equal(streams.length, 1);
  assert.equal(stream.cancel.mock.callCount(), 0);
});

test("a peer can advance the saved bound while the continuation is in flight", async (t) => {
  let saved = 7n;
  const { streams, requests, snapshots } = open(t, undefined, (s) => s.revision < saved);
  streams[0].onSnapshot(head("a", "after-a"));
  saved = 9n;
  requests[0].resolve(page("b"));
  await settled();
  assert.deepEqual(snapshots, []);
  t.mock.timers.tick(retryDelayMs);
  assert.equal(streams.length, 2);
  assert.equal(streams[1].fresh, true);
  streams[1].onSnapshot(head("a", "after-a", { revision: saved }));
  requests[1].resolve(page("b"));
  await settled();
  assert.deepEqual(snapshots[0].value, ["a", "b"]);
});

test("a quiet lagging reconnect cannot strand an interrupted traversal", async (t) => {
  const { streams, requests, snapshots } = open(t);
  const first = head("a", "after-a");
  streams[0].onSnapshot(first);
  streams[0].onError({ kind: "transport", retryable: true }, true);
  assert.equal(requests[0].signal.aborted, true);
  // The new member can catch up through unrelated writes. An unchanged
  // first page won't generate another watch event at revision 8.
  const lagging = { ...first, revision: 7n };
  streams[0].onSnapshot(lagging);
  t.mock.timers.tick(retryDelayMs - 1);
  assert.equal(streams.length, 1);
  assert.equal(requests.length, 1);
  t.mock.timers.tick(1);
  assert.equal(streams.length, 2);
  assert.equal(streams[0].cancel.mock.callCount(), 1);
  assert.equal(streams[1].fresh, true);
  streams[1].onSnapshot(lagging);
  t.mock.timers.tick(retryDelayMs * 2 - 1);
  assert.equal(streams.length, 2);
  t.mock.timers.tick(1);
  assert.equal(streams.length, 3);
  streams[2].onSnapshot(first);
  requests[1].resolve(page("b"));
  await settled();
  assert.deepEqual(snapshots, [{ ...first, value: ["a", "b"] }]);
});

test("startup without a history keeps the last revision and a disconnect cancels its retry", async (t) => {
  const { streams, snapshots } = open(t);
  streams[0].onSnapshot(head("saved"));
  await settled();
  streams[0].onSnapshot(head("starting", null, { history: null }));
  t.mock.timers.tick(retryDelayMs);
  streams[1].onSnapshot(head("behind", null, { revision: 7n }));
  await settled();
  assert.deepEqual(
    snapshots.map((s) => s.value),
    [["saved"]],
  );
  // The stream's own reconnect must honor its longer retry advice.
  streams[1].onError({ kind: "transport", retryable: true, retryAfterMs: 2000n }, true);
  t.mock.timers.tick(1999);
  assert.equal(streams.length, 2);
  assert.equal(streams[1].cancel.mock.callCount(), 0);
});

const tail = page("b");
for (const [reason, change] of [
  ["a different version", { value: { ...tail.value, version: "v2" } }],
  ["a different group", { readToken: { ...tail.readToken, group: "other" } }],
  ["a different incarnation", { readToken: { ...tail.readToken, incarnation: "13" } }],
  ["an older revision", { readToken: { ...tail.readToken, revision: "7" } }],
  ["a missing token", { readToken: null }],
]) {
  test(`a continuation with ${reason} cannot publish a mixed view`, async (t) => {
    const { streams, requests, snapshots, errors, subscription } = open(t);
    streams[0].onSnapshot(head("a", "next"));
    await settled();
    requests[0].resolve({ ...tail, ...change });
    await settled();
    assert.deepEqual(snapshots, []);
    assert.equal(subscription.latest, undefined);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].reconnecting, true);
    assert.equal(streams[0].cancel.mock.callCount(), 1);
    subscription.cancel();
    t.mock.timers.tick(10_000);
    assert.equal(streams.length, 1);
  });
}

test("a different driver on a continuation revokes the scope even if its version changed", async (t) => {
  const { streams, requests, errors, snapshots } = open(t, (value) => value.driver === "Alice");
  const first = head("a", "next");
  first.value.driver = "Alice";
  streams[0].onSnapshot(first);
  const other = page("b");
  other.value.driver = "Karim";
  other.value.version = "v2";
  requests[0].resolve(other);
  await settled();
  assert.equal(errors[0].error.code, "client_page_scope_changed");
  assert.equal(errors[0].reconnecting, false);
  assert.deepEqual(snapshots, []);
  t.mock.timers.tick(retryDelayMs);
  assert.equal(streams.length, 1);
});

test("a startup watch keeps the saved view until the server has a history", async (t) => {
  const { streams, requests, snapshots, errors, subscription } = open(t);
  streams[0].onSnapshot(head("saved"));
  await settled();
  const prior = subscription.latest;
  for (const [i, missing] of [undefined, null].entries()) {
    streams[i].onSnapshot(head("startup", i ? "more" : null, { history: missing }));
    await settled();
    assert.equal(subscription.latest, prior);
    assert.deepEqual(snapshots, [prior]);
    assert.deepEqual(requests, []);
    assert.equal(errors[i].reconnecting, true);
    assert.equal(streams[i].cancel.mock.callCount(), 1);
    t.mock.timers.tick(retryDelayMs * 2 ** i - 1);
    assert.equal(streams.length, i + 1);
    t.mock.timers.tick(1);
  }
  const ready = head("ready", null, { history: { ...history, incarnation: "13" }, revision: 1n });
  streams[2].onSnapshot(ready);
  await settled();
  assert.deepEqual(snapshots, [prior, { ...ready, value: ["ready"] }]);
});

test("a missing first-page version stops before reading any continuation", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  const invalid = head("a", "next");
  invalid.value.version = "";
  streams[0].onSnapshot(invalid);
  await settled();
  assert.deepEqual(requests, []);
  assert.deepEqual(snapshots, []);
  assert.equal(errors[0].error.kind, "invalid-response");
  assert.equal(errors[0].reconnecting, false);
});

test("a missing continuation version stops pagination with a malformed response", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  await settled();
  const invalid = page("b");
  delete invalid.value.version;
  requests[0].resolve(invalid);
  await settled();
  assert.deepEqual(snapshots, []);
  assert.equal(errors[0].error.kind, "invalid-response");
  assert.equal(errors[0].reconnecting, false);
  t.mock.timers.tick(retryDelayMs);
  assert.equal(streams.length, 1);
});

test("the continuation deadline survives a transport that ignores abort", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  await settled();
  t.mock.timers.tick(pageTimeoutMs);
  await settled();
  assert.equal(requests[0].signal.aborted, true);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].error.kind, "transport");
  assert.equal(errors[0].reconnecting, true);
  t.mock.timers.tick(retryDelayMs);
  await settled();
  assert.equal(streams.length, 2);
  streams[1].onSnapshot(head("recovered"));
  requests[0].resolve(page("late"));
  await settled();
  assert.deepEqual(
    snapshots.map((s) => s.value),
    [["recovered"]],
  );
  assert.equal(errors.length, 1);
});

for (const status of [429, 502, 503, 504]) {
  test(`a gateway ${status} during pagination retries from the head after Retry-After`, async (t) => {
    const { streams, requests, errors, snapshots } = open(t);
    streams[0].onSnapshot(head("saved"));
    await settled();
    streams[0].onSnapshot(head("partial", "next"));
    const response = new Response("Maintenance", { status, headers: { "Retry-After": "2" } });
    requests[0].resolve(decodeCall(await response.text(), response, false));
    await settled();
    assert.equal(errors[0].reconnecting, true);
    assert.equal(streams[0].cancel.mock.callCount(), 1);
    t.mock.timers.tick(1999);
    assert.equal(streams.length, 1);
    t.mock.timers.tick(1);
    assert.equal(streams.length, 2);
    streams[1].onSnapshot(head("new", "after-new"));
    assert.deepEqual(requests[1].args, { cursor: "after-new" });
    requests[1].resolve(page("tail"));
    await settled();
    assert.deepEqual(
      snapshots.map((s) => s.value),
      [["saved"], ["new", "tail"]],
    );
  });
}

test("a continuation with an incompatible Flower protocol stops even on 503", async (t) => {
  const { streams, requests, errors } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  const response = new Response("Unsupported", {
    status: 503,
    headers: { "x-flower-protocol-version": "2" },
  });
  requests[0].resolve(decodeCall(await response.text(), response, false));
  await settled();
  assert.equal(errors[0].reconnecting, false);
  t.mock.timers.tick(10_000);
  assert.equal(streams.length, 1);
});

test("authorization refusal on a continuation stops even if retry is advised", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  await settled();
  const error = { kind: "authorization", status: 403, code: "ACCESS_DENIED", retryable: true };
  requests[0].resolve({ ok: false, error });
  await settled();
  assert.deepEqual(errors, [{ error, reconnecting: false }]);
  assert.equal(streams[0].cancel.mock.callCount(), 1);
  t.mock.timers.tick(10_000);
  assert.equal(streams.length, 1);
  assert.deepEqual(snapshots, []);
});

test("losing access on the live stream fences an in-flight continuation", async (t) => {
  const { streams, requests, snapshots, errors } = open(t);
  streams[0].onSnapshot(head("a", "next"));
  await settled();
  const error = { kind: "authorization", status: 401, code: "unauthorized", retryable: false };
  streams[0].onError(error, false);
  assert.equal(requests[0].signal.aborted, true);
  requests[0].resolve(page("b"));
  await settled();
  assert.deepEqual(errors, [{ error, reconnecting: false }]);
  assert.deepEqual(snapshots, []);
});

for (const retryAfterMs of [0n, 900n]) {
  test(`a transient error restarts from the head with Retry-After ${retryAfterMs} ms`, async (t) => {
    const { streams, requests, snapshots, errors } = open(t);
    streams[0].onSnapshot(head("a", "next"));
    await settled();
    const error = {
      kind: "server",
      status: 503,
      code: "overloaded",
      retryable: true,
      retryAfterMs,
    };
    requests[0].resolve({ ok: false, error });
    await settled();
    assert.deepEqual(errors, [{ error, reconnecting: true }]);
    t.mock.timers.tick(Math.max(retryDelayMs, Number(retryAfterMs)) - 1);
    await settled();
    assert.equal(streams.length, 1);
    t.mock.timers.tick(1);
    await settled();
    assert.equal(streams.length, 2);
    streams[1].onSnapshot(head("fresh", "after-fresh"));
    await settled();
    assert.deepEqual(requests[1].args, { cursor: "after-fresh" });
    requests[1].resolve(page("tail"));
    await settled();
    assert.deepEqual(
      snapshots.map((s) => s.value),
      [["fresh", "tail"]],
    );
  });
}
