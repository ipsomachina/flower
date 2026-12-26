import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { createActionQueue } from "@ipsomachina/flower-browser/actions";
import {
  actionBody,
  classifyReply,
  decodeRetryIdentity,
  intentDigest,
  isActionDecision,
  isActionMetadata,
  isRetryIdentity,
  isScopedKey,
  networkFailure,
  scopedKey,
  usableIdentity,
} from "../dist/action-protocol.js";
import { actionStore } from "../dist/action-store.js";
import { createClient } from "../dist/index.js";
import { freezeArgs } from "../dist/json.js";

const fixtures = JSON.parse(
  readFileSync(
    new URL("../../../crates/flower-client/tests/fixtures/scoped-ids.json", import.meta.url),
    "utf8",
  ),
);
const source = {
  incarnation: "0000000000000abc",
  initialized: true,
  epoch: "4",
  minEpoch: "2",
  epochMs: null,
};
const max = "18446744073709551615";
const key = fixtures[0].key;

function reply(body, status = 200, prior = false, headers = {}) {
  const decision = classifyReply(
    typeof body === "string" ? body : JSON.stringify(body),
    { status, headers: new Headers(headers) },
    "parcels",
    prior,
  );
  assert.ok(
    isActionDecision(decision),
    JSON.stringify(decision, (_, v) => (typeof v === "bigint" ? String(v) : v)),
  );
  return decision;
}

test("scoped identities equal Rust RetryIdentity::request_id, including UTF-8 and both u64 bounds", async () => {
  for (const { incarnation, epoch, intent, key } of fixtures) {
    const identity = { ...source, incarnation, epoch, minEpoch: "0" };
    assert.ok(isScopedKey(key));
    assert.equal(scopedKey(identity, await intentDigest(intent)), key);
  }
  for (const bad of [
    42,
    "caller-key",
    `${key}\n`,
    key.replace("0abc", "0ABC"),
    key.replace(":4:", ":04:"),
    key.replace(":4:", ":18446744073709551616:"),
    key.replace("0abc", "0000"),
    key.replace(":4:", ":-1:"),
    key.substring(1),
  ])
    assert.equal(isScopedKey(bad), false);
  assert.throws(() => scopedKey(source, "ff"));
});

test("discovery preserves exact counters; local date or retention policy changes cannot alter a bound key", async () => {
  const wire = `{"incarnation":"${source.incarnation}","initialized":true,"epoch":${max},"min_epoch":9007199254740993,"epoch_ms":9007199254740995}`;
  const identity = decodeRetryIdentity(wire);
  assert.deepEqual(identity, {
    ...source,
    epoch: max,
    minEpoch: "9007199254740993",
    epochMs: "9007199254740995",
  });
  const bound = scopedKey(identity, await intentDigest("geste"));
  const shifted = Date.now;
  try {
    Date.now = () => -1000000000;
    assert.equal(
      scopedKey({ ...identity, epochMs: "10", minEpoch: max }, await intentDigest("geste")),
      bound,
    );
  } finally {
    Date.now = shifted;
  }
  assert.ok(usableIdentity(identity));
  for (const unusable of [
    { ...identity, initialized: false },
    { ...identity, incarnation: "0000000000000000" },
  ]) {
    assert.ok(isRetryIdentity(unusable));
    assert.equal(usableIdentity(unusable), false);
    assert.throws(() => scopedKey(unusable, "00".repeat(32)));
  }
  for (const bad of [
    wire.replace(max, "1e2"),
    wire.replace(max, "1.0"),
    wire.replace(max, "-0"),
    wire.replace(max, "18446744073709551616"),
    wire.replace(max, "1"),
    wire.replace("true", '"true"'),
    wire.replace("0000000000000abc", "abc"),
    wire.replace('"epoch":', '"epoch":0,"epoch":'),
  ])
    assert.throws(() => decodeRetryIdentity(bad));
});

test("retry discovery never binds actions to an incompatible or partial response", async (t) => {
  const identity = {
    initialized: true,
    incarnation: source.incarnation,
    epoch: 4,
    min_epoch: 2,
    epoch_ms: null,
  };
  t.mock.method(actionStore, "probeScope", async () => ({ generation: "one" }));
  t.mock.method(actionStore, "due", async () => []);
  const remember = t.mock.method(actionStore, "remember", async () => true);
  const hold = t.mock.method(actionStore, "setGate", async () => {});
  let response;
  const queue = createActionQueue({
    endpoint: "https://flower.test",
    db: "parcels",
    module: "routes",
    contract: "1",
    session: () => ({ account: "driver", credentials: "online" }),
    fetch: async () => response,
  });
  t.after(() => queue.lock());
  queue.pause();
  for (const [status, version] of [
    [200, "2"],
    [206, "1"],
  ]) {
    response = Response.json(identity, {
      status,
      headers: { "x-flower-protocol-version": version, "retry-after": "120" },
    });
    const cancel = t.mock.method(response.body, "cancel");
    const start = Date.now();
    await queue.resume();
    queue.pause();
    assert.equal(remember.mock.callCount(), 0);
    assert.equal(cancel.mock.callCount(), 1);
    const gate = hold.mock.calls.at(-1).arguments[1]();
    assert.ok(gate.nextAt >= start + 120_000);
  }
  response = Response.json(identity, { headers: { "x-flower-protocol-version": "1" } });
  await queue.resume();
  assert.equal(remember.mock.callCount(), 1);
  assert.deepEqual(remember.mock.calls[0].arguments[1], source);
});

test("prepare and enqueue freeze the args member once under its true JSON key", async () => {
  let calls = 0;
  let amount = 2;
  const args = {
    toJSON(key) {
      assert.equal(key, "args");
      calls++;
      return {
        get amount() {
          return amount++;
        },
        nil: null,
      };
    },
  };
  const wire = freezeArgs(args);
  assert.equal(wire, '{"amount":2,"nil":null}');
  assert.equal(calls, 1);
  const app = createClient({
    endpoint: "https://flower.test",
    db: "d",
    module: "m",
    fetch: async (_url, { body }) => {
      assert.deepEqual(JSON.parse(body).args, { amount: 3, nil: null });
      return Response.json({ ok: true, value: null, revision: 0, position: 1 });
    },
  });
  const prepared = app.prepareMutation("deliver", args);
  assert.equal(calls, 2);
  assert.ok((await prepared.send()).ok);
  assert.ok((await prepared.send()).ok);
  const first = actionBody("d", "m", "deliver", wire, key, max, "fresh");
  assert.ok(first.includes('"expected_revision":18446744073709551615'));
  assert.equal(JSON.parse(first).credentials, "fresh");
  assert.equal(JSON.parse(first).args.amount, 2);
  assert.equal(calls, 2);
  assert.throws(() => actionBody("d", "m", "deliver", '{},"principal":{}', key, null, "fresh"));
  assert.throws(() => actionBody("d", "m", "deliver", wire, key, "1e4", "fresh"));
  assert.throws(() => actionBody("d", "m", "deliver", wire, "plain-key", null, "fresh"));
  for (const absent of [undefined, null, { toJSON: () => null }])
    assert.throws(() => actionBody("d", "m", "deliver", wire, key, null, absent), /credentials/);
  if (JSON.rawJSON) {
    const exact = freezeArgs({ n: JSON.rawJSON(max) });
    assert.ok(
      actionBody("d", "m", "deliver", exact, key, null, "fresh").includes(`"args":{"n":${max}}`),
    );
  }
});

test("timeouts, undecodable replies, repeated not_started and auth refusals retain uncertainty", () => {
  assert.deepEqual(networkFailure(), {
    state: "retry",
    uncertain: true,
    reason: "network_failure",
  });
  const overload = { ok: false, code: "overloaded", message: "test-secret diagnostic" };
  const first = reply(overload, 503, false, { "Retry-After": "6", "x-debug": "test-secret" });
  const later = reply(overload, 503, true, { "Retry-After": "7", "x-debug": "test-secret" });
  assert.deepEqual(first, {
    state: "retry",
    uncertain: false,
    reason: "server_retry",
    retryAfterMs: 6000n,
  });
  assert.deepEqual(later, {
    state: "retry",
    uncertain: true,
    reason: "server_retry",
    retryAfterMs: 7000n,
  });
  const auth = {
    ok: false,
    code: "test-secret",
    message: "test-secret",
    details: { token: "test-secret" },
  };
  for (const status of [401, 403]) {
    assert.deepEqual(reply(auth, status), {
      state: "auth",
      uncertain: false,
      reason: "access_denied",
    });
    assert.deepEqual(reply(auth, status, true), {
      state: status === 401 ? "auth" : "verify",
      uncertain: true,
      reason: "access_denied",
    });
  }
  for (const bad of [
    "<html>test-secret",
    { ok: true, value: null, revision: 2 },
    { ok: true, revision: 2, position: 4 },
  ]) {
    assert.deepEqual(reply(bad), { state: "retry", uncertain: true, reason: "invalid_response" });
  }
});

test("an unreadable mutation reply respects HTTP refusals and protocol mismatches", () => {
  for (const [status, version, state] of [
    [200, "1", "retry"],
    [400, "1", "verify"],
    [404, undefined, "verify"],
    [413, undefined, "verify"],
    [422, "1", "verify"],
    [429, undefined, "retry"],
    [502, undefined, "retry"],
    [503, "1", "retry"],
    [504, undefined, "retry"],
    [200, "2", "verify"],
    [401, "2", "verify"],
    [403, "2", "verify"],
    [503, "2", "verify"],
  ]) {
    const headers = {
      "retry-after": "9",
      ...(version && { "x-flower-protocol-version": version }),
    };
    for (const prior of [true, false]) {
      assert.deepEqual(reply("", status, prior, headers), {
        state,
        uncertain: true,
        reason: "invalid_response",
        retryAfterMs: 9000n,
      });
    }
  }
});

test("direct, prepared and queued requests use the same credentials snapshot", async () => {
  const keys = [];
  const credentials = {
    toJSON(key) {
      keys.push(key);
      return key === "" ? { login: "Alice" } : { login: "Karim" };
    },
  };
  const sent = [];
  const app = createClient({
    endpoint: "https://flower.test",
    db: "d",
    module: "m",
    credentials: () => credentials,
    fetch: async (_url, init) => {
      sent.push(JSON.parse(init.body).credentials);
      return Response.json({ ok: true, value: null, revision: 0, position: 1 });
    },
  });
  assert.ok((await app.mutate("deliver", {})).ok);
  assert.ok((await app.prepareMutation("deliver", {}).send()).ok);
  const queued = JSON.parse(actionBody("d", "m", "deliver", "{}", key, null, credentials));
  assert.deepEqual([...sent, queued.credentials], Array(3).fill({ login: "Alice" }));
  assert.deepEqual(keys, ["", "", "", ""]);
});

test("scoped refusals never trigger an automatic re-key or masquerade as a decided business rejection", () => {
  for (const code of [
    "identity_conflict",
    "epoch_retired",
    "wrong_history",
    "epoch_not_admitted",
    "receipt_released",
    "outcome_unavailable",
  ]) {
    const body = {
      ok: false,
      revision: 3,
      position: 0,
      code,
      message: "refused",
      duplicate: false,
    };
    assert.deepEqual(reply(body, 422, true), { state: "verify", uncertain: true, reason: code });
    const first = reply(body, 422, false, { "retry-after": "9" });
    assert.equal(first.retryAfterMs, 9000n);
    assert.equal(first.state, code === "outcome_unavailable" ? "verify" : "blocked");
  }
  const full = {
    ok: false,
    code: "receipt_budget_exceeded",
    message: "no room",
    revision: 4,
    position: 5,
  };
  assert.deepEqual(reply(full, 422, true), {
    state: "retry",
    uncertain: true,
    reason: "receipt_budget_exceeded",
  });
});

test("a decided correlated outcome resolves a past unknown with all receipt counter fields and null", () => {
  const readToken = {
    version: 1,
    database: "parcels",
    group: "new-group",
    incarnation: "10",
    revision: max,
    position: "0",
  };
  const meta = `"revision":${max},"position":9007199254740993,"positions":{"new-group":${max}},"revisions":{"parcels":${max}},"duplicate":true,"read_token":${JSON.stringify(readToken)}`;
  const expected = {
    revision: BigInt(max),
    position: 9007199254740993n,
    revisions: { parcels: BigInt(max) },
    positions: { "new-group": BigInt(max) },
    duplicate: true,
    readToken,
  };
  const success = reply(`{"ok":true,"value":null,${meta}}`, 200, true);
  assert.deepEqual(success, {
    state: "confirmed",
    uncertain: false,
    reason: "server_receipt",
    value: null,
    metadata: expected,
  });
  const refusal = reply(
    `{"ok":false,"code":"REASSIGNED","message":"Parcel reassigned","details":{"parcel":"x"},"retry_after_ms":301,${meta}}`,
    422,
    true,
  );
  assert.deepEqual(refusal, {
    state: "rejected",
    uncertain: false,
    reason: "REASSIGNED",
    retryAfterMs: 301n,
    metadata: expected,
    refusal: { code: "REASSIGNED", message: "Parcel reassigned", details: { parcel: "x" } },
  });
  assert.equal(
    reply(
      `{"ok":true,"value":null,${meta.replace('"database":"parcels"', '"database":"other"')}}`,
      200,
      true,
    ).state,
    "retry",
  );
  assert.equal(
    reply({ ok: false, code: "REASSIGNED", message: "no receipt metadata" }, 422, true).state,
    "verify",
  );
  assert.equal(isActionMetadata({ ...expected, position: Number(max) }), false);
  assert.equal(
    isActionMetadata({ ...expected, readToken: { ...readToken, revision: "4" } }),
    false,
  );
  assert.equal(isActionDecision({ ...success, uncertain: true }), false);
  assert.equal(isActionDecision({ ...success, value: new Date() }), false);
  assert.equal(isActionDecision({ ...success, metadata: undefined }), false);
});

test("a sourced reconciliation can have its own outcome without inventing server counters", () => {
  const resolved = {
    state: "confirmed",
    uncertain: false,
    reason: "business_evidence",
    value: null,
  };
  assert.ok(isActionDecision(resolved));
  assert.equal(isActionDecision({ ...resolved, value: new Map() }), false);
  assert.equal(isActionDecision({ ...resolved, reason: "server_receipt" }), false);
  assert.equal(isActionDecision({ ...resolved, metadata: {} }), false);
});

test("a hook limit before admission leaves only earlier attempts uncertain", () => {
  for (const code of ["deadline_exceeded", "budget_exhausted"]) {
    const body = { ok: false, code, message: "hook limit" };
    const problem = {
      status: 422,
      code,
      message: body.message,
      origin: "application",
      execution: "decided",
      retryable: false,
    };
    for (const shape of [body, { ...body, problem }]) {
      for (const prior of [false, true]) {
        assert.deepEqual(reply(shape, 422, prior), {
          state: prior ? "verify" : "blocked",
          uncertain: prior,
          reason: "admission_refused",
        });
      }
      const recorded = { ...shape, revision: 3, position: 11, receipt_recorded: true };
      assert.equal(reply(recorded, 422, true).state, "rejected");
      assert.equal(reply({ ...shape, revision: 3 }, 422).reason, "invalid_response");
    }
  }
});

test("admission at position zero preserves earlier uncertainty; unstamped duplicates prove a receipt", () => {
  const body = {
    ok: false,
    code: "REASSIGNED",
    message: "private diagnostic",
    revision: 23,
    position: 0,
  };
  const problem = {
    status: 422,
    code: body.code,
    message: body.message,
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  for (const shape of [body, { ...body, problem, duplicate: false }]) {
    for (const prior of [true, false]) {
      assert.deepEqual(reply(shape, 422, prior), {
        state: prior ? "verify" : "blocked",
        uncertain: prior,
        reason: "admission_refused",
      });
    }
    const duplicate = reply({ ...shape, duplicate: true }, 422, true);
    assert.equal(duplicate.state, "rejected");
    assert.equal(duplicate.refusal.code, body.code);
    assert.equal(duplicate.metadata.position, 0n);
    assert.equal(
      isActionDecision({ ...duplicate, metadata: { ...duplicate.metadata, duplicate: false } }),
      false,
    );
  }
  const success = { ok: true, value: null, revision: 23, position: 0 };
  assert.deepEqual(
    reply({ ...success, duplicate: false }, 200, false, { "x-flower-protocol-version": "1" }),
    {
      state: "retry",
      uncertain: true,
      reason: "invalid_response",
    },
  );
  assert.equal(reply(success).state, "retry");
  assert.equal(reply({ ...success, duplicate: true }, 200, true).state, "confirmed");
  const access = { ...body, code: "ACCESS_DENIED" };
  assert.deepEqual(reply(access, 422), {
    state: "auth",
    uncertain: false,
    reason: "access_denied",
  });
  assert.deepEqual(reply(access, 422, true), {
    state: "verify",
    uncertain: true,
    reason: "access_denied",
  });
});

test("a replicated admission refusal has a log position without a business receipt", () => {
  for (const [code, transient] of [
    ["stale_revision", false],
    ["partition_retired", false],
    ["transaction_too_large", false],
    ["transaction_prepared", true],
    ["queue_purging", true],
    ["stale_batch", true],
    ["receipt_budget_exceeded", true],
    ["partition_moving", true],
  ]) {
    for (const prior of [false, true]) {
      const body = {
        ok: false,
        revision: 10,
        position: 17,
        duplicate: false,
        code,
        message: "aborted before receipt",
      };
      assert.deepEqual(reply(body, 422, prior), {
        state: transient ? "retry" : prior ? "verify" : "blocked",
        uncertain: prior,
        reason: code,
      });
      assert.equal(
        isActionDecision({
          state: "rejected",
          reason: code,
          uncertain: false,
          refusal: { code, message: body.message },
          metadata: { revision: 10n, position: 17n, duplicate: false },
        }),
        false,
      );
    }
  }
  // Module-defined refusals can use lowercase codes too.
  assert.equal(
    reply({ ok: false, revision: 10, position: 17, code: "reassigned", message: "no" }, 422, true)
      .state,
    "rejected",
  );
});

test("structured receipts reject malformed JSON trees and metadata without discarding JSON field names", () => {
  const valid = {
    state: "confirmed",
    uncertain: false,
    reason: "server_receipt",
    metadata: { revision: 0n, position: 1n },
    value: null,
  };
  for (const value of [
    Array(2),
    Object.assign([1], { extra: "hidden" }),
    Object.assign(Array(1), { wrong: 2 }),
  ])
    assert.equal(isActionDecision({ ...valid, value }), false);
  assert.ok(
    isActionDecision({
      ...valid,
      value: JSON.parse('{"__proto__":{},"constructor":[null,"valid"]}'),
    }),
  );
  const rejected = {
    ...valid,
    state: "rejected",
    reason: "REFUSED",
    refusal: { code: "REFUSED", message: "refused" },
  };
  delete rejected.value;
  assert.ok(isActionDecision(rejected));
  assert.equal(isActionDecision({ ...rejected, reason: "different" }), false);
  assert.equal(
    isActionDecision({ ...rejected, refusal: { ...rejected.refusal, message: "\ud800" } }),
    false,
  );
  assert.equal(isActionMetadata({ revision: 1n, position: 1n, headers: new Map() }), false);
  assert.equal(isActionMetadata({ revisions: { "\ud800": 1n } }), false);
});

test("a stored guest refusal can share a code with admission; access refusals disclose no receipt", () => {
  for (const [code, status] of [
    ["stale_revision", 422],
    ["epoch_retired", 422],
    ["receipt_budget_exceeded", 200],
    ["queue_purging", 422],
    ["overloaded", 422],
    ["transaction_too_large", 413],
  ]) {
    const body = {
      ok: false,
      code,
      message: "guest refusal",
      details: { parcel: "P" },
      revision: 3,
      position: 0,
      duplicate: true,
    };
    const replay = reply(body, status, true);
    assert.equal(replay.state, "rejected");
    assert.deepEqual(replay.refusal, { code, message: body.message, details: body.details });
    assert.equal(replay.metadata.duplicate, true);
    const denied = reply(body, 403, true);
    assert.deepEqual(denied, { state: "verify", uncertain: true, reason: "access_denied" });
    assert.notEqual(
      reply({ ...body, position: 12, duplicate: false }, status, true).state,
      "rejected",
    );
  }
});

test("legacy duplicate receipts reject contradictory explicit outcomes", () => {
  for (const [status, code, origin, execution, accepted] of [
    [422, "wrong_history", "admission", "not_started", false],
    [422, "REASSIGNED", "application", "not_started", false],
    [422, "REASSIGNED", "application", "unknown", false],
    [422, "overloaded", "admission", "not_started", true],
    [200, "overloaded", "admission", "not_started", false],
    [200, "queue_purging", "host", "not_started", false],
    [422, "queue_purging", "host", "not_started", false],
    [413, "transaction_too_large", "protocol", "not_started", true],
  ]) {
    const message = "previous delivery";
    const body = {
      ok: false,
      code,
      message,
      duplicate: true,
      revision: 3,
      position: 11,
      problem: { status, code, message, origin, execution, retryable: false },
    };
    const result = reply(body, status, true);
    if (accepted) assert.equal(result.state, "rejected");
    else assert.equal(result.reason, "invalid_response");
    const denied = reply(
      { ...body, problem: { ...body.problem, origin: "authorization" } },
      status,
      true,
    );
    assert.deepEqual(denied, { state: "verify", uncertain: true, reason: "access_denied" });
  }
});

test("a first recorded refusal resolves an uncertain action even when its code is reserved", () => {
  for (const code of [
    "epoch_retired",
    "partition_moved",
    "queue_purging",
    "overloaded",
    "transaction_too_large",
  ]) {
    const body = {
      ok: false,
      code,
      message: "recorded by the module",
      details: { parcel: "P" },
      receipt_recorded: true,
      revision: 4,
      position: 11,
      duplicate: false,
    };
    const decided = reply(body, 422, true);
    assert.equal(decided.state, "rejected");
    assert.deepEqual(decided.refusal, { code, message: body.message, details: body.details });
    assert.equal(decided.metadata.position, 11n);
    assert.equal(decided.metadata.receiptRecorded, code === "overloaded" ? undefined : true);
    assert.equal(decided.metadata.duplicate, false);
    for (const malformed of [
      { ...body, receipt_recorded: "true" },
      { ...body, position: 0 },
      { ...body, revision: null },
      {
        ...body,
        problem: {
          status: 422,
          origin: "admission",
          execution: "not_started",
          code,
          message: body.message,
          retryable: false,
        },
      },
    ])
      assert.equal(reply(malformed, 422, true).reason, "invalid_response");
    assert.notEqual(reply({ ...body, receipt_recorded: false }, 422, true).state, "rejected");
    assert.equal(reply(body, 403, true).state, "verify");
  }
  const ordinary = {
    ok: false,
    code: "PARCEL_REASSIGNED",
    message: "reassigned",
    revision: 3,
    position: 9,
    duplicate: false,
  };
  assert.deepEqual(reply({ ...ordinary, receipt_recorded: true }, 422), reply(ordinary, 422));
  const replay = { ...ordinary, code: "epoch_retired", duplicate: true };
  assert.deepEqual(reply({ ...replay, receipt_recorded: true }, 422), reply(replay, 422));
});
