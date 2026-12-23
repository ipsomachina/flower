import assert from "node:assert/strict";
import test from "node:test";
import { classifyReply, isActionDecision } from "../dist/action-protocol.js";
import { createClient } from "../dist/index.js";

const token = "ev1.00000000000000000000000000009007199254740993";
const headers = new Headers({ "content-type": "application/json" });
test("an older node only sees the incompatible path; prepared retries freeze their guard", async () => {
  const calls = [];
  const client = createClient({
    endpoint: "https://flower.test/mount",
    db: "one",
    module: "notes",
    fetch: async (url, init) => {
      calls.push({ path: url.pathname, body: init.body });
      return new Response("Not found", { status: 404 });
    },
  });
  const options = {
    idempotencyKey: "same",
    expectedEntityVersion: token,
  };
  const command = client.prepareMutation("save", { parcel: "A" }, options);
  options.expectedEntityVersion = "another-token";
  assert.equal((await command.send()).ok, false);
  assert.equal((await command.send()).ok, false);
  assert.deepEqual(
    calls.map((c) => c.path),
    ["/mount/v1/mutate-entity", "/mount/v1/mutate-entity"],
  );
  assert.equal(calls[0].body, calls[1].body);
  assert.equal(JSON.parse(calls[0].body).expected_entity_version, token);
  assert.equal("expected_revision" in JSON.parse(calls[0].body), false);
  assert.throws(
    () =>
      client.prepareMutation("save", {}, { expectedRevision: 0n, expectedEntityVersion: token }),
    { code: "incompatible_preconditions" },
  );
  assert.equal(calls.length, 2);
  await assert.rejects(client.mutate("save", {}, { expectedEntityVersion: null }), TypeError);
  await client.mutate("save", {});
  assert.equal(calls.at(-1).path, "/mount/v1/mutate");
  assert.equal("expected_entity_version" in JSON.parse(calls.at(-1).body), false);
});
test("only a recorded entity conflict can settle an offline refusal; prior uncertainty requires a replay receipt", () => {
  const response = { headers, status: 422 };
  const refusal = {
    ok: false,
    code: "stale_entity",
    message: "Entity changed",
    receipt_recorded: true,
  };
  const decide = (changes, prior) =>
    classifyReply(JSON.stringify({ ...refusal, ...changes }), response, "db", prior, true);
  const conflict = decide({}, false);
  assert.equal(conflict.state, "rejected");
  assert.equal(isActionDecision(conflict), true);
  assert.equal(decide({}, true).state, "verify");
  assert.equal(decide({ duplicate: true }, true).state, "rejected");
  assert.equal(decide({ receipt_recorded: false }, true).uncertain, true);
  assert.equal(decide({ receipt_recorded: false }, false).state, "blocked");
  assert.equal(decide({ revision: 42, position: 42 }, false).reason, "invalid_response");
  assert.equal(decide({ details: { name: "secret" } }, false).reason, "invalid_response");
});
test("an uncertain prepared send and a fresh conflict do not establish the first outcome", async () => {
  let sends = 0;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "one",
    module: "notes",
    fetch: async () => {
      if (++sends === 1) throw new TypeError("disconnected");
      return Response.json(
        {
          ok: false,
          code: "stale_entity",
          message: "Stale edit",
          receipt_recorded: true,
          duplicate: sends === 3,
        },
        { status: 422 },
      );
    },
  });
  const prepared = client.prepareMutation(
    "save",
    { parcel: "A" },
    { expectedEntityVersion: token },
  );
  assert.equal((await prepared.send()).error.kind, "transport");
  assert.equal((await prepared.send()).error.kind, "unconfirmed");
  assert.equal((await prepared.send()).error.kind, "entity-conflict");
});

test("a hook refusal before admission only releases a first guarded attempt", () => {
  const response = { headers, status: 422 };
  for (const code of ["deadline_exceeded", "budget_exhausted"]) {
    const body = JSON.stringify({ ok: false, code, message: "hook limit" });
    assert.deepEqual(classifyReply(body, response, "db", false, true), {
      state: "blocked",
      uncertain: false,
      reason: "admission_refused",
    });
    const retry = classifyReply(body, response, "db", true, true);
    assert.equal(retry.state, "verify");
    assert.equal(retry.uncertain, true);
  }
});

test("a fresh guarded refusal with a reserved guest code cannot resolve a lost delivery", () => {
  const response = { headers, status: 422 };
  const receipt = {
    ok: false,
    code: "epoch_retired",
    message: "Recorded guest refusal",
    receipt_recorded: true,
    revision: 3,
    position: 9,
  };
  const decide = (fields) =>
    classifyReply(JSON.stringify({ ...receipt, ...fields }), response, "db", true, true);
  assert.deepEqual(decide({ duplicate: false }), {
    state: "verify",
    uncertain: true,
    reason: "outcome_unavailable",
  });
  assert.equal(decide({ duplicate: true }).state, "rejected");
  assert.deepEqual(decide({ receipt_recorded: false, position: 0 }), {
    state: "verify",
    uncertain: true,
    reason: "epoch_retired",
  });
});

test("reconstructing independent guarded handles with a supplied key requires replay evidence", async () => {
  let duplicate = false;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "notes",
    fetch: async () =>
      Response.json(
        {
          ok: false,
          code: "stale_entity",
          message: "Changed",
          receipt_recorded: true,
          duplicate,
        },
        { status: 422 },
      ),
  });
  const generated = client.prepareMutation("save", {}, { expectedEntityVersion: token });
  assert.equal((await generated.send()).error.kind, "entity-conflict");
  const recovered = () =>
    client.prepareMutation(
      "save",
      {},
      {
        expectedEntityVersion: token,
        idempotencyKey: generated.idempotencyKey,
      },
    );
  const pair = await Promise.all([recovered().send(), recovered().send()]);
  assert.ok(pair.every((result) => result.error.kind === "unconfirmed"));
  duplicate = true;
  assert.equal((await recovered().send()).error.kind, "entity-conflict");
});

test("overlapping guarded sends remember uncertainty when the earlier response arrives last", async () => {
  let first;
  let entered;
  const started = new Promise((resolve) => {
    entered = resolve;
  });
  let count = 0;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "parcels",
    fetch: async () => {
      if (++count === 1) {
        entered();
        return new Promise((resolve) => {
          first = resolve;
        });
      }
      throw new TypeError("disconnected");
    },
  });
  const action = client.prepareMutation("save", {}, { expectedEntityVersion: token });
  const slow = action.send();
  await started;
  assert.equal((await action.send()).error.execution, "unknown");
  first(
    Response.json(
      { ok: false, code: "stale_entity", message: "Changed", receipt_recorded: true },
      { status: 422 },
    ),
  );
  assert.equal((await slow).error.kind, "unconfirmed");
});

test("guarded commands enforce the wire limit before persistence or dispatch", () => {
  const client = createClient({ endpoint: "https://flower.test", db: "db", module: "parcels" });
  for (const invalid of ["", "é".repeat(129), "x".repeat(257)])
    assert.throws(
      () => client.prepareMutation("save", {}, { expectedEntityVersion: invalid }),
      TypeError,
    );
  client.prepareMutation("save", {}, { expectedEntityVersion: "é".repeat(128) });
});

test("guarded conflict evidence requires a redacted and consistent decorated envelope", () => {
  const problem = {
    status: 422,
    code: "stale_entity",
    message: "Changed",
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  const envelope = {
    ok: false,
    code: problem.code,
    message: problem.message,
    duplicate: true,
    receipt_recorded: true,
    problem,
  };
  const decide = (body) =>
    classifyReply(JSON.stringify(body), { status: 422, headers }, "db", true, true);
  assert.equal(decide(envelope).state, "rejected");
  for (const fields of [{ value: null }, { details: null }, { position: null }])
    assert.equal(decide({ ...envelope, ...fields }).reason, "invalid_response");
  for (const fields of [
    { status: 403 },
    { code: "other" },
    { message: "other" },
    { origin: "authorization" },
    { execution: "unknown" },
    { details: null },
    { details: { parcel: "A" } },
    { extra_field: "other" },
    { retryable: true },
  ]) {
    const reply = { ...envelope, problem: { ...problem, ...fields } };
    assert.equal(decide(reply).reason, "invalid_response");
    assert.equal(
      decide({ ...reply, receipt_recorded: false, duplicate: false }).reason,
      "invalid_response",
    );
  }
});

test("guarded successes and replayed refusals need consistent receipt evidence", async () => {
  const success = { ok: true, value: "saved", revision: 3, position: 0 };
  const refusal = { ok: false, code: "DECLINED", message: "Declined", revision: 3, position: 6 };
  const decision = (body, status, prior) =>
    classifyReply(JSON.stringify(body), { headers, status }, "db", prior, true);
  assert.equal(decision(success, 200, true).reason, "invalid_response");
  assert.equal(decision({ ...success, duplicate: true }, 200, true).state, "confirmed");
  assert.equal(decision({ ...success, position: 6 }, 200, true).state, "confirmed");
  assert.equal(decision(refusal, 422, false).state, "blocked");
  assert.equal(decision(refusal, 422, true).state, "verify");
  assert.equal(decision({ ...refusal, duplicate: true }, 422, true).reason, "invalid_response");
  assert.equal(
    decision({ ...refusal, duplicate: true, receipt_recorded: true }, 422, true).state,
    "rejected",
  );
  for (const [body, status] of [
    [success, 200],
    [{ ...refusal, duplicate: true }, 422],
  ]) {
    const client = createClient({
      endpoint: "https://flower.test",
      db: "db",
      module: "notes",
      fetch: async () => Response.json(body, { status }),
    });
    assert.equal(
      (await client.prepareMutation("save", {}, { expectedEntityVersion: token }).send()).error
        .kind,
      "invalid-response",
    );
  }
});

test("reusing a guarded handle after a decided response still requires proof before reporting a different outcome", async () => {
  let n = 0;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "notes",
    fetch: async () =>
      ++n === 1
        ? Response.json({ ok: true, value: null, revision: 1, position: 2 })
        : Response.json(
            { ok: false, code: "stale_entity", message: "Changed", receipt_recorded: true },
            { status: 422 },
          ),
  });
  const action = client.prepareMutation("save", {}, { expectedEntityVersion: token });
  assert.equal((await action.send()).ok, true);
  assert.equal((await action.send()).error.kind, "unconfirmed");
  client.invalidateIdentity();
  const retired = await action.send();
  assert.equal(retired.error.code, "client_identity_changed");
  assert.equal(retired.error.execution, "unknown");
  assert.equal(n, 2);
});
