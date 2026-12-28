import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { counter, decodeCall, decodeFailure, parseWireObject } from "../dist/protocol.js";

const fixtures = JSON.parse(
  readFileSync(
    new URL("../../../web/docs/assets/protocol/v1.fixtures.json", import.meta.url),
    "utf8",
  ),
);
function http(status = 200, headers = {}) {
  return { status, headers: new Headers(headers) };
}

for (const fixture of fixtures.filter((f) =>
  ["call", "mutation", "token", "problem"].includes(f.kind),
)) {
  test(`v1 ${fixture.name}`, () => {
    let body = fixture.payload;
    let status = body.ok === false ? 422 : 200;
    if (fixture.kind === "token") body = { ok: true, value: null, read_token: body };
    if (fixture.kind === "problem") {
      status = body.status;
      body = { ok: false, code: body.code, message: body.message, problem: body };
    }
    const result = decodeCall(JSON.stringify(body), http(status), fixture.kind === "mutation");
    if (fixture.valid && body.ok) {
      assert.equal(result.ok, true);
      assert.deepEqual(result.value, body.value);
    } else {
      assert.equal(result.ok, false);
      assert.equal(result.error.kind, fixture.valid ? "business" : "invalid-response");
      if (fixture.valid) {
        assert.equal(result.error.code, body.code);
        assert.equal(result.error.message, body.message);
        assert.deepEqual(result.error.details, fixture.payload.details);
      }
    }
  });
}

test("unquoted u64s stay exact without converting numbers inside application data", () => {
  const result = decodeCall(
    '{"ok":true,"value":{"revision":2.5,"position":"01","nested":[null,false,3]},"revision":9007199254740993,"position":18446744073709551615,"duplicate":true,"revisions":{"__proto__":9007199254740993}}',
    http(),
    true,
  );
  assert.equal(result.ok, true);
  assert.equal(result.revision, 9007199254740993n);
  assert.equal(result.position, 18446744073709551615n);
  assert.equal(
    Object.getOwnPropertyDescriptor(result.revisions, "__proto__")?.value,
    9007199254740993n,
  );
  assert.equal(result.duplicate, true);
  assert.deepEqual(result.value, { revision: 2.5, position: "01", nested: [null, false, 3] });
});

test("unsafe counter without its numeric source is explicitly rejected", () => {
  assert.throws(
    () => counter({ revision: 9007199254740992 }, "revision"),
    /exact unsigned integer/,
  );
});

test("invalid numeric counters never become valid through JSON number rounding", () => {
  for (const raw of ["null", "-1", '"7"', "1.0000000000000000001", "18446744073709551616"]) {
    const result = decodeCall(
      `{"ok":true,"value":null,"position":1,"revision":${raw}}`,
      http(),
      true,
    );
    assert.equal(result.error.kind, "invalid-response", raw);
  }
});

test("absent, null and present fields are distinct in values, metadata and errors", () => {
  for (const value of [{}, { field: null }, { field: "" }]) {
    const result = decodeCall(JSON.stringify({ ok: true, value }), http(), false);
    assert.deepEqual(result.value, value);
    assert.equal("revision" in result, false);
    assert.equal("readToken" in result, false);
  }
  const query = decodeCall(
    '{"ok":true,"value":null,"revision":null,"read_token":null}',
    http(),
    false,
  );
  assert.equal(query.revision, null);
  assert.equal(query.readToken, null);
  for (const extra of [{}, { details: null }, { details: { id: "x" } }]) {
    const body = { code: "MISSING", message: "no task", ...extra };
    const { error } = decodeCall(JSON.stringify({ ok: false, ...body }), http(422), false);
    assert.equal(error.kind, "business");
    assert.deepEqual(error.declared("MISSING"), body);
    assert.equal(error.declared("LOCKED"), undefined);
    assert.equal("details" in error, "details" in extra);
  }
});

test("HTTP read tokens use the same validated wire format as mutation tokens", () => {
  const token = fixtures.find((f) => f.name === "full-width-token").payload;
  const encoded = Buffer.from(JSON.stringify(token)).toString("base64url");
  const response = http(200, {
    "x-flower-read-token": encoded,
    "x-flower-consistency": "linearizable",
  });
  const result = decodeCall('{"ok":true,"value":[]}', response, false);
  assert.deepEqual(result.readToken, token);
  assert.equal(result.headers.get("x-flower-consistency"), "linearizable");
  for (const malformed of ["a", "!", Buffer.from("{}").toString("base64url")]) {
    const result = decodeCall(
      '{"ok":true,"value":null}',
      http(200, { "x-flower-read-token": malformed }),
      false,
    );
    assert.equal(result.error.kind, "invalid-response");
  }
});

test("decided mutation failures carry their receipt metadata", () => {
  const result = decodeCall(
    '{"ok":false,"revision":7,"position":12,"duplicate":true,"code":"TASK_LOCKED","message":"locked","details":{"owner":"ada"}}',
    http(422),
    true,
  );
  assert.equal(result.error.kind, "business");
  assert.equal(result.error.revision, 7n);
  assert.equal(result.error.position, 12n);
  assert.equal(result.error.duplicate, true);
  assert.equal(result.error.execution, "decided");
  assert.equal(result.error.retryable, false);
  const partial = decodeCall(
    '{"ok":false,"revision":7,"code":"TASK_LOCKED","message":"locked"}',
    http(422),
    true,
  );
  assert.equal(partial.error.kind, "invalid-response");
});

test("refusals and native retry advice remain observable independently of execution certainty", () => {
  const response = http(503, { "retry-after": "5" });
  const text =
    '{"ok":false,"code":"quorum","message":"retry","problem":{"status":503,"code":"quorum","message":"retry","execution":"unknown","origin":"host","retryable":true,"retry_after_ms":9007199254740993}}';
  const { error } = decodeCall(text, response, true);
  assert.equal(error.kind, "server");
  assert.equal(error.origin, "host");
  assert.equal(error.execution, "unknown");
  assert.equal(error.status, 503);
  assert.equal(error.retryable, true);
  assert.equal(error.retryAfterMs, 9007199254740993n);
  assert.equal(error.headers.get("retry-after"), "5");
  const denied = decodeCall(
    '{"ok":false,"code":"unauthorized","message":"denied"}',
    http(403),
    true,
  );
  assert.equal(denied.error.kind, "authorization");
  assert.equal(denied.error.execution, "not_started");
});

test("invalid responses preserve status and never confirm a write", () => {
  for (const [body, response] of [
    ["<html>bad gateway</html>", http(502)],
    ['{"ok":true,"value":1}', http(403)],
    ['{"ok":true,"value":1}', http(200, { "x-flower-protocol-version": "2" })],
  ]) {
    const result = decodeCall(body, response, true);
    assert.equal(result.error.kind, "invalid-response");
    assert.equal(result.error.status, response.status);
    assert.equal(result.error.execution, "unknown");
  }
});

test("receipt refusal from an older peer leaves the original delivery uncertain", () => {
  for (const code of [
    "wrong_history",
    "epoch_retired",
    "receipt_released",
    "already_acknowledged",
    "retry_session_closed",
    "retry_session_unknown",
    "retry_session_mismatch",
    "outcome_unavailable",
  ]) {
    const result = decodeCall(
      JSON.stringify({ ok: false, code, message: "receipt unavailable", revision: 5, position: 9 }),
      http(422),
      true,
    );
    assert.equal(result.error.execution, "unknown", code);
    assert.equal(result.error.code, code);
    assert.equal(result.error.position, 9n);
  }
});

test("503 forward may omit the message and carry a full-width leader identifier", () => {
  const result = decodeCall(
    '{"ok":false,"code":"forward","leader":9007199254740993}',
    http(503, { "x-flower-leader-url": "https://node.example" }),
    true,
  );
  assert.equal(result.error.kind, "server");
  assert.equal(result.error.code, "forward");
  assert.equal(result.error.leader, 9007199254740993n);
  assert.equal(result.error.headers.get("x-flower-leader-url"), "https://node.example");
  assert.equal(result.error.execution, "unknown");
});

test("two read tokens for one response must agree in both scope and counters", () => {
  const token = {
    ...fixtures.find((f) => f.name === "full-width-token").payload,
    revision: "1",
    position: "2",
  };
  const header = http(200, {
    "x-flower-read-token": Buffer.from(JSON.stringify(token)).toString("base64url"),
  });
  for (const changes of [{}, { incarnation: "1" }, { database: "other" }]) {
    const body = JSON.stringify({
      ok: true,
      value: null,
      revision: 1,
      position: 2,
      read_token: { ...token, ...changes },
    });
    const result = decodeCall(body, header, true);
    if (!Object.keys(changes).length) assert.deepEqual(result.readToken, token);
    else assert.equal(result.error.kind, "invalid-response");
  }
});

test("only HTTP 200 confirms a completed call", () => {
  for (const status of [201, 202, 206]) {
    const { error } = decodeCall(
      '{"ok":true,"value":null,"revision":0,"position":1}',
      http(status),
      true,
    );
    assert.equal(error.kind, "invalid-response");
    assert.equal(error.execution, "unknown");
    assert.equal(error.status, status);
  }
});

test("v1 body-buffer refusals identify writes that never reached Flower", () => {
  for (const [status, message] of [
    [413, "request body too large"],
    [400, "request body failed"],
  ]) {
    const headers = { "content-type": "text/plain; charset=utf-8" };
    for (const version of [{}, { "x-flower-protocol-version": "1" }]) {
      const refusal = decodeCall(message, http(status, { ...headers, ...version }), true).error;
      assert.equal(refusal.kind, "server");
      assert.equal(refusal.execution, "not_started");
      assert.equal(refusal.status, status);
      assert.equal(refusal.message, message);
    }
    for (const [body, metadata] of [
      ["invalid upstream reply", headers],
      [message, { ...headers, "x-flower-protocol-version": "2" }],
      [message, { "content-type": "text/html" }],
    ]) {
      const failure = decodeCall(body, http(status, metadata), true).error;
      assert.equal(failure.kind, "invalid-response");
      assert.equal(failure.execution, "unknown");
    }
  }
});

test("a decided refusal to replay a released receipt leaves the original action unresolved", () => {
  const receipt = {
    ok: false,
    code: "receipt_released",
    message: "no longer retained",
    revision: 3,
    position: 4,
    duplicate: false,
  };
  const problem = {
    status: 422,
    code: receipt.code,
    message: receipt.message,
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  const { error } = decodeCall(JSON.stringify({ ...receipt, problem }), http(422), true);
  assert.equal(error.execution, "unknown");
  assert.equal(error.reportedExecution, "decided");
  assert.equal(error.code, "receipt_released");
  assert.equal(error.position, 4n);
});

for (const code of ["identity_conflict", "retry_session_forbidden"]) {
  test(`${code} leaves an earlier delivery unknown unless a receipt proves refusal`, () => {
    const message = "different owner";
    const conflict = { ok: false, code, message, revision: 3 };
    const decode = (fields) =>
      decodeCall(JSON.stringify({ ...conflict, ...fields }), http(422), true).error;
    const problem = {
      status: 422,
      code,
      message,
      origin: "application",
      execution: "decided",
      retryable: false,
    };
    const refused = decode({ position: 0, problem });
    assert.equal(refused.code, code);
    assert.equal(refused.execution, "unknown");
    assert.equal(refused.reportedExecution, "decided");
    assert.equal(decode({ position: 0 }).execution, "unknown");
    assert.equal(decode({ position: 7 }).execution, "unknown");
    assert.equal(decode({ duplicate: true }).execution, "unknown");
    assert.equal(decode({ position: 7, receipt_recorded: true }).execution, "decided");
    assert.equal(decode({ position: 7, duplicate: true }).execution, "decided");
  });
}

test("replayed guest refusals override legacy admission advice on direct writes", () => {
  for (const [status, code, origin] of [
    [422, "overloaded", "admission"],
    [413, "transaction_too_large", "protocol"],
    [422, "queue_purging"],
  ]) {
    const message = "guest declined";
    const receipt = { ok: false, code, message, revision: 3, position: 0, duplicate: true };
    const problem = { status, code, message, origin, execution: "not_started", retryable: false };
    for (const body of origin ? [receipt, { ...receipt, problem }] : [receipt]) {
      const { error } = decodeCall(JSON.stringify(body), http(status), true);
      assert.equal(error.execution, "decided", code);
      assert.equal(error.retryable, false);
      assert.equal(error.kind, "business");
      assert.equal(error.origin, "application");
      assert.deepEqual(error.declared(code), { code, message });
      if (body.problem) assert.equal(error.reportedExecution, "not_started");
      const first = decodeCall(JSON.stringify({ ...body, duplicate: false }), http(status), true);
      assert.equal(first.error.execution, "not_started");
    }
  }
});

test("a shorter problem hint cannot erase a longer wait on the envelope", () => {
  const code = "overloaded";
  const message = "full";
  const envelope = { ok: false, code, message, retry_after_ms: 2500 };
  for (const wait of [null, 100, 4000]) {
    const problem = {
      status: 503,
      code,
      message,
      origin: "admission",
      execution: "not_started",
      retryable: true,
      retry_after_ms: wait,
    };
    const { error } = decodeCall(
      JSON.stringify({ ...envelope, problem }),
      http(503, { "retry-after": "1" }),
      true,
    );
    assert.equal(error.retryAfterMs, wait === 4000 ? 4000n : 2500n);
  }
});

test("effective backoff honors Retry-After on both Flower and gateway responses", (t) => {
  const now = Date.UTC(2026, 11, 1, 0, 0, 0);
  t.mock.method(Date, "now", () => now);
  const retry = "Tue, 01 Dec 2026 00:00:02 GMT";
  const refused = '{"ok":false,"code":"overloaded","message":"full","retry_after_ms":110}';
  for (const header of [
    "2",
    retry,
    "Tuesday, 01-Dec-26 00:00:02 GMT",
    "Tue Dec  1 00:00:02 2026",
  ]) {
    const response = http(503, { "retry-after": header });
    const { error } = decodeCall(refused, response, false);
    assert.equal(error.retryAfterMs, 2000n);
    assert.equal(error.reportedRetryAfterMs, 110n);
    const malformed = decodeCall("<html>Unavailable</html>", response, false).error;
    assert.equal(malformed.retryAfterMs, 2000n);
    assert.equal(malformed.kind, "invalid-response");
  }
  assert.equal(
    decodeCall(refused, http(503, { "retry-after": "1.5" }), false).error.retryAfterMs,
    110n,
  );
});

test("base64url read tokens reject nonzero unused bits that atob ignores", () => {
  let text = JSON.stringify(fixtures.find((f) => f.name === "full-width-token").payload);
  while (Buffer.byteLength(text) % 3 === 0) text += " ";
  const canonical = Buffer.from(text).toString("base64url");
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  const changed = canonical.slice(0, -1) + alphabet[alphabet.indexOf(canonical.at(-1)) + 1];
  assert.deepEqual(Buffer.from(changed, "base64url"), Buffer.from(canonical, "base64url"));
  assert.equal(
    decodeCall('{"ok":true,"value":null}', http(200, { "x-flower-read-token": changed }), false)
      .error.kind,
    "invalid-response",
  );
});

test("Flower values cannot silently overflow to a JavaScript infinity", () => {
  const result = decodeCall('{"ok":true,"value":{"amount":1e400}}', http(), false);
  assert.equal(result.error.kind, "invalid-response");
  assert.match(result.error.message, /finite/);
});

test("rounding cannot turn a fractional token version or problem status into a supported integer", () => {
  const token = JSON.stringify(fixtures.find((f) => f.name === "full-width-token").payload).replace(
    '"version":1',
    '"version":1.0000000000000000001',
  );
  assert.equal(
    decodeCall(`{"ok":true,"value":null,"read_token":${token}}`, http(), false).error.kind,
    "invalid-response",
  );
  const text =
    '{"ok":false,"code":"E","message":"m","problem":{"status":422.000000000000000001,"code":"E","message":"m","origin":"application","execution":"decided","retryable":false}}';
  assert.equal(decodeCall(text, http(422), false).error.kind, "invalid-response");
});

test("a decided business code can also be the name of an authorization refusal", () => {
  for (const code of ["ACCESS_DENIED", "unauthorized"]) {
    const message = "Business rule declined the write";
    const receipt = { ok: false, revision: 2, position: 4, duplicate: true, code, message };
    const problem = {
      status: 422,
      origin: "application",
      execution: "decided",
      retryable: false,
      code,
      message,
    };
    for (const body of [receipt, { ...receipt, problem }]) {
      const result = decodeCall(JSON.stringify(body), http(422), true);
      assert.equal(result.error.kind, "business");
      assert.deepEqual(result.error.declared(code), { code, message });
      assert.equal(result.error.duplicate, true);
    }
    const denied = decodeCall(JSON.stringify({ ok: false, code, message }), http(403), true);
    assert.equal(denied.error.kind, "authorization");
  }
});

test("application numeric data retains no wire counter sources", () => {
  const full = "9007199254740993";
  const body = parseWireObject(
    `{"ok":true,"revision":${full},"revisions":{"east":${full}},"value":{"revision":${full},"samples":[0.25,1.25]}}`,
  );
  assert.equal(counter(body, "revision"), 9007199254740993n);
  assert.equal(counter(body.revisions, "east"), 9007199254740993n);
  assert.equal(body.value.revision, Number(full));
  assert.deepEqual(body.value.samples, [0.25, 1.25]);
  assert.throws(() => counter(body.value, "revision"), /exact unsigned integer/);
});

test("a query or watch error can share a receipt code without losing the reported certainty", () => {
  const problem = {
    status: 422,
    code: "outcome_unavailable",
    message: "no score",
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  const errorBody = { ok: false, code: problem.code, message: problem.message, problem };
  const query = decodeCall(JSON.stringify(errorBody), http(422), false);
  const event = decodeFailure(errorBody, http(422));
  for (const error of [query.error, event]) {
    assert.equal(error.kind, "business");
    assert.equal(error.execution, "decided");
    assert.equal(error.reportedExecution, undefined);
    assert.equal(error.declared("outcome_unavailable").code, "outcome_unavailable");
  }
});

test("wire objects reject ambiguous members even with escaped field names", () => {
  for (const body of [
    '{"ok":false,"ok":true,"value":null,"revision":0,"position":1}',
    String.raw`{"ok":true,"value":"first","val\u0075e":"second","revision":0,"position":1}`,
    '{"ok":true,"value":null,"revision":0,"revision":1,"position":1}',
    '{"ok":true,"value":null,"revision":0,"position":1,"positions":{"east":0,"east":1}}',
    '{"ok":false,"code":"OUT","message":"m","problem":{"status":422,"code":"E","code":"OUT","message":"m","execution":"decided","origin":"application","retryable":false}}',
  ]) {
    const { error } = decodeCall(
      body,
      http(body.startsWith('{"ok":false,"code"') ? 422 : 200),
      true,
    );
    assert.equal(error.kind, "invalid-response");
    assert.equal(error.execution, "unknown");
    assert.match(error.message, /Duplicate protocol field/);
  }
  // Strings, nested containers, nulls and duplicate names inside the opaque
  // business value have JSON.parse's semantics.
  const text =
    '{"ok":true,"value":{"text":"quoted \\" and [,{]","items":[{"ok":false},{"ok":true}],"x":1,"x":2},"position":17,"revision":3}';
  assert.deepEqual(decodeCall(text, http(), true).value, JSON.parse(text).value);
});

test("raw counters stay lossless without JSON.parse reviver source", (t) => {
  const parse = JSON.parse;
  t.mock.method(JSON, "parse", (text, reviver) =>
    parse(text, reviver && ((key, value) => reviver(key, value))),
  );
  const result = decodeCall(
    '{"ok":true,"value":1.25,"revision":18446744073709551615,"position":9007199254740993}',
    http(),
    true,
  );
  assert.equal(result.revision, 18446744073709551615n);
  assert.equal(result.position, 9007199254740993n);
  for (const raw of [
    "1.000000000000000001",
    "0e99",
    "9007199254740991.25",
    "18446744073709551616",
  ]) {
    assert.equal(
      decodeCall(`{"ok":true,"value":null,"revision":${raw},"position":7}`, http(), true).error
        .kind,
      "invalid-response",
    );
  }
});

test("a conflicting problem never becomes a decided business failure", () => {
  const problem = {
    status: 422,
    code: "OUT",
    message: "sold out",
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  for (const extra of [{ code: "ANOTHER_FAILURE" }, { message: "different incident" }]) {
    const body = JSON.stringify({
      ok: false,
      code: problem.code,
      message: problem.message,
      revision: 1,
      position: 2,
      problem: { ...problem, ...extra },
    });
    const { error } = decodeCall(body, http(422), true);
    assert.equal(error.kind, "invalid-response");
    assert.equal(error.execution, "unknown");
  }
  const redirect = {
    status: 503,
    code: "forward",
    message: "peer's own explanation",
    origin: "host",
    execution: "unknown",
    retryable: true,
  };
  const error = decodeCall(
    JSON.stringify({ ok: false, code: "forward", leader: 2, problem: redirect }),
    http(503),
    true,
  ).error;
  assert.equal(error.kind, "server");
  assert.equal(error.message, redirect.message);
});

test("a mutation token describes its receipt; a duplicate can omit the position fence", () => {
  const token = {
    ...fixtures.find((f) => f.name === "full-width-token").payload,
    revision: "3",
    position: "4",
  };
  for (const ok of [true, false]) {
    const fields = ok ? { ok, value: null } : { ok, code: "REFUSED", message: "refused" };
    const missing = decodeCall(
      JSON.stringify({ ...fields, read_token: token }),
      http(ok ? 200 : 422),
      true,
    );
    assert.equal(missing.error.kind, "invalid-response");
    assert.equal(missing.error.execution, "unknown");
    for (const [duplicate, t, valid] of [
      [false, token, true],
      [true, { ...token, position: "0" }, true],
      [false, { ...token, position: "0" }, false],
      [true, { ...token, revision: "1", position: "0" }, false],
      [false, { ...token, position: "5" }, false],
    ]) {
      const result = decodeCall(
        JSON.stringify({ ...fields, revision: 3, position: 4, duplicate, read_token: t }),
        http(ok ? 200 : 422),
        true,
      );
      if (valid)
        assert.equal(result.ok ? "success" : result.error.kind, ok ? "success" : "business");
      else {
        assert.equal(result.error.kind, "invalid-response");
        assert.equal(result.error.execution, "unknown");
      }
    }
  }
});

test("wire strings and property names must be Unicode scalar sequences", () => {
  for (const data of [
    String.raw`{"value":"\ud800"}`,
    String.raw`{"nested":["\udfff"]}`,
    String.raw`{"nested":{"\ud800":1}}`,
    String.raw`{"bad":"a\ud800b"}`,
  ]) {
    const { error } = decodeCall(
      `{"ok":true,"value":${data},"revision":1,"position":1}`,
      http(),
      true,
    );
    assert.equal(error.kind, "invalid-response");
    assert.equal(error.execution, "unknown");
    assert.match(error.message, /Unicode scalar/);
  }
  const good = decodeCall(
    String.raw`{"ok":true,"value":{"\ud83c\udf3b":"\ud83c\udf3b"}}`,
    http(),
    false,
  );
  assert.deepEqual(good.value, { "🌻": "🌻" });
});

test("wire validation visits nested own properties without treating application data as metadata", () => {
  for (const invalid of ["1e400", String.raw`"\ud800"`, String.raw`{"\udfff":0}`]) {
    const text = `{"ok":true,"value":[{"__proto__":[${invalid}]}]}`;
    assert.throws(() => parseWireObject(text), TypeError);
  }
  const body = parseWireObject(
    '{"ok":true,"value":[{"__proto__":[-0,"🌻"],"revision":1.5}],"revision":18446744073709551615}',
  );
  assert.equal(counter(body, "revision"), 18446744073709551615n);
  assert.deepEqual(body.value, [{ ["__proto__"]: [-0, "🌻"], revision: 1.5 }]);
});
