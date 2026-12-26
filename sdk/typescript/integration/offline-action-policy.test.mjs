import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

// Exercise the public queue in Chromium against deterministic protocol decisions.
// The real-node cases separately execute the guest, exercise retention and count effects.
async function policyPage(t) {
  const app = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.goto(app.url);
  await page.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const realNow = Date.now.bind(Date);
    window.offset = 0;
    Date.now = () => realNow() + window.offset;
    window.identity = {
      initialized: true,
      incarnation: "1000000000000001",
      epoch: 2,
      min_epoch: 0,
      epoch_ms: null,
    };
    window.holdDigest = () => {
      const entered = Promise.withResolvers();
      const release = Promise.withResolvers();
      const digest = SubtleCrypto.prototype.digest;
      SubtleCrypto.prototype.digest = async function (algorithm, bytes) {
        if (new TextDecoder().decode(bytes).includes("held-digest")) {
          SubtleCrypto.prototype.digest = digest;
          entered.resolve();
          await release.promise;
        }
        return digest.call(this, algorithm, bytes);
      };
      return { entered: entered.promise, release: release.resolve };
    };
    window.brokenReply = (status = 503) =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.error(new TypeError("disconnected"));
          },
        }),
        { status, headers: { "retry-after": "77" } },
      );
    window.calls = [];
    window.probes = 0;
    window.mode = "ok";
    window.login = { account: "alice", organization: "org", credentials: "secret-test-token" };
    window.newQueue = (contract, decoders) =>
      createActionQueue({
        endpoint: new URL("/mount", location.origin),
        db: "route db",
        module: "routes",
        contract,
        decoders,
        session: () => window.login,
        fetch: async (url, init) => {
          if (url.pathname === "/mount/v1/retry" && url.searchParams.get("db") === "route db") {
            window.probes++;
            if (window.mode === "held-probe") {
              window.sent.resolve();
              const reply = await window.answer.promise;
              if (reply) return reply;
            }
            if (window.mode === "broken-probe") return window.brokenReply();
            if (window.mode === "probe-denied")
              return new Response(null, {
                status: 401,
                headers: { "retry-after": window.retrySeconds ?? "120" },
              });
            if (window.mode === "wrapped-url") url.pathname = "/wrapper-local";
            return Response.json(window.identity);
          }
          if (url.pathname !== "/mount/v1/mutate") throw new Error("unexpected URL");
          if (window.mode === "wrapped-url") url.pathname = "/wrapper-local";
          const body = JSON.parse(init.body);
          window.calls.push({
            name: body.name,
            args: body.args,
            key: body.idempotency_key,
            raw: init.body,
            credential: body.credentials,
          });
          if (window.mode === "late-denial" && body.credentials !== "renewed") {
            window.sent.resolve();
            await window.answer.promise;
            return Response.json(
              { ok: false, code: "unauthorized", message: "old token" },
              {
                status: 401,
                headers: window.retrySeconds ? { "retry-after": window.retrySeconds } : {},
              },
            );
          }
          if (window.mode === "broken-mutation") return window.brokenReply();
          if (window.mode === "broken-refusal") return window.brokenReply(413);
          if (window.mode === "incompatible" || window.mode === "incompatible-401")
            return new Response(
              new ReadableStream({
                cancel() {
                  window.cancelled = true;
                },
              }),
              {
                status: window.mode === "incompatible-401" ? 401 : 200,
                headers: { "x-flower-protocol-version": "2" },
              },
            );
          if (window.mode === "hook-timeout")
            return Response.json(
              { ok: false, code: "deadline_exceeded", message: "hook timed out" },
              { status: 422 },
            );
          if (window.mode === "guest-denial" && body.args.seq === 1)
            return Response.json(
              {
                ok: false,
                code: "access_denied",
                message: "Parcel closed",
                revision: 3,
                position: 9,
              },
              { status: 422 },
            );
          if (window.mode === "lost" || (window.mode === "lane" && body.args.seq === 1))
            throw new TypeError("secret-test-token");
          if (window.mode === "restore")
            return Response.json(
              {
                ok: false,
                code: "wrong_history",
                message: "replaced",
                revision: 5,
                position: 0,
                duplicate: false,
              },
              { status: 422 },
            );
          if (window.mode === "throttled")
            return Response.json(
              { ok: false, code: "overloaded", message: "secret-test-token" },
              { status: 503, headers: { "retry-after": "90", "x-debug": "secret-test-token" } },
            );
          return Response.json({
            ok: true,
            value: null,
            revision: 0,
            position: 13,
            duplicate: window.mode === "duplicate",
          });
        },
      });
    window.openQueue = (contract = "v1", decoders) => {
      window.q?.lock();
      window.q = newQueue(contract, decoders);
      window.q.pause();
    };
    window.drain = async () => {
      await window.q.resume();
      window.q.pause();
    };
    window.openQueue();
  });
  return page;
}

test("uninitialized database keeps a never-sent action; a partition move can accept the originating history", async (t) => {
  const page = await policyPage(t);
  const a = await page.evaluate(async () => {
    window.identity.initialized = false;
    const start = Date.now();
    const queued = await q.enqueue("deliver", { seq: 0 });
    await drain();
    const held = await q.get("deliver", queued.id);
    const gate = await q.waiting();
    const seen = await new Promise((resolve) => {
      const stop = q.observeWaiting((value) => {
        stop();
        resolve(value);
      });
    });
    return {
      reason: held.reason,
      certainty: held.certainty,
      sends: calls.length,
      wait: seen.reason,
      matches: seen.nextAt === gate.nextAt && gate.failures === 1 && gate.nextAt >= start,
    };
  });
  assert.deepEqual(a, {
    reason: "awaiting-retry-identity",
    certainty: "never-sent",
    sends: 0,
    wait: "retry_identity_uninitialized",
    matches: true,
  });
  const result = await page.evaluate(async () => {
    window.offset += 120000;
    window.identity.initialized = true;
    await drain();
    const confirmed = (await q.page()).items[0];
    const old = window.identity.incarnation;
    const moved = await q.enqueue("deliver", { seq: 1 });
    window.identity.incarnation = "2000000000000002";
    window.identity.epoch = 5;
    await drain();
    return {
      confirmed: confirmed.status,
      current: (await q.get("deliver", moved.id)).status,
      oldKey: calls[1].key.startsWith(`f1:${old}:2:`),
      sends: calls.length,
    };
  });
  assert.deepEqual(result, {
    confirmed: "confirmed",
    current: "confirmed",
    oldKey: true,
    sends: 2,
  });
});

test("replaced history requires a new gesture; changing contracts never re-arms a lost response", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await drain(); // cache the source identity before going offline
    const a = await q.enqueue("deliver", { parcel: "a" });
    window.identity.incarnation = "3000000000000003";
    window.mode = "restore";
    await drain();
    const refused = await q.get("deliver", a.id);
    window.mode = "ok";
    await drain();
    const stopped = calls.length;
    const b = await q.enqueue("deliver", { parcel: "a" });
    await drain();
    const c = await q.enqueue("deliver", { parcel: "b" });
    window.mode = "lost";
    await drain();
    const before = await q.get("deliver", c.id);
    window.openQueue("v2");
    window.mode = "ok";
    window.offset += 600000;
    await drain();
    const after = await q.get("deliver", c.id);
    const decided = await q.get("deliver", b.id);
    return {
      refused: [refused.status, refused.reason, refused.certainty],
      stopped,
      independent: b.id !== a.id && calls[0].key !== calls[1].key,
      newHistory: calls[1].key.startsWith("f1:3000000000000003:"),
      before: before.certainty,
      after: [after.status, after.reason, after.certainty],
      decided: [
        decided.status,
        decided.reason,
        decided.certainty,
        Boolean(decided.receipt),
        String(decided.metadata.position),
      ],
      sends: calls.length,
    };
  });
  assert.deepEqual(result, {
    refused: ["blocked", "wrong_history", "not-executed"],
    stopped: 1,
    independent: true,
    newHistory: true,
    before: "unknown",
    after: ["blocked", "contract_changed", "unknown"],
    decided: ["confirmed", "contract_changed", "decided", false, "13"],
    sends: 3,
  });
});

test("journal pages and lane heads identify aliases from an earlier contract", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await q.enqueue("legacyAlias", { seq: 1 });
    await drain();
    await q.enqueue("legacyAlias", { seq: 2 }, { orderKey: "parcel" });
    openQueue("v2");
    await q.enqueue("deliver", { seq: 3 }, { orderKey: "parcel" });
    const describe = (row) => [row.alias, row.compatible, row.status, Boolean(row.receipt)];
    const rows = (await q.page()).items.map(describe);
    const head = await new Promise((resolve) => {
      const stop = q.observeProjection(["parcel"], 0n, (heads) => {
        stop();
        resolve(describe(heads.get("parcel")));
      });
    });
    return { rows, head };
  });
  assert.deepEqual(result, {
    rows: [
      ["legacyAlias", false, "confirmed", false],
      ["legacyAlias", false, "blocked", false],
      ["deliver", true, "queued", false],
    ],
    head: ["legacyAlias", false, "blocked", false],
  });
});

test("overlapping contract versions dispatch their own work and share parcel order", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const newer = newQueue("v2");
    newer.pause();
    const fresh = await newer.enqueue("deliver", { seq: 1 });
    await drain(); // The old worker polls first.
    const visible = await q.get("deliver", fresh.id);
    const saved = await newer.get("deliver", fresh.id);
    await newer.resume();
    newer.pause();
    const state = (await newer.get("deliver", fresh.id)).status;

    // A whole batch of legacy commands precedes the next two v2 commands.
    for (let i = 0; i < 16; i++)
      await q.enqueue("deliver", { seq: 100 + i }, { orderKey: String(i) });
    const follower = await newer.enqueue("deliver", { seq: 2 }, { orderKey: "0" });
    await newer.enqueue("deliver", { seq: 3 }, { orderKey: "other" });
    await newer.resume();
    newer.pause();
    const behind = (await newer.get("deliver", follower.id)).status;
    const before = calls.map((c) => c.args.seq);
    await drain();
    await newer.resume();
    newer.lock();
    return {
      visible: [visible.status, visible.reason],
      untouched: saved.status === "queued" && saved.generation === fresh.generation,
      state,
      behind,
      before,
      after: calls.map((c) => c.args.seq),
    };
  });
  assert.deepEqual(result, {
    visible: ["blocked", "contract_changed"],
    untouched: true,
    state: "confirmed",
    behind: "queued",
    before: [1, 3],
    after: [1, 3, ...Array.from({ length: 16 }, (_, i) => 100 + i), 2],
  });
});

test("Retry-After, jitter and a finite retry budget survive reopen; manual retry reuses exact key and wire", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const a = await q.enqueue("deliver", { seq: 8 }, { expectedRevision: 18446744073709551615n });
    window.mode = "throttled";
    const start = Date.now();
    await drain();
    const first = await q.get("deliver", a.id);
    const before = window.calls.length;
    window.openQueue();
    window.offset -= 7 * 86400000;
    await drain();
    const kept = await q.get("deliver", a.id);
    window.offset += 7 * 86400000 + 30000;
    await drain();
    const early = calls.length;
    window.offset += 60001;
    window.mode = "lost";
    for (let i = 0; i < 4; i++) {
      await drain();
      window.offset += 60000;
    }
    const blocked = await q.get("deliver", a.id);
    window.openQueue();
    await drain();
    const exhausted = calls.length;
    window.mode = "duplicate";
    await q.retry("deliver", a.id);
    await drain();
    const last = await q.get("deliver", a.id);
    const summarize = (r) => JSON.stringify(r, (_, v) => (typeof v === "bigint" ? String(v) : v));
    return {
      floor: first.nextAt - start >= 90000,
      before,
      early,
      kept: first.nextAt === kept.nextAt,
      source: [blocked.reason, blocked.certainty],
      exhausted,
      last: last.status,
      duplicate: last.receipt?.metadata.duplicate,
      calls: calls.length,
      keys: new Set(calls.map((x) => x.key)).size,
      bodies: new Set(calls.map((x) => x.raw)).size,
      precise: calls[0].raw.includes('"expected_revision":18446744073709551615'),
      clean: [first, kept, blocked, last].every((r) => !summarize(r).includes("secret-test-token")),
    };
  });
  assert.deepEqual(result, {
    floor: true,
    before: 1,
    early: 1,
    kept: true,
    source: ["attempt_budget_exhausted", "unknown"],
    exhausted: 5,
    last: "confirmed",
    duplicate: true,
    calls: 6,
    keys: 1,
    bodies: 1,
    precise: true,
    clean: true,
  });
});

test("a first hook timeout can be retired to release its parcel after reopen", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const first = await q.enqueue("deliver", { seq: 1 }, { orderKey: "parcel" });
    const next = await q.enqueue("deliver", { seq: 2 }, { orderKey: "parcel" });
    window.mode = "hook-timeout";
    await drain();
    openQueue();
    const refused = await q.get("deliver", first.id);
    const held = await q.get("deliver", next.id);
    await q.retire("deliver", first.id);
    window.mode = "ok";
    await drain();
    const released = await q.get("deliver", next.id);
    return [
      refused.status,
      refused.certainty,
      held.status,
      released.status,
      calls.map((c) => c.args.seq),
    ];
  });
  assert.deepEqual(result, ["blocked", "not-executed", "queued", "confirmed", [1, 2]]);
});

test("an uncertain head fences its parcel while independent actions run; sourced resolution opens the lane", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const first = await q.enqueue("deliver", { seq: 1 }, { orderKey: "parcel-a" });
    await q.enqueue("deliver", { seq: 2 }, { orderKey: "parcel-a" });
    await q.enqueue("deliver", { seq: 3 }, { orderKey: "parcel-b" });
    window.mode = "lane";
    await drain();
    window.offset += 60000;
    await drain();
    const during = calls.map((c) => c.args.seq);
    const head = await q.get("deliver", first.id);
    let cancelRefused = false,
      evidenceRefused = false;
    try {
      await q.cancel("deliver", first.id);
    } catch {
      cancelRefused = true;
    }
    try {
      await q.reconcile("deliver", first.id, {
        actionId: "wrong",
        source: "delivery-log",
        state: "confirmed",
        value: null,
      });
    } catch {
      evidenceRefused = true;
    }
    let invalidStateRefused = false;
    try {
      await q.reconcile("deliver", first.id, {
        actionId: first.id,
        source: "delivery-log",
        state: "pending",
        refusal: { code: "X", message: "no decision" },
      });
    } catch {
      invalidStateRefused = true;
    }
    let sourceRead = false;
    await q.reconcile("deliver", first.id, {
      actionId: first.id,
      get source() {
        if (sourceRead) throw new Error("proof source accessed twice");
        sourceRead = true;
        return "delivery-log/42";
      },
      state: "confirmed",
      value: null,
    });
    const resolved = await q.get("deliver", first.id);
    await drain();
    return {
      during,
      head: head.certainty,
      cancelRefused,
      evidenceRefused,
      invalidStateRefused,
      proof: resolved.proof,
      reason: resolved.reason,
      end: calls.map((c) => c.args.seq),
      confirmed: resolved.receipt.value,
      metadata: resolved.receipt.metadata,
    };
  });
  assert.deepEqual(result, {
    during: [1, 3, 1],
    head: "unknown",
    cancelRefused: true,
    evidenceRefused: true,
    invalidStateRefused: true,
    proof: "delivery-log/42",
    reason: "business_evidence",
    end: [1, 3, 1, 2],
    confirmed: null,
    metadata: undefined,
  });
});

test("enqueue freezes wire getters once before yielding; null is valid and an application decoder failure cannot re-send", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.openQueue("v1", {
      deliver: () => {
        throw new Error("secret-test-token");
      },
    });
    let getter = 0,
      json = 0,
      n = 2;
    const args = {
      toJSON(key) {
        json++;
        return {
          get n() {
            getter++;
            return n;
          },
          key,
        };
      },
    };
    const pending = q.enqueue("deliver", args, { intentId: "click" });
    n = 3;
    const r = await pending;
    const same = await q.enqueue("deliver", { n: 2, key: "args" }, { intentId: "click" });
    let conflict = false;
    try {
      await q.enqueue("deliver", { n: 3, key: "args" }, { intentId: "click" });
    } catch {
      conflict = true;
    }
    const another = await q.enqueue("deliver", { n: 2, key: "args" });
    await drain();
    const failed = await q.get("deliver", r.id);
    window.openQueue("v1");
    await drain();
    const restored = await q.get("deliver", r.id);
    return {
      getter,
      json,
      same: same.id === r.id,
      independent: another.id !== r.id,
      conflict,
      body: calls[0].args,
      sends: calls.length,
      failed: [failed.status, failed.certainty, failed.reason, failed.metadata.position],
      confirmed: restored.receipt.value,
    };
  });
  assert.deepEqual(result, {
    getter: 1,
    json: 1,
    same: true,
    independent: true,
    conflict: true,
    body: { n: 2, key: "args" },
    sends: 2,
    failed: ["confirmed", "decided", "application_decode_failed", 13n],
    confirmed: null,
  });
});

test("session abort during initial scope capture fences reads and sends; decoder selection uses own aliases", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const controller = new AbortController();
    const session = {
      get account() {
        controller.abort();
        return "alice";
      },
      credentials: "secret-test-token",
    };
    let fenced = false,
      callsAfterLogout = 0;
    try {
      const old = createActionQueue({
        endpoint: location.origin,
        db: "d",
        module: "m",
        contract: "v1",
        signal: controller.signal,
        session: () => session,
        fetch: async () => {
          callsAfterLogout++;
          throw new Error("after_logout");
        },
      });
      await old.enqueue("deliver", {});
      await old.resume();
      old.lock();
    } catch (error) {
      fenced = error.message === "action_session_locked";
    }
    window.openQueue("v1", {});
    const alias = "toString";
    const row = await q.enqueue(alias, { seq: 1 });
    await drain();
    const decision = await q.get(alias, row.id);
    return { fenced, callsAfterLogout, confirmed: decision.receipt.value, status: decision.status };
  });
  assert.deepEqual(result, {
    fenced: true,
    callsAfterLogout: 0,
    confirmed: null,
    status: "confirmed",
  });
});

test("a new contract can retire a refused old gesture during a server wait", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const saved = await q.enqueue("deliver", { seq: 1 }, { orderKey: "parcel" });
    mode = "throttled";
    await drain();
    openQueue("v2");
    const before = await q.get("deliver", saved.id);
    await q.retire("deliver", saved.id);
    const after = await q.get("deliver", saved.id);
    return [
      before.status,
      before.certainty,
      after.status,
      calls.length,
      (await q.waiting()).reason,
    ];
  });
  assert.deepEqual(result, ["blocked", "not-executed", "retired", 1, "retry_after"]);
});

test("a worker without credentials cannot hold due actions for a signed-in peer", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const local = { account: login.account, organization: login.organization };
    const { actionStore } = await import("/sdk/action-store.js");
    const update = actionStore.update;
    actionStore.update = async (...args) => {
      const row = await update(...args);
      if (row?.status === "sending" && local.credentials === "claim") delete local.credentials;
      return row;
    };
    const requests = [];
    const offline = createActionQueue({
      endpoint: new URL("/mount", location.origin),
      db: "route db",
      module: "routes",
      contract: "v1",
      session: () => local,
      fetch: async (url) => {
        requests.push(url.pathname);
        if (typeof local.credentials === "object")
          return new Response(null, { status: 401, headers: { "retry-after": "3600" } });
        if (local.credentials === "temporary") delete local.credentials;
        return Response.json(identity);
      },
    });
    offline.pause();
    const states = [];
    // Lose credentials before probing, during the probe and after taking a claim.
    for (const phase of ["missing", "null", "probe", "claim", "encoded-null", "unencodable"]) {
      const saved = await q.enqueue("deliver", { phase }, { orderKey: "parcel" });
      if (phase === "null") local.credentials = null;
      if (phase === "encoded-null") local.credentials = { toJSON: () => null };
      if (phase === "unencodable") local.credentials = { invalid: 1n };
      if (phase === "probe") local.credentials = "temporary";
      if (phase === "claim") local.credentials = "claim";
      if (phase !== "missing") await offline.credentialsChanged();
      await offline.resume();
      offline.pause();
      const own = await offline.get("deliver", saved.id);
      const shared = await q.get("deliver", saved.id);
      if (!!shared.requestId !== (phase === "claim")) throw new Error("Unexpected claim");
      if (await q.waiting()) throw new Error("A local credential failure delayed the peer");
      await drain();
      const done = await q.get("deliver", saved.id);
      states.push([
        own.status,
        shared.status,
        shared.certainty,
        shared.attempts,
        done.status,
        done.attempts,
      ]);
    }
    offline.lock();
    return { states, requests, sent: calls.map((c) => c.args.phase) };
  });
  assert.deepEqual(result, {
    states: Array(6).fill(["auth", "queued", "never-sent", 0, "confirmed", 1]),
    requests: Array(2).fill("/mount/v1/retry"),
    sent: ["missing", "null", "probe", "claim", "encoded-null", "unencodable"],
  });
});

test("a credential failure before fetch preserves certainty, cancellation and the original attempt count", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const installRevokingCredential = () => {
      login.credentials = {
        toJSON() {
          delete login.credentials;
          return "revoked";
        },
      };
    };
    const first = await q.enqueue("deliver", { seq: 1 });
    installRevokingCredential();
    await drain();
    const waiting = await q.get("deliver", first.id);
    await q.cancel("deliver", first.id);
    const cancelled = await q.get("deliver", first.id);

    login.credentials = "renewed";
    window.mode = "lost";
    const second = await q.enqueue("deliver", { seq: 2 });
    await q.credentialsChanged();
    await drain();
    const lost = await q.get("deliver", second.id);
    window.offset += 120000;
    installRevokingCredential();
    await drain();
    const held = await q.get("deliver", second.id);
    return {
      first: [waiting.status, waiting.certainty, waiting.attempts],
      cancelled: cancelled.status,
      lost: [lost.status, lost.certainty, lost.attempts],
      held: [held.status, held.certainty, held.attempts],
      pinned: held.requestId === lost.requestId,
      sent: calls.map((c) => [c.args.seq, c.credential]),
    };
  });
  assert.deepEqual(result, {
    first: ["auth", "never-sent", 0],
    cancelled: "cancelled",
    lost: ["retry", "unknown", 1],
    held: ["auth", "unknown", 1],
    pinned: true,
    sent: [[2, "renewed"]],
  });
});

test("a Retry-After on the identity endpoint survives token renewal and a browser queue reopen", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "probe-denied";
    const row = await q.enqueue("deliver", { seq: 1 });
    const start = Date.now();
    await drain();
    const gate = await q.waiting();
    window.mode = "ok";
    window.openQueue();
    window.offset += 119000;
    await q.credentialsChanged();
    q.pause();
    const before = [probes, calls.length, (await q.get("deliver", row.id)).certainty];
    window.offset += 2000;
    await drain();
    return {
      reason: gate.reason,
      floor: gate.nextAt >= start + 120000,
      before,
      after: [probes, calls.length, (await q.get("deliver", row.id)).status],
    };
  });
  assert.deepEqual(result, {
    reason: "retry_after",
    floor: true,
    before: [1, 0, "never-sent"],
    after: [2, 1, "confirmed"],
  });
});

test("renewal releases the authentication waits beyond the first scheduler batch", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    delete login.credentials;
    for (let seq = 0; seq < 17; seq++) await q.enqueue("deliver", { seq });
    await drain();
    await drain();
    const before = (await q.page()).items.filter((r) => r.status === "auth").length;
    login.credentials = "renewed";
    await q.credentialsChanged();
    const pausedSends = calls.length;
    await drain();
    await drain();
    return {
      before,
      pausedSends,
      sends: calls.length,
      confirmed: (await q.page()).items.filter((r) => r.status === "confirmed").length,
    };
  });
  assert.deepEqual(result, { before: 17, pausedSends: 0, sends: 17, confirmed: 17 });
});

test("renewing credentials leaves another contract's authentication wait intact", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "late-denial";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    answer.resolve();
    const saved = await q.enqueue("deliver", {});
    await drain();
    const held = await q.get("deliver", saved.id);
    const peer = newQueue("v2");
    peer.pause();
    login.credentials = "renewed";
    await peer.credentialsChanged();
    peer.lock();
    const after = await q.get("deliver", saved.id);
    await q.credentialsChanged();
    await drain();
    const done = await q.get("deliver", saved.id);
    return [after.status, after.generation === held.generation, done.status, calls.length];
  });
  assert.deepEqual(result, ["auth", true, "confirmed", 2]);
});

for (const seconds of [0, 3]) {
  test(`renewal during an identity denial write honors Retry-After of ${seconds}s`, async (t) => {
    const page = await policyPage(t);
    const result = await page.evaluate(async (seconds) => {
      const { actionStore } = await import("/sdk/action-store.js");
      const writing = Promise.withResolvers();
      const inspected = Promise.withResolvers();
      const { setGate, gate } = actionStore;
      actionStore.setGate = async (...args) => {
        actionStore.setGate = setGate;
        writing.resolve();
        await inspected.promise;
        return setGate(...args);
      };
      actionStore.gate = async (...args) => {
        const current = await gate(...args);
        inspected.resolve();
        return current;
      };
      window.mode = "probe-denied";
      window.retrySeconds = String(seconds);
      const row = await q.enqueue("deliver", {});
      const first = q.resume();
      await writing.promise;
      window.mode = "ok";
      login.credentials = "renewed";
      await Promise.all([q.credentialsChanged(), first]);
      q.pause();
      const hold = await q.waiting();
      const early = calls.length;
      window.offset += 4000;
      await drain();
      return [hold?.reason, early, (await q.get("deliver", row.id)).status, calls[0]?.credential];
    }, seconds);
    assert.deepEqual(result, [
      seconds ? "retry_after" : undefined,
      seconds ? 0 : 1,
      "confirmed",
      "renewed",
    ]);
  });
}

test("renewing credentials keeps just the server floor of a longer local authorization wait", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "probe-denied";
    window.retrySeconds = "3";
    await q.enqueue("deliver", {});
    await drain();
    const before = await q.waiting();
    window.mode = "ok";
    await q.credentialsChanged();
    q.pause();
    const remaining = await q.waiting();
    const early = calls.length;
    window.offset += 4000;
    await drain();
    return [
      before.reason,
      remaining.reason,
      before.retryAfterUntil === remaining.nextAt,
      early,
      calls.length,
    ];
  });
  assert.deepEqual(result, ["authorization_wait", "retry_after", true, 0, 1]);
});

test("concurrent gestures keep invocation order within a lane while independent lanes can commit", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const held = holdDigest();
    const first = q.enqueue("deliver", { seq: 1, tag: "held-digest" }, { orderKey: "parcel" });
    await held.entered;
    const second = q.enqueue("deliver", { seq: 2 }, { orderKey: "parcel" });
    await q.enqueue("deliver", { seq: 3 }, { orderKey: "other" });
    await drain();
    const independent = calls.map((c) => c.args.seq);
    held.release();
    const [a, b] = await Promise.all([first, second]);
    await drain();
    await drain();
    return { independent, ordered: a.sequence < b.sequence, sent: calls.map((c) => c.args.seq) };
  });
  assert.deepEqual(result, { independent: [3], ordered: true, sent: [3, 1, 2] });
});

test("argument getters cannot overtake their own gesture in the same lane", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const lane = { orderKey: "parcel" };
    const held = holdDigest();
    let nested;
    const first = q.enqueue(
      "deliver",
      {
        tag: "held-digest",
        get seq() {
          nested = q.enqueue("deliver", { seq: 2 }, lane);
          return 1;
        },
      },
      lane,
    );
    await held.entered;
    const second = nested;
    // A failing caller releases its successor only after the earlier gestures.
    let rejected = false;
    try {
      await q.enqueue(
        "deliver",
        {
          get seq() {
            nested = q.enqueue("deliver", { seq: 3 }, lane);
            throw new Error("Missing parcel");
          },
        },
        lane,
      );
    } catch {
      rejected = true;
    }
    held.release();
    const [a, b, c] = await Promise.all([first, second, nested]);
    for (let i = 0; i < 3; i++) await drain();
    return [
      a.sequence < b.sequence && b.sequence < c.sequence,
      rejected,
      calls.map((c) => c.args.seq),
    ];
  });
  assert.deepEqual(result, [true, true, [1, 2, 3]]);
});

test("a decided guest refusal named access_denied leaves independent actions eligible", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "guest-denial";
    const first = await q.enqueue("deliver", { seq: 1 });
    const second = await q.enqueue("deliver", { seq: 2 });
    await drain();
    const refused = await q.get("deliver", first.id);
    const next = await q.get("deliver", second.id);
    return [
      refused.status,
      refused.receipt.refusal.code,
      next.status,
      (await q.waiting())?.reason ?? null,
    ];
  });
  assert.deepEqual(result, ["rejected", "access_denied", "confirmed", null]);
});

test("a purge in a second tab fences an earlier enqueue whose digest is still pending", async (t) => {
  const page = await policyPage(t);
  await page.evaluate(async () => {
    const held = holdDigest();
    window.release = held.release;
    window.recorded = q.enqueue("deliver", { tag: "held-digest" }).then(
      () => true,
      () => false,
    );
    await held.entered;
    await q.waiting();
  });
  const peer = await page.context().newPage();
  await peer.goto(page.url());
  await peer.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const queue = createActionQueue({
      endpoint: new URL("/mount", location.origin),
      db: "route db",
      module: "routes",
      contract: "v1",
      session: () => ({ account: "alice", organization: "org" }),
    });
    await queue.purge();
    queue.lock();
  });
  const result = await page.evaluate(async () => {
    release();
    const old = await recorded;
    const fresh = await q.enqueue("deliver", { tag: "fresh" });
    const rows = await q.page();
    return [old, rows.items.length, rows.items[0]?.id === fresh.id];
  });
  assert.deepEqual(result, [false, 1, true]);
});

test("the history known when recording started survives replacement during the digest", async (t) => {
  const page = await policyPage(t);
  const key = await page.evaluate(async () => {
    await drain();
    const held = holdDigest();
    const pending = q.enqueue("deliver", { tag: "held-digest" });
    await held.entered;
    await q.waiting();
    window.identity.incarnation = "2000000000000002";
    window.offset += 120000;
    await drain();
    held.release();
    await pending;
    await drain();
    return calls[0].key;
  });
  assert.match(key, /^f1:1000000000000001:/);
});

test("a page stops invoking application decoders immediately when the session changes", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await q.enqueue("deliver", { seq: 1 });
    await q.enqueue("deliver", { seq: 2 });
    await drain();
    let exposed = 0;
    window.openQueue("v1", {
      deliver(value) {
        exposed++;
        window.login.account = "karim";
        return value;
      },
    });
    const rejected = await q.page().then(
      () => false,
      () => true,
    );
    return [rejected, exposed];
  });
  assert.deepEqual(result, [true, 1]);
});

test("HTTP wait advice survives a failed response stream on a probe and on a mutation", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const row = await q.enqueue("deliver", {});
    window.mode = "broken-probe";
    await drain();
    const probe = await q.waiting();
    window.offset += 78000;
    window.mode = "broken-mutation";
    await drain();
    const mutation = await q.waiting();
    const saved = await q.get("deliver", row.id);
    await drain();
    return [probe?.reason, mutation?.reason, saved.certainty, calls.length];
  });
  assert.deepEqual(result, ["retry_after", "retry_after", "unknown", 1]);
});

test("a broken refusal or incompatible reply stops redelivery across queue reopen", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const outcomes = [];
    for (const mode of ["broken-refusal", "incompatible", "incompatible-401"]) {
      window.mode = mode;
      const saved = await q.enqueue("deliver", {});
      await drain();
      openQueue();
      window.offset += 90_000;
      window.mode = "ok";
      await drain();
      const row = await q.get("deliver", saved.id);
      outcomes.push([row.status, row.certainty, row.attempts]);
    }
    return [outcomes, calls.length, window.cancelled];
  });
  assert.deepEqual(result, [Array(3).fill(["verify", "unknown", 1]), 3, true]);
});

test("a live pause before fetch releases its claim, and in-place credential rotation cannot send an old token", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const row = await q.enqueue("deliver", {});
    login.credentials = {
      toJSON() {
        q.pause();
        return "retired";
      },
    };
    await drain();
    const paused = await q.get("deliver", row.id);
    login.credentials = {
      token: "old",
      toJSON() {
        const before = this.token;
        this.token = "new";
        return before;
      },
    };
    await drain();
    const rotated = await q.get("deliver", row.id);
    await q.cancel("deliver", row.id);
    return [
      paused.status,
      paused.certainty,
      paused.attempts,
      rotated.status,
      rotated.certainty,
      calls.length,
    ];
  });
  assert.deepEqual(result, ["queued", "never-sent", 0, "auth", "never-sent", 0]);
});

test("an authorization refusal from the old token cannot put a renewed login back on hold", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "late-denial";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    const row = await q.enqueue("deliver", {});
    const first = q.resume();
    await sent.promise;
    login.credentials = "renewed";
    const renewal = q.credentialsChanged();
    answer.resolve();
    await Promise.all([first, renewal]);
    await drain();
    const done = await q.get("deliver", row.id);
    return [done.status, done.certainty, calls.map((c) => c.credential), await q.waiting()];
  });
  assert.deepEqual(result, ["confirmed", "decided", ["secret-test-token", "renewed"], undefined]);
});

test("renewal that overtakes a pending denial write still retries the original key", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const { actionStore } = await import("/sdk/action-store.js");
    const writing = Promise.withResolvers();
    const inspected = Promise.withResolvers();
    const update = actionStore.update;
    const authPage = actionStore.authPage;
    actionStore.update = async (...args) => {
      if (args[0].status === "sending") {
        actionStore.update = update;
        writing.resolve();
        await inspected.promise;
      }
      return update(...args);
    };
    actionStore.authPage = async (...args) => {
      const result = await authPage(...args);
      inspected.resolve();
      return result;
    };
    window.mode = "late-denial";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    answer.resolve();
    const saved = await q.enqueue("deliver", {});
    const first = q.resume();
    await writing.promise;
    login.credentials = "renewed";
    await Promise.all([q.credentialsChanged(), first]);
    q.pause();
    const row = await q.get("deliver", saved.id);
    return [
      row.status,
      await q.waiting(),
      calls.map((c) => c.credential),
      new Set(calls.map((c) => c.key)).size,
    ];
  });
  assert.deepEqual(result, ["confirmed", undefined, ["secret-test-token", "renewed"], 1]);
});

test("renewal after a persisted 401 replays an uncertain action before its lane advances", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const first = await q.enqueue("deliver", { seq: 1 }, { orderKey: "parcel" });
    const second = await q.enqueue("deliver", { seq: 2 }, { orderKey: "parcel" });
    window.mode = "lost";
    await drain();
    window.offset += 10_000;
    window.mode = "late-denial";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    answer.resolve();
    await drain();
    openQueue();
    const pending = await q.get("deliver", first.id);
    login.credentials = "renewed";
    window.mode = "duplicate";
    await q.credentialsChanged();
    await drain();
    window.mode = "ok";
    await drain();
    const done = await q.get("deliver", first.id);
    return {
      pending: [pending.status, pending.certainty],
      done: [done.status, done.metadata?.duplicate, (await q.get("deliver", second.id)).status],
      sequence: calls.map((c) => c.args.seq),
      sameKey: calls.slice(0, 3).every((c) => c.key === pending.requestId),
      credential: calls[2]?.credential,
    };
  });
  assert.deepEqual(result, {
    pending: ["auth", "unknown"],
    done: ["confirmed", true, "confirmed"],
    sequence: [1, 1, 1, 2],
    sameKey: true,
    credential: "renewed",
  });
});

test("an expired token does not exhaust the retry budget while an action waits for a login", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const waiting = [];
    for (const lost of [false, true]) {
      login.credentials = "expired";
      const saved = await q.enqueue("deliver", { lost });
      window.mode = "lost";
      if (lost) await drain();
      window.mode = "late-denial";
      window.sent = Promise.withResolvers();
      window.answer = Promise.withResolvers();
      answer.resolve();
      // An open application keeps asking until somebody signs in.
      for (let i = 0; i < 7; i++) {
        window.offset += 120_000;
        await drain();
      }
      const held = await q.get("deliver", saved.id);
      const attempts = calls.filter((c) => c.args.lost === lost).length;
      login.credentials = "renewed";
      window.mode = "duplicate";
      await q.credentialsChanged();
      await drain();
      const done = await q.get("deliver", saved.id);
      const keys = new Set(calls.filter((c) => c.args.lost === lost).map((c) => c.key)).size;
      waiting.push([held.status, held.reason, attempts, done.status, keys]);
    }
    return waiting;
  });
  assert.deepEqual(result, [
    ["auth", "access_denied", 7, "confirmed", 1],
    ["auth", "access_denied", 8, "confirmed", 1],
  ]);
});

async function denyFiveTimes(page) {
  return page.evaluate(async () => {
    const saved = await q.enqueue("deliver", {});
    window.mode = "late-denial";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    answer.resolve();
    for (let i = 0; i < 5; i++) {
      await drain();
      window.offset += 120_000;
    }
    return saved.id;
  });
}

test("a pause before fetch keeps a denied action eligible for login renewal", async (t) => {
  const page = await policyPage(t);
  const id = await denyFiveTimes(page);
  const result = await page.evaluate(async (id) => {
    const { actionStore } = await import("/sdk/action-store.js");
    const update = actionStore.update;
    actionStore.update = async (...args) => {
      const row = await update(...args);
      if (row?.status === "sending") q.pause();
      return row;
    };
    await drain();
    actionStore.update = update;
    openQueue();
    const held = await q.get("deliver", id);
    login.credentials = "renewed";
    await q.credentialsChanged();
    await drain();
    const done = await q.get("deliver", id);
    return [
      held.status,
      held.attempts,
      done.status,
      done.attempts,
      calls.length,
      new Set(calls.map((c) => c.key)).size,
    ];
  }, id);
  assert.deepEqual(result, ["auth", 5, "confirmed", 1, 6, 1]);
});

test("renewal while claiming a denied action starts the new login at attempt one", async (t) => {
  const page = await policyPage(t);
  const id = await denyFiveTimes(page);
  const result = await page.evaluate(async (id) => {
    const { actionStore } = await import("/sdk/action-store.js");
    const update = actionStore.update;
    let renewal;
    actionStore.update = async (...args) => {
      const row = await update(...args);
      if (row?.status === "sending") {
        actionStore.update = update;
        login.credentials = "renewed";
        renewal = q.credentialsChanged();
      }
      return row;
    };
    await q.resume();
    await renewal;
    q.pause();
    const done = await q.get("deliver", id);
    return [done.status, done.attempts, calls.length, calls.at(-1).credential];
  }, id);
  assert.deepEqual(result, ["confirmed", 1, 6, "renewed"]);
});

test("losing an old token's reply during renewal preserves the new login's budget", async (t) => {
  const page = await policyPage(t);
  const id = await denyFiveTimes(page);
  const result = await page.evaluate(async (id) => {
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    const first = q.resume();
    await sent.promise;
    login.credentials = "renewed";
    const renewal = q.credentialsChanged();
    answer.reject(new TypeError("disconnected"));
    await Promise.all([renewal, first]);
    q.pause();
    const held = await q.get("deliver", id);
    window.offset += 120_000;
    await drain();
    const done = await q.get("deliver", id);
    return [
      held.status,
      held.certainty,
      held.attempts,
      done.status,
      done.attempts,
      calls.length,
      new Set(calls.map((c) => c.key)).size,
    ];
  }, id);
  assert.deepEqual(result, ["retry", "unknown", 0, "confirmed", 1, 7, 1]);
});

test("after a lost response, a denial from the retired token preserves the key and renewed delivery", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "lost";
    const saved = await q.enqueue("deliver", { seq: 1 });
    await drain();
    window.offset += 10_000;
    window.mode = "late-denial";
    window.retrySeconds = "30";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    const replay = q.resume();
    await sent.promise;
    login.credentials = "renewed";
    const renewal = q.credentialsChanged();
    answer.resolve();
    await Promise.all([renewal, replay]);
    q.pause();
    const pending = await q.get("deliver", saved.id);
    const gate = await q.waiting();
    const early = calls.length;
    window.offset += 31_000;
    window.mode = "duplicate";
    await drain();
    const done = await q.get("deliver", saved.id);
    return [
      pending.status,
      pending.certainty,
      gate?.reason,
      early,
      done.status,
      done.metadata?.duplicate,
      new Set(calls.map((c) => c.key)).size,
      calls.at(-1).credential,
    ];
  });
  assert.deepEqual(result, ["retry", "unknown", "retry_after", 2, "confirmed", true, 1, "renewed"]);
});

test("renewing credentials on a paused queue waits for explicit resume", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    q.pause();
    const row = await q.enqueue("deliver", { seq: 1 });
    login.credentials = "renewed";
    await q.credentialsChanged();
    const paused = [calls.length, (await q.get("deliver", row.id)).status];
    await q.resume();
    return [paused, calls.map((c) => c.credential), (await q.get("deliver", row.id)).status];
  });
  assert.deepEqual(result, [[0, "queued"], ["renewed"], "confirmed"]);
});

test("pause cancels stalled and late response bodies even if fetch ignores abort", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "held-probe";
    const cancelled = [];
    for (const phase of ["reading", "waiting"]) {
      window.sent = Promise.withResolvers();
      window.answer = Promise.withResolvers();
      const reading = Promise.withResolvers();
      const reply = new Response(
        new ReadableStream(
          {
            pull() {
              reading.resolve();
            },
            cancel() {
              cancelled.push(phase);
            },
          },
          { highWaterMark: 0 },
        ),
      );
      const run = q.resume();
      await sent.promise;
      if (phase === "reading") {
        answer.resolve(reply);
        await reading.promise;
      }
      q.pause();
      await run;
      if (phase === "waiting") answer.resolve(reply);
    }
    await new Promise((resolve) => setTimeout(resolve, 0));
    return cancelled;
  });
  assert.deepEqual(result, ["reading", "waiting"]);
});

test("an explicit pause supersedes earlier renewal, and resume waits for the replacement worker", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const row = await q.enqueue("deliver", {});
    const renewal = q.credentialsChanged();
    q.pause();
    await renewal;
    const afterPause = calls.length;
    if (afterPause) throw new Error("An older renewal dispatched after an explicit pause");
    window.mode = "held-probe";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    const old = q.resume();
    await sent.promise;
    q.pause();
    window.mode = "ok";
    await q.resume();
    q.pause();
    answer.resolve();
    await old;
    return [afterPause, calls.length, (await q.get("deliver", row.id)).status];
  });
  assert.deepEqual(result, [0, 1, "confirmed"]);
});

test("an explicit resume includes a gesture admitted after an older batch was read", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "held-probe";
    window.sent = Promise.withResolvers();
    window.answer = Promise.withResolvers();
    const idle = q.resume();
    await window.sent.promise;
    const saved = await q.enqueue("deliver", { seq: 1 });
    const delivery = q.resume();
    window.mode = "ok";
    window.answer.resolve();
    await Promise.all([idle, delivery]);
    q.pause();
    return [(await q.get("deliver", saved.id)).status, calls.length];
  });
  assert.deepEqual(result, ["confirmed", 1]);
});

test("a transport wrapper cannot change the destination of later probes or mutations", async (t) => {
  const page = await policyPage(t);
  const statuses = await page.evaluate(async () => {
    window.mode = "wrapped-url";
    const first = await q.enqueue("deliver", { seq: 1 });
    await drain();
    const second = await q.enqueue("deliver", { seq: 2 });
    await drain();
    return [(await q.get("deliver", first.id)).status, (await q.get("deliver", second.id)).status];
  });
  assert.deepEqual(statuses, ["confirmed", "confirmed"]);
});

test("regressing retention metadata gives a visible wait and preserves an unsent gesture", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await drain();
    const saved = await q.enqueue("deliver", {});
    window.identity.epoch--;
    await drain();
    const gate = await q.waiting();
    const pending = await q.get("deliver", saved.id);
    const before = calls.length;
    window.offset += 120000;
    window.identity.epoch++;
    await drain();
    return [gate?.reason, pending.certainty, before, (await q.get("deliver", saved.id)).status];
  });
  assert.deepEqual(result, ["retry_identity_regressed", "never-sent", 0, "confirmed"]);
});

test("the first offline action cannot acquire a key from a different watch history", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const expectedIncarnation = BigInt("0x" + identity.incarnation).toString();
    const parcel = { parcel: "a" };
    const queued = await q.enqueue("deliver", parcel, { intentId: "a", expectedIncarnation });
    window.identity.incarnation = "2000000000000002";
    openQueue(); // Reopen the durable journal before its first retry-identity probe.
    await drain();
    const row = await q.get("deliver", queued.id);
    const changed = await q
      .enqueue("deliver", parcel, { intentId: "a", expectedIncarnation: "2" })
      .then(
        () => true,
        () => false,
      );
    await q.cancel("deliver", queued.id);
    return [
      row.status,
      row.reason,
      row.certainty,
      row.expectedIncarnation === expectedIncarnation,
      calls.length,
      changed,
    ];
  });
  assert.deepEqual(result, ["blocked", "wrong_history", "never-sent", true, 0, false]);
});

test("a fresh route can supersede an earlier retry probe before the first send", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await drain();
    window.identity.incarnation = "2000000000000002";
    const expectedIncarnation = BigInt("0x" + identity.incarnation).toString();
    const row = await q.enqueue("deliver", { seq: 1 }, { expectedIncarnation });
    await drain();
    return [
      (await q.get("deliver", row.id)).status,
      calls.length,
      calls[0]?.key.startsWith("f1:2000000000000002:"),
    ];
  });
  assert.deepEqual(result, ["confirmed", 1, true]);
});
