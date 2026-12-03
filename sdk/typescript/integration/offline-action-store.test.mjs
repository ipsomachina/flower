import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

async function pages(t, count) {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const context = await browser.newContext();
  const tabs = [];
  for (let i = 0; i < count; i++) {
    const page = await context.newPage();
    await page.goto(proxy.url);
    await page.evaluate(async () => {
      const { actionStore } = await import("/sdk/action-store.js");
      const source = {
        incarnation: "ffffffffffffffff",
        initialized: true,
        epoch: "18446744073709551615",
        minEpoch: "0",
        epochMs: null,
      };
      Object.assign(window, {
        store: actionStore,
        source,
        makeInput(id, options) {
          return {
            scope: "alice",
            alias: "mark",
            contract: "1",
            digest: "1".repeat(64),
            id,
            argsJson: '{"parcel":23}',
            ...options,
          };
        },
        claim(r, deadline) {
          return actionStore.update(r, (row) => ({
            ...row,
            key: row.key ?? `f1:${source.incarnation}:${source.epoch}:${row.digest}`,
            source,
            attempts: row.attempts + 1,
            status: "sending",
            certainty: "unknown",
            nextAt: deadline,
            reason: "dispatch",
          }));
        },
        finish(r) {
          return actionStore.update(r, (row) => ({
            ...row,
            status: "confirmed",
            certainty: "decided",
            reason: "receipt",
            receipt: {
              state: "confirmed",
              uncertain: false,
              value: null,
              reason: "receipt",
              metadata: { revision: 18446744073709551615n, position: 11n },
            },
          }));
        },
        async journal(fn, table = "records") {
          const req = indexedDB.open("flower.offline-actions");
          const db = await new Promise((ok, no) => {
            req.onsuccess = () => ok(req.result);
            req.onerror = () => no(req.error);
          });
          try {
            const tx = db.transaction(table, "readwrite");
            const done = new Promise((ok, no) => {
              tx.oncomplete = ok;
              tx.onabort = () => no(tx.error);
            });
            fn(tx.objectStore(table));
            await done;
          } finally {
            db.close();
          }
        },
      });
    });
    tabs.push(page);
  }
  return tabs;
}

test("a fenced claim serializes each lane across tabs and retains every uncertain key", async (t) => {
  const [a, b] = await pages(t, 2);
  const first = await a.evaluate(async () => {
    await store.remember("alice", source);
    return store.enqueue(makeInput("one", { orderKey: "parcel", intentId: "gesture" }));
  });
  assert.equal(first.status, "queued");
  assert.deepEqual(first.source, {
    incarnation: "ffffffffffffffff",
    initialized: true,
    epoch: "18446744073709551615",
    minEpoch: "0",
    epochMs: null,
  });
  const queued = await b.evaluate(async () => {
    const duplicate = await store.enqueue(
      makeInput("other-id", { orderKey: "parcel", intentId: "gesture", digest: "2".repeat(64) }),
    );
    let conflict;
    try {
      await store.enqueue(makeInput("other-id", { intentId: "gesture", argsJson: "null" }));
    } catch (e) {
      conflict = e.message;
    }
    await store.enqueue(makeInput("two", { orderKey: "parcel" }));
    await store.enqueue(makeInput("three", { orderKey: "elsewhere" }));
    return {
      duplicate: duplicate.id,
      conflict,
      due: (await store.due("alice", 1000, 10)).map((r) => r.id),
    };
  });
  assert.deepEqual(queued, {
    duplicate: "one",
    conflict: "Action intent ID conflict",
    due: ["one", "three"],
  });
  const claims = await Promise.all(
    [a, b].map((page) => page.evaluate((r) => claim(r, 2000), first)),
  );
  assert.equal(claims.filter(Boolean).length, 1);
  const held = claims.find(Boolean);
  await b.evaluate(async () => {
    const two = await store.get("alice", "two");
    if (await claim(two, 2100)) throw new Error("Non-head lane member dispatched");
  });
  const recovery = await b.evaluate(async () => {
    const first = await store.head("alice", "parcel");
    if (first.status !== "sending" || first.id !== "one")
      throw new Error("Missing sending lane head");
    const before = (await store.due("alice", 1999, 10)).map((r) => r.id);
    const expired = (await store.due("alice", 2000, 10)).find((r) => r.id === "one");
    const fresh = await claim(expired, 3000);
    const due = await store.nextDue("alice");
    return { before, fresh, due };
  });
  assert.deepEqual(recovery.before, ["three"]);
  assert.equal(recovery.due, 0);
  assert.equal(recovery.fresh.key, held.key);
  assert.equal(recovery.fresh.generation, held.generation + 1);
  await assert.rejects(
    b.evaluate(
      (r) =>
        store.update(r, (current) => ({
          ...current,
          status: "auth",
          certainty: "not-executed",
          reason: "next-attempt-denied",
        })),
      recovery.fresh,
    ),
    /Cannot erase an earlier uncertain dispatch/,
  );
  assert.equal(await a.evaluate((r) => finish(r), held), undefined);
  assert.equal(await a.evaluate(() => store.forget("alice", "one")), false);
  const done = await b.evaluate(async (r) => {
    await finish(r);
    const receipt = (await store.get("alice", "one")).receipt;
    const due = (await store.due("alice", 1, 100)).map((r) => r.id);
    const successor = await store.head("alice", "parcel");
    if (successor.id !== "two") throw new Error("Missing promoted lane head");
    const removed = await store.forget("alice", "one");
    return { receipt, due, removed };
  }, recovery.fresh);
  assert.equal(done.receipt.metadata.revision, 18446744073709551615n);
  assert.equal(done.receipt.value, null);
  assert.deepEqual(done.due, ["two", "three"]);
  assert.equal(done.removed, true);
});

test("quotas and transaction aborts leave the last committed dispatch recoverable", async (t) => {
  const [page] = await pages(t, 1);
  const results = await page.evaluate(async () => {
    const out = {};
    async function abortPut(method, operation) {
      const fn = IDBObjectStore.prototype[method];
      IDBObjectStore.prototype[method] = function (...args) {
        const request = fn.apply(this, args);
        if (this.name === "records")
          request.addEventListener("success", () => this.transaction.abort());
        return request;
      };
      try {
        await operation();
        return false;
      } catch {
        return true;
      } finally {
        IDBObjectStore.prototype[method] = fn;
      }
    }
    out.enqueueAborted = await abortPut("add", () => store.enqueue(makeInput("new")));
    out.missing = (await store.get("alice", "new")) === undefined;
    const queued = await store.enqueue(makeInput("held"));
    const held = await claim(queued, 1000);
    out.receiptAborted = await abortPut("put", () => finish(held));
    const retry = await store.get("alice", "held");
    out.sameClaim =
      retry.generation === held.generation &&
      retry.key === held.key &&
      retry.certainty === "unknown";
    out.recovered = (await finish(retry)).status;
    try {
      await store.enqueue(
        makeInput("too-large", { argsJson: JSON.stringify("é".repeat(17 * 1024 * 1024)) }),
      );
    } catch (e) {
      out.limit = e.message;
    }
    out.missingHuge = (await store.get("alice", "too-large")) === undefined;
    try {
      await store.purge("alice", () => false);
    } catch (e) {
      out.session = e.message;
    }
    out.keptAfterFence = (await store.get("alice", "held")).status;
    return out;
  });
  assert.deepEqual(results, {
    enqueueAborted: true,
    missing: true,
    receiptAborted: true,
    sameClaim: true,
    recovered: "confirmed",
    limit: "Action journal limit reached",
    missingHuge: true,
    session: "Action session changed",
    keptAfterFence: "confirmed",
  });
});

test("unsupported envelopes are inspectable and cannot block unrelated lanes", async (t) => {
  const [page] = await pages(t, 1);
  const result = await page.evaluate(async () => {
    const first = await store.enqueue(makeInput("broken", { orderKey: "x" }));
    await store.enqueue(makeInput("later", { orderKey: "x" }));
    await store.enqueue(makeInput("independent"));
    await store.enqueue(makeInput("private", { scope: "karim" }));
    await journal((records) => {
      const req = records.get(["alice", "broken"]);
      req.onsuccess = () => {
        const e = req.result;
        e.data.version = 42;
        records.put(e);
      };
    });
    const [broken] = (await store.page("alice", { limit: 1 })).items;
    const runnable = (await store.due("alice", 1, 100)).map((x) => x.id);
    const altered = await claim(first, 123);
    const before = (await store.page("alice", { after: first.sequence })).items.map((r) => r.id);
    await store.setGate("alice", { reason: "backoff", nextAt: 222, failures: 4 });
    await store.purge("alice");
    const replacement = await store.enqueue(makeInput("broken", { orderKey: "x" }));
    const stale = await claim(first, 100);
    return {
      broken: [broken.status, broken.certainty, broken.reason, broken.alias, broken.argsJson],
      runnable,
      changed: !!altered,
      before,
      stale: !!stale,
      born: replacement.birth !== first.birth,
      gate: await store.gate("alice"),
      others: (await store.page("karim")).items.map((x) => x.id),
    };
  });
  assert.deepEqual(result, {
    broken: ["blocked", "unknown", "unreadable-envelope", "", "null"],
    runnable: ["independent"],
    changed: false,
    before: ["later", "independent"],
    stale: false,
    born: true,
    gate: undefined,
    others: ["private"],
  });
});

test("new journal schema closes old connections and denies old writers", async (t) => {
  const [a, b] = await pages(t, 2);
  await a.evaluate(() => store.enqueue(makeInput("original")));
  const upgraded = await b.evaluate(
    () =>
      new Promise((resolve, reject) => {
        const req = indexedDB.open("flower.offline-actions", 4);
        req.onupgradeneeded = () => req.result.createObjectStore("future");
        req.onblocked = () => reject(new Error("An old writer blocked the upgrade"));
        req.onerror = () => reject(req.error);
        req.onsuccess = () => {
          req.result.close();
          resolve(true);
        };
      }),
  );
  assert.equal(upgraded, true);
  await assert.rejects(
    a.evaluate(() => store.enqueue(makeInput("old writer"))),
    /Cannot open/,
  );
  const count = await b.evaluate(
    () =>
      new Promise((resolve) => {
        const req = indexedDB.open("flower.offline-actions", 4);
        req.onsuccess = () => {
          const db = req.result;
          const count = db.transaction("records").objectStore("records").count();
          count.onsuccess = () => {
            db.close();
            resolve(count.result);
          };
        };
      }),
  );
  assert.equal(count, 1);
});

test("record and page reads remain bounded as the journal grows", async (t) => {
  const [page] = await pages(t, 1);
  const counts = await page.evaluate(async () => {
    await Promise.all(Array.from({ length: 200 }, (_, i) => store.enqueue(makeInput(String(i)))));
    const originals = [];
    const reads = { records: 0, bindings: 0 };
    const limits = [];
    let unbounded = 0;
    for (const prototype of [IDBIndex.prototype, IDBObjectStore.prototype]) {
      for (const method of [
        "get",
        "getKey",
        "getAll",
        "getAllKeys",
        "openCursor",
        "openKeyCursor",
      ]) {
        const original = prototype[method];
        prototype[method] = function (...args) {
          const store = this.objectStore?.name ?? this.name;
          if (store === "bindings" || store === "records") {
            reads[store]++;
            if (method === "getAll" || method === "getAllKeys") {
              if (args[1] === undefined) unbounded++;
              else limits.push(args[1]);
            }
          }
          return original.apply(this, args);
        };
        originals.push(() => {
          prototype[method] = original;
        });
      }
    }
    try {
      await store.enqueue(makeInput("new", { intentId: "new-tag", orderKey: "parcel" }));
      const a = await store.page("alice", { limit: 7 });
      const b = await store.page("alice", { limit: 7, after: a.next });
      return { reads, limits, unbounded, ids: [a.items[0].id, b.items[0].id], next: b.next };
    } finally {
      for (const restore of originals) restore();
    }
  });
  assert.equal(counts.unbounded, 0);
  assert.deepEqual(counts.limits, [2, 8, 8, 8, 8]);
  assert.ok(counts.reads.records <= 5 && counts.reads.bindings <= 5);
  assert.deepEqual(counts.ids, ["0", "7"]);
  assert.equal(counts.next, 14);
});

test("explicit retirement of a nonexecuted refusal releases its lane", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const r = await store.enqueue(makeInput("one", { orderKey: "parcel" }));
    await store.enqueue(makeInput("two", { orderKey: "parcel" }));
    const sent = await claim(r, 100);
    const retire = (x) =>
      store.update(x, (current) => ({ ...current, status: "retired", reason: "operator-retired" }));
    let refused = false;
    try {
      await retire(sent);
    } catch {
      refused = true;
    }
    const blocked = await store.update(sent, (current) => ({
      ...current,
      status: "blocked",
      certainty: "not-executed",
      reason: "wrong_history",
    }));
    const held = (await store.due("alice", 1000, 10)).map((x) => x.id);
    const retired = await retire(blocked);
    const released = (await store.due("alice", 1000, 10)).map((x) => x.id);
    return {
      refused,
      held,
      released,
      final: retired.status,
      forgotten: await store.forget("alice", "one"),
    };
  });
  assert.deepEqual(x, {
    refused: true,
    held: [],
    released: ["two"],
    final: "retired",
    forgotten: true,
  });
});

test("intent IDs compare objects by members without rounding lost-precision wire numbers", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const gesture = {
      intentId: "tap",
      argsJson: '{"x":{"n":9007199254740993,"s":"n9007199254740993"},"other":2}',
    };
    const original = await store.enqueue(makeInput("one", gesture));
    const repeated = await store.enqueue(
      makeInput("two", {
        ...gesture,
        argsJson: '{"other":2,"x":{"s":"n9007199254740993","n":9007199254740993}}',
      }),
    );
    let conflicts = 0;
    for (const argsJson of [
      '{"other":2,"x":{"s":"n9007199254740993","n":9007199254740992}}',
      '{"other":2,"x":{"s":"n9007199254740993","n":"9007199254740993"}}',
    ]) {
      try {
        await store.enqueue(makeInput("three", { ...gesture, argsJson }));
      } catch (e) {
        if (e.message === "Action intent ID conflict") conflicts++;
      }
    }
    const distinct = await store.enqueue(
      makeInput("different-tap", { argsJson: gesture.argsJson }),
    );
    return {
      original: original.id,
      repeated: repeated.id,
      conflicts,
      distinct: distinct.id,
      wire: repeated.argsJson,
    };
  });
  assert.deepEqual(x, {
    original: "one",
    repeated: "one",
    conflicts: 2,
    distinct: "different-tap",
    wire: '{"x":{"n":9007199254740993,"s":"n9007199254740993"},"other":2}',
  });
});

test("Chromium disk quota rejects the local commit; restoring quota permits a new write", async (t) => {
  const [page] = await pages(t, 1);
  const cdp = await page.context().newCDPSession(page);
  const origin = new URL(page.url()).origin;
  await cdp.send("Storage.overrideQuotaForOrigin", { origin, quotaSize: 262144 });
  await page.evaluate(() => store.enqueue(makeInput("existing")));
  const failed = await page.evaluate(async () => {
    // Random characters resist the database's compression and stay under the SDK byte cap.
    const chars = [];
    for (let i = 0; i < 256; i++)
      chars.push(btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(32768)))));
    try {
      await store.enqueue(makeInput("denied", { argsJson: JSON.stringify(chars) }));
    } catch {
      return true;
    }
    return false;
  });
  assert.equal(failed, true);
  const rows = await page.evaluate(async () => (await store.page("alice")).items.map((x) => x.id));
  assert.deepEqual(rows, ["existing"]);
  await cdp.send("Storage.overrideQuotaForOrigin", { origin });
  assert.equal((await page.evaluate(() => store.enqueue(makeInput("restored")))).sequence, 2);
});

test("unavailable opening and aborted schema initialization both permit later recovery", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const original = IDBFactory.prototype.open;
    let openFailed = false,
      upgradeFailed = false;
    IDBFactory.prototype.open = () => {
      throw new DOMException("Test unavailable", "SecurityError");
    };
    try {
      await store.enqueue(makeInput("denied"));
    } catch {
      openFailed = true;
    }
    IDBFactory.prototype.open = function (...args) {
      const req = original.apply(this, args);
      req.addEventListener("upgradeneeded", () => req.transaction.abort());
      return req;
    };
    try {
      await store.enqueue(makeInput("upgrade"));
    } catch {
      upgradeFailed = true;
    }
    IDBFactory.prototype.open = original;
    const saved = await store.enqueue(makeInput("restored"));
    return {
      openFailed,
      upgradeFailed,
      sequence: saved.sequence,
      rows: (await store.page("alice")).items.map((x) => x.id),
    };
  });
  assert.deepEqual(x, { openFailed: true, upgradeFailed: true, sequence: 1, rows: ["restored"] });
});

test("a full per-scope allocation leaves room to cancel or claim its existing intents", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const { actionLimits } = await import("/sdk/action-store.js");
    await store.remember("alice", source);
    const a = await store.enqueue(makeInput("one"));
    const b = await store.enqueue(makeInput("two"));
    const allocated = await new Promise((resolve) => {
      const req = indexedDB.open("flower.offline-actions");
      req.onsuccess = () => {
        const db = req.result;
        const m = db.transaction("scopes").objectStore("scopes").get("alice");
        m.onsuccess = () => {
          db.close();
          resolve(m.result.bytes);
        };
      };
    });
    actionLimits.bytes = allocated;
    let full = false,
      oversized = false;
    try {
      await store.enqueue(makeInput("three"));
    } catch (e) {
      full = e.message === "Action journal limit reached";
    }
    const sent = await claim(a, 5000);
    try {
      await store.update(sent, (r) => ({
        ...r,
        status: "confirmed",
        certainty: "decided",
        receipt: {
          state: "confirmed",
          uncertain: false,
          reason: "server_receipt",
          metadata: { revision: 1n, position: 1n },
          value: "x".repeat(8192),
        },
      }));
    } catch (e) {
      oversized = e.message === "Action journal limit reached";
    }
    const stillSent = await store.get("alice", "one");
    const cancelled = await store.update(b, (r) => ({
      ...r,
      status: "cancelled",
      reason: "cancelled_locally",
    }));
    const freed = await store.forget("alice", "two");
    return {
      full,
      oversized,
      sent: sent.key === stillSent.key && stillSent.generation === sent.generation,
      cancelled: cancelled.status,
      freed,
    };
  });
  assert.deepEqual(x, {
    full: true,
    oversized: true,
    sent: true,
    cancelled: "cancelled",
    freed: true,
  });
});

test("competing tabs share four dispatch slots and recover expired owners without a scan", async (t) => {
  const tabs = await pages(t, 3);
  const rows = await tabs[0].evaluate(async () => {
    const rows = [];
    for (let i = 0; i < 6; i++) rows.push(await store.enqueue(makeInput(String(i))));
    return rows;
  });
  const until = Date.now() + 60_000;
  const claims = await Promise.all(
    rows.map((row, i) =>
      tabs[i % tabs.length].evaluate(({ row, until }) => claim(row, until), { row, until }),
    ),
  );
  const live = claims.filter(Boolean);
  assert.equal(live.length, 4);
  const waiting = rows.filter((_, i) => !claims[i]);
  await tabs[0].evaluate((r) => finish(r), live[0]);
  const replacement = await tabs[2].evaluate(({ row, until }) => claim(row, until), {
    row: waiting[0],
    until,
  });
  assert.equal(replacement.status, "sending");
  assert.equal(
    await tabs[2].evaluate(({ row, until }) => claim(row, until), { row: waiting[1], until }),
    undefined,
  );
  const afterExpiry = await tabs[1].evaluate(
    async ({ row, until }) => {
      const now = Date.now;
      Date.now = () => until + 1;
      try {
        return await claim(row, until + 1000);
      } finally {
        Date.now = now;
      }
    },
    { row: waiting[1], until },
  );
  assert.equal(afterExpiry.status, "sending");
  // Expiration only made a slot available. Every suspended owner still carries
  // its previously claimed key and the committed uncertainty marker.
  const held = await tabs[0].evaluate(({ scope, id }) => store.get(scope, id), live[1]);
  assert.equal(held.certainty, "unknown");
  assert.equal(held.key, live[1].key);
});

test("late gate clears and shorter failures cannot replace newer persisted advice", async (t) => {
  const [a, b] = await pages(t, 2);
  const now = Date.now();
  const candidate = await a.evaluate(() =>
    store.enqueue(makeInput("late-claim", { scope: "scope" })),
  );
  const first = { reason: "authorization_wait", nextAt: now + 50_000, failures: 1 };
  const hard = { reason: "retry_after", nextAt: now + 100_000, failures: 2 };
  await a.evaluate((g) => store.setGate("scope", g), first);
  const read = await a.evaluate(() => store.gate("scope"));
  await b.evaluate((g) => store.setGate("scope", g), hard);
  await a.evaluate((g) => store.setGate("scope", undefined, undefined, g), read);
  await a.evaluate((g) => store.setGate("scope", g), first);
  assert.deepEqual(await a.evaluate(() => store.gate("scope")), hard);
  assert.equal(await a.evaluate((row) => claim(row, Date.now() + 8000), candidate), undefined);
  const longer = { reason: "authorization_wait", nextAt: now + 150_000, failures: 3 };
  await a.evaluate((g) => store.setGate("scope", g), longer);
  const retained = await b.evaluate(() => store.gate("scope"));
  assert.deepEqual(retained, { ...longer, retryAfterUntil: hard.nextAt });
  await b.evaluate((g) => store.setGate("scope", undefined, undefined, g), retained);
  assert.deepEqual(await b.evaluate(() => store.gate("scope")), {
    ...hard,
    failures: longer.failures,
  });
  // Another response with a short hard floor can also arrive under an existing
  // longer auth hold. Rotating credentials preserves this floor in either order.
  await b.evaluate((g) => store.setGate("scope", g), longer);
  const extended = { ...hard, nextAt: hard.nextAt + 1000 };
  await b.evaluate((g) => store.setGate("scope", g), extended);
  const mixed = await b.evaluate(() => store.gate("scope"));
  assert.equal(mixed.retryAfterUntil, extended.nextAt);
  await b.evaluate((g) => store.setGate("scope", undefined, undefined, g), mixed);
  await a.evaluate(async (until) => {
    const now = Date.now;
    Date.now = () => until + 1;
    try {
      const current = await store.gate("scope");
      await store.setGate("scope", undefined, undefined, current);
    } finally {
      Date.now = now;
    }
  }, extended.nextAt);
  assert.equal(await b.evaluate(() => store.gate("scope")), undefined);
  assert.equal(
    (await a.evaluate((row) => claim(row, Date.now() + 8000), candidate)).status,
    "sending",
  );
});

test("late identity probes cannot restore a purged scope or rewind its learned history", async (t) => {
  const [a, b] = await pages(t, 2);
  const old = await a.evaluate(() => store.probeScope("alice"));
  await b.evaluate(() => store.purge("alice"));
  const stale = await a.evaluate(async (probe) => {
    const saved = await store.remember("alice", source, undefined, probe);
    await store.setGate(
      "alice",
      { reason: "authorization_wait", nextAt: Date.now() + 1000, failures: 1 },
      undefined,
      undefined,
      probe.generation,
    );
    const { gate, identity } = await store.probeScope("alice");
    return { saved, gate, identity };
  }, old);
  assert.deepEqual(stale, { saved: false, gate: undefined, identity: undefined });
  const fresh = await b.evaluate(() => store.probeScope("alice"));
  assert.notEqual(fresh.generation, old.generation);
  const same = await b.evaluate((p) => store.remember("alice", source, undefined, p), fresh);
  assert.equal(same, true);
  assert.equal(
    await a.evaluate(
      (p) => store.remember("alice", { ...source, epoch: "1" }, undefined, p),
      fresh,
    ),
    false,
  );
  assert.equal(
    await a.evaluate(
      (p) => store.remember("alice", { ...source, incarnation: "eeeeeeeeeeeeeeee" }, undefined, p),
      fresh,
    ),
    false,
  );
});

test("a claimed but unsent dispatch keeps its key and can still be cancelled", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const r = await store.enqueue(makeInput("one"));
    const held = await claim(r, Date.now() + 8000);
    const unsent = await store.update(held, (row) => ({
      ...row,
      status: "auth",
      reason: "credentials_unavailable",
      certainty: "never-sent",
      attempts: 0,
    }));
    const cancelled = await store.update(unsent, (row) => ({
      ...row,
      status: "cancelled",
      reason: "cancelled_locally",
    }));
    return {
      status: cancelled.status,
      keyKept: held.key === cancelled.key,
      certainty: cancelled.certainty,
    };
  });
  assert.deepEqual(x, { status: "cancelled", keyKept: true, certainty: "never-sent" });
});

test("an aborted settlement releases neither its dispatch nor its Retry-After transaction", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const one = await store.enqueue(makeInput("one"));
    const two = await store.enqueue(makeInput("two"));
    const held = await claim(one, Date.now() + 8000);
    const hold = { reason: "retry_after", nextAt: Date.now() + 60000, failures: 1 };
    const settle = () =>
      store.update(
        held,
        (row) => ({
          ...row,
          status: "retry",
          certainty: "unknown",
          reason: "network_failure",
          nextAt: hold.nextAt,
        }),
        undefined,
        hold,
      );
    const put = IDBObjectStore.prototype.put;
    IDBObjectStore.prototype.put = function (...args) {
      const req = put.apply(this, args);
      if (this.name === "scopes") req.addEventListener("success", () => this.transaction.abort());
      return req;
    };
    let failed = false;
    try {
      await settle();
    } catch {
      failed = true;
    } finally {
      IDBObjectStore.prototype.put = put;
    }
    const before = [(await store.get("alice", "one")).status, await store.gate("alice")];
    await settle();
    const after = [(await store.get("alice", "one")).status, (await store.gate("alice")).reason];
    return { failed, before, after, blocked: !(await claim(two, Date.now() + 8000)) };
  });
  assert.deepEqual(x, {
    failed: true,
    before: ["sending", undefined],
    after: ["retry", "retry_after"],
    blocked: true,
  });
});

test("corrupt scheduling and reservation headers expose an opaque suspended action", async (t) => {
  const [page] = await pages(t, 1);
  const states = await page.evaluate(async () => {
    for (const id of ["lost", "early", "accounting"]) {
      await store.enqueue(makeInput(id, { orderKey: id }));
    }
    await journal((records) => {
      for (const id of ["lost", "early", "accounting"]) {
        const req = records.get(["alice", id]);
        req.onsuccess = () => {
          const e = req.result;
          if (id === "lost") delete e.due;
          else if (id === "early") e.due = 1;
          else e.reserved = Number.NaN;
          records.put(e);
        };
      }
    });
    const ready = await store.due("alice", Date.now(), 10);
    const rows = (await store.page("alice")).items;
    return { ready: ready.length, rows: rows.map((r) => [r.status, r.reason, r.alias]) };
  });
  assert.deepEqual(states, {
    ready: 0,
    rows: Array.from({ length: 3 }, () => ["blocked", "unreadable-envelope", ""]),
  });
});

test("auth renewal can page past unreadable records", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    for (const id of ["damaged", "later"]) {
      const r = await store.enqueue(makeInput(id));
      await store.update(r, (row) => ({
        ...row,
        status: "auth",
        reason: "credentials_unavailable",
        nextAt: Date.now() + 60000,
      }));
    }
    await journal((records) => {
      const req = records.get(["alice", "damaged"]);
      req.onsuccess = () => {
        const e = req.result;
        e.data.version = 42;
        records.put(e);
      };
    });
    const first = await store.authPage("alice", 1);
    const second = await store.authPage("alice", 1, first.next);
    return {
      first: first.items.map((r) => r.id),
      cursor: first.next,
      second: second.items.map((r) => r.id),
    };
  });
  assert.deepEqual(x, { first: [], cursor: 1, second: ["later"] });
});

test("upgrading a v1 sender fences the old writer and retains its exact uncertain command", async (t) => {
  const [a, b] = await pages(t, 2);
  const old = await a.evaluate(async () => {
    const r = {
      ...makeInput("legacy", { orderKey: "parcel" }),
      version: 1,
      birth: "v1",
      sequence: 1,
      generation: 2,
      source,
      key: `f1:${source.incarnation}:${source.epoch}:${"1".repeat(64)}`,
      attempts: 1,
      nextAt: 50,
      uncertainBeforeSend: false,
      status: "sending",
      certainty: "unknown",
      reason: "dispatch_claimed",
    };
    const bytes = new TextEncoder().encode(JSON.stringify(r));
    let hash = 0x811c9dc5;
    for (const byte of bytes) hash = Math.imul(hash ^ byte, 0x01000193);
    const db = await new Promise((ok, no) => {
      const req = indexedDB.open("flower.offline-actions", 1);
      req.onupgradeneeded = () => {
        const records = req.result.createObjectStore("records", { keyPath: ["scope", "id"] });
        records.createIndex("page", ["scope", "sequence"], { unique: true });
        records.createIndex("intent", ["scope", "intentId"], { unique: true });
        records.createIndex("lane", ["scope", "lane", "sequence"]);
        records.createIndex("status", ["scope", "data.status", "sequence"]);
        records.createIndex("due", ["scope", "due", "sequence"]);
        req.result.createObjectStore("scopes");
      };
      req.onsuccess = () => ok(req.result);
      req.onerror = () => no(req.error);
    });
    db.onversionchange = () => {
      window.oldWriterRetired = true;
      db.close();
    };
    const tx = db.transaction(["records", "scopes"], "readwrite");
    tx.objectStore("records").put({
      scope: r.scope,
      id: r.id,
      sequence: 1,
      lane: r.orderKey,
      due: r.nextAt,
      data: r,
      checksum: hash >>> 0,
      bytes: bytes.length,
      reserved: bytes.length + 1024,
    });
    tx.objectStore("scopes").put(
      { count: 1, last: 1, bytes: bytes.length + 1024, identity: source },
      r.scope,
    );
    await new Promise((ok, no) => {
      tx.oncomplete = ok;
      tx.onabort = () => no(tx.error);
    });
    return r;
  });
  const result = await b.evaluate(async (old) => {
    const set = window.setTimeout;
    const clear = window.clearTimeout;
    const cursor = IDBObjectStore.prototype.openCursor;
    const opening = new Set();
    let timersDuringMigration;
    window.setTimeout = (fn, delay, ...args) => {
      const id = set(fn, delay, ...args);
      if (delay === 5000) opening.add(id);
      return id;
    };
    window.clearTimeout = (id) => {
      opening.delete(id);
      clear(id);
    };
    IDBObjectStore.prototype.openCursor = function (...args) {
      if (this.name === "records" && this.transaction.mode === "versionchange")
        timersDuringMigration = opening.size;
      return cursor.apply(this, args);
    };
    let restored;
    try {
      restored = await store.get(old.scope, old.id);
    } finally {
      window.setTimeout = set;
      window.clearTimeout = clear;
      IDBObjectStore.prototype.openCursor = cursor;
    }
    const replay = await claim(restored, Date.now() + 8000);
    return {
      restored,
      timersDuringMigration,
      generation: replay.generation,
      key: replay.key,
      late: !!(await finish(restored)),
    };
  }, old);
  assert.deepEqual(result, {
    restored: old,
    timersDuringMigration: 0,
    generation: 3,
    key: old.key,
    late: false,
  });
  assert.equal(await a.evaluate(() => window.oldWriterRetired), true);
  assert.equal(
    await a.evaluate(
      () =>
        new Promise((resolve) => {
          const req = indexedDB.open("flower.offline-actions", 1);
          req.onerror = () => resolve(req.error.name);
          req.onsuccess = () => {
            req.result.close();
            resolve("opened");
          };
        }),
    ),
    "VersionError",
  );
});

test("losing an intent, lane or page index cannot create another command or release its parcel", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const options = { intentId: "gesture", orderKey: "parcel" };
    const r = await store.enqueue(makeInput("uncertain", options));
    const sent = await claim(r, Date.now() + 1000);
    await store.update(sent, (row) => ({
      ...row,
      status: "verify",
      certainty: "unknown",
      reason: "epoch_retired",
    }));
    await journal((records) => {
      const req = records.get(["alice", "uncertain"]);
      req.onsuccess = () => {
        const e = req.result;
        delete e.lane;
        delete e.intentId;
        delete e.sequence;
        records.put(e);
      };
    });
    let conflict = false;
    try {
      await store.enqueue(makeInput("fresh-key", options));
    } catch (e) {
      conflict = e.message === "Action intent ID conflict";
    }
    await store.enqueue(makeInput("next", { orderKey: "parcel" }));
    await store.enqueue(makeInput("independent", { orderKey: "another-parcel" }));
    const due = (await store.due("alice", Date.now() + 5000, 10)).map((x) => x.id);
    const head = await store.head("alice", "parcel");
    const page = await store.page("alice", { limit: 1 });
    return {
      conflict,
      due,
      head: [head.id, head.reason],
      damaged: [page.items[0].id, page.items[0].reason],
      next: page.next,
    };
  });
  assert.deepEqual(x, {
    conflict: true,
    due: ["independent"],
    head: ["uncertain", "unreadable-envelope"],
    damaged: ["uncertain", "unreadable-envelope"],
    next: 1,
  });
});

test("page cursors keep an uncertain action visible after either copy of its page address is lost", async (t) => {
  const [page] = await pages(t, 1);
  const results = await page.evaluate(async () => {
    await store.enqueue(makeInput("first"));
    const saved = await store.enqueue(makeInput("uncertain"));
    const sent = await claim(saved, Date.now() + 8000);
    await store.enqueue(makeInput("damaged"));
    await store.enqueue(makeInput("last"));
    await journal((bindings) => {
      bindings.delete(["alice", "page", saved.sequence, saved.id]);
    }, "bindings");
    await journal((records) => {
      const req = records.get(["alice", "damaged"]);
      req.onsuccess = () => {
        const e = req.result;
        delete e.sequence;
        records.put(e);
      };
    });
    const pages = [];
    let after;
    do {
      const result = await store.page("alice", { limit: 1, after });
      pages.push(
        result.items.map((row) => [row.id, row.sequence, row.certainty, row.key === sent.key]),
      );
      after = result.next;
    } while (after !== undefined);
    return pages;
  });
  assert.deepEqual(results, [
    [["first", 1, "never-sent", false]],
    [["uncertain", 2, "unknown", true]],
    [["damaged", 3, "unknown", false]],
    [["last", 4, "never-sent", false]],
  ]);
});

test("a full page of inconsistent heads cannot starve independent due work", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    for (let i = 0; i < 17; i++) await store.enqueue(makeInput(String(i), { orderKey: String(i) }));
    await journal((bindings) => {
      for (let i = 0; i < 16; i++)
        bindings.put(1, ["alice", "lane", String(i), 0, "missing-owner"]);
    }, "bindings");
    const first = await store.due("alice", Date.now(), 16);
    const results = await Promise.all(first.map((r) => claim(r, Date.now() + 8000)));
    const remaining = await store.due("alice", Date.now(), 16);
    return {
      denied: results.every((x) => x === undefined),
      next: remaining.map((x) => x.id),
      damaged: (await store.get("alice", "0")).reason,
    };
  });
  assert.deepEqual(x, { denied: true, next: ["16"], damaged: "unreadable-envelope" });
});

test("numeric quota and dispatch metadata cannot silently drift after a commit", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    await store.enqueue(makeInput("one"));
    await journal((scopes) => {
      const req = scopes.get("alice");
      req.onsuccess = () => {
        const m = req.result;
        m.count = 0;
        m.bytes = 0;
        scopes.put(m, "alice");
      };
    }, "scopes");
    let denied = false;
    try {
      await store.enqueue(makeInput("two"));
    } catch (e) {
      denied = /Invalid action journal accounting/.test(e.message);
    }
    const preserved = (await store.page("alice")).items.map((x) => x.id);
    await store.purge("alice");
    return { denied, preserved, after: (await store.enqueue(makeInput("fresh"))).sequence };
  });
  assert.deepEqual(x, { denied: true, preserved: ["one"], after: 1 });
});

test("v2 migration preserves conflicting reservations and isolates a legacy row with no sequence", async (t) => {
  const [page] = await pages(t, 1);
  const result = await page.evaluate(async () => {
    await new Promise((ok, no) => {
      const req = indexedDB.open("flower.offline-actions", 2);
      req.onupgradeneeded = () => {
        const records = req.result.createObjectStore("records", { keyPath: ["scope", "id"] });
        records.createIndex("page", ["scope", "sequence"], { unique: true });
        records.createIndex("intent", ["scope", "intentId"], { unique: true });
        records.createIndex("lane", ["scope", "lane", "sequence"]);
        records.createIndex("status", ["scope", "data.status", "sequence"]);
        records.createIndex("due", ["scope", "due", "sequence"]);
        const scopes = req.result.createObjectStore("scopes");
        records.put({
          scope: "alice",
          id: "damaged",
          lane: "outer-lane",
          intentId: "outer-tag",
          bytes: 1,
          data: { intentId: "inner-tag", orderKey: "inner-lane" },
        });
        scopes.put({ count: 1, bytes: 1, last: 7 }, "alice");
        records.put({ scope: "no-evidence", id: "opaque", bytes: 1 });
        scopes.put({ count: 1, bytes: 1, last: 1 }, "no-evidence");
        records.put({ scope: "bad-totals", id: "opaque", bytes: 1, sequence: 1 });
        scopes.put({ count: 0, bytes: 0, last: 0 }, "bad-totals");
      };
      req.onsuccess = () => {
        req.result.close();
        ok();
      };
      req.onerror = () => no(req.error);
    });
    const first = (await store.page("alice")).items[0];
    const conflicts = [];
    for (const tag of ["outer-tag", "inner-tag"]) {
      try {
        await store.enqueue(makeInput(tag, { intentId: tag }));
      } catch (e) {
        conflicts.push(e.message);
      }
    }
    for (const lane of ["outer-lane", "inner-lane", "independent"])
      await store.enqueue(makeInput(lane, { orderKey: lane }));
    let frozen = false,
      badTotals = false;
    try {
      await store.enqueue(makeInput("replacement", { scope: "no-evidence" }));
    } catch (e) {
      frozen = /Unrecoverable action bindings/.test(e.message);
    }
    try {
      await store.enqueue(makeInput("replacement", { scope: "bad-totals" }));
    } catch (e) {
      badTotals = /Invalid action journal/.test(e.message);
    }
    const unknown = (await store.page("no-evidence")).items[0];
    await store.purge("no-evidence");
    const restored = await store.enqueue(makeInput("fresh", { scope: "no-evidence" }));
    return {
      first: [first.id, first.sequence, first.reason],
      conflicts,
      due: (await store.due("alice", Date.now(), 10)).map((x) => x.id),
      frozen,
      badTotals,
      unknown: unknown.reason,
      restored: restored.id,
    };
  });
  assert.deepEqual(result, {
    first: ["damaged", 8, "unreadable-envelope"],
    conflicts: ["Action intent ID conflict", "Action intent ID conflict"],
    due: ["independent"],
    frozen: true,
    badTotals: true,
    unknown: "unreadable-envelope",
    restored: "fresh",
  });
});
