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
      due: (await store.due("alice", "1", 1000, 10)).map((r) => r.id),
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
    const [first, empty, third] = await store.heads("alice", ["parcel", "missing", "elsewhere"]);
    if (empty !== undefined || third.id !== "three") throw new Error("Lane order changed");
    if (first.status !== "sending" || first.id !== "one")
      throw new Error("Missing sending lane head");
    const before = (await store.due("alice", "1", 1999, 10)).map((r) => r.id);
    const expired = (await store.due("alice", "1", 2000, 10)).find((r) => r.id === "one");
    const fresh = await claim(expired, 3000);
    const due = await store.nextDue("alice", "1");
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
    const due = (await store.due("alice", "1", 1, 100)).map((r) => r.id);
    const [successor] = await store.heads("alice", ["parcel"]);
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
    const runnable = (await store.due("alice", "1", 1, 100)).map((x) => x.id);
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

test("an unsupported journal layout is left untouched", async (t) => {
  const [page] = await pages(t, 1);
  const inspect = () =>
    new Promise((resolve, reject) => {
      const req = indexedDB.open("flower.offline-actions");
      req.onupgradeneeded = () => req.result.createObjectStore("other").add("pending", "id");
      req.onerror = () => reject(req.error);
      req.onsuccess = () => {
        const db = req.result;
        const row = db.transaction("other").objectStore("other").get("id");
        row.onsuccess = () => resolve([db.version, row.result]);
        row.onerror = () => reject(row.error);
        db.close();
      };
    });
  assert.deepEqual(await page.evaluate(inspect), [1, "pending"]);
  await assert.rejects(
    page.evaluate(() => store.enqueue(makeInput("new"))),
    /Cannot open/,
  );
  assert.deepEqual(await page.evaluate(inspect), [1, "pending"]);
});

for (const previous of [5, 6, 7]) {
  test(`projection storage preserves views and commands from v${previous}`, async (t) => {
    const [page] = await pages(t, 1);
    const saved = await page.evaluate(async (version) => {
      const read = (req) =>
        new Promise((resolve, reject) => {
          req.onsuccess = () => resolve(req.result);
          req.onerror = () => reject(req.error);
        });
      const name = "flower.offline-actions";
      const open = indexedDB.open(name, version);
      const key = ["alice", "route"];
      open.onupgradeneeded = () => {
        const db = open.result;
        db.createObjectStore("scopes");
        db.createObjectStore("bindings");
        const records = db.createObjectStore("records", { keyPath: ["scope", "id"] });
        records.createIndex("due", ["scope", "data.contract", "due", "sequence"]);
        records.put({
          scope: "alice",
          id: "pending",
          data: version === 7 ? { expectedEntityVersion: "original" } : {},
        });
        db.createObjectStore("guards").put("1-2-3-4:7", "latest");
        const leases = db.createObjectStore("leases");
        const views = db.createObjectStore("views");
        views.createIndex("confirmations", "confirmedAt");
        if (version === 6) {
          leases.createIndex("staging", "staging.started");
          views.createIndex("projectionScope", "projectionScope");
          db.createObjectStore("viewParts").put("saved block", key);
        }
        leases.put({ generation: "active", staging: { started: 1 } }, key);
        views.put({ confirmedAt: 12, projectionScope: "alice" }, key);
      };
      (await read(open)).close();
      const { openOfflineDatabase } = await import("/sdk/offline-database.js");
      const guarded = "checkedEntityVersion" in (await import("/sdk/json.js"));
      if (version === 7 && !guarded) {
        // A projection-only worker must not submit an edit without its guard.
        await openOfflineDatabase(true).then(
          () => {
            throw new Error("opened a newer journal");
          },
          () => {},
        );
        const db = await read(indexedDB.open(name));
        const row = await read(
          db.transaction("records").objectStore("records").get(["alice", "pending"]),
        );
        return [db.version, row.data.expectedEntityVersion];
      }
      const db = await openOfflineDatabase(true);
      if (db.version !== (guarded ? 8 : 6)) throw new Error("incorrect journal version");
      if (db.version > version) {
        await read(indexedDB.open(name, version)).then(
          () => {
            throw new Error("old writer reopened");
          },
          (error) => {
            if (error.name !== "VersionError") throw error;
          },
        );
      }
      const tx = db.transaction(["views", "leases", "guards", "records", "viewParts"]);
      return Promise.all([
        db.version,
        read(tx.objectStore("records").get(["alice", "pending"])),
        read(tx.objectStore("guards").get("latest")),
        read(tx.objectStore("leases").index("staging").get(1)),
        read(tx.objectStore("views").index("projectionScope").get("alice")),
        read(tx.objectStore("views").index("confirmations").count(12)),
        read(tx.objectStore("viewParts").get(key)),
      ]);
    }, previous);
    const version = saved.shift();
    if (version === 7) {
      assert.equal(previous, 7);
      assert.deepEqual(saved, ["original"]);
      return;
    }
    assert.deepEqual(saved, [
      {
        scope: "alice",
        id: "pending",
        data: previous === 7 ? { expectedEntityVersion: "original" } : {},
      },
      "1-2-3-4:7",
      { generation: "active", staging: { started: 1 } },
      { confirmedAt: 12, projectionScope: "alice" },
      1,
      previous === 6 ? "saved block" : undefined,
    ]);
  });
}

test("new journal schema closes old connections and denies old writers", async (t) => {
  const [a, b] = await pages(t, 2);
  await a.evaluate(() => store.enqueue(makeInput("original")));
  const upgraded = await b.evaluate(
    () =>
      new Promise((resolve, reject) => {
        const req = indexedDB.open("flower.offline-actions", 9);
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
        const req = indexedDB.open("flower.offline-actions", 9);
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
    const held = (await store.due("alice", "1", 1000, 10)).map((x) => x.id);
    const retired = await retire(blocked);
    const released = (await store.due("alice", "1", 1000, 10)).map((x) => x.id);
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

test("a full journal saves large receipts and releases the lane without resending", async (t) => {
  const [page] = await pages(t, 1);
  const result = await page.evaluate(async () => {
    const { actionLimits, ActionJournalFull } = await import("/sdk/action-store.js");
    const { createActionQueue } = await import("/sdk/actions.js");
    const calls = [];
    const payload = "x".repeat(8192);
    function open() {
      const queue = createActionQueue({
        endpoint: location.origin,
        db: "db",
        module: "app",
        contract: "1",
        session: () => ({ account: "alice", credentials: "token" }),
        fetch: async (url, init) => {
          if (url.pathname === "/v1/retry")
            return Response.json({
              initialized: true,
              incarnation: source.incarnation,
              epoch: 1,
              min_epoch: 0,
              epoch_ms: null,
            });
          const { seq } = JSON.parse(init.body).args;
          calls.push(seq);
          return Response.json({ ok: true, revision: seq, position: seq, value: payload });
        },
      });
      queue.pause();
      return queue;
    }
    let queue = open();
    const enqueue = (seq) => queue.enqueue("mark", { seq }, { orderKey: "parcel" });
    const first = await enqueue(1);
    const second = await enqueue(2);
    const third = await enqueue(3);
    await journal((scopes) => {
      const read = scopes.getAll();
      read.onsuccess = () => {
        actionLimits.bytes = read.result[0].bytes;
      };
    }, "scopes");
    async function full() {
      try {
        await enqueue(4);
        return false;
      } catch (e) {
        if (!(e instanceof ActionJournalFull)) throw e;
        return true;
      }
    }
    const atLimit = await full();
    await queue.resume();
    queue.pause();
    await queue.cancel("mark", third.id);
    await queue.forget("mark", third.id);
    queue.lock();
    // Reopen after the first claim would have expired.
    const now = Date.now() + 60_000;
    Date.now = () => now;
    queue = open();
    await queue.resume();
    queue.pause();
    const saved = [];
    const charged = await full();
    for (const row of [first, second]) {
      const action = await queue.get("mark", row.id);
      saved.push([action.status, action.attempts, action.receipt?.value === payload]);
      await queue.forget("mark", row.id);
    }
    const fresh = await enqueue(4);
    queue.lock();
    return { atLimit, calls, saved, charged, fresh: fresh.status };
  });
  assert.deepEqual(result, {
    atLimit: true,
    calls: [1, 2],
    saved: Array(2).fill(["confirmed", 1, true]),
    charged: true,
    fresh: "queued",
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
      store.update(held, (row, wait) => {
        wait(hold);
        return {
          ...row,
          status: "retry",
          certainty: "unknown",
          reason: "network_failure",
          nextAt: hold.nextAt,
        };
      });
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
    const ids = ["lost", "early", "accounting", "missing-header"];
    for (const id of ids) {
      await store.enqueue(makeInput(id, { orderKey: id }));
    }
    await journal((records) => {
      for (const id of ids) {
        const req = records.get(["alice", id]);
        req.onsuccess = () => {
          const e = req.result;
          if (id === "lost") delete e.due;
          else if (id === "early") e.due = 1;
          else if (id === "missing-header") delete e.header;
          else e.reserved = Number.NaN;
          records.put(e);
        };
      }
    });
    const ready = await store.due("alice", "1", Date.now(), 10);
    const rows = (await store.page("alice")).items;
    return { ready: ready.length, rows: rows.map((r) => [r.status, r.reason, r.alias]) };
  });
  assert.deepEqual(states, {
    ready: 0,
    rows: Array.from({ length: 4 }, () => ["blocked", "unreadable-envelope", ""]),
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

test("an expired dispatch holds its lane across contracts until resolved", async (t) => {
  const [a, b] = await pages(t, 2);
  const old = await a.evaluate(async () =>
    claim(await store.enqueue(makeInput("first", { orderKey: "parcel" })), 1000),
  );
  const result = await b.evaluate(async (old) => {
    await store.enqueue(makeInput("next", { orderKey: old.orderKey, contract: "2" }));
    const before = await store.nextDue(old.scope, "2");
    const due = await store.due(old.scope, old.contract, old.nextAt, 1);
    await finish(due[0]);
    return {
      before,
      due,
      after: (await store.due(old.scope, "2", Date.now(), 1)).map((r) => r.id),
    };
  }, old);
  assert.deepEqual(result, { before: undefined, due: [old], after: ["next"] });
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
    const due = (await store.due("alice", "1", Date.now() + 5000, 10)).map((x) => x.id);
    const [head] = await store.heads("alice", ["parcel"]);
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

test("sparse routes read only the outstanding lane heads and retain damaged reservations", async (t) => {
  const [page] = await pages(t, 1);
  const result = await page.evaluate(async () => {
    const add = (id, orderKey) => store.enqueue(makeInput(id, { orderKey }));
    await add("first", "a");
    await add("later", "a");
    await add("prefix", "a\0");
    await add("unrelated", "parcel-10-extra");
    await add("end", "z");
    await add("lost-index", "b");
    await add("successor", "b");
    const damaged = await add("lost-binding", "c");
    await journal((records) => {
      const request = records.get(["alice", "lost-index"]);
      request.onsuccess = () => {
        delete request.result.lane;
        records.put(request.result);
      };
    });
    await journal(
      (bindings) => bindings.delete(["alice", "lane", "c", damaged.sequence, damaged.id]),
      "bindings",
    );

    // Bound the number of reads without relying on browser timings.
    let reads = 0;
    const payloads = [];
    for (const prototype of [IDBObjectStore.prototype, IDBIndex.prototype]) {
      for (const method of ["get", "getKey", "openKeyCursor"]) {
        const run = prototype[method];
        prototype[method] = function (...args) {
          const request = run.apply(this, args);
          request.addEventListener("success", () => reads++);
          if (method === "get" && this.name === "records") payloads.push(args[0][1]);
          return request;
        };
      }
    }
    const keys = ["z", "a\0", "b", "c", "a", "a"];
    const missing = Array.from({ length: 10_000 }, (_, i) => `parcel-${i}`);
    const rows = await store.heads("alice", [...keys, ...missing], 1);
    return {
      reads,
      payloads: payloads.sort(),
      heads: rows.slice(0, keys.length).map((r) => [r.id, r.status]),
      extra: rows.slice(keys.length).some(Boolean),
    };
  });
  assert.ok(result.reads < 30, `Sparse route needed ${result.reads} journal reads`);
  assert.deepEqual(result.payloads, ["end", "first", "prefix"]);
  assert.deepEqual(result.heads, [
    ["end", "queued"],
    ["prefix", "queued"],
    ["lost-index", "blocked"],
    ["lost-binding", "blocked"],
    ["first", "queued"],
    ["first", "queued"],
  ]);
  assert.equal(result.extra, false);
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
    const first = await store.due("alice", "1", Date.now(), 16);
    const results = await Promise.all(first.map((r) => claim(r, Date.now() + 8000)));
    const remaining = await store.due("alice", "1", Date.now(), 16);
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

test("the v4 journal and v1 views survive interruptions during migration and cleanup", async (t) => {
  const [a, b] = await pages(t, 2);
  const { claimBefore, lease, entry, fence } = await a.evaluate(async () => {
    const read = (req) =>
      new Promise((resolve, reject) => {
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
    // Start from real dispatch bytes so the outstanding request ID and lane
    // must survive the upgrade without any decoding or replacement.
    const claimBefore = await claim(
      await store.enqueue(makeInput("one", { orderKey: "parcel" })),
      1000,
    );
    const journal = "flower.offline-actions";
    const current = await read(indexedDB.open(journal));
    const tables = ["scopes", "bindings", "records"];
    const tx = current.transaction(tables);
    const old = await Promise.all(
      tables.map(async (name) => {
        const table = tx.objectStore(name);
        const [keys, values] = await Promise.all([read(table.getAllKeys()), read(table.getAll())]);
        return { name, keys, values };
      }),
    );
    current.close();
    await read(indexedDB.deleteDatabase(journal));
    const open = indexedDB.open(journal, 4);
    open.onupgradeneeded = () => {
      for (const { name, keys, values } of old) {
        if (name === "records") {
          const records = open.result.createObjectStore(name, { keyPath: ["scope", "id"] });
          records.createIndex("page", ["scope", "sequence"], { unique: true });
          records.createIndex("intent", ["scope", "intentId"], { unique: true });
          records.createIndex("lane", ["scope", "lane", "sequence"]);
          records.createIndex("status", ["scope", "data.status", "sequence"]);
          records.createIndex("due", ["scope", "data.contract", "due", "sequence"]);
          for (const value of values) records.put(value);
        } else {
          const table = open.result.createObjectStore(name);
          for (const [i, key] of keys.entries()) table.put(values[i], key);
        }
      }
    };
    (await read(open)).close();

    const views = indexedDB.open("flower.offline-views", 1);
    const lease = { scope: "alice", key: "route", generation: "generation" };
    const key = [lease.scope, lease.key];
    const history = { group: "routes", incarnation: "4" };
    const revision = 18446744073709551615n;
    const entry = {
      snapshot: { history, revision, value: ["parcel"], reset: true },
      confirmedAt: 12,
    };
    const fence = "1-2-3-4:7";
    views.onupgradeneeded = () => {
      const db = views.result;
      const guards = db.createObjectStore("guards");
      guards.put(fence, "latest");
      guards.put(fence, "unpublished");
      db.createObjectStore("leases").put({ generation: lease.generation, history, revision }, key);
      const cache = db.createObjectStore("views");
      cache.createIndex("confirmations", "confirmedAt");
      cache.put(entry, key);
    };
    window.oldCache = await read(views);
    return { claimBefore, lease, entry, fence };
  });
  // A tab still using the old layout can delay the view migration without
  // blocking access to a dispatch that already left this device.
  await assert.rejects(
    b.evaluate(async (lease) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      await offlineStore.read(lease);
    }, lease),
    /Cannot open/,
  );
  assert.deepEqual(await b.evaluate(() => store.get("alice", "one")), claimBefore);
  await a.evaluate(() => window.oldCache.close());
  const interrupted = await a.evaluate(async (lease) => {
    const { offlineStore } = await import("/sdk/offline-store.js");
    async function abort(method, name) {
      const original = IDBObjectStore.prototype[method];
      IDBObjectStore.prototype[method] = function (...args) {
        const request = original.apply(this, args);
        if (this.name === name) request.addEventListener("success", () => this.transaction.abort());
        return request;
      };
      try {
        await offlineStore.read(lease);
        return false;
      } catch {
        return true;
      } finally {
        IDBObjectStore.prototype[method] = original;
      }
    }
    return {
      copy: await abort("put", "leases"),
      afterCopy: await store.get("alice", "one"),
      cleanup: await abort("clear", "views"),
      afterCleanup: await store.get("alice", "one"),
    };
  }, lease);
  assert.deepEqual(interrupted, {
    copy: true,
    afterCopy: claimBefore,
    cleanup: true,
    afterCleanup: claimBefore,
  });

  const recover = (page) =>
    page.evaluate(
      async ({ lease, fence }) => {
        const { offlineStore } = await import("/sdk/offline-store.js");
        return [
          await offlineStore.read(lease),
          await offlineStore.ifErasureCurrent(fence, () => {}, fence),
        ];
      },
      { lease, fence },
    );
  assert.deepEqual(await Promise.all([recover(a), recover(b)]), [
    [entry, true],
    [entry, true],
  ]);
  const restored = await b.evaluate(async () => {
    const read = (req) =>
      new Promise((resolve, reject) => {
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
    const old = await read(indexedDB.open("flower.offline-views"));
    const counts = await Promise.all(
      Array.from(old.objectStoreNames, (table) =>
        read(old.transaction(table).objectStore(table).count()),
      ),
    );
    old.close();
    const stale = await read(indexedDB.open("flower.offline-views", 1)).then(
      () => false,
      (error) => error.name === "VersionError",
    );
    const next = await store.enqueue(makeInput("two", { orderKey: "parcel" }));
    const due = await store.due("alice", "1", 1001, 10);
    return { counts, stale, next: next.sequence, due: due.map((r) => r.id) };
  });
  assert.deepEqual(restored, { counts: [0, 0, 0], stale: true, next: 2, due: ["one"] });
});

test("receipt removal checks the saved payload and lease in the journal write transaction", async (t) => {
  const [page] = await pages(t, 1);
  const results = await page.evaluate(async () => {
    const { offlineStore: views } = await import("/sdk/offline-store.js");
    const lease = await views.claim("alice", "route");
    const history = { group: "routes", incarnation: "18446744073709551615" };
    const revision = 18446744073709551615n;
    const save = (at, generation = history) =>
      views.save(lease, {
        confirmedAt: 12,
        snapshot: { value: { driver: "Alice" }, history: generation, revision: at, reset: true },
      });
    const row = await finish(await claim(await store.enqueue(makeInput("one")), 1000));
    const required = { lease, history, revision, accepts: (value) => value.driver === "Alice" };
    const forget = (override = {}) =>
      store.forget("alice", row.id, undefined, { ...required, ...override });
    await save(revision - 1n);
    const behind = await forget();
    const beforeReceipt = await forget({ revision: revision - 1n });
    await save(revision, { ...history, group: "other" });
    const otherHistory = await forget();
    await save(revision);
    const otherGeneration = await forget({ lease: { ...lease, generation: "other" } });
    const otherDriver = await forget({ accepts: () => false });
    await journal((table) => {
      table.delete([lease.scope, lease.key]);
    }, "views");
    const evicted = await forget();
    await save(revision);

    // Check both requests hold the same write lock. Abort after the delete
    // succeeds to ensure neither the record nor its accounting is lost.
    const get = IDBObjectStore.prototype.get;
    const remove = IDBObjectStore.prototype.delete;
    let readTx;
    let sameTransaction = false;
    IDBObjectStore.prototype.get = function (...args) {
      if (this.name === "views") readTx = this.transaction;
      return get.apply(this, args);
    };
    IDBObjectStore.prototype.delete = function (...args) {
      const request = remove.apply(this, args);
      if (this.name === "records") {
        sameTransaction = readTx === this.transaction;
        request.addEventListener("success", () => this.transaction.abort());
      }
      return request;
    };
    let aborted = false;
    try {
      await forget();
    } catch {
      aborted = true;
    } finally {
      IDBObjectStore.prototype.get = get;
      IDBObjectStore.prototype.delete = remove;
    }
    const kept = (await store.get("alice", row.id)).status;
    const removed = await forget();
    return {
      behind,
      beforeReceipt,
      otherHistory,
      otherGeneration,
      otherDriver,
      evicted,
      sameTransaction,
      aborted,
      kept,
      removed,
    };
  });
  assert.deepEqual(results, {
    behind: false,
    beforeReceipt: false,
    otherHistory: false,
    otherGeneration: false,
    otherDriver: false,
    evicted: false,
    sameTransaction: true,
    aborted: true,
    kept: "confirmed",
    removed: true,
  });
});
