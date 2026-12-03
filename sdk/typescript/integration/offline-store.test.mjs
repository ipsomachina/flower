import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

test(
  "IndexedDB bounds cached views and fences old writers across connections",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    const a = await context.newPage();
    const b = await context.newPage();
    for (const page of [a, b]) await page.goto(proxy.url);

    const first = await a.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const lease = await offlineStore.claim("alice", "route");
      const view = {
        confirmedAt: 1,
        snapshot: {
          value: null,
          revision: 18446744073709551615n,
          id: 9223372036854775808n,
          history: { group: "route", incarnation: "18446744073709551615" },
          reset: true,
        },
      };
      await offlineStore.save(lease, view);
      return { lease, view };
    });
    assert.deepEqual(
      await b.evaluate(async (lease) => {
        const { offlineStore } = await import("/sdk/offline-store.js");
        return offlineStore.read(lease);
      }, first.lease),
      first.view,
    );

    // The stale tab keeps its lease. Re-admitting the same user and view must
    // create a distinct generation, even if the old tab missed every notification.
    const second = await b.evaluate(async (lease) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      await offlineStore.invalidateScope("alice");
      return offlineStore.claim("alice", lease.key);
    }, first.lease);
    assert.notDeepEqual(first.lease, second);
    assert.deepEqual(
      await a.evaluate(async ({ lease, view }) => {
        const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
        let effects = 0;
        async function stale(operation) {
          try {
            await operation();
            return false;
          } catch (error) {
            return error instanceof StaleView;
          }
        }
        return {
          readRejected: await stale(() => offlineStore.read(lease)),
          saveRejected: await stale(() => offlineStore.save(lease, view)),
          current: await offlineStore.ifCurrent(lease, () => effects++),
          clearedScope: await offlineStore.invalidateScope("alice", lease, () => effects++),
          clearedView: await offlineStore.invalidateView(lease, () => effects++),
          effects,
        };
      }, first),
      {
        readRejected: true,
        saveRejected: true,
        current: false,
        clearedScope: false,
        clearedView: false,
        effects: 0,
      },
    );

    const bounds = await b.evaluate(async (second) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const held = await offlineStore.claim("karim", "0");
      const created = [];
      for (let i = 0; i < 65; i++) {
        const lease = await offlineStore.claim("karim", String(i));
        await offlineStore.save(lease, {
          snapshot: { id: 1n, history: null, value: i, revision: BigInt(i), reset: true },
          confirmedAt: i,
        });
        created.push(lease);
      }
      const views = await Promise.all(created.map((lease) => offlineStore.read(lease)));
      // No snapshot eviction can turn a valid active watch into a revoked watch.
      const allAdmitted = (
        await Promise.all(created.map((lease) => offlineStore.current(lease)))
      ).every(Boolean);
      // Admission also bounds keys visited while offline; clearing one scope frees its slots.
      await Promise.all(
        Array.from({ length: 446 }, (_, i) => offlineStore.claim("empty", String(i))),
      );
      let full = false;
      try {
        await offlineStore.claim("overflow", "extra");
      } catch (error) {
        full = error.message.includes("limit");
      }
      await offlineStore.invalidateScope("empty");
      const admitted = await offlineStore.claim("overflow", "extra");
      const oldest = await offlineStore.read(held);
      // The newly written key sorts first among confirmations tied at 1.
      await offlineStore.save(held, {
        snapshot: { id: 1n, history: null, value: "returned", revision: 1n, reset: true },
        confirmedAt: 1,
      });
      return {
        count: views.filter(Boolean).length,
        oldest,
        newest: views.at(-1)?.snapshot.value,
        keptOnTie: (await offlineStore.read(held))?.snapshot.value,
        allAdmitted,
        full,
        released: await offlineStore.current(admitted),
        otherScopeValid: await offlineStore.current(second),
      };
    }, second);
    assert.deepEqual(bounds, {
      count: 64,
      oldest: undefined,
      newest: 64,
      keptOnTie: "returned",
      allAdmitted: true,
      full: true,
      released: true,
      otherScopeValid: true,
    });

    // Both connections have valid leases. A late first snapshot in the
    // same history must not replace a higher confirmed revision on disk.
    async function save(page, revision, incarnation, reset, resetBaseline = false) {
      return page.evaluate(
        async ({ lease, revision, incarnation, reset, resetBaseline }) => {
          const { offlineStore } = await import("/sdk/offline-store.js");
          const stored = await offlineStore.save(
            lease,
            {
              snapshot: {
                value: revision.toString(),
                revision,
                id: revision,
                reset,
                history: incarnation === null ? null : { group: "group", incarnation },
              },
              confirmedAt: Date.now(),
            },
            resetBaseline,
          );
          return [stored, (await offlineStore.read(lease)).snapshot.revision];
        },
        { lease: second, revision, incarnation, reset, resetBaseline },
      );
    }
    const high = 18446744073709551615n;
    assert.deepEqual(await save(b, 11n, "7", true), [true, 11n]);
    assert.deepEqual(await save(a, 10n, "7", true), [false, 11n]);
    assert.deepEqual(await save(b, high, "7", true), [true, high]);
    assert.deepEqual(await save(a, high - 1n, "7", false), [false, high]);
    assert.deepEqual(await save(a, 3n, "7", false, true), [false, high]);
    assert.deepEqual(await save(b, 1n, "8", true), [true, 1n]);
    // The old tab wakes after the other tab's reset. Even a numerically higher
    // ordinary frame from the retired history cannot restore its rows.
    assert.deepEqual(await save(a, high, "7", false), [false, 1n]);
    assert.deepEqual(await save(b, 0n, "9", false, true), [true, 0n]);
    // An uninitialized database carries a null history. Its updates cannot
    // overwrite a confirmation from an initialized database.
    assert.deepEqual(await save(a, high, null, false), [false, 0n]);
    assert.deepEqual(await save(a, 2n, null, true), [true, 2n]);
    assert.deepEqual(await save(b, 3n, "9", false), [false, 2n]);
    assert.deepEqual(await save(a, 1n, null, false), [true, 1n]);
    assert.deepEqual(await save(b, 3n, "9", false, true), [true, 3n]);

    const validation = await b.evaluate(async (lease) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const db = await new Promise((resolve, reject) => {
        const req = indexedDB.open("flower.offline-views");
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      try {
        const good = {
          confirmedAt: 12,
          snapshot: {
            value: null,
            revision: 0n,
            id: 1n,
            reset: true,
            history: { group: "g", incarnation: "1" },
          },
        };
        async function replace(record) {
          await new Promise((resolve, reject) => {
            const tx = db.transaction("views", "readwrite");
            tx.objectStore("views").put(record, [lease.scope, lease.key]);
            tx.oncomplete = resolve;
            tx.onabort = () => reject(tx.error);
          });
          return offlineStore.read(lease);
        }
        const invalid = [
          { ...good, confirmedAt: 8_640_000_000_000_001 },
          { ...good, snapshot: { ...good.snapshot, revision: -1n } },
          { ...good, snapshot: { ...good.snapshot, id: 2n ** 64n } },
          { ...good, snapshot: { ...good.snapshot, history: { group: "", incarnation: "1" } } },
          { ...good, snapshot: { ...good.snapshot, history: { group: "g", incarnation: "01" } } },
        ];
        // Old snapshot-only clients persisted neither id nor history.
        const legacy = { confirmedAt: 12, snapshot: { value: null, revision: 0n, reset: true } };
        const restored = await replace(legacy);
        if (!restored || "id" in restored.snapshot || "history" in restored.snapshot) return false;
        for (const entry of invalid) {
          if ((await replace(entry)) !== undefined) return false;
        }
        const stripped = await replace({
          ...good,
          extra: "unexpected",
          snapshot: { ...good.snapshot, extra: "unexpected" },
        });
        // A valid envelope with an absent/incompatible lease still belongs to
        // its former generation. Re-admission must start without that payload.
        for (const metadata of [undefined, { generation: "" }]) {
          await new Promise((resolve, reject) => {
            const tx = db.transaction(["views", "leases"], "readwrite");
            const key = [lease.scope, lease.key];
            const leases = tx.objectStore("leases");
            if (metadata) leases.put(metadata, key);
            else leases.delete(key);
            tx.objectStore("views").put(good, key);
            tx.oncomplete = resolve;
            tx.onabort = () => reject(tx.error);
          });
          const fresh = await offlineStore.claim(lease.scope, lease.key);
          if (!fresh.generation || (await offlineStore.read(fresh)) !== undefined) return false;
        }
        // A missing confirmation timestamp has no index entry. Even a cache
        // full of these incompatible rows must admit and retain new snapshots.
        await new Promise((resolve, reject) => {
          const tx = db.transaction("views", "readwrite");
          const views = tx.objectStore("views");
          views.clear();
          for (let i = 0; i < 64; i++)
            views.put({ snapshot: good.snapshot }, ["broken", String(i)]);
          tx.oncomplete = resolve;
          tx.onabort = () => reject(tx.error);
        });
        for (const key of ["one", "two"]) {
          const fresh = await offlineStore.claim("healthy", key);
          await offlineStore.save(fresh, good);
        }
        const retained = await offlineStore.read(await offlineStore.claim("healthy", "one"));
        if (!retained) return false;
        return (
          stripped?.snapshot.value === null &&
          !("extra" in stripped) &&
          !("extra" in stripped.snapshot)
        );
      } finally {
        db.close();
      }
    }, second);
    assert.equal(validation, true, "Only valid cached SDK metadata may be restored");
  },
);

test(
  "failed erasures survive reopen and only revoke the intended generations",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    async function tab() {
      const page = await context.newPage();
      await page.goto(proxy.url);
      await page.evaluate(async () => {
        const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
        window.store = offlineStore;
        window.StaleView = StaleView;
        const transaction = IDBDatabase.prototype.transaction;
        window.outage = (enabled) => {
          IDBDatabase.prototype.transaction = enabled
            ? function (stores, mode, options) {
                if (mode === "readwrite")
                  throw new DOMException("Temporary erase failure", "UnknownError");
                return transaction.call(this, stores, mode, options);
              }
            : transaction;
        };
      });
      return page;
    }
    const offline = await tab();
    const other = await tab();
    const leases = await offline.evaluate(async () => {
      const alice = await store.claim("a", "route-v1");
      const sibling = await store.claim("a", "route-v2");
      const otherAccount = await store.claim("b", "route-v1");
      for (const lease of [alice, sibling, otherAccount]) {
        await store.save(lease, {
          snapshot: { id: 1n, history: null, value: "previous", revision: 1n, reset: true },
          confirmedAt: 12,
        });
      }
      window.outage(true);
      return { alice, sibling, otherAccount };
    });
    const { alice, sibling, otherAccount } = leases;
    await assert.rejects(
      offline.evaluate(
        (lease) =>
          store.invalidateView(lease, (inTransaction) => {
            window.erasePhase = [
              inTransaction,
              localStorage.getItem("flower.offline-pending-erasures.v1"),
            ];
          }),
        alice,
      ),
      /Temporary erase failure/,
    );
    assert.deepEqual(await offline.evaluate(() => window.erasePhase), [false, null]);
    const checks = await other.evaluate(async ({ alice, sibling, otherAccount }) => {
      async function stale(operation) {
        try {
          await operation();
          return false;
        } catch (error) {
          return error instanceof window.StaleView;
        }
      }
      return {
        blocked: !(await store.current(alice)),
        blockedDelivery: !(await store.ifCurrent(alice, () => {
          throw new Error("Delivered old value");
        })),
        blockedRead: await stale(() => store.read(alice)),
        blockedWrite: await stale(() =>
          store.save(alice, {
            snapshot: { id: 1n, history: null, value: "late", revision: 2n, reset: false },
            confirmedAt: 13,
          }),
        ),
        sibling: (await store.read(sibling)).snapshot.value,
        other: (await store.read(otherAccount)).snapshot.value,
      };
    }, leases);
    assert.deepEqual(checks, {
      blocked: true,
      blockedDelivery: true,
      blockedRead: true,
      blockedWrite: true,
      sibling: "previous",
      other: "previous",
    });
    await offline.close();
    const fresh = await tab();
    const next = await fresh.evaluate((lease) => store.claim(lease.scope, lease.key), alice);
    assert.notDeepEqual(next, alice);
    assert.equal(await fresh.evaluate((lease) => store.read(lease), next), undefined);
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);

    // The issuer of a delayed scope-change error was signed out and re-admitted.
    // Restoring its queued conditional erase must leave both new and sibling views intact.
    await other.evaluate(() => window.outage(true));
    await assert.rejects(
      other.evaluate((lease) => store.invalidateScope(lease.scope, lease), alice),
      /Temporary erase failure/,
    );
    assert.deepEqual(
      await fresh.evaluate((lease) => store.claim(lease.scope, lease.key), sibling),
      sibling,
    );
    assert.equal(await fresh.evaluate((lease) => store.current(lease), next), true);

    // A watch that started without IndexedDB can later receive a real denial.
    assert.equal(
      await other.evaluate(() => store.invalidateUnleased("a", "route-v1", () => false)),
      false,
    );
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);
    await assert.rejects(
      other.evaluate(() => store.invalidateUnleased("a", "route-v1", () => true)),
      /Temporary erase failure/,
    );
    const reacquired = await fresh.evaluate(() => store.claim("a", "route-v1"));
    assert.equal(await fresh.evaluate((lease) => store.current(lease), next), false);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), sibling), true);

    // Two failed operations share the same issuing lease. Replaying a narrow
    // denial must not remove the guard before the whole-scope erase is evaluated.
    await assert.rejects(
      other.evaluate((lease) => store.invalidateView(lease), sibling),
      /Temporary erase failure/,
    );
    await assert.rejects(
      other.evaluate((lease) => store.invalidateScope(lease.scope, lease), sibling),
      /Temporary erase failure/,
    );
    // Race two admissions after the earlier pages have shut down.
    await other.close();
    const another = await tab();
    const recovered = await Promise.all(
      [fresh, another].map((page) => page.evaluate(() => store.claim("a", "route-v2"))),
    );
    assert.deepEqual(recovered[0], recovered[1]);
    assert.notDeepEqual(recovered[0], sibling);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), reacquired), false);
    assert.equal(await fresh.evaluate((lease) => store.read(lease), recovered[0]), undefined);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), otherAccount), true);
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);
  },
);

test(
  "a fallback logout arriving inside a storage operation fences delivery, reads and writes",
  { timeout: 15_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const { offlineStore: store, StaleView } = await import("/sdk/offline-store.js");
      const lease = await store.claim("a", "route");
      const entry = (value) => ({
        snapshot: { id: 1n, history: null, value, revision: 1n, reset: true },
        confirmedAt: 12,
      });
      await store.save(lease, entry("previous"));
      const journal = "flower.offline-pending-erasures.v1";
      const results = [];
      for (const operation of ["delivery", "read", "write"]) {
        // A stale conditional intent requires an asynchronous generation lookup.
        if (operation === "delivery")
          localStorage.setItem(
            journal,
            JSON.stringify([
              { scope: "a", id: "stale", guard: { key: "old", generation: "retired" } },
            ]),
          );
        const method = operation === "write" ? "put" : "get";
        const original = IDBObjectStore.prototype[method];
        let queued = false;
        IDBObjectStore.prototype[method] = function (...args) {
          const boundary =
            operation === "delivery"
              ? this.name === "leases" && args[0][1] === "old"
              : this.name === "views";
          if (!queued && boundary) {
            // A disconnected v2 tab can finish journaling without this IndexedDB lock.
            localStorage.setItem(journal, JSON.stringify([{ scope: "a", id: "logout" }]));
            queued = true;
          }
          return original.apply(this, args);
        };
        try {
          if (operation === "delivery") {
            results.push(
              await store.ifCurrent(lease, () => {
                throw new Error("stale callback");
              }),
            );
          } else {
            try {
              if (operation === "read") await store.read(lease);
              else await store.save(lease, entry("late"));
              results.push("accepted");
            } catch (error) {
              if (!(error instanceof StaleView)) throw error;
              results.push("stale");
            }
          }
          if (!queued) throw new Error("Missing journal interleaving");
        } finally {
          IDBObjectStore.prototype[method] = original;
          localStorage.removeItem(journal);
        }
      }
      return { results, value: (await store.read(lease)).snapshot.value };
    });
    assert.deepEqual(result, { results: [false, "stale", "stale"], value: "previous" });
  },
);

test(
  "unleased denials erase only generations born by their observed fence",
  { timeout: 30_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const {
        offlineStore: store,
        readErasureFence,
        StaleView,
      } = await import("/sdk/offline-store.js");
      const { invalidateOfflineScope } = await import("/sdk/offline-watch.js");
      async function invisibleLogout(scope) {
        const storage = Object.getOwnPropertyDescriptor(window, "localStorage");
        Object.defineProperty(window, "localStorage", {
          configurable: true,
          get() {
            throw new DOMException("denied", "SecurityError");
          },
        });
        try {
          await invalidateOfflineScope(scope);
        } finally {
          Object.defineProperty(window, "localStorage", storage);
        }
        try {
          await store.claim("control", "witness");
        } catch (e) {
          if (!(e instanceof StaleView)) throw e;
        }
      }
      async function save(scope, key, revision) {
        const lease = await store.claim(scope, key);
        await store.save(lease, {
          snapshot: {
            value: key,
            revision,
            id: revision,
            reset: true,
            history: { group: "r", incarnation: "1" },
          },
          confirmedAt: 12,
        });
        return lease;
      }
      async function queue(scope, key, fence) {
        const real = IDBDatabase.prototype.transaction;
        IDBDatabase.prototype.transaction = () => {
          throw new Error("IDB unavailable");
        };
        try {
          await store.invalidateUnleased(scope, key, () => true, undefined, { fence });
          throw new Error("Missing failed erase");
        } catch (error) {
          if (error.message !== "IDB unavailable") throw error;
        } finally {
          IDBDatabase.prototype.transaction = real;
        }
      }

      await invisibleLogout("first");
      const first = await save("x", "old", 1n);
      const mixed = await save("mixed", "old", 1n);
      await invisibleLogout("second");
      const cutoff = readErasureFence();
      await queue("x", "old", cutoff);
      await invisibleLogout("unrelated");
      const blocked = !(await store.current(first));
      const replay = await store.claim("x", "old");
      const erased = replay.generation !== first.generation && !(await store.read(replay));
      // A broad denial can cover pre-existing and newly created keys in one scope.
      const newSibling = await save("mixed", "new", 2n);
      await store.invalidateUnleased("mixed", undefined, () => true, undefined, { fence: cutoff });
      const mixedOldGone = !(await store.current(mixed));
      const mixedNewKept = (await store.read(newSibling))?.snapshot.value;

      await invisibleLogout("x");
      const authorized = await save("x", "old", 7n);
      await save("x", "old", 8n); // Updating ordering metadata must preserve the generation's birth.
      await queue("x", "old", cutoff);
      const next = await store.claim("x", "old");
      return {
        blocked,
        erased,
        mixedOldGone,
        mixedNewKept,
        same: next.generation === authorized.generation,
        revision: (await store.read(next))?.snapshot.revision,
      };
    });
    assert.deepEqual(result, {
      blocked: true,
      erased: true,
      mixedOldGone: true,
      mixedNewKept: "new",
      same: true,
      revision: 8n,
    });
  },
);

test(
  "a caller without Web Storage cannot erase a readmitted generation after a published logout",
  { timeout: 30_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    const ordinary = await context.newPage();
    const restricted = await context.newPage();
    for (const page of [ordinary, restricted]) await page.goto(proxy.url);
    await ordinary.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      window.store = offlineStore;
      await store.claim("x", "route");
    });
    const observed = await restricted.evaluate(async () => {
      window.BroadcastChannel = undefined;
      window.addEventListener("storage", (e) => e.stopImmediatePropagation(), true);
      Object.defineProperty(window, "localStorage", {
        get() {
          throw new DOMException("denied", "SecurityError");
        },
      });
      const { offlineStore } = await import("/sdk/offline-store.js");
      window.store = offlineStore;
      try {
        await store.claim("x", "route", {
          fence: undefined,
          observeOrder(order) {
            window.authorizationOrder = order;
          },
        });
      } catch (e) {
        if (e.name !== "SecurityError") throw e;
      }
      return window.authorizationOrder;
    });
    const fresh = await ordinary.evaluate(async () => {
      const { invalidateOfflineScope } = await import("/sdk/offline-watch.js");
      await invalidateOfflineScope("x");
      const lease = await store.claim("x", "route");
      await store.save(lease, {
        snapshot: { id: 1n, history: null, value: "new session", revision: 2n, reset: true },
        confirmedAt: 12,
      });
      return lease;
    });
    const removed = await restricted.evaluate(() =>
      store.invalidateUnleased("x", "route", () => true, undefined, {
        fence: undefined,
        order: window.authorizationOrder,
      }),
    );
    assert.equal(removed, false);
    assert.equal(observed, null);
    assert.equal(
      await ordinary.evaluate(async (lease) => (await store.read(lease))?.snapshot.value, fresh),
      "new session",
    );
  },
);

test("a failed logout can replace a full journal of narrower denials", async (t) => {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(proxy.url);
  const observation = await page.evaluate(async () => {
    const { offlineStore: store } = await import("/sdk/offline-store.js");
    const journal = "flower.offline-pending-erasures.v1";
    const sibling = await store.claim("a", "still-cached");
    const issuer = await store.claim("a", "issuer");
    const other = await store.claim("b", "unaffected");
    for (const lease of [sibling, other]) {
      await store.save(lease, {
        snapshot: { id: 1n, history: null, value: "private", revision: 1n, reset: true },
        confirmedAt: 12,
      });
    }
    const original = IDBDatabase.prototype.transaction;
    IDBDatabase.prototype.transaction = () => {
      throw new DOMException("Temporary erase failure", "UnknownError");
    };
    let before;
    let after;
    try {
      async function queue(operation) {
        try {
          await operation;
          throw new Error("Missing failed erase");
        } catch (error) {
          if (error.name !== "UnknownError") throw error;
        }
      }
      await queue(store.invalidateUnleased("b", "denied", () => true));
      await queue(store.invalidateView(issuer));
      await queue(store.invalidateScope("a", issuer));
      // This wider intent is still conditional. It must leave independent
      // generations and unconditional denials eligible for replay.
      await queue(store.invalidateView(sibling));
      for (let i = 0; i < 61; i++) {
        await queue(store.invalidateUnleased("a", String(i), () => true));
      }
      before = JSON.parse(localStorage.getItem(journal));
      await queue(store.invalidateScope("a"));
      after = JSON.parse(localStorage.getItem(journal));
    } finally {
      IDBDatabase.prototype.transaction = original;
    }
    const fresh = await store.claim("a", sibling.key);
    return {
      full: before.length,
      compacted: after.length,
      unrelatedKept: before[0].id === after.find((intent) => intent.scope === "b")?.id,
      logoutHasNewId: before.every(
        (intent) => intent.id !== after.find((item) => item.scope === "a")?.id,
      ),
      regained: fresh.generation !== sibling.generation && !(await store.read(fresh)),
      unrelated: (await store.read(other)).snapshot.value,
      remaining: JSON.parse(localStorage.getItem(journal)),
      expectedRemaining: [before[0]],
    };
  });
  const { remaining, expectedRemaining, ...checks } = observation;
  assert.deepEqual(remaining, expectedRemaining);
  assert.deepEqual(checks, {
    full: 64,
    compacted: 2,
    unrelatedKept: true,
    logoutHasNewId: true,
    regained: true,
    unrelated: "private",
  });
});

test(
  "upgrading from v1 discards ambiguous origins and preserves known deployment prefixes",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const observed = await page.evaluate(async () => {
      const name = "flower.offline-views";
      const journal = "flower.offline-pending-erasures.v1";
      const identity = { account: "a", organization: "garden" };
      const scope = (prefix) =>
        JSON.stringify([location.origin + prefix, "db", "tasks", "a", "garden"]);
      const lease = (prefix, key = "route") => ({
        scope: scope(prefix),
        key,
        generation: `gen:${prefix}:${key}`,
      });
      const old = lease("");
      const mount = lease("/a");
      // The v1 SDK removed exactly one trailing slash. This is the "//" mount.
      const double = lease("/");
      const denied = lease("/a", "denied");
      const ambiguousNumber = lease("/a", JSON.stringify(["v", "tasks", { id: 42 }]));
      const saved = (value) => ({
        confirmedAt: 12,
        snapshot: { id: 1n, history: null, revision: 1n, reset: true, value },
      });
      function request(req) {
        return new Promise((resolve, reject) => {
          req.onsuccess = () => resolve(req.result);
          req.onerror = () => reject(req.error);
        });
      }
      const opening = indexedDB.open(name, 1);
      opening.onupgradeneeded = () => {
        opening.result.createObjectStore("leases");
        opening.result.createObjectStore("views").createIndex("confirmations", "confirmedAt");
      };
      const previous = await request(opening);
      await new Promise((resolve, reject) => {
        const tx = previous.transaction(["leases", "views"], "readwrite");
        for (const [seed, label] of [
          [old, "ambiguous"],
          [mount, "north"],
          [double, "double-slash"],
          [denied, "revoked"],
          [ambiguousNumber, "rounded"],
        ]) {
          const id = [seed.scope, seed.key];
          tx.objectStore("leases").add({ generation: seed.generation }, id);
          const entry = saved(label);
          if (seed === mount) entry.snapshot.history = { group: "north", incarnation: "1" };
          tx.objectStore("views").add(entry, id);
        }
        tx.oncomplete = resolve;
        tx.onabort = () => reject(tx.error);
      });
      previous.close();
      const prefixIntent = {
        id: "keep",
        scope: denied.scope,
        key: denied.key,
        guard: { key: denied.key, generation: denied.generation },
      };
      const stale = Array.from({ length: 63 }, (_, i) => ({
        id: `purge-${i}`,
        scope: old.scope,
        key: i === 0 ? undefined : String(i),
      }));
      localStorage.setItem(journal, JSON.stringify([...stale, prefixIntent]));

      const { scopeKey } = await import("/sdk/offline-key.js");
      const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
      const currentScope = (path) =>
        scopeKey(new URL(location.origin + path), "db", "tasks", identity);
      const root = await offlineStore.claim(currentScope("/"), "route");
      const empty = (await offlineStore.read(root)) === undefined;
      const migrated = await request(indexedDB.open(name));
      const tx = migrated.transaction(["leases", "views"]);
      const lists = await Promise.all(
        ["leases", "views"].map((s) => request(tx.objectStore(s).getAllKeys())),
      );
      const removed = lists.every((keys) =>
        keys.every(([s, k]) => s !== old.scope && k !== ambiguousNumber.key),
      );
      const version = migrated.version;
      migrated.close();
      let fenced = false;
      try {
        await offlineStore.save(old, saved("old tab"));
      } catch (error) {
        fenced = error instanceof StaleView;
      }
      const retained = [];
      for (const path of ["/a/", "//"]) {
        const held = await offlineStore.claim(currentScope(path), "route");
        retained.push([held.generation, (await offlineStore.read(held))?.snapshot.value]);
      }
      // This prefix has a real v1 payload and no lease-side history baseline.
      const legacy = saved("delayed");
      const oldBaselineProtected = !(await offlineStore.save(mount, {
        ...legacy,
        snapshot: {
          ...legacy.snapshot,
          reset: false,
          history: { group: "other", incarnation: "1" },
        },
      }));
      const oldResetRejected = !(await offlineStore.save(mount, {
        ...legacy,
        snapshot: {
          ...legacy.snapshot,
          revision: 0n,
          history: { group: "north", incarnation: "1" },
        },
      }));
      // With a full v1 journal, the next failed erase still has room. The
      // pending denial for a valid prefix must survive exactly as originally recorded.
      const unrelated = currentScope("/b/");
      const original = IDBDatabase.prototype.transaction;
      IDBDatabase.prototype.transaction = () => {
        throw new Error("forced temporary outage");
      };
      let queued = false;
      try {
        await offlineStore.invalidateScope(unrelated);
      } catch (error) {
        queued = error.message === "forced temporary outage";
      } finally {
        IDBDatabase.prototype.transaction = original;
      }
      const remaining = JSON.parse(localStorage.getItem(journal));
      const preservedIntent =
        remaining.length === 2 &&
        JSON.stringify(remaining[0]) === JSON.stringify(prefixIntent) &&
        remaining[1].scope === unrelated;
      // A disconnected v1 tab can queue an unconditional origin-wide intent late.
      await offlineStore.save(root, saved("current root"));
      localStorage.setItem(
        journal,
        JSON.stringify([...remaining, { id: "late-old", scope: old.scope }]),
      );
      const reopened = await offlineStore.claim(currentScope("/"), "route");
      const safeRoot = (await offlineStore.read(reopened))?.snapshot.value;
      const newDenied = await offlineStore.claim(denied.scope, denied.key);
      const prefixErased =
        newDenied.generation !== denied.generation &&
        (await offlineStore.read(newDenied)) === undefined;
      return {
        empty,
        removed,
        version,
        fenced,
        retained,
        queued,
        preservedIntent,
        safeRoot,
        prefixErased,
        oldBaselineProtected,
        oldResetRejected,
      };
    });
    assert.deepEqual(observed, {
      empty: true,
      removed: true,
      version: 4,
      fenced: true,
      retained: [
        ["gen:/a:route", "north"],
        ["gen:/:route", "double-slash"],
      ],
      queued: true,
      preservedIntent: true,
      safeRoot: "current root",
      prefixErased: true,
      oldBaselineProtected: true,
      oldResetRejected: true,
    });
  },
);

test(
  "a v3 view remains readable offline and its original generation can still revoke it",
  { timeout: 30_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const name = "flower.offline-views";
      const scope = JSON.stringify([[`${location.origin}/`], "db", "routes", "alice", null]);
      const key = '["1","route",{}]';
      const old = indexedDB.open(name, 3);
      old.onupgradeneeded = () => {
        const db = old.result;
        db.createObjectStore("leases").put({ generation: "v3-issuer" }, [scope, key]);
        const views = db.createObjectStore("views");
        views.createIndex("confirmations", "confirmedAt");
        views.put(
          {
            snapshot: {
              id: 1n,
              history: null,
              value: "previously confirmed",
              revision: 9n,
              reset: true,
            },
            confirmedAt: 12,
          },
          [scope, key],
        );
        db.createObjectStore("migratedGuards");
      };
      await new Promise((resolve, reject) => {
        old.onsuccess = () => {
          old.result.close();
          resolve();
        };
        old.onerror = () => reject(old.error);
      });
      const { createClient } = await import("/sdk/index.js");
      const client = createClient({
        endpoint: location.origin,
        db: "db",
        module: "routes",
        fetch: async () => {
          throw new Error("offline");
        },
      });
      const rendered = Promise.withResolvers();
      const watch = client.watchOffline(
        "route",
        {},
        { scope: { account: "alice" }, version: "1", onState: rendered.resolve },
      );
      const cached = await rendered.promise;
      watch.cancel();
      // A v3 renderer refused after versionchange queues its original guard.
      localStorage.setItem(
        "flower.offline-pending-erasures.v1",
        JSON.stringify([{ id: "late-v3", scope, key, guard: { key, generation: "v3-issuer" } }]),
      );
      const { offlineStore } = await import("/sdk/offline-store.js");
      const fresh = await offlineStore.claim(scope, key);
      return {
        cached,
        erased: fresh.generation !== "v3-issuer" && (await offlineStore.read(fresh)) === undefined,
      };
    });
    assert.deepEqual(result, {
      cached: {
        kind: "cached",
        snapshot: {
          id: 1n,
          history: null,
          value: "previously confirmed",
          revision: 9n,
          reset: true,
        },
        confirmedAt: 12,
      },
      erased: true,
    });
  },
);

test("numeric migration frees v2 leases and fences late scope denials by generation", async (t) => {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(proxy.url);
  const observed = await page.evaluate(async () => {
    const name = "flower.offline-views";
    const journal = "flower.offline-pending-erasures.v1";
    function done(tx) {
      return new Promise((resolve, reject) => {
        tx.oncomplete = resolve;
        tx.onabort = () => reject(tx.error);
      });
    }
    function result(req) {
      return new Promise((resolve, reject) => {
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
    }
    const opening = indexedDB.open(name, 2);
    opening.onupgradeneeded = () => {
      opening.result.createObjectStore("leases");
      opening.result.createObjectStore("views").createIndex("confirmations", "confirmedAt");
    };
    const db = await result(opening);
    const tx = db.transaction(["views", "leases"], "readwrite");
    const numeric = (id) => JSON.stringify(["1", "task", { id }]);
    const entry = {
      snapshot: { id: 1n, history: null, value: "private", reset: true, revision: 1n },
      confirmedAt: 12,
    };
    for (let i = 0; i < 510; i++) {
      tx.objectStore("leases").put({ generation: String(i) }, ["a", numeric(i)]);
    }
    tx.objectStore("views").put(entry, ["a", numeric(1)]);
    for (const scope of ["a", "b"]) {
      tx.objectStore("leases").put({ generation: scope }, [scope, "kept"]);
      tx.objectStore("views").put(entry, [scope, "kept"]);
    }
    await done(tx);
    db.close();

    const { offlineStore: store } = await import("/sdk/offline-store.js");
    const fresh = await store.claim("a", `numeric:${numeric(1)}`);
    const known = await store.claim("a", "kept");
    const other = await store.claim("b", "kept");
    const reopened = await result(indexedDB.open(name));
    const tx2 = reopened.transaction(["leases", "views"]);
    const [leaseKeys, viewKeys] = await Promise.all(
      ["leases", "views"].map((s) => result(tx2.objectStore(s).getAllKeys())),
    );
    reopened.close();
    const scopeDenial = { id: "late", scope: "a", guard: { key: numeric(1), generation: "1" } };
    const staleNarrow = { id: "old-view", scope: "a", key: numeric(1) };
    // These are written by a v2 page *after* migration and cannot be cleaned
    // during the upgrade transaction. The old numeric generation cannot write.
    const old = { scope: "a", key: numeric(1), generation: "1" };
    const fenced = !(await store.current(old));
    await store.save(fresh, entry);
    localStorage.setItem(journal, JSON.stringify([staleNarrow]));
    const retained = (await store.read(fresh))?.snapshot.value;
    localStorage.setItem(journal, JSON.stringify([staleNarrow, scopeDenial]));
    const blocked = !(await store.current(known));
    const newSession = await store.claim("a", "kept");
    const empty = !(await store.read(newSession));
    // A repeat denial carrying the retired generation cannot cross logout.
    await store.save(newSession, entry);
    localStorage.setItem(journal, JSON.stringify([{ ...scopeDenial, id: "retry" }]));
    const admitted = await store.claim("a", "kept");
    return {
      leaseCount: leaseKeys.length,
      viewCount: viewKeys.length,
      oldKeysGone: [...leaseKeys, ...viewKeys].every(([, key]) => key !== numeric(1)),
      fenced,
      retained,
      blocked,
      empty,
      restored: (await store.read(admitted))?.snapshot.value,
      other: (await store.read(other))?.snapshot.value,
      journal: localStorage.getItem(journal),
    };
  });
  assert.deepEqual(observed, {
    leaseCount: 3,
    viewCount: 2,
    oldKeysGone: true,
    fenced: true,
    retained: "private",
    blocked: true,
    empty: true,
    restored: "private",
    other: "private",
    journal: null,
  });
});

test(
  "an inaccessible erasure journal cannot disclose a denied view or prevent physical logout",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const { offlineStore: store } = await import("/sdk/offline-store.js");
      const denied = await store.claim("a", "route");
      const sibling = await store.claim("a", "list");
      const other = await store.claim("b", "route");
      const entry = {
        confirmedAt: 12,
        snapshot: {
          id: 1n,
          history: null,
          value: "previously authorized",
          revision: 1n,
          reset: true,
        },
      };
      for (const lease of [denied, sibling, other]) await store.save(lease, entry);
      const original = IDBDatabase.prototype.transaction;
      IDBDatabase.prototype.transaction = () => {
        throw new DOMException("IDB unavailable", "UnknownError");
      };
      try {
        await store.invalidateScope("a", denied);
        throw new Error("Missing failed erase");
      } catch (error) {
        if (error.name !== "UnknownError") throw error;
      } finally {
        IDBDatabase.prototype.transaction = original;
      }

      async function blocked(op) {
        try {
          await op();
          return false;
        } catch {
          return true;
        }
      }
      const storage = Object.getOwnPropertyDescriptor(window, "localStorage");
      Object.defineProperty(window, "localStorage", {
        configurable: true,
        get() {
          throw new DOMException("Web Storage denied", "SecurityError");
        },
      });
      let noCache;
      let narrow;
      try {
        noCache =
          (await blocked(() => store.claim(sibling.scope, sibling.key))) &&
          (await blocked(() => store.read(sibling))) &&
          (await blocked(() => store.save(sibling, entry)));
        // Also deny the issuing view while the earlier, broader intent is unreadable.
        narrow = await store.invalidateView(denied);
      } finally {
        Object.defineProperty(window, "localStorage", storage);
      }

      // Some browsers expose the Storage object but reject individual operations.
      const getItem = Storage.prototype.getItem;
      Storage.prototype.getItem = () => {
        throw new DOMException("Web Storage denied", "SecurityError");
      };
      let loggedOut;
      try {
        loggedOut = await store.invalidateScope("b");
      } finally {
        Storage.prototype.getItem = getItem;
      }

      const remaining = await new Promise((resolve, reject) => {
        const open = indexedDB.open("flower.offline-views");
        open.onerror = () => reject(open.error);
        open.onsuccess = () => {
          const db = open.result;
          const tx = db.transaction("views");
          const keys = tx.objectStore("views").getAllKeys();
          tx.oncomplete = () => {
            db.close();
            resolve(keys.result);
          };
          tx.onabort = () => {
            db.close();
            reject(tx.error);
          };
        };
      });
      const newSibling = await store.claim(sibling.scope, sibling.key);
      return {
        noCache,
        narrow,
        loggedOut,
        remaining,
        earlierScopeErased:
          newSibling.generation !== sibling.generation &&
          (await store.read(newSibling)) === undefined,
      };
    });
    assert.deepEqual(result, {
      noCache: true,
      narrow: true,
      loggedOut: true,
      remaining: [["a", "list"]],
      earlierScopeErased: true,
    });
  },
);

test(
  "a timeout racing committed deletion observes the IndexedDB outcome",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const queued = await page.evaluate(async () => {
      const { offlineStore: store } = await import("/sdk/offline-store.js");
      await store.claim("a", "route");
      const phases = [];
      const remove = IDBObjectStore.prototype.delete;
      IDBObjectStore.prototype.delete = function (key) {
        if (this.name === "views") phases.push("delete views");
        return remove.call(this, key);
      };
      const completed = Promise.withResolvers();
      const descriptor = Object.getOwnPropertyDescriptor(IDBTransaction.prototype, "oncomplete");
      Object.defineProperty(IDBTransaction.prototype, "oncomplete", {
        ...descriptor,
        set(callback) {
          descriptor.set.call(this, (event) => completed.resolve(() => callback.call(this, event)));
        },
      });
      const set = window.setTimeout;
      let expire;
      window.setTimeout = (fn, delay, ...args) => {
        if (delay === 5000) expire = fn;
        return set(fn, delay, ...args);
      };
      try {
        const erase = store.invalidateScope("a", undefined, (inTransaction) =>
          phases.push(inTransaction),
        );
        // The database has committed, but the SDK's completion notification was delayed.
        const notify = await completed.promise;
        expire();
        notify();
        await erase;
        return [localStorage.getItem("flower.offline-pending-erasures.v1"), phases];
      } finally {
        IDBObjectStore.prototype.delete = remove;
        window.setTimeout = set;
        Object.defineProperty(IDBTransaction.prototype, "oncomplete", descriptor);
      }
    });
    assert.deepEqual(queued, [null, [true, "delete views"]]);
  },
);

test(
  "an unknown erasure blocks cached data and still permits online views",
  { timeout: 15_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const { startOfflineWatch } = await import("/sdk/offline-watch.js");
      const lease = await offlineStore.claim("Alice", "routes");
      await offlineStore.save(lease, {
        confirmedAt: 1,
        snapshot: {
          id: 1n,
          history: null,
          value: "private cached route",
          revision: 1n,
          reset: true,
        },
      });
      const journal = "flower.offline-pending-erasures.v1";
      const unknown = JSON.stringify([{ scope: "Alice", id: "1", guard: { key: "routes" } }]);
      localStorage.setItem(journal, unknown);
      const initial = Promise.withResolvers();
      const confirmed = Promise.withResolvers();
      const states = [];
      let stream;
      const watch = startOfflineWatch(
        "Alice",
        "routes",
        new AbortController().signal,
        (callbacks) => {
          stream = callbacks;
          return { cancel() {} };
        },
        {
          scope: { account: "Alice" },
          version: "1",
          onState(state) {
            states.push([state.kind, state.snapshot?.value ?? null]);
            initial.resolve();
            if (state.kind === "confirmed") confirmed.resolve();
          },
        },
      );
      await initial.promise;
      stream.onSnapshot({
        id: 1n,
        history: null,
        value: "fresh online route",
        revision: 2n,
        reset: true,
      });
      await confirmed.promise;
      watch.cancel();
      return { states, preserved: localStorage.getItem(journal) === unknown };
    });
    assert.deepEqual(result, {
      states: [
        ["empty", null],
        ["confirmed", "fresh online route"],
      ],
      preserved: true,
    });
  },
);
