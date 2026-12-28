import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

const { createClient } = await import(process.env.FLOWER_TEST_ENTRY);
const tokens = JSON.parse(process.env.FLOWER_ROUTE_TOKENS);
const alice = { account: "local-1", organization: "depot" };
const karim = { account: "local-2", organization: "depot" };

function dispatcher(endpoint = process.env.FLOWER_ENDPOINT) {
  const client = createClient({
    endpoint,
    db: "sdk",
    module: "routes",
    credentials: () => tokens.dispatcher,
  });
  return async (name, args) => {
    const reply = await client.mutate(name, args, { signal: AbortSignal.timeout(10_000) });
    assert.ok(reply.ok, `dispatch ${name} failed: ${reply.error?.code}`);
  };
}

async function browserProfile(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), "flower-offline-"));
  let context;
  t.after(async () => {
    try {
      await context?.close();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
  return {
    async reopen() {
      await context?.close();
      context = await chromium.launchPersistentContext(directory, {
        executablePath: process.env.CHROME_BIN,
        ...options,
      });
      context.setDefaultTimeout(10_000);
      return context;
    },
  };
}

async function pageAt(context, url) {
  const page = await context.newPage();
  await page.goto(url);
  return page;
}

async function start(
  page,
  token,
  scope,
  { delay = false, version = "1", mount = "/", deltas = false } = {},
) {
  await page.evaluate(
    async ({ token, scope, delay, version, mount, deltas }) => {
      const { createClient } = await import("/sdk/index.js");
      window.client = createClient({
        endpoint: new URL(mount, location.origin),
        db: "sdk",
        module: "routes",
        credentials: () => token,
        async fetch(url, options) {
          const response = await fetch(url, options);
          // Keep a real, authorized response with its SSE body intact while
          // this tab misses the other tab's logout notification.
          if (delay && new URL(url).pathname === "/v1/watch" && response.ok) {
            window.lateSignal = options.signal;
            await new Promise((resolve) => {
              window.releaseResponse = resolve;
            });
          }
          return response;
        },
      });
      window.displays ??= [];
      window.errors = [];
      window.storageErrors = [];
      const output =
        document.querySelector("output") ??
        document.body.appendChild(document.createElement("output"));
      output.textContent = "";
      window.subscription = window.client.watchOffline(
        "my_route",
        {},
        {
          scope,
          version,
          deltas,
          onState(state) {
            // Record everything sent to the UI, including a transient stale render.
            const entry = {
              account: scope.account,
              kind: state.kind,
              value: state.snapshot?.value,
              confirmedAt: state.confirmedAt,
              revision: state.snapshot?.revision.toString(),
            };
            output.textContent = JSON.stringify(entry);
            window.displays.push(entry);
          },
          onError: (error, reconnecting) =>
            window.errors.push({ code: error.code, status: error.status, reconnecting }),
          onStorageError: (error) => window.storageErrors.push(String(error)),
        },
      );
    },
    { token, scope, delay, version, mount, deltas },
  );
}

async function displayed(page, kind, value) {
  try {
    await page.waitForFunction(
      ({ kind, value }) => {
        const shown = JSON.parse(document.querySelector("output")?.textContent || "{}");
        return shown.kind === kind && JSON.stringify(shown.value) === JSON.stringify(value);
      },
      { kind, value },
    );
  } catch (error) {
    throw new Error(
      `Waiting for ${kind} ${JSON.stringify(value)}: ${JSON.stringify(
        await page.evaluate(() => ({
          displays: window.displays,
          errors: window.errors,
          storageErrors: window.storageErrors,
        })),
      )}`,
      { cause: error },
    );
  }
  return page.locator("output").textContent().then(JSON.parse);
}

// Inspect the bytes represented by the actual object store keys and values,
// independently of the SDK's cache-reading path. Never print their contents.
async function inventory(page) {
  return page.evaluate(async () => {
    const all = [];
    for (const { name } of await indexedDB.databases()) {
      if (!name) continue;
      const db = await new Promise((resolve, reject) => {
        const open = indexedDB.open(name);
        open.onsuccess = () => resolve(open.result);
        open.onerror = () => reject(open.error);
      });
      try {
        for (const store of db.objectStoreNames) {
          const objectStore = db.transaction(store).objectStore(store);
          for (const request of [objectStore.getAllKeys(), objectStore.getAll()]) {
            all.push(
              await new Promise((resolve, reject) => {
                if (request.readyState === "done") return resolve(request.result);
                request.onsuccess = () => resolve(request.result);
                request.onerror = () => reject(request.error);
              }),
            );
          }
        }
      } finally {
        db.close();
      }
    }
    return JSON.stringify(all, (_, v) => (typeof v === "bigint" ? v.toString() : v));
  });
}

async function stored(page, marker, present) {
  const until = Date.now() + 10_000;
  do {
    const records = await inventory(page);
    assert.ok(
      Object.values(tokens).every((token) => !records.includes(token)),
      "credentials in IndexedDB",
    );
    if (records.includes(marker) === present) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  } while (Date.now() < until);
  assert.fail(`Expected IndexedDB to ${present ? "contain" : "exclude"} ${marker}`);
}

test("a sparse route update persists, reconnects at a full cut and clears on revocation", async (t) => {
  const proxy = await harness(t);
  const browser = await browserProfile(t);
  const dispatch = dispatcher();
  const driver = "delta-driver";
  const token = randomUUID();
  const scope = { account: driver };
  const digest = hash("sha256", token);
  const parcels = Array.from({ length: 100 }, (_, i) => `delta-${String(i).padStart(3, "0")}`);
  await dispatch("grant", { digest, driver });
  await dispatch("assign_batch", { parcels, driver });
  let page = await pageAt(await browser.reopen(), proxy.url);
  await start(page, token, scope, { deltas: true });
  await displayed(page, "confirmed", parcels);
  const parcel = parcels[50];
  const remaining = parcels.filter((id) => id !== parcel);
  await dispatch("assign", { parcel, driver: "elsewhere" });
  await displayed(page, "confirmed", remaining);
  await stored(page, parcel, false);

  proxy.offline(true);
  page = await pageAt(await browser.reopen(), proxy.url);
  // A snapshot-only reader can recover the complete result of a patch.
  await start(page, token, scope);
  await displayed(page, "cached", remaining);
  await dispatch("assign", { parcel, driver });
  proxy.offline(false);
  await displayed(page, "confirmed", parcels);
  await page.reload();
  await start(page, token, scope, { deltas: true });
  await displayed(page, "confirmed", parcels);
  await dispatch("grant", { digest, driver: null });
  await page.waitForFunction(() =>
    window.errors.some((e) => [401, 403].includes(e.status) && !e.reconnecting),
  );
  await displayed(page, "empty");
  await stored(page, parcel, false);
});

test("a confirmed route survives browser restart, reassignment, and revocation", {
  timeout: 90_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t);
  const dispatch = dispatcher();
  const parcel = "morning-parcel";
  await dispatch("assign", { parcel, driver: "Alice" });

  proxy.offline(true);
  let page = await pageAt(await profile.reopen(), proxy.url);
  await start(page, tokens.alice, alice);
  await displayed(page, "empty");
  await page.waitForFunction(() => window.errors.some((e) => e.reconnecting));
  proxy.offline(false);
  const first = await displayed(page, "confirmed", [parcel]);
  assert.ok(Number.isFinite(first.confirmedAt) && first.confirmedAt > 0);
  await stored(page, parcel, true);

  proxy.offline(true);
  page = await pageAt(await profile.reopen(), proxy.url);
  // A renewed token for the same stable account must find the same route.
  await start(page, tokens.aliceRenewed, alice);
  const cached = await displayed(page, "cached", [parcel]);
  assert.equal(cached.confirmedAt, first.confirmedAt);
  assert.equal(cached.revision, first.revision);
  await dispatch("assign", { parcel, driver: "Karim" });
  const recipient = createClient({
    endpoint: process.env.FLOWER_ENDPOINT,
    db: "sdk",
    module: "routes",
    credentials: () => tokens.karim,
  });
  const reassigned = await recipient.query("my_route", {}, { signal: AbortSignal.timeout(10_000) });
  assert.ok(reassigned.ok);
  assert.deepEqual(reassigned.value, [parcel]);
  assert.equal((await displayed(page, "cached", [parcel])).confirmedAt, first.confirmedAt);

  proxy.offline(false);
  const emptyRoute = await displayed(page, "confirmed", []);
  const fresh = await page.evaluate(async () => {
    const reply = await window.client.query(
      "my_route",
      {},
      { signal: AbortSignal.timeout(10_000) },
    );
    if (!reply.ok) throw new Error(reply.error.code);
    return reply.value;
  });
  assert.deepEqual(emptyRoute.value, fresh);
  await stored(page, parcel, false);

  // Reopen while disconnected to prove a valid empty result was persisted.
  proxy.offline(true);
  page = await pageAt(await profile.reopen(), proxy.url);
  await start(page, tokens.aliceRenewed, alice);
  assert.equal((await displayed(page, "cached", [])).confirmedAt, emptyRoute.confirmedAt);
  await dispatch("grant", { digest: hash("sha256", tokens.aliceRenewed), driver: null });
  proxy.offline(false);
  await page.waitForFunction(() =>
    window.errors.some((e) => [401, 403].includes(e.status) && !e.reconnecting),
  );
  await displayed(page, "empty");

  proxy.offline(true);
  page = await pageAt(await profile.reopen(), proxy.url);
  await start(page, tokens.aliceRenewed, alice);
  await page.waitForFunction(() => window.errors.some((e) => e.reconnecting));
  await displayed(page, "empty");
  assert.ok(await page.evaluate(() => window.displays.every((state) => state.kind === "empty")));
});

async function delayNotices(page) {
  await page.evaluate(() => {
    const pending = [];
    let blocked = true;
    function hold(target, type) {
      target.addEventListener(
        type,
        (event) => {
          if (!blocked) return;
          event.stopImmediatePropagation();
          pending.push([target, event]);
        },
        true,
      );
    }
    // Only notification delivery is paused. The SDK still reads current
    // localStorage values and checks committed IndexedDB generations.
    hold(window, "storage");
    const NativeChannel = BroadcastChannel;
    window.BroadcastChannel = class extends NativeChannel {
      constructor(name) {
        super(name);
        hold(this, "message");
      }
    };
    window.hasDeferredBroadcast = () => pending.some(([target]) => target !== window);
    window.releaseNotices = () => {
      blocked = false;
      for (const [target, event] of pending.splice(0)) target.dispatchEvent(event);
    };
  });
}

test("an invalidated tab cannot render or restore a delayed driver response", {
  timeout: 100_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t);
  const dispatch = dispatcher();
  const a = "alice-private-parcel";
  const k = "karim-private-parcel";
  await dispatch("assign", { parcel: a, driver: "tab-alice" });
  await dispatch("assign", { parcel: k, driver: "tab-karim" });
  let context = await profile.reopen();
  for (let attempt = 0; attempt < 2; attempt++) {
    proxy.offline(false);
    const active = await pageAt(context, proxy.url);
    await start(active, tokens.tabAlice, alice);
    await displayed(active, "confirmed", [a]);
    await stored(active, a, true);
    const late = await pageAt(context, proxy.url);
    await delayNotices(late);
    await start(late, tokens.tabAlice, alice, { delay: true });
    await displayed(late, "cached", [a]);
    await late.waitForFunction(() => !!window.releaseResponse);
    const rendered = await late.evaluate(() => window.displays.length);

    await active.evaluate(async (scope) => {
      await window.client.invalidateOfflineScope(scope);
      window.client.invalidateIdentity();
    }, alice);
    await displayed(active, "empty");
    const switched = await active.evaluate(() => window.displays.length);
    await start(active, tokens.tabKarim, karim);
    await displayed(active, "confirmed", [k]);
    await stored(active, a, false);
    await late.waitForFunction(() => window.hasDeferredBroadcast());
    assert.equal(await late.evaluate(() => window.lateSignal.aborted), false);
    await late.evaluate(() => window.releaseResponse());
    // The durable check must reject the old session before any UI callback,
    // even while its notifications are still held. Aborting proves the SDK has
    // consumed the released response and made its decision.
    await late.waitForFunction(() => window.lateSignal.aborted);
    await stored(late, a, false);
    await displayed(late, "empty");
    await late.evaluate(() => window.releaseNotices());
    assert.ok(
      await late.evaluate(
        (from) => window.displays.slice(from).every((s) => s.kind === "empty"),
        rendered,
      ),
    );
    assert.ok(
      await active.evaluate(
        (from) =>
          window.displays
            .slice(from)
            .every(
              (s) =>
                s.account === "local-2" &&
                (s.value === undefined || !s.value.includes("alice-private-parcel")),
            ),
        switched,
      ),
    );

    proxy.offline(true);
    context = await profile.reopen();
    const restartedAlice = await pageAt(context, proxy.url);
    await start(restartedAlice, tokens.tabAlice, alice);
    await restartedAlice.waitForFunction(() => window.errors.some((e) => e.reconnecting));
    await displayed(restartedAlice, "empty");
    assert.ok(
      await restartedAlice.evaluate(() => window.displays.every((s) => s.kind === "empty")),
    );
    const restartedKarim = await pageAt(context, proxy.url);
    await start(restartedKarim, tokens.tabKarim, karim);
    await displayed(restartedKarim, "cached", [k]);
    await stored(restartedKarim, a, false);
    await restartedAlice.close();
    await restartedKarim.close();
  }
});

test("Flower changing a live principal clears the whole old scope", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t);
  const dispatch = dispatcher();
  const parcel = "principal-change-parcel";
  const token = tokens.reauthenticated;
  await dispatch("assign", { parcel, driver: "first-driver" });

  const context = await profile.reopen();
  const page = await pageAt(context, proxy.url);
  // A second format version leaves a second cached view in the old scope.
  await start(page, token, alice, { version: "older" });
  await displayed(page, "confirmed", [parcel]);
  await page.evaluate(() => window.subscription.cancel());
  await start(page, token, alice);
  await displayed(page, "confirmed", [parcel]);
  await stored(page, parcel, true);
  await dispatch("grant", { digest: hash("sha256", token), driver: "replacement-driver" });
  await page.waitForFunction(() =>
    window.errors.some((e) => e.code === "watch_scope_changed" && !e.reconnecting),
  );
  await displayed(page, "empty");
  await stored(page, parcel, false);

  await start(page, token, karim);
  await displayed(page, "confirmed", []);
  assert.ok(
    await page.evaluate(() =>
      window.displays
        .filter((s) => s.account === "local-2")
        .every((s) => !s.value?.includes("principal-change-parcel")),
    ),
  );
});

test("live delivery survives a storage outage and respects a logout before its broadcast", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t);
  const dispatch = dispatcher();
  const driver = "outage-driver";
  const token = tokens.outage;
  const first = "offline-1";
  const second = "offline-2";
  await dispatch("assign", { parcel: first, driver });

  // Keep reads functional so the browser can find an actual saved value.
  // Fail only the write and the independent generation check before delivery.
  async function failStorage(page) {
    await page.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      for (const name of ["save", "ifCurrent"]) {
        offlineStore[name] = async () => {
          throw new DOMException(`Unavailable: ${name}`, "InvalidStateError");
        };
      }
    });
  }

  const context = await profile.reopen();
  const active = await pageAt(context, proxy.url);
  await start(active, token, alice);
  await displayed(active, "confirmed", [first]);
  await stored(active, first, true);
  await failStorage(active);

  const late = await pageAt(context, proxy.url);
  await delayNotices(late);
  await failStorage(late);
  await start(late, token, alice, { delay: true });
  await late.waitForFunction(() => !!window.releaseResponse);
  await displayed(late, "empty");
  assert.ok(await late.evaluate(() => window.storageErrors.some((e) => e.includes("ifCurrent"))));

  await dispatch("assign", { parcel: second, driver });
  await displayed(active, "confirmed", [first, second]);
  assert.ok(
    await active.evaluate(() =>
      ["save", "ifCurrent"].every((name) => window.storageErrors.some((e) => e.includes(name))),
    ),
  );
  await stored(active, second, false);

  const control = await pageAt(context, proxy.url);
  const stampBefore = await control.evaluate(() => JSON.stringify({ ...localStorage }));
  assert.ok(![token, first, second, alice.account].some((value) => stampBefore.includes(value)));
  await control.evaluate(async (scope) => {
    const { createClient } = await import("/sdk/index.js");
    const client = createClient({ endpoint: location.origin, db: "sdk", module: "routes" });
    await client.invalidateOfflineScope(scope);
  }, alice);
  assert.notEqual(await late.evaluate(() => JSON.stringify({ ...localStorage })), stampBefore);
  // This idle tab receives no further snapshot. Its normal broadcast clears
  // the screen, while the other tab's copy of that same notice is still held.
  await displayed(active, "empty");
  await late.waitForFunction(() => window.hasDeferredBroadcast());
  assert.equal(await late.evaluate(() => window.lateSignal.aborted), false);
  await late.evaluate(() => window.releaseResponse());
  await late.waitForFunction(() => window.lateSignal.aborted);
  assert.ok(await late.evaluate(() => window.storageErrors.some((e) => e.includes("save"))));
  assert.ok(await late.evaluate(() => window.displays.every((state) => state.kind === "empty")));
  await stored(control, first, false);
  await stored(control, second, false);
});

test("one browser profile restores the right route for /a, /b and /a/", {
  timeout: 60_000,
}, async (t) => {
  const routes = new Map([
    ["/a", "parcel-on-a"],
    ["/b", "parcel-on-b"],
  ]);
  const driver = "mount-driver";
  await dispatcher(process.env.FLOWER_ENDPOINT)("assign", { parcel: routes.get("/a"), driver });
  await dispatcher(process.env.FLOWER_SECONDARY_ENDPOINT)("assign", {
    parcel: routes.get("/b"),
    driver,
  });
  const proxy = await harness(t);
  const profile = await browserProfile(t);
  let context = await profile.reopen();
  const confirmations = new Map();

  async function observe(mount, kind) {
    const canonical = mount.replace(/\/$/, "");
    const parcel = routes.get(canonical);
    const page = await pageAt(context, proxy.url);
    await Promise.all([
      page.waitForRequest(
        (req) => req.method() === "POST" && new URL(req.url()).pathname === `${canonical}/v1/watch`,
      ),
      start(page, tokens.mounts, alice, { mount }),
    ]);
    const state = await displayed(page, kind, kind === "empty" ? undefined : [parcel]);
    if (kind !== "confirmed")
      await page.waitForFunction(() => window.errors.some((e) => e.reconnecting));
    // Include all callbacks, even a wrong cached route immediately replaced by Flower.
    const renders = await page.evaluate(() => window.displays);
    for (const render of renders) {
      if (render.kind !== "empty") assert.deepEqual(render.value, [parcel], mount);
      if (kind === "cached") assert.notEqual(render.kind, "confirmed", mount);
      if (kind === "empty") assert.equal(render.kind, "empty", mount);
    }
    await page.close();
    return state;
  }

  for (const mount of routes.keys()) {
    confirmations.set(mount, await observe(mount, "confirmed"));
  }
  proxy.offline(true);
  context = await profile.reopen();
  for (const mount of ["/a", "/b", "/a/"]) {
    const cached = await observe(mount, "cached");
    const confirmed = confirmations.get(mount.replace(/\/$/, ""));
    assert.equal(cached.confirmedAt, confirmed.confirmedAt, mount);
    assert.equal(cached.revision, confirmed.revision, mount);
  }

  // Start /b's offline read and log out of /a/ in the same JS turn. The
  // pending /b admission must still restore its own parcel on this page.
  const control = await pageAt(context, proxy.url);
  await control.evaluate(
    async ({ scope, token }) => {
      const { createClient } = await import("/sdk/index.js");
      const config = { db: "sdk", module: "routes", credentials: () => token };
      const a = createClient({ ...config, endpoint: new URL("/a/", location.origin) });
      const b = createClient({ ...config, endpoint: new URL("/b", location.origin) });
      window.displays = [];
      window.subscription = b.watchOffline(
        "my_route",
        {},
        {
          scope,
          version: "1",
          onState: (state) => window.displays.push([state.kind, state.snapshot?.value ?? null]),
        },
      );
      await a.invalidateOfflineScope(scope);
    },
    { scope: alice, token: tokens.mounts },
  );
  await control.waitForFunction(() => window.subscription.latest?.kind === "cached");
  const states = await control.evaluate(() => window.displays);
  assert.deepEqual(
    states.filter(([kind]) => kind !== "empty"),
    [["cached", [routes.get("/b")]]],
  );
  context = await profile.reopen();
  await observe("/a", "empty");
  assert.equal((await observe("/b", "cached")).confirmedAt, confirmations.get("/b").confirmedAt);
});

test("a live-only view resumes from the back/forward cache and clears on logout", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t, {
    ignoreDefaultArgs: ["--disable-back-forward-cache"],
  });
  const context = await profile.reopen();
  const page = await pageAt(context, proxy.url);
  const token = randomUUID();
  const driver = "resume-driver";
  const dispatch = dispatcher();
  await dispatch("grant", { digest: hash("sha256", token), driver });
  await page.evaluate(async () => {
    Object.defineProperty(window, "indexedDB", {
      get() {
        throw new DOMException("IndexedDB unavailable", "SecurityError");
      },
    });
    window.BroadcastChannel = undefined;
    window.addEventListener("pageshow", (event) => {
      window.restoredFromCache = event.persisted;
    });
  });
  await start(page, token, alice);
  await displayed(page, "confirmed", []);
  assert.ok(await page.evaluate(() => window.storageErrors.length > 0));
  // Let Chrome freeze the page while the live watch has no open HTTP stream.
  proxy.offline(true);
  await displayed(page, "cached", []);
  await page.goto("about:blank");
  await dispatch("assign", { parcel: "parcel-after-resume", driver });
  await page.goBack({ waitUntil: "commit" });
  await page.waitForFunction(() => window.restoredFromCache === true);
  proxy.offline(false);
  await displayed(page, "confirmed", ["parcel-after-resume"]);
  const control = await pageAt(context, proxy.url);
  await control.evaluate(async (scope) => {
    const { createClient } = await import("/sdk/index.js");
    const client = createClient({ endpoint: location.origin, db: "sdk", module: "routes" });
    await client.invalidateOfflineScope(scope);
  }, alice);
  await displayed(page, "empty");
});

test("an idle tab and a restored page clear revoked data without BroadcastChannel", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const profile = await browserProfile(t, {
    ignoreDefaultArgs: ["--disable-back-forward-cache"],
  });
  const context = await profile.reopen();
  const token = randomUUID();
  const parcel = "idle-private-parcel";
  const driver = "idle-driver";
  const dispatch = dispatcher();
  await dispatch("grant", { digest: hash("sha256", token), driver });
  await dispatch("assign", { parcel, driver });
  const idle = await pageAt(context, proxy.url);
  const restored = await pageAt(context, proxy.url);
  for (const page of [idle, restored]) {
    await page.evaluate(() => {
      window.BroadcastChannel = undefined;
    });
  }
  await restored.evaluate(() => {
    // A resumed page can miss the notification that would clear an active tab.
    window.addEventListener("storage", (e) => e.stopImmediatePropagation(), true);
    window.addEventListener("pageshow", (e) => {
      window.restoredFromCache = e.persisted;
    });
  });
  for (const page of [idle, restored]) {
    await start(page, token, alice);
    await displayed(page, "confirmed", [parcel]);
  }
  proxy.offline(true);
  for (const page of [idle, restored]) await displayed(page, "cached", [parcel]);
  await restored.goto("about:blank");

  const sender = await pageAt(context, proxy.url);
  await sender.evaluate(async (scope) => {
    const { createClient } = await import("/sdk/index.js");
    const client = createClient({ endpoint: location.origin, db: "sdk", module: "routes" });
    await client.invalidateOfflineScope(scope);
  }, alice);
  await displayed(idle, "empty");

  // Restoring a document fires pageshow, without a new load event.
  await restored.goBack({ waitUntil: "commit" });
  await restored.waitForFunction(() => window.restoredFromCache === true);
  await displayed(restored, "empty");
});

test("a late 403 body respects a committed logout from a tab without Web Storage", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  for (const {
    delayed,
    queued = false,
    logout = false,
    readBlocked = false,
    restrictReader = false,
  } of [
    { queued: true, readBlocked: true, logout: true },
    { delayed: "read" },
    { delayed: "save" },
    { delayed: "ifCurrent" },
    { delayed: "current" },
    { delayed: "read", logout: true },
    { queued: true },
    { queued: true, logout: true },
    { queued: true, readBlocked: true },
    { restrictReader: true },
    { restrictReader: true, logout: true },
  ]) {
    const context = await browser.newContext();
    const writer = await pageAt(context, proxy.url);
    const reader = await pageAt(context, proxy.url);
    const restricted = restrictReader ? reader : writer;
    await restricted.evaluate(() => {
      Object.defineProperty(window, "localStorage", {
        get() {
          throw new DOMException("Web Storage unavailable", "SecurityError");
        },
      });
    });
    // Lose both notification transports in the reader, independent of which
    // tab is denied Web Storage. Only the durable proof can settle the body.
    await reader.evaluate(() => {
      window.BroadcastChannel = undefined;
      window.addEventListener("storage", (event) => event.stopImmediatePropagation(), true);
    });
    const pending = await reader.evaluate(
      async ({ scope, queued, readBlocked, restrictReader, delayed }) => {
        const { createClient } = await import("/sdk/index.js");
        const headersErased = Promise.withResolvers();
        const checked = Promise.withResolvers();
        window.bodyChecked = checked.promise;
        // Hold real cache work just before its transaction until the 403
        // has invalidated its lease. It must not retire its own diagnostic.
        const started = Promise.withResolvers();
        const finished = Promise.withResolvers();
        if (delayed) {
          const { offlineStore } = await import("/sdk/offline-store.js");
          const original = offlineStore[delayed].bind(offlineStore);
          offlineStore[delayed] = async (...args) => {
            started.resolve();
            await headersErased.promise;
            try {
              return await original(...args);
            } finally {
              finished.resolve();
            }
          };
        }
        // Wait until the public watch has erased the view or journaled the failure,
        // and until the later diagnostic has finished its shared-lock check.
        const request = navigator.locks.request.bind(navigator.locks);
        let bodySent = false;
        let failErase = false;
        let erased = false;
        const transaction = IDBDatabase.prototype.transaction;
        IDBDatabase.prototype.transaction = function (stores, mode, options) {
          if (failErase && mode === "readwrite") {
            failErase = false;
            throw new DOMException("Temporary erase failure", "UnknownError");
          }
          if (bodySent && readBlocked && mode === "readonly") {
            throw new DOMException("Database still unavailable", "UnknownError");
          }
          return transaction.call(this, stores, mode, options);
        };
        navigator.locks.request = (name, options, work) =>
          request(name, options, async (...args) => {
            const value = await work(...args);
            if (name.startsWith("flower.offline-admission.v1:")) {
              if (options.mode === "exclusive") {
                erased = true;
                headersErased.resolve();
              } else if (bodySent) checked.resolve();
            }
            return value;
          });
        let needsSnapshot = delayed === "save" || delayed === "ifCurrent";
        const client = createClient({
          endpoint: location.origin,
          db: "sdk",
          module: "routes",
          async fetch() {
            if (needsSnapshot) {
              needsSnapshot = false;
              return new Response('event: snapshot\ndata: {"revision":1,"value":[]}\n\n', {
                headers: { "content-type": "text/event-stream" },
              });
            }
            if (delayed === "current")
              window.dispatchEvent(new PageTransitionEvent("pageshow", { persisted: true }));
            if (delayed) await started.promise;
            failErase = queued;
            let cancelled = false;
            return new Response(
              new ReadableStream({
                start(controller) {
                  window.releaseBody = () => {
                    if (cancelled) return false;
                    bodySent = true;
                    controller.enqueue(
                      new TextEncoder().encode(
                        JSON.stringify({
                          ok: false,
                          code: "unauthorized",
                          message: "private parcel address",
                        }),
                      ),
                    );
                    controller.close();
                    return true;
                  };
                },
                cancel() {
                  cancelled = true;
                },
              }),
              { status: 403 },
            );
          },
        });
        window.diagnostics = [];
        window.visibleAfterErase = [];
        window.verificationFailed = false;
        window.sub = client.watchOffline(
          "my_route",
          {},
          {
            scope,
            version: "1",
            onState(state) {
              if (erased && state.kind !== "empty") window.visibleAfterErase.push(state.kind);
            },
            onStorageError() {
              if (bodySent) window.verificationFailed = true;
            },
            onError(error, reconnecting) {
              // Closing the snapshot stream above initiates the refused reconnect.
              if (reconnecting && error.kind === "transport") return;
              window.diagnostics.push(error.message);
            },
          },
        );
        await headersErased.promise;
        if (delayed) await finished.promise;
        return (
          !restrictReader && localStorage.getItem("flower.offline-pending-erasures.v1") !== null
        );
      },
      { scope: alice, queued, readBlocked, restrictReader, delayed },
    );
    assert.equal(pending, queued);
    if (logout)
      await writer.evaluate(async (scope) => {
        const { createClient } = await import("/sdk/index.js");
        const client = createClient({ endpoint: location.origin, db: "sdk", module: "routes" });
        await client.invalidateOfflineScope(scope);
      }, alice);
    const result = await reader.evaluate(async () => {
      const delivered = window.releaseBody();
      if (delivered) await window.bodyChecked;
      return {
        delivered,
        kind: window.sub.latest?.kind,
        errors: window.diagnostics,
        visibleAfterErase: window.visibleAfterErase,
        verificationFailed: window.verificationFailed,
      };
    });
    // The SDK may already have cancelled the stream after logout. A live
    // login must still consume the body and deliver its proven diagnostic.
    if (!logout) assert.equal(result.delivered, true);
    assert.equal(result.kind, "empty");
    assert.deepEqual(result.visibleAfterErase, []);
    if (readBlocked && result.delivered) assert.equal(result.verificationFailed, true);
    assert.deepEqual(result.errors, logout || readBlocked ? [] : ["private parcel address"]);
    await context.close();
  }
});

test("an unleased reader fences delayed live values and errors using IndexedDB", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  for (const [full, logout] of [
    [false, false],
    [false, true],
    [true, false],
    [true, true],
  ]) {
    const context = await browser.newContext();
    const reader = await pageAt(context, proxy.url);
    const writer = await pageAt(context, proxy.url);
    await (full ? writer : reader).evaluate(() => {
      Object.defineProperty(window, "localStorage", {
        get() {
          throw new DOMException("Web Storage unavailable", "SecurityError");
        },
      });
    });
    await reader.evaluate(
      async ({ scope, full }) => {
        if (full) {
          const { offlineStore } = await import("/sdk/offline-store.js");
          // A full lease table still lets the reader observe IndexedDB's erase order.
          await Promise.all(
            Array.from({ length: 512 }, (_, i) => offlineStore.claim("capacity", String(i))),
          );
        }
        window.BroadcastChannel = undefined;
        window.addEventListener("storage", (event) => event.stopImmediatePropagation(), true);
        const { createClient } = await import("/sdk/index.js");
        const release = Promise.withResolvers();
        window.releaseResponses = release.resolve;
        window.results = {};
        window.initial = [];
        window.arrived = [];
        for (const kind of ["value", "error"]) {
          const client = createClient({
            endpoint: location.origin,
            db: "sdk",
            module: "routes",
            async fetch() {
              window.arrived.push(kind);
              await release.promise;
              if (kind === "error")
                return Response.json(
                  { ok: false, code: "PRIVATE", message: "private error" },
                  { status: 422 },
                );
              return new Response(
                new ReadableStream({
                  start(controller) {
                    controller.enqueue(
                      new TextEncoder().encode(
                        'event: snapshot\ndata: {"revision":1,"value":"private value"}\n\n',
                      ),
                    );
                  },
                }),
                { headers: { "content-type": "text/event-stream" } },
              );
            },
          });
          client.watchOffline(
            "my_route",
            {},
            {
              scope,
              version: kind,
              onState(state) {
                if (!window.initial.includes(kind)) window.initial.push(kind);
                else window.results[kind] = state.snapshot?.value ?? state.kind;
              },
              onError(error) {
                window.results[kind] = error.message;
              },
            },
          );
        }
      },
      { scope: alice, full },
    );
    await reader.waitForFunction(() => window.arrived.length === 2 && window.initial.length === 2);
    if (logout) {
      await writer.evaluate(async (scope) => {
        const { createClient } = await import("/sdk/index.js");
        await createClient({
          endpoint: location.origin,
          db: "sdk",
          module: "routes",
        }).invalidateOfflineScope(scope);
      }, alice);
    }
    await reader.evaluate(() => window.releaseResponses());
    await reader.waitForFunction(() => Object.keys(window.results).length === 2);
    const results = await reader.evaluate(() => window.results);
    assert.deepEqual(
      results,
      logout
        ? { value: "empty", error: "empty" }
        : { value: "private value", error: "private error" },
    );
    await context.close();
  }
});
