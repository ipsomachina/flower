import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";
import test from "node:test";
import {
  assertNoSecrets,
  call,
  enqueue,
  expireReceipts,
  profile,
  routes,
  sessionAlice,
  startQueue,
  tokens,
  until,
} from "./action-harness.mjs";
import { harness } from "./harness.mjs";

const dispatch = routes();
const driver = "Alice";
const method = "mark_delivered";
const renewed = { ...sessionAlice, credentials: tokens.actionRenewed };
const karim = { account: "K", organization: "depot", credentials: tokens.karim };
const auth = (token, driver) =>
  call(dispatch, "mutate", "grant", { digest: hash("sha256", token), driver });
const assign = (parcel, driver = "Alice") => call(dispatch, "mutate", "assign", { parcel, driver });
const count = (parcel) => call(dispatch, "query", "delivery_count", { parcel, driver });
const proof = (token, intent) => call(routes(token), "query", "delivery_proof", { intent });

async function fixture(t, extraRoute) {
  const mounts = { "/a": process.env.FLOWER_ENDPOINT, "/b": process.env.FLOWER_SECONDARY_ENDPOINT };
  const proxy = await harness(t, mounts, extraRoute);
  const browser = await profile(t, proxy.url);
  const parcel = `p-${randomUUID()}`;
  const intent = randomUUID();
  await assign(parcel);
  t.after(() => assign(parcel, "archive"));
  return { mounts, proxy, browser, parcel, intent };
}
async function twoTabs(browser, proxy, expectedKey) {
  const a = await browser.open(true);
  const b = await a.context().newPage();
  await b.goto(proxy.url);
  await Promise.all([startQueue(a, { session: renewed }), startQueue(b, { session: renewed })]);
  const replay = expectedKey ? proxy.delayNextMutation(tokens.actionRenewed) : undefined;
  proxy.offline(false);
  await a.context().setOffline(false);
  const resumed = Promise.all([a, b].map((page) => page.evaluate(() => window.q.resume())));
  if (replay) {
    const arrived = await replay.arrived;
    replay.release();
    assert.equal(arrived.key, expectedKey);
    assert.equal(arrived.matched, true);
  }
  await resumed;
  return [a, b];
}
function diagnostic(t, name, effects, proxy) {
  t.diagnostic(
    `${name}: Flower delivery_count=${effects}, proxy mutation requests=${proxy.mutationCount}, duplicate replies=${proxy.duplicateCount}`,
  );
}
test("a cold, actually offline restart preserves an unsent gesture; reassignment refuses Alice's first delivery", {
  timeout: 60_000,
}, async (t) => {
  const { proxy, browser, parcel, intent } = await fixture(t);
  let page = await browser.open(true);
  assert.equal(await page.evaluate(() => navigator.onLine), false);
  assert.equal(
    await page.evaluate(() =>
      fetch("/probe", { cache: "no-store" }).then(
        () => true,
        () => false,
      ),
    ),
    false,
  );
  await startQueue(page);
  const row = await enqueue(page, parcel, intent);
  assert.equal(row.certainty, "never-sent");
  await browser.close();
  await assign(parcel, "Karim");
  page = await browser.open(true);
  await startQueue(page, { session: renewed });
  const fromDisk = await page.evaluate((id) => window.q.get("mark_delivered", id), row.id);
  assert.equal(fromDisk.certainty, "never-sent");
  assert.equal(
    await page.evaluate(() =>
      fetch("/probe", { cache: "no-store" }).then(
        () => true,
        () => false,
      ),
    ),
    false,
  );
  assert.equal(proxy.mutationCount, 0);
  const first = proxy.delayNextMutation(tokens.actionRenewed);
  await page.context().setOffline(false);
  const arrived = await first.arrived;
  first.release();
  assert.ok(arrived.matched, "the wire used Alice's current credential");
  assert.match(arrived.key, /^f1:/);
  const rejected = await until(page, row.id, ["rejected"]);
  assert.equal(rejected.certainty, "decided");
  assert.equal(rejected.receipt.refusal.code, "PARCEL_REASSIGNED");
  assert.ok(rejected.receipt.refusal.message.length > 0);
  assert.equal(rejected.receipt.metadata.duplicate, false);
  const effects = await count(parcel);
  assert.equal(effects, 0);
  assert.equal(proxy.mutationCount, 1);
  assert.equal(proxy.duplicateCount, 0);
  await assertNoSecrets(page);
  diagnostic(t, "reassigned before first send", effects, proxy);
});

async function mountExample(page, session = sessionAlice, nextMount = "/a", settings = {}) {
  return page.evaluate(
    async ({ session, nextMount, settings }) => {
      const { mountDeliveryScreen } = await import("/sdk/mark-delivered.js");
      const app =
        document.querySelector("main") ?? document.body.appendChild(document.createElement("main"));
      window.screenSession = session;
      window.screenLogin = new AbortController();
      let reads = 0;
      window.screenHandle = mountDeliveryScreen(app, {
        ...settings,
        get endpoint() {
          return new URL(reads++ === 0 ? "/a" : nextMount, location.origin);
        },
        db: "sdk",
        module: "routes",
        session: () => window.screenSession,
        signal: window.screenLogin.signal,
      });
      return reads;
    },
    { session, nextMount, settings },
  );
}

async function loseCommitted(t, { reassign = true } = {}) {
  const f = await fixture(t);
  const { proxy, browser, parcel, intent } = f;
  await startQueue(browser.page);
  const lost = proxy.dropNextMutation(tokens.actionAlice);
  const action = await enqueue(browser.page, parcel, intent);
  const { reply, key, matched } = await lost;
  proxy.offline(true);
  assert.equal(reply.ok, true);
  assert.equal(reply.duplicate, false);
  assert.ok(matched);
  await browser.close();
  assert.equal(await count(parcel), 1);
  // By default a fresh execution would succeed and increment the oracle a second time.
  if (reassign) await assign(parcel);
  return { ...f, action, key };
}

test("a lost committed response, browser exit and two resumed tabs recover one Flower effect", {
  timeout: 60_000,
}, async (t) => {
  const { proxy, browser, parcel, action, key } = await loseCommitted(t);
  const [a, b] = await twoTabs(browser, proxy, key);
  const [first, second] = await Promise.all(
    [a, b].map((page) => until(page, action.id, ["confirmed"])),
  );
  assert.deepEqual(first.receipt, second.receipt);
  assert.equal(first.receipt.metadata.duplicate, true);
  assert.equal(first.receipt.value.parcel, parcel);
  assert.match(key, /^f1:/);
  const effects = await count(parcel);
  assert.equal(effects, 1);
  assert.equal(proxy.mutationCount, 2);
  assert.equal(proxy.duplicateCount, 1);
  diagnostic(t, "lost receipt and two tabs", effects, proxy);
  await assertNoSecrets(a);
  const args = { parcel, intent: first.receipt.value.intent, driver };
  const otherOwner = await routes(tokens.karim).mutate(method, args, { idempotencyKey: key });
  assert.equal(otherOwner.ok, false);
  assert.equal(otherOwner.error.code, "identity_conflict");
  assert.equal(await count(parcel), 1);
  // Positive control: same payload, different request ID, assignment restored.
  // This would have been two effects even though the business proof is identical.
  await call(routes(tokens.actionRenewed), "mutate", method, args);
  assert.equal(await count(parcel), 2);
  t.diagnostic("positive control: two distinct executions of the identical gesture count as 2");
});

for (const incident of ["expired", "revoked"]) {
  test(`after commit and ${incident} recovery, two tabs expose uncertainty until authorized business proof`, {
    timeout: 60_000,
  }, async (t) => {
    const { proxy, browser, parcel, intent, action, key } = await loseCommitted(t);
    if (incident === "expired") await expireReceipts();
    else {
      await auth(tokens.actionRenewed, null);
      t.after(() => auth(tokens.actionRenewed, driver));
    }
    const [a, b] = await twoTabs(browser, proxy, key);
    const [first, second] = await Promise.all(
      [a, b].map((page) => until(page, action.id, ["verify"])),
    );
    assert.equal(first.certainty, "unknown");
    assert.equal(first.reason, second.reason);
    if (incident === "expired") assert.match(first.reason, /epoch_retired/);
    const before = proxy.mutationCount;
    assert.equal(before, 2);
    await a.evaluate(() => window.q.resume());
    const verify = await until(a, action.id, ["verify"]);
    assert.equal(verify.certainty, "unknown");
    assert.equal(proxy.mutationCount, before);
    const effects = await count(parcel);
    assert.equal(effects, 1);
    diagnostic(t, `${incident}: ${first.reason}`, effects, proxy);
    assert.equal(await proof(tokens.karim, intent), null);
    if (incident === "revoked") await auth(tokens.actionRenewed, driver);
    // Inspect a further cold restart before reconciling. Moving the phone
    // clock cannot make an expired receipt replayable again.
    const screen = await browser.open(true);
    await startQueue(screen, { session: renewed });
    assert.equal((await until(screen, action.id, ["verify"])).reason, first.reason);
    await screen.evaluate(() => {
      const now = Date.now();
      Date.now = () => now + 10 * 365 * 86_400_000;
    });
    await screen.context().setOffline(false);
    await mountExample(screen, renewed);
    await screen.getByText("Tournée confirmée par Flower").waitFor();
    // The parcel was reassigned before this proof lookup. An unrelated write
    // advances the proof query's revision without changing Alice's watch.
    await assign(randomUUID(), "archive");
    await screen.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
    await screen.getByText(/Livraison vérifiée/).waitFor();
    const reconciled = await until(screen, action.id, ["confirmed"]);
    assert.equal(reconciled.proof, `routes.delivery_evidence/${intent}`);
    assert.equal(reconciled.proofToken.database, "sdk");
    assert.equal(BigInt(reconciled.proofToken.incarnation), BigInt(`0x${key.split(":")[1]}`));
    assert.deepEqual(reconciled.receipt.value, { parcel, driver, intent, assigned_here: true });
    await screen.getByRole("button", { name: "Effacer du journal" }).waitFor();
    await screen
      .locator("main > ul")
      .first()
      .getByRole("listitem")
      .filter({ hasText: parcel })
      .getByRole("button", { name: "Marquer livré" })
      .waitFor();
    assert.equal(proxy.mutationCount, before);
    assert.equal(await count(parcel), 1);
  });
}

test("a verified delivery can be cleared while another tab watches the unchanged route", async (t) => {
  const { browser, proxy, parcel } = await loseCommitted(t, { reassign: false });
  await expireReceipts();
  proxy.offline(false);
  const page = await browser.open();
  const mount = (tab) => mountExample(tab, sessionAlice, "/a", { sharedWorker: true });
  await mount(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByText(/epoch_retired/).waitFor();
  // Both tabs now know the driver. Keep the matching guarded stream open
  // while the first tab refreshes after checking the proof.
  const peer = await page.context().newPage();
  await peer.goto(proxy.url);
  await mount(peer);
  await peer.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  await page.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();

  // The lookup now sees a newer revision, but Alice's route stays unchanged.
  await assign(randomUUID(), "archive");
  const watches = proxy.attempts;
  await page.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
  await page.getByText(/Livraison vérifiée/).waitFor();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Effacer du journal" }).click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  assert.equal(proxy.attempts, watches + 1);
  assert.equal(await count(parcel), 1);
});

for (const boundary of ["before-fetch", "after-reply", "receipt-storage"]) {
  test(`a browser exit at ${boundary} recovers from the durable claim`, {
    timeout: 60_000,
  }, async (t) => {
    const { proxy, browser, parcel, intent } = await fixture(t);
    await startQueue(browser.page, { fault: boundary });
    const row = await enqueue(browser.page, parcel, intent);
    await browser.page.waitForFunction(() => window.boundary === true);
    proxy.offline(true);
    await browser.close();
    assert.equal(await count(parcel), boundary === "before-fetch" ? 0 : 1);
    await assign(parcel);
    const [a] = await twoTabs(browser, proxy);
    const finished = await until(a, row.id, ["confirmed"]);
    assert.equal(finished.receipt.metadata.duplicate, boundary !== "before-fetch");
    const effects = await count(parcel);
    assert.equal(effects, 1);
    diagnostic(t, boundary, effects, proxy);
  });
}

test("old receipts and delayed notifications cannot cross account, organization or deployment", {
  timeout: 60_000,
}, async (t) => {
  const { proxy, browser, parcel, intent } = await fixture(t);
  const a = browser.page;
  await startQueue(a, { fault: "after-reply" });
  const row = await enqueue(a, parcel, intent);
  await a.waitForFunction(() => window.boundary);
  const previous = await a.evaluate(() => {
    const seen = window.events.length;
    window.q.lock();
    window.session = undefined;
    window.lockedQueue = window.q;
    window.releaseOldReply = window.releaseReply;
    return seen;
  });
  const reader = await a.context().newPage();
  await reader.goto(proxy.url);
  // Suppress cross-tab broadcasts in this page, including its initial open.
  await reader.evaluate(() => {
    window.BroadcastChannel = class extends EventTarget {
      postMessage() {}
      close() {}
    };
  });
  await startQueue(reader, { session: renewed });
  const done = await until(reader, row.id, ["confirmed"]);
  assert.equal(done.receipt.metadata.duplicate, true);
  for (const options of [
    { session: karim },
    { session: { ...renewed, organization: "elsewhere" } },
    { session: renewed, mount: "/b" },
  ]) {
    await startQueue(a, options);
    const before = proxy.mutationCount;
    const rows = await a.evaluate(async (id) => {
      const seen = await new Promise((resolve) => {
        const stop = window.q.observe("mark_delivered", id, (row) => {
          stop();
          resolve(Boolean(row));
        });
      });
      const seenPage = await new Promise((resolve) => {
        const stop = window.q.observePage({}, (page) => {
          stop();
          resolve(page.items.length);
        });
      });
      const refused = await window.q
        .reconcile("mark_delivered", id, {
          actionId: id,
          source: "unrelated",
          state: "confirmed",
          value: null,
        })
        .then(
          () => false,
          () => true,
        );
      await window.q.resume();
      return {
        items: (await window.q.page()).items.length,
        hit: Boolean(await window.q.get("mark_delivered", id)),
        seen,
        seenPage,
        refused,
      };
    }, row.id);
    assert.deepEqual(rows, { items: 0, hit: false, seen: false, seenPage: 0, refused: true });
    assert.equal(proxy.mutationCount, before);
    await a.evaluate(() => window.q.lock());
  }
  await a.evaluate(async () => {
    window.releaseOldReply();
    await new Promise((resolve) => setTimeout(resolve, 150));
  });
  const late = await a.evaluate(
    (previous) => window.events.slice(previous).filter(Boolean),
    previous,
  );
  assert.deepEqual(late, []);
  assert.equal(await count(parcel), 1);
  await startQueue(a, { session: renewed });
  await until(a, row.id, ["confirmed"]);
  await assertNoSecrets(a);
  await a.evaluate(() => window.q.purge());
  assert.equal((await a.evaluate(() => window.q.page())).items.length, 0);
  assert.equal(await count(parcel), 1);
});

test("an uninitialized database permits a local gesture but no mutation request", {
  timeout: 30_000,
}, async (t) => {
  const { proxy, browser, parcel, intent } = await fixture(t);
  const state = await fetch(
    new URL("/v1/retry?db=uninitialized", process.env.FLOWER_ENDPOINT),
  ).then((r) => r.json());
  assert.equal(state.initialized, false);
  await startQueue(browser.page, { db: "uninitialized" });
  const row = await enqueue(browser.page, parcel, intent);
  await browser.page.evaluate(() => window.q.resume());
  assert.ok(proxy.retryCount > 0);
  assert.equal(proxy.mutationCount, 0);
  assert.equal(row.certainty, "never-sent");
  await browser.page.evaluate((id) => window.q.cancel("mark_delivered", id), row.id);
  assert.equal((await until(browser.page, row.id, ["cancelled"])).certainty, "never-sent");
});

test("incompatible contract after crash keeps the original uncertain decision inspectable", {
  timeout: 30_000,
}, async (t) => {
  const { browser, proxy, parcel, action } = await loseCommitted(t);
  const page = await browser.open();
  proxy.offline(false);
  await startQueue(page, { contract: "routes-v2" });
  const blocked = await until(page, action.id, ["blocked"]);
  assert.equal(blocked.reason, "contract_changed");
  assert.equal(blocked.certainty, "unknown");
  const calls = proxy.mutationCount;
  await page.evaluate(() => window.q.resume());
  assert.equal(proxy.mutationCount, calls);
  assert.equal(await count(parcel), 1);
});

test("changing the server history under the same mount cannot rebind the pinned delivery", {
  timeout: 45_000,
}, async (t) => {
  const { browser, mounts, proxy, parcel, intent, action } = await loseCommitted(t);
  const other = routes(tokens.dispatcher, process.env.FLOWER_SECONDARY_ENDPOINT);
  await call(other, "mutate", "assign", { parcel, driver });
  mounts["/a"] = process.env.FLOWER_SECONDARY_ENDPOINT;
  const [page] = await twoTabs(browser, proxy);
  const blocked = await until(page, action.id, ["verify"]);
  assert.equal(blocked.reason, "wrong_history");
  assert.equal(blocked.certainty, "unknown");
  assert.equal(await count(parcel), 1);
  assert.equal(await call(other, "query", "delivery_count", { parcel, driver }), 0);
  // Both histories can answer the same user's query with identical business data.
  // Only the query token can distinguish that the replacement did not execute this action.
  const replacement = routes(tokens.actionRenewed, process.env.FLOWER_SECONDARY_ENDPOINT);
  const otherDelivery = await call(replacement, "mutate", method, { parcel, intent, driver });
  assert.deepEqual(otherDelivery, { parcel, intent, driver });
  const before = proxy.mutationCount;
  await mountExample(page, renewed);
  await page.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
  await page.getByText("La preuve provient d’un autre historique Flower.").waitFor();
  assert.equal((await until(page, action.id, ["verify"])).reason, "wrong_history");
  assert.equal(await page.getByText("Livraison vérifiée").count(), 0);
  assert.equal(proxy.mutationCount, before);
  assert.equal(await count(parcel), 1);
});

test("a known history replaced before first send needs a new gesture to adopt the deployment", {
  timeout: 45_000,
}, async (t) => {
  const { browser, mounts, proxy, parcel, intent } = await fixture(t);
  const a = browser.page;
  await startQueue(a);
  await a.evaluate(() => window.q.resume());
  await a.evaluate(() => window.q.pause());
  const first = await enqueue(a, parcel, intent);
  assert.equal(first.certainty, "never-sent");
  const other = routes(tokens.dispatcher, process.env.FLOWER_SECONDARY_ENDPOINT);
  await call(other, "mutate", "assign", { parcel, driver });
  const old = await fetch(new URL("/v1/retry?db=sdk", mounts["/a"])).then((r) => r.json());
  const newer = await fetch(new URL("/v1/retry?db=sdk", mounts["/b"])).then((r) => r.json());
  assert.notEqual(old.incarnation, newer.incarnation);
  mounts["/a"] = mounts["/b"];
  const page = await browser.open();
  await startQueue(page);
  const refused = await until(page, first.id, ["blocked"]);
  assert.equal(refused.reason, "wrong_history");
  assert.notEqual(refused.certainty, "unknown");
  assert.equal(await call(other, "query", "delivery_count", { parcel, driver }), 0);
  // A user making a new gesture after inspecting the source chooses this deployment.
  const second = await enqueue(page, parcel, randomUUID());
  assert.notEqual(second.id, first.id);
  // Explicitly clear the first (now refused) lane head before its successor can run.
  await page.evaluate((id) => window.q.retire("mark_delivered", id), first.id);
  await until(page, second.id, ["confirmed"]);
  assert.equal(await call(other, "query", "delivery_count", { parcel, driver }), 1);
  assert.equal(await count(parcel), 0);
  assert.equal((await until(page, first.id, ["retired"])).id, first.id);
  assert.ok(proxy.mutationCount >= 1);
});

test("the installed Marquer livré screen keeps a pending gesture next to the cached parcel and shows Flower's refusal", {
  timeout: 60_000,
}, async (t) => {
  const { browser, parcel } = await fixture(t);
  let page = browser.page;
  // Both the watched route and its actions belong to the deployment at mount.
  assert.equal(await mountExample(page, sessionAlice, "/b"), 1);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  const item = (p) =>
    p.locator("main > ul").first().getByRole("listitem").filter({ hasText: parcel });
  await item(page).getByRole("button", { name: "Marquer livré" }).waitFor();
  await page.context().setOffline(true);
  await item(page).getByRole("button", { name: "Marquer livré" }).click();
  await item(page).getByText("En attente de confirmation").waitFor();
  page = await browser.open(true);
  await mountExample(page);
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  await item(page).getByText("En attente de confirmation").waitFor();
  assert.equal(await count(parcel), 0);
  await assign(parcel, "Karim");
  await page.context().setOffline(false);
  await page.getByText(/Refusé · colis réaffecté/).waitFor();
  await page.getByText("Tournée confirmée par Flower").waitFor();
  assert.equal(await item(page).count(), 0);
  assert.equal(await count(parcel), 0);
});

async function disconnectedRouteTab(page, proxy, allowFirstWatch = false) {
  const idle = await page.context().newPage();
  await idle.goto(proxy.url);
  await idle.evaluate((firstWatch) => {
    window.BroadcastChannel = undefined;
    const request = window.fetch.bind(window);
    window.fetch = async (url, options) => {
      if (new URL(url, location.href).pathname.endsWith("/v1/watch")) {
        if (!firstWatch) throw new TypeError("disconnected");
        firstWatch = false;
      }
      return request(url, options);
    };
  }, allowFirstWatch);
  return idle;
}

async function pauseProjection(idle) {
  await idle.evaluate(async () => {
    const { actionStore } = await import("/sdk/action-store.js");
    const heads = actionStore.heads;
    const started = Promise.withResolvers();
    const paused = Promise.withResolvers();
    window.resumePoll = paused.resolve;
    actionStore.heads = async (...args) => {
      started.resolve();
      await paused.promise;
      return heads(...args);
    };
    window.dispatchEvent(new Event("focus"));
    await started.promise;
  });
  return () =>
    idle.evaluate(() => {
      window.resumePoll();
      window.dispatchEvent(new Event("focus"));
    });
}

async function missedReceipt(t, evict) {
  const { browser, proxy, parcel } = await fixture(t);
  const page = browser.page;
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  const idle = await disconnectedRouteTab(page, proxy);
  await mountExample(idle);
  await idle.getByRole("searchbox").fill(parcel);
  const button = idle.getByRole("button", { name: "Marquer livré" });
  await button.waitFor();
  // Hold the next projection read until the journal looks identical to the
  // previous poll. No broadcast or back/forward cache event prompts a reload.
  const resume = await pauseProjection(idle);
  await page.getByRole("button", { name: "Marquer livré" }).click();
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Effacer du journal" }).click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  assert.equal(await button.count(), 1);
  if (evict) {
    // The limit is shared by all scopes. Eviction removes the updated payload
    // but leaves the route lease and its newer revision in IndexedDB.
    await page.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      for (let i = 0; i < 64; i++) {
        const lease = await offlineStore.claim("otherScope", String(i));
        await offlineStore.save(lease, {
          confirmedAt: Date.now(),
          snapshot: {
            value: i,
            revision: 1n,
            reset: true,
            history: { group: "g", incarnation: "1" },
          },
        });
      }
    });
  }
  await resume();
  if (evict) {
    await idle.getByText("Aucune tournée enregistrée.").waitFor();
    assert.equal(await button.count(), 0);
    // Refill the cache without another mutation or reconnecting the idle tab.
    await page.reload();
    await mountExample(page);
    await page.getByText("Tournée confirmée par Flower").waitFor();
    await idle.evaluate(() => window.dispatchEvent(new Event("focus")));
    await idle.getByText(/Dernière tournée enregistrée/).waitFor();
  }
  await idle.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
  assert.equal(await button.count(), 0);
  assert.equal(proxy.mutationCount, 1);
}

test(
  "a disconnected tab catches up after missing both a delivery and its removal",
  {
    timeout: 45_000,
  },
  (t) => missedReceipt(t, false),
);

test(
  "an evicted newer route still retires a stale delivery after receipt removal",
  {
    timeout: 45_000,
  },
  (t) => missedReceipt(t, true),
);

test("an offline tab on the old history cannot discard a new delivery confirmation", async (t) => {
  const { browser, mounts, proxy, parcel } = await fixture(t);
  const old = browser.page;
  await mountExample(old);
  await old.getByText("Tournée confirmée par Flower").waitFor();
  // Keep the old history on screen while the same URL starts serving
  // another database. Only the new tab has credentials for delivery.
  const closed = proxy.closed();
  await old.evaluate(async () => {
    delete window.screenSession.credentials;
    await window.screenHandle.credentialsChanged();
  });
  await closed;
  await old.getByText(/Dernière tournée enregistrée/).waitFor();

  const other = routes(tokens.dispatcher, mounts["/b"]);
  await call(other, "mutate", "assign", { parcel, driver });
  mounts["/a"] = mounts["/b"];
  const page = await old.context().newPage();
  await page.goto(proxy.url);
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  await page.getByRole("button", { name: "Marquer livré" }).click();
  for (const tab of [page, old]) {
    await tab.getByText(/Livraison confirmée/).waitFor();
    assert.equal(await tab.getByRole("button", { name: "Effacer du journal" }).count(), 0);
  }
  assert.equal(await call(other, "query", "delivery_count", { parcel, driver }), 1);
  const offline = await browser.open(true);
  await mountExample(offline);
  await offline.getByRole("searchbox").fill(parcel);
  await offline.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
  assert.equal(await offline.getByRole("button", { name: "Marquer livré" }).count(), 0);
});

async function acceptAtDestination(page, reconnect = false) {
  await page.evaluate((reconnect) => {
    // Simulate the destination accepting the source's f1 key. Flower returns
    // a token from the group that handled the request, even on replay.
    const request = window.fetch.bind(window);
    let destination;
    window.fetch = async (url, init) => {
      const path = new URL(url, location.href).pathname;
      if (destination && reconnect && path.endsWith("/v1/watch")) {
        const { group, incarnation, revision } = destination;
        const frame = {
          history: { group, incarnation },
          revision: Number(revision),
          value: { version: "2", driver: "Alice", cursor: null, parcels: [] },
        };
        return new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(
                new TextEncoder().encode(`event: snapshot\ndata: ${JSON.stringify(frame)}\n\n`),
              );
            },
          }),
          { headers: { "content-type": "text/event-stream" } },
        );
      }
      const response = await request(url, init);
      if (!path.endsWith("/v1/mutate")) return response;
      const reply = await response.json();
      const token = reply.read_token;
      token.group += "-destination";
      token.incarnation = token.incarnation === "1" ? "2" : "1";
      destination = token;
      return Response.json(reply);
    };
  }, reconnect);
}

test("a moved partition's receipt hides a delivery on the disconnected source route", async (t) => {
  const { browser, proxy, parcel } = await fixture(t);
  const page = browser.page;
  await acceptAtDestination(page);
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  await page.getByRole("button", { name: "Marquer livré" }).click();
  const hidden = async (tab) => {
    await tab.getByText(/Livraison confirmée/).waitFor();
    await tab.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
    assert.equal(await tab.getByRole("button", { name: "Marquer livré" }).count(), 0);
    assert.equal(await tab.getByRole("button", { name: "Effacer du journal" }).count(), 0);
  };
  await hidden(page);
  const offline = await browser.open(true);
  await mountExample(offline);
  await offline.getByRole("searchbox").fill(parcel);
  await hidden(offline);
  // Only a saved destination route can authorize discarding this receipt.
  proxy.reconnect();
  const source = await browser.open();
  await mountExample(source);
  await source.getByText("Tournée confirmée par Flower").waitFor();
  await source.getByText(/Livraison confirmée/).waitFor();
  assert.equal(await source.getByRole("button", { name: "Effacer du journal" }).count(), 0);
  assert.equal(await count(parcel), 1);
});

async function checkMovedReceiptRemoval(t, failFirstSave) {
  const { browser, proxy, parcel } = await fixture(t);
  const page = browser.page;
  const idle = await disconnectedRouteTab(page, proxy, failFirstSave);
  if (failFirstSave) {
    // Keep this login's watch alive but let only the destination simulator send.
    await idle.evaluate(async () => {
      const { actionStore } = await import("/sdk/action-store.js");
      actionStore.due = async () => [];
    });
    // Start with an empty store. Only the peer will save this source revision.
    await failNextRouteSave(idle);
    await mountExample(idle);
    await idle.waitForFunction(() => window.failedSave);
    await idle.getByText("Tournée confirmée par Flower").waitFor();
    proxy.disconnect();
    await idle.getByText(/Dernière tournée enregistrée/).waitFor();
    proxy.reconnect();
  }
  await acceptAtDestination(page, true);
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  if (!failFirstSave) await mountExample(idle, { ...sessionAlice, credentials: undefined });
  await idle.getByRole("searchbox").fill(parcel);
  const deliver = idle.getByRole("button", { name: "Marquer livré" });
  await deliver.waitFor();
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  const held = proxy.delayNextMutation(tokens.actionAlice);
  await page.getByRole("button", { name: "Marquer livré" }).click();
  await held.arrived;
  await idle.evaluate(() => window.dispatchEvent(new Event("focus")));
  const pending = idle
    .locator("main > ul")
    .first()
    .getByText(/En attente de confirmation/);
  await pending.waitFor();
  const resume = await pauseProjection(idle);
  held.release();
  await page.getByText(/Livraison confirmée/).waitFor();
  // Reconnect to the destination after the delivery. Only the source tab
  // still holds the old route, with the original pending action.
  await page.evaluate(() => window.screenHandle.credentialsChanged());
  page.once("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Effacer du journal" }).click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  assert.equal(await pending.count(), 1);
  await resume();
  await idle.getByText("Aucune tournée enregistrée.").waitFor();
  assert.equal(await deliver.count(), 0);
  assert.equal(await count(parcel), 1);
}

test("a source tab that misses a move and receipt removal cannot offer the delivery again", (t) =>
  checkMovedReceiptRemoval(t, false));

test("a source tab whose first save failed still retires its route after a move and receipt removal", (t) =>
  checkMovedReceiptRemoval(t, true));

async function failNextRouteSave(page) {
  await page.evaluate(() => {
    const put = IDBObjectStore.prototype.put;
    IDBObjectStore.prototype.put = function (...args) {
      const request = put.apply(this, args);
      if (this.name === "views") {
        IDBObjectStore.prototype.put = put;
        this.transaction.abort();
        window.failedSave = true;
      }
      return request;
    };
  });
}

test("a failed route save protects receipts only until a later snapshot is saved", async (t) => {
  const { browser, parcel } = await fixture(t);
  const page = browser.page;
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  await failNextRouteSave(page);
  await page.getByRole("button", { name: "Marquer livré" }).click();
  await page.waitForFunction(() => window.failedSave);
  await page.getByText(/Livraison confirmée/).waitFor();
  const forget = page.getByRole("button", { name: "Effacer du journal" });
  page.on("dialog", (dialog) => dialog.accept());
  await forget.click();
  await page.getByText(/Actualisez la tournée/).waitFor();
  await assign(parcel);
  await page.getByRole("button", { name: "Marquer livré" }).waitFor();
  await forget.click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  assert.equal(await forget.count(), 0);
});

async function checkReceiptBudget(t, lagging) {
  let replay;
  const { browser, proxy, parcel } = await fixture(t, (req, res) => {
    if (!replay || req.url !== "/a/v1/watch") return false;
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write(`event: snapshot\ndata: ${JSON.stringify(replay)}\n\n`);
    return true;
  });
  const page = browser.page;
  const prefix = `${parcel}-`;
  const parcels = Array.from({ length: 20 }, (_, i) => prefix + i);
  const batch = (driver) => call(dispatch, "mutate", "assign_batch", { driver, parcels });
  t.after(() => batch("archive"));
  await batch(driver);
  await mountExample(page, sessionAlice, "/a", { maxModelBytes: 1024, sharedWorker: true });
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(prefix);
  const preview = (n) =>
    page.getByText(`À livrer : ${n} · En attente : 0`, { exact: true }).waitFor();
  await preview(parcels.length);
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  // The watch can lag behind both a reassignment and subsequent deliveries.
  // Save the intermediate route to play back after all receipts have arrived.
  let delayed;
  if (lagging) {
    await batch("archive");
    delayed = await routes(tokens.actionAlice).query("route_page", { limit: 100, after: null });
    assert.ok(delayed.ok);
    await batch(driver);
  }
  await startQueue(page);
  for (const id of parcels) await enqueue(page, id, randomUUID());
  await preview(0);
  // Only the unmatched fixture parcel remains. The old receipts together
  // exceed 1 KiB, but none are needed to search the refreshed route.
  if (delayed) {
    const { group, incarnation, revision } = delayed.readToken;
    replay = { value: delayed.value, history: { group, incarnation }, revision: Number(revision) };
  } else proxy.reconnect();
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("searchbox").fill(parcel);
  await preview(1);
  await page.getByRole("searchbox").fill(prefix);
  await preview(0);
  assert.equal(await page.getByRole("button", { name: "Marquer livré" }).count(), 0);
}

test("a route refresh frees the Wasm budget used by earlier confirmations", (t) =>
  checkReceiptBudget(t, false));

test("a lagging route does not spend the Wasm budget on receipts for missing stops", (t) =>
  checkReceiptBudget(t, true));

test("receipts ahead of the watch survive journal paging and offline restart until reassignment", async (t) => {
  const { browser, proxy, parcel } = await fixture(t);
  const other = `${parcel}-second`;
  await assign(other);
  t.after(() => assign(other, "archive"));
  const mount = (page) => mountExample(page, sessionAlice, "/a", { journalPageSize: 1 });
  const deliver = (page) => page.getByRole("button", { name: "Marquer livré" });
  const forget = (page) => page.getByRole("button", { name: "Effacer du journal" });
  const filtered = async (page, n) => {
    await page.getByRole("searchbox").fill(parcel);
    await page.getByText(`À livrer : ${n} · En attente : 0`, { exact: true }).waitFor();
    assert.equal(await deliver(page).count(), n);
  };
  let page = browser.page;
  await mount(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await filtered(page, 2);
  // Hold back only the watch. The real server can still confirm both mutations.
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  await deliver(page).first().click();
  await page.getByText(/Livraison confirmée/).waitFor();
  await filtered(page, 1);
  await deliver(page).click();
  await filtered(page, 0);
  assert.equal(await forget(page).count(), 0);
  assert.equal(await count(parcel), 1);
  assert.equal(await count(other), 1);
  page = await browser.open(true);
  await page.evaluate(async () => {
    const { actionStore } = await import("/sdk/action-store.js");
    const heads = actionStore.heads;
    const gate = Promise.withResolvers();
    window.readHeads = gate.resolve;
    actionStore.heads = async (...args) => {
      await gate.promise;
      return heads(...args);
    };
  });
  await mount(page);
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  await page.getByText(/Lecture du journal local/).waitFor();
  assert.equal(await page.locator("main > ul").first().getByRole("listitem").count(), 0);
  await page.evaluate(() => window.readHeads());
  await filtered(page, 0);
  await page.getByRole("button", { name: "Actions suivantes" }).click();
  await page.getByText(new RegExp(`${other} · Livraison confirmée`)).waitFor();
  assert.equal(await forget(page).count(), 0);
  const idle = await disconnectedRouteTab(page, proxy);
  await mount(idle);
  await filtered(idle, 0);
  await assign(other);
  proxy.reconnect();
  await page.context().setOffline(false);
  await page.evaluate(() => window.screenHandle.credentialsChanged());
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await filtered(page, 1);
  page.once("dialog", (dialog) => dialog.accept());
  await forget(page).click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  // A normal poll adopts the saved reassignment, even without broadcasts.
  await filtered(idle, 1);
  assert.equal(proxy.mutationCount, 2);
});

test("a first epoch refusal can be retired and a full journal reused without losing pending work", async (t) => {
  const { browser, parcel } = await fixture(t);
  const mount = async (page) => {
    await page.evaluate(async () => {
      const { actionLimits } = await import("/sdk/action-store.js");
      actionLimits.entries = 1;
    });
    await mountExample(page, sessionAlice, "/a", { journalPageSize: 1 });
    await page.getByRole("searchbox").fill(parcel);
  };
  let page = browser.page;
  await page.evaluate(() => {
    const request = window.fetch.bind(window);
    window.fetch = async (url, options) => {
      if (new URL(url, location.href).pathname.endsWith("/v1/mutate"))
        return Response.json(
          { ok: false, code: "epoch_retired", message: "expired", revision: 1, position: 0 },
          { status: 422 },
        );
      return request(url, options);
    };
  });
  await mount(page);
  await page.getByRole("button", { name: "Marquer livré" }).click();
  await page
    .locator("main > ul")
    .last()
    .getByText(/epoch_retired/)
    .waitFor();
  page = await browser.open();
  await mount(page);
  const forget = page.getByRole("button", { name: "Effacer du journal" });
  await page.getByRole("button", { name: "Classer sans livraison" }).waitFor();
  assert.equal(await forget.count(), 0);
  assert.equal(await page.getByRole("button", { name: "Marquer livré" }).count(), 0);
  await page.getByRole("button", { name: "Classer sans livraison" }).click();
  await page.getByText(/Classée sans livraison/).waitFor();
  const deliver = page.getByRole("button", { name: "Marquer livré" });
  await deliver.click();
  await page.getByText(/Journal plein/).waitFor();
  page.once("dialog", (dialog) => dialog.accept());
  await forget.click();
  await page.getByText(/Action effacée du journal local/).waitFor();
  await deliver.click();
  await page.getByText(/Livraison confirmée/).waitFor();
  assert.equal(await count(parcel), 1);
});

test("reassigning both the parcel and the same login cannot transfer an offline delivery", async (t) => {
  const { browser, parcel } = await fixture(t);
  const credentials = randomUUID();
  await auth(credentials, driver);
  t.after(() => auth(credentials, null));
  const session = { account: randomUUID(), credentials };
  const page = browser.page;
  await mountExample(page, session);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  const item = page.getByRole("listitem").filter({ hasText: parcel });
  await page.context().setOffline(true);
  await item.getByRole("button", { name: "Marquer livré" }).click();
  await page.getByText(/Geste enregistré sur cet appareil/).waitFor();
  await browser.close();
  await assign(parcel, "Karim");
  await auth(credentials, "Karim");
  const resumed = await browser.open();
  await mountExample(resumed, session);
  await resumed.getByText(/Refusé · changement de livreur/).waitFor();
  assert.equal(await count(parcel), 0);
  assert.equal(await call(dispatch, "query", "delivery_count", { parcel, driver: "Karim" }), 0);
  assert.ok((await call(routes(credentials), "query", "my_route", {})).includes(parcel));
});

for (const reassigned of [false, true]) {
  const expected = reassigned ? "keeps a reassigned stop" : "hides a delivered stop";
  test(`a proof ${expected} without a watch, including an offline restart`, {
    timeout: 45_000,
  }, async (t) => {
    const { browser, proxy, parcel } = await fixture(t);
    const first = browser.page;
    await mountExample(first);
    await first.getByText("Tournée confirmée par Flower").waitFor();
    await first.getByRole("searchbox").fill(parcel);
    proxy.disconnect();
    const lost = proxy.dropNextMutation(tokens.actionAlice);
    await first.getByRole("button", { name: "Marquer livré" }).click();
    assert.ok((await lost).reply.ok);
    proxy.offline(true);
    await browser.close();
    await expireReceipts();
    if (reassigned) {
      await assign(parcel);
      proxy.reconnect();
    }

    proxy.offline(false);
    const page = await browser.open();
    await mountExample(page);
    if (reassigned) {
      // Save the real reassignment, then lose the stream before the proof.
      await page.getByText("Tournée confirmée par Flower").waitFor();
      proxy.disconnect();
    }
    await page.getByText(/Dernière tournée enregistrée/).waitFor();
    await page
      .locator("main > ul")
      .last()
      .getByText(/epoch_retired/)
      .waitFor();
    // Both saved routes now contain the parcel. The proof lookup is newer
    // than either route, even when the delivery predates the reassignment.
    await assign(randomUUID(), "archive");
    await page.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
    const check = async (tab) => {
      await tab.getByText(/Livraison vérifiée/).waitFor();
      await tab.getByRole("searchbox").fill(parcel);
      await tab
        .getByText(`À livrer : ${Number(reassigned)} · En attente : 0`, { exact: true })
        .waitFor();
      assert.equal(
        await tab.getByRole("button", { name: "Marquer livré" }).count(),
        Number(reassigned),
      );
    };
    await check(page);
    const offline = await browser.open(true);
    await mountExample(offline);
    await check(offline);
    if (!reassigned) await assign(parcel);
    proxy.reconnect();
    await offline.context().setOffline(false);
    await offline.evaluate(() => window.screenHandle.credentialsChanged());
    await offline.getByText("Tournée confirmée par Flower").waitFor();
    await offline.getByRole("button", { name: "Marquer livré" }).waitFor();
    assert.equal(await count(parcel), 1);
  });
}

test("delivery proof lookup waits for credentials and sends the checked snapshot", async (t) => {
  const { browser, proxy, action } = await loseCommitted(t);
  await expireReceipts();
  proxy.offline(false);
  const page = await browser.open();
  await startQueue(page);
  await until(page, action.id, ["verify"]);
  const queries = [];
  page.on("request", (request) => {
    if (new URL(request.url()).pathname !== "/a/v1/query") return;
    const body = request.postDataJSON();
    if (body.name === "delivery_evidence") queries.push(body.credentials === renewed.credentials);
  });
  const { account, organization } = sessionAlice;
  await mountExample(page, { account, organization });
  const verify = page.getByRole("button", { name: "Rechercher la preuve de livraison" });
  const login = page.getByText("Reconnectez-vous pour vérifier la preuve de livraison.");
  const renew = () =>
    page.evaluate(async (session) => {
      window.screenSession = session;
      await window.screenHandle.credentialsChanged();
    }, renewed);
  await verify.click();
  await login.waitFor();
  assert.deepEqual(queries, []);
  await renew();
  await page.getByText("Tournée confirmée par Flower").waitFor();
  // Credentials can disappear after the button was rendered but before a renewal notification.
  await page.evaluate(() => {
    delete window.screenSession.credentials;
  });
  await verify.click();
  await login.waitFor();
  assert.deepEqual(queries, []);
  assert.equal((await until(page, action.id, ["verify"])).certainty, "unknown");
  await renew();
  // A second read from the provider would now return no token.
  const reads = await verify.evaluate((button) => {
    const session = window.screenSession;
    let reads = 0;
    window.screenSession = {
      ...session,
      get credentials() {
        return ++reads === 1 ? session.credentials : undefined;
      },
    };
    button.click();
    window.screenSession = session;
    return reads;
  });
  assert.equal(reads, 1);
  await page.getByText(/Livraison vérifiée/).waitFor();
  assert.deepEqual(queries, [true]);
});

test("a proof for the same parcel and intent under a different driver leaves the action uncertain", async (t) => {
  const { browser, proxy, parcel, intent, action } = await loseCommitted(t);
  await assign(parcel, "Karim");
  await call(routes(tokens.karim), "mutate", method, { parcel, intent, driver: "Karim" });
  const session = { ...sessionAlice, credentials: tokens.karim };
  proxy.offline(false);
  const page = await browser.open();
  await startQueue(page, { session });
  assert.equal((await until(page, action.id, ["verify"])).reason, "identity_conflict");
  await mountExample(page, session);
  await page.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
  await page.getByText("Aucune preuve de livraison disponible pour ce geste.").waitFor();
  assert.equal((await until(page, action.id, ["verify"])).certainty, "unknown");
});

test("a driver can retry an exhausted delivery under the original request ID", {
  timeout: 45_000,
}, async (t) => {
  const { browser, parcel } = await fixture(t);
  const page = browser.page;
  await page.evaluate(() => {
    const request = window.fetch.bind(window);
    window.keys = [];
    window.fetch = async (url, options) => {
      if (new URL(url, location.href).pathname.endsWith("/v1/mutate")) {
        window.keys.push(JSON.parse(options.body).idempotency_key);
        if (window.keys.length <= 5) {
          return Response.json({ ok: false, code: "overloaded", message: "busy" }, { status: 503 });
        }
      }
      return request(url, options);
    };
  });
  await mountExample(page);
  await page
    .getByRole("listitem")
    .filter({ hasText: parcel })
    .getByRole("button", { name: "Marquer livré" })
    .click();
  const retry = page.getByRole("button", { name: "Réessayer la livraison" });
  await retry.waitFor({ timeout: 25_000 });
  assert.equal(await count(parcel), 0);
  await retry.click();
  await page.getByText(/Livraison confirmée/).waitFor();
  const keys = await page.evaluate(() => window.keys);
  assert.equal(keys.length, 6);
  assert.equal(new Set(keys).size, 1);
  assert.equal(await count(parcel), 1);
});

test("the delivery screen keeps incompatible actions opaque and reserved", async (t) => {
  const { browser, parcel, intent, proxy } = await fixture(t);
  const page = browser.page;
  await startQueue(page, { contract: "other-contract", fault: "before-fetch" });
  const action = await enqueue(page, parcel, intent);
  await page.waitForFunction(() => window.boundary);
  await page.evaluate(() => window.q.lock());
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  const entry = page
    .locator("main > ul")
    .nth(1)
    .getByText(`${action.id} · À vérifier · action incompatible`);
  await entry.waitFor();
  assert.equal(await entry.getByRole("button").count(), 0);
  await page.getByRole("searchbox").fill(parcel);
  await page.getByText("À livrer : 1 · En attente : 0", { exact: true }).waitFor();
  assert.equal(await page.getByRole("button", { name: "Marquer livré" }).count(), 0);
  assert.equal(proxy.mutationCount, 0);
});

test("a delivery from another history stays out of the preview until explicitly set aside", async (t) => {
  const { browser, mounts, parcel, intent, proxy } = await fixture(t);
  const page = browser.page;
  const other = await fetch(new URL("/v1/retry?db=sdk", mounts["/b"])).then((r) => r.json());
  const expectedIncarnation = BigInt("0x" + other.incarnation).toString();
  await startQueue(page);
  const saved = await page.evaluate(
    ({ parcel, intent, expectedIncarnation }) =>
      window.q.enqueue(
        "mark_delivered",
        { parcel, intent, driver: "Alice" },
        { orderKey: parcel, intentId: intent, expectedIncarnation },
      ),
    { parcel, intent, expectedIncarnation },
  );
  assert.equal((await until(page, saved.id, ["blocked"])).certainty, "never-sent");
  await mountExample(page);
  await page.getByText(/historique différent ou inconnu/).waitFor();
  await page.getByRole("searchbox").fill(parcel);
  await page
    .getByTestId("route-preview")
    .filter({ hasText: "À livrer : 1 · En attente : 0" })
    .waitFor();
  const deliver = page.getByRole("button", { name: "Marquer livré" });
  assert.equal(await deliver.count(), 0);
  await page.getByRole("button", { name: "Classer sans livraison" }).click();
  await deliver.waitFor();
  assert.equal((await until(page, saved.id, ["cancelled"])).reason, "cancelled_locally");
  assert.equal(proxy.mutationCount, 0);
});

test("the offline preview spans route and action pages after a cold restart", async (t) => {
  const { browser, mounts, proxy } = await fixture(t);
  const page = browser.page;
  const session = { account: "mount-driver", credentials: tokens.mounts };
  const prefix = randomUUID();
  const parcels = Array.from({ length: 101 }, (_, i) => prefix + String(i).padStart(3, "0"));
  const batch = (driver) => call(dispatch, "mutate", "assign_batch", { driver, parcels });
  t.after(() => batch("archive"));
  await batch("mount-driver");
  const identity = await fetch(new URL("/v1/retry?db=sdk", mounts["/a"])).then((r) => r.json());
  const expectedIncarnation = BigInt("0x" + identity.incarnation).toString();
  // Smaller than the encoded route, so the preview must use several Wasm calls.
  const settings = { maxModelBytes: 1024, journalPageSize: 33 };
  await mountExample(page, session, "/a", settings);
  const preview = (counts) => page.getByText(counts, { exact: true }).waitFor();
  await preview("À livrer : 101 · En attente : 0");
  await page.getByRole("button", { name: "Afficher plus de colis" }).click();
  await page.locator("main > ul").first().getByText(parcels[100]).waitFor();
  await page.context().setOffline(true);
  await startQueue(page, { session });
  await page.evaluate(
    async ({ parcels, expectedIncarnation }) => {
      for (const parcel of parcels) {
        await window.q.enqueue(
          "mark_delivered",
          { parcel, intent: parcel, driver: "mount-driver" },
          { orderKey: parcel, intentId: parcel, expectedIncarnation },
        );
      }
    },
    { parcels: parcels.slice(0, 34), expectedIncarnation },
  );
  await preview("À livrer : 67 · En attente : 34");
  const filter = page.getByRole("searchbox");
  await filter.fill(parcels[33]);
  await preview("À livrer : 0 · En attente : 1");
  await page.getByRole("button", { name: "Actions suivantes" }).click();
  await page.locator("main > ul").nth(1).getByText(parcels[33], { exact: false }).waitFor();
  await preview("À livrer : 0 · En attente : 1");
  await filter.fill(parcels[100]);
  await preview("À livrer : 1 · En attente : 0");
  await page.getByRole("button", { name: "Marquer livré" }).click();
  await preview("À livrer : 0 · En attente : 1");
  const resumed = await browser.open(true);
  // Changing the batch size does not change the identity of the saved route.
  await mountExample(resumed, session, "/a", { ...settings, pageSize: 7 });
  await resumed.getByText("À livrer : 66 · En attente : 35", { exact: true }).waitFor();
  await resumed.getByRole("searchbox").fill(parcels[100]);
  await resumed.getByText("À livrer : 0 · En attente : 1", { exact: true }).waitFor();
  assert.equal(proxy.mutationCount, 0);
});

test("the delivery screen retries a failed logout erase before the login ends", async (t) => {
  const { browser, parcel } = await fixture(t);
  const page = browser.page;
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("listitem").filter({ hasText: parcel }).waitFor();
  const failed = await page.evaluate(async () => {
    const remove = IDBObjectStore.prototype.delete;
    IDBObjectStore.prototype.delete = function (key) {
      const request = remove.call(this, key);
      if (this.name === "views") this.transaction.abort();
      return request;
    };
    try {
      return await window.screenHandle.logout().then(
        () => false,
        () => true,
      );
    } finally {
      IDBObjectStore.prototype.delete = remove;
    }
  });
  assert.equal(failed, true);
  assert.equal(await page.locator("main").textContent(), "");
  await page.evaluate(() => window.screenHandle.logout());
  const reopened = await browser.open(true);
  await mountExample(reopened);
  await reopened.getByText("Aucune tournée enregistrée.").waitFor();
  assert.equal(await reopened.getByRole("listitem").filter({ hasText: parcel }).count(), 0);
});

test("a retired delivery screen cannot reopen a watch or clear its successor", async (t) => {
  const { browser, parcel } = await fixture(t);
  const page = browser.page;
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.getByRole("listitem").filter({ hasText: parcel }).waitFor();
  await page.evaluate(async (next) => {
    window.oldScreen = window.screenHandle;
    window.screenSession = next;
    // A renewal callback can already be queued when the login changes scope.
    await window.oldScreen.credentialsChanged();
  }, karim);
  assert.equal(await page.locator("main").textContent(), "");
  await mountExample(page, karim);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.evaluate(async () => {
    await window.oldScreen.credentialsChanged();
    window.oldScreen.close();
  });
  assert.equal(await page.getByText("Tournée confirmée par Flower").count(), 1);
  assert.equal(await page.getByRole("listitem").filter({ hasText: parcel }).count(), 0);
  await page.evaluate(() => window.screenLogin.abort());
  assert.equal(await page.locator("main").textContent(), "");

  // A stale logout must also leave a later login of the same account's cached route intact.
  await mountExample(page);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  await page.evaluate(() => window.oldScreen.logout());
  const reopened = await browser.open(true);
  await mountExample(reopened);
  await reopened.getByText(/Dernière tournée enregistrée/).waitFor();
  await reopened.getByRole("listitem").filter({ hasText: parcel }).waitFor();
});

test("Flower serializes a delivery racing the dispatcher's reassignment", async (t) => {
  const parcel = `race-${randomUUID()}`;
  t.after(() => assign(parcel, "archive"));
  const alice = routes(tokens.actionAlice);
  const recipient = routes(tokens.karim);
  for (let i = 0; i < 4; i++) {
    await assign(parcel);
    const before = await count(parcel);
    const intent = randomUUID();
    const [delivery] = await Promise.all([
      alice.mutate("mark_delivered", { parcel, intent, driver }),
      assign(parcel, "Karim"),
    ]);
    if (!delivery.ok) assert.equal(delivery.error.code, "PARCEL_REASSIGNED");
    assert.equal(await count(parcel), before + Number(delivery.ok));
    assert.deepEqual(
      await proof(tokens.actionAlice, intent),
      delivery.ok ? { parcel, intent, driver } : null,
    );
    const after = await call(recipient, "query", "my_route", {});
    assert.ok(after.includes(parcel), "both serial orders leave the assignment with Karim");
  }
});

test("a guest refusal sharing a routing code retains its business details on first send and replay", async (t) => {
  const { browser, proxy, parcel } = await fixture(t);
  const page = browser.page;
  const alias = "refuse_transfer";
  await startQueue(page);
  const record = () =>
    page.evaluate(({ alias, parcel }) => window.q.enqueue(alias, { parcel }), { alias, parcel });
  const first = await record();
  const decided = await until(page, first.id, ["rejected"], alias);
  assert.equal(decided.receipt.refusal.code, "partition_moved");
  assert.equal(decided.receipt.refusal.details, parcel);
  assert.equal(decided.receipt.metadata.duplicate, false);

  const loss = proxy.dropNextMutation(tokens.actionAlice);
  const second = await record();
  const { reply, key } = await loss;
  proxy.offline(true);
  await browser.close();
  const [a, b] = await twoTabs(browser, proxy, key);
  const [replay, other] = await Promise.all(
    [a, b].map((tab) => until(tab, second.id, ["rejected"], alias)),
  );
  assert.deepEqual(replay.receipt, other.receipt);
  assert.equal(replay.certainty, "decided");
  assert.equal(replay.requestId, key);
  assert.deepEqual(replay.receipt.refusal, decided.receipt.refusal);
  assert.equal(replay.receipt.metadata.duplicate, true);
  assert.equal(replay.receipt.metadata.revision, BigInt(reply.revision));
  assert.equal(replay.receipt.metadata.position, BigInt(reply.position));
  assert.equal(proxy.mutationCount, 3);
  assert.equal(await count(parcel), 0);
});

test("a lost decided refusal replays the original refusal after Alice regains the parcel", {
  timeout: 45_000,
}, async (t) => {
  const { proxy, browser, parcel, intent } = await fixture(t);
  await assign(parcel, "Karim");
  await startQueue(browser.page);
  const lost = proxy.dropNextMutation(tokens.actionAlice);
  const row = await enqueue(browser.page, parcel, intent);
  const { reply } = await lost;
  proxy.offline(true);
  assert.equal(reply.ok, false);
  assert.equal(reply.code, "PARCEL_REASSIGNED");
  assert.equal(reply.duplicate, false);
  await browser.close();
  await assign(parcel);
  const replay = proxy.delayNextMutation(tokens.actionRenewed);
  const tabs = twoTabs(browser, proxy);
  const { reply: wire } = await replay.arrived;
  replay.release();
  const [a] = await tabs;
  const { receipt, certainty } = await until(a, row.id, ["rejected"]);
  assert.equal(certainty, "decided");
  assert.equal(receipt.refusal.code, reply.code);
  assert.equal(receipt.metadata.duplicate, true);
  assert.equal(wire.code, reply.code);
  assert.equal(wire.duplicate, true);
  assert.equal(receipt.metadata.revision, BigInt(wire.revision));
  assert.equal(receipt.metadata.position, BigInt(wire.position));
  if (wire.read_token) assert.deepEqual(receipt.metadata.readToken, wire.read_token);
  assert.equal(await count(parcel), 0);
  assert.equal(await proof(tokens.actionRenewed, intent), null);
  diagnostic(t, "decided refusal after redelivery", 0, proxy);
});

test("the delivery screen shows the business reason when a refusal is reconciled", async (t) => {
  const { browser, proxy, parcel, intent } = await fixture(t);
  const page = browser.page;
  await assign(parcel, "Karim");
  await startQueue(page);
  const loss = proxy.dropNextMutation(tokens.actionAlice);
  const row = await enqueue(page, parcel, intent);
  const { reply } = await loss;
  proxy.offline(true);
  assert.equal(reply.code, "PARCEL_REASSIGNED");
  await until(page, row.id, ["retry"]);
  // The proxy saw Flower's committed refusal even though the browser lost the response.
  await page.evaluate(
    async ({ id, code, message }) => {
      window.q.pause();
      await window.q.reconcile("mark_delivered", id, {
        state: "rejected",
        actionId: id,
        refusal: { code, message },
        source: "verified_dispatch_receipt",
      });
    },
    { id: row.id, code: reply.code, message: reply.message },
  );
  await mountExample(page);
  await page.getByText("Refusé · colis réaffecté", { exact: false }).waitFor();
  assert.equal(await count(parcel), 0);
  assert.equal(proxy.mutationCount, 1);
});
