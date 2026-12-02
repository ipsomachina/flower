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

async function fixture(t) {
  const mounts = { "/a": process.env.FLOWER_ENDPOINT, "/b": process.env.FLOWER_SECONDARY_ENDPOINT };
  const proxy = await harness(t, mounts);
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
test(
  "a cold, actually offline restart preserves an unsent gesture; reassignment refuses Alice's first delivery",
  { timeout: 60_000 },
  async (t) => {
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
  },
);

async function mountExample(page, session = sessionAlice, nextMount = "/a") {
  return page.evaluate(
    async ({ session, nextMount }) => {
      const { mountDeliveryScreen } = await import("/sdk/mark-delivered.js");
      const app =
        document.querySelector("main") ?? document.body.appendChild(document.createElement("main"));
      window.screenSession = session;
      window.screenLogin = new AbortController();
      let reads = 0;
      window.screenHandle = mountDeliveryScreen(app, {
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
    { session, nextMount },
  );
}

async function loseCommitted(t) {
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
  // A fresh execution would now succeed and increment the oracle a second time.
  await assign(parcel);
  return { ...f, action, key };
}

test(
  "a lost committed response, browser exit and two resumed tabs recover one Flower effect",
  { timeout: 60_000 },
  async (t) => {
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
    const args = { parcel, intent: first.receipt.value.intent };
    const otherOwner = await routes(tokens.karim).mutate(method, args, { idempotencyKey: key });
    assert.equal(otherOwner.ok, false);
    assert.equal(otherOwner.error.code, "identity_conflict");
    assert.equal(await count(parcel), 1);
    // Positive control: same payload, different request ID, assignment restored.
    // This would have been two effects even though the business proof is identical.
    await call(routes(tokens.actionRenewed), "mutate", method, args);
    assert.equal(await count(parcel), 2);
    t.diagnostic("positive control: two distinct executions of the identical gesture count as 2");
  },
);

for (const incident of ["expired", "revoked"]) {
  test(
    `after commit and ${incident} recovery, two tabs expose uncertainty until authorized business proof`,
    { timeout: 60_000 },
    async (t) => {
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
      await screen.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
      await screen.getByText(/Livraison vérifiée/).waitFor();
      const reconciled = await until(screen, action.id, ["confirmed"]);
      assert.equal(reconciled.proof, `routes.delivery_proof/${intent}`);
      assert.deepEqual(reconciled.receipt.value, { parcel, driver, intent });
      assert.equal(proxy.mutationCount, before);
      assert.equal(await count(parcel), 1);
    },
  );
}

for (const boundary of ["before-fetch", "after-reply", "receipt-storage"]) {
  test(
    `a browser exit at ${boundary} recovers from the durable claim`,
    { timeout: 60_000 },
    async (t) => {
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
    },
  );
}

test(
  "old receipts and delayed notifications cannot cross account, organization or deployment",
  { timeout: 60_000 },
  async (t) => {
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
  },
);

test(
  "an uninitialized database permits a local gesture but no mutation request",
  { timeout: 30_000 },
  async (t) => {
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
  },
);

test(
  "incompatible contract after crash keeps the original uncertain decision inspectable",
  { timeout: 30_000 },
  async (t) => {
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
  },
);

test(
  "changing the server history under the same mount cannot rebind the pinned delivery",
  { timeout: 45_000 },
  async (t) => {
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
    const otherDelivery = await call(replacement, "mutate", method, { parcel, intent });
    assert.deepEqual(otherDelivery, { parcel, intent, driver });
    const before = proxy.mutationCount;
    await mountExample(page, renewed);
    await page.getByRole("button", { name: "Rechercher la preuve de livraison" }).click();
    await page.getByText("La preuve provient d’un autre historique Flower.").waitFor();
    assert.equal((await until(page, action.id, ["verify"])).reason, "wrong_history");
    assert.equal(await page.getByText("Livraison vérifiée").count(), 0);
    assert.equal(proxy.mutationCount, before);
    assert.equal(await count(parcel), 1);
  },
);

test(
  "a known history replaced before first send needs a new gesture to adopt the deployment",
  { timeout: 45_000 },
  async (t) => {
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
  },
);

test(
  "the installed Marquer livré screen keeps a pending gesture next to the cached parcel and shows Flower's refusal",
  { timeout: 60_000 },
  async (t) => {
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
  },
);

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
      alice.mutate("mark_delivered", { parcel, intent }),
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

test(
  "a lost decided refusal replays the original refusal after Alice regains the parcel",
  { timeout: 45_000 },
  async (t) => {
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
  },
);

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
