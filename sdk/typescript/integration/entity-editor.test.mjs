import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import {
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

const editorQueue = { contract: "parcel-editor-v1", journal: "parcel-notes" };
const dispatch = routes();
const alice = routes(tokens.actionAlice);
const karim = routes(tokens.karim);
const grant = (parcel, driver, allowed) =>
  call(dispatch, "mutate", "parcel_editor", { parcel, driver, allowed });
const replace = (parcel, note) => call(dispatch, "mutate", "replace_note", { parcel, note });
const open = (client, parcel) => call(client, "query", "open_note", { parcel });
const save = (client, parcel, note, version, key) =>
  client.mutate(
    "save_note",
    { parcel, note },
    { expectedEntityVersion: version, idempotencyKey: key ?? randomUUID() },
  );
const count = (parcel) => call(dispatch, "query", "save_count", { parcel });
async function fixture(parcel = randomUUID()) {
  await Promise.all([grant(parcel, "Alice", true), grant(parcel, "Karim", true)]);
  await replace(parcel, "Ring twice");
  return parcel;
}

test("independent keys save; two releases from the same read barrier produce one effect", async () => {
  const [a, b] = await Promise.all([fixture(), fixture()]);
  const [av, bv] = await Promise.all([open(alice, a), open(karim, b)]);
  assert.equal((await save(karim, b, "Leave inside", bv.version)).ok, true);
  assert.deepEqual(await open(alice, a), av);
  assert.equal((await save(alice, a, "Ring three times", av.version)).ok, true);
  const versions = await Promise.all([open(alice, a), open(karim, a)]);
  assert.equal(versions[0].version, versions[1].version);
  const [left, right] = await Promise.all([
    save(alice, a, "left", versions[0].version),
    save(karim, a, "right", versions[1].version),
  ]);
  assert.equal(Number(left.ok) + Number(right.ok), 1);
  const loser = left.ok ? right : left;
  assert.equal(loser.error.kind, "entity-conflict");
  assert.equal(loser.error.code, "stale_entity");
  assert.ok(loser.error.receiptRecorded);
  for (const field of ["revision", "position", "revisions", "positions", "readToken", "details"])
    assert.equal(loser.error[field] ?? null, null);
  assert.equal(await count(a), 2);
  assert.equal(await count(b), 1);
});

test("recreation, returning to the same value and a neighboring token never reopen a draft", async () => {
  const [parcel, other] = await Promise.all([fixture(), fixture()]);
  const first = await open(alice, parcel);
  const token = (await open(alice, other)).version;
  assert.equal((await save(alice, parcel, "wrong key", token)).error.kind, "entity-conflict");
  await replace(parcel, null);
  await replace(parcel, first.value);
  const recreated = await open(alice, parcel);
  assert.notEqual(recreated.version, first.version);
  assert.equal((await save(alice, parcel, "stale", first.version)).error.kind, "entity-conflict");
  await replace(parcel, "changed");
  await replace(parcel, recreated.value);
  assert.equal(
    (await save(alice, parcel, "stale", recreated.version)).error.kind,
    "entity-conflict",
  );
  assert.equal(await count(parcel), 0);
  assert.equal(
    (await alice.mutate("save_note", { parcel, note: "no guard" })).error.code,
    "entity_version_required",
  );
  assert.equal(
    (
      await alice.mutate(
        "save_note",
        { parcel, note: "two guards" },
        { expectedRevision: 0n, expectedEntityVersion: token },
      )
    ).error.code,
    "incompatible_preconditions",
  );
});

async function mount(page, parcel, session, expected = "Ready.") {
  await page.evaluate(
    async ({ parcel, session }) => {
      const { mountParcelEditor } = await import("/sdk/entity-editor.js");
      const root = document.createElement("main");
      document.body.appendChild(root);
      window.login = new AbortController();
      mountParcelEditor(root, {
        endpoint: new URL("/a", location.origin),
        parcel,
        session,
        signal: window.login.signal,
      });
    },
    { parcel, session },
  );
  if (expected === null) return;
  await page.waitForFunction(
    (text) => document.querySelector("output")?.textContent === text,
    expected,
  );
}

test("two browser sessions preserve a draft on live change, reload explicitly and redact on revocation", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const [a, b] = await Promise.all([profile(t, proxy.url), profile(t, proxy.url)]);
  await Promise.all([
    mount(a.page, parcel, sessionAlice),
    mount(b.page, parcel, { organization: "depot", account: "K", credentials: tokens.karim }),
  ]);
  await a.page.getByLabel("Delivery note").fill("Alice updated the note.");
  await b.page.getByLabel("Delivery note").fill("Karim's unsaved draft.");
  await a.page.getByRole("button", { name: "Save", exact: true }).click();
  await a.page.getByText("Saved. Reload to edit again.").waitFor();
  await b.page.getByText("This parcel changed on the server.").waitFor();
  assert.equal(await b.page.getByLabel("Delivery note").inputValue(), "Karim's unsaved draft.");
  await b.page.getByRole("button", { name: "Save", exact: true }).click();
  await b.page.getByText("Conflict. Your draft is here. Reload to resolve.").waitFor();
  assert.equal(await b.page.getByLabel("Delivery note").inputValue(), "Karim's unsaved draft.");
  const reload = b.page.getByRole("button", { name: "Reload current note" });
  await reload.click();
  await b.page.getByText("Ready.", { exact: true }).waitFor();
  assert.equal(await b.page.getByLabel("Delivery note").inputValue(), "Alice updated the note.");
  await b.page.getByLabel("Delivery note").fill("Agreed note.");
  await b.page.getByRole("button", { name: "Save", exact: true }).click();
  await b.page.getByText("Saved. Reload to edit again.").waitFor();
  assert.equal(await count(parcel), 2);
  await grant(parcel, "Karim", false);
  await b.page.getByText("Access denied.", { exact: true }).waitFor();
  assert.equal(await b.page.locator("textarea").count(), 0);
});

async function enqueueNote(page, parcel, version) {
  return page.evaluate(
    ({ parcel, version }) =>
      window.q.enqueue(
        "save_note",
        { parcel, note: "Leave by door" },
        { orderKey: parcel, expectedEntityVersion: version },
      ),
    { parcel, version },
  );
}

for (const scenario of ["replay", "revoked", "expired"]) {
  test(`post-commit loss and cold browser restart: ${scenario}`, { timeout: 70_000 }, async (t) => {
    const parcel = await fixture();
    const initial = await open(alice, parcel);
    const proxy = await harness(t);
    const browser = await profile(t, proxy.url);
    await startQueue(browser.page, editorQueue);
    const committed = proxy.dropNextMutation(tokens.actionAlice);
    const row = await enqueueNote(browser.page, parcel, initial.version);
    const { reply, key } = await committed;
    assert.equal(reply.ok, true);
    proxy.offline(true);
    await browser.close();
    if (scenario === "revoked") await grant(parcel, "Alice", false);
    if (scenario === "expired") await expireReceipts();
    const page = await browser.open(true);
    await startQueue(page, editorQueue);
    const disk = await page.evaluate((id) => window.q.get("save_note", id), row.id);
    assert.equal(disk.expectedEntityVersion, initial.version);
    assert.equal(disk.requestId, key);
    assert.equal(disk.certainty, "unknown");
    const barrier = proxy.delayNextMutation(tokens.actionAlice);
    proxy.offline(false);
    await page.context().setOffline(false);
    const arrived = await barrier.arrived;
    barrier.release();
    assert.equal(arrived.key, key);
    if (scenario === "replay") {
      assert.equal(arrived.reply.ok, true);
      assert.equal(arrived.reply.duplicate, true);
      const confirmed = await until(page, row.id, ["confirmed"], "save_note");
      assert.equal(confirmed.receipt.metadata.duplicate, true);
      const current = await open(alice, parcel);
      const altered = await save(alice, parcel, "Leave by door", current.version, key);
      assert.equal(altered.error.code, "identity_conflict");
      assert.equal(altered.error.status, 400);
      for (const field of [
        "revision",
        "position",
        "revisions",
        "positions",
        "details",
        "readToken",
      ])
        assert.equal(altered.error[field] ?? null, null);
      const raw = await fetch(new URL("/v1/mutate-entity", process.env.FLOWER_ENDPOINT), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          db: "sdk",
          module: "routes",
          name: "save_note",
          args: { parcel, note: "Leave by door" },
          credentials: tokens.actionAlice,
          expected_entity_version: current.version,
          idempotency_key: key,
        }),
      });
      const failure = await raw.json();
      assert.equal(raw.status, 400);
      assert.equal(raw.headers.get("x-flower-read-token"), null);
      for (const field of [
        "revision",
        "position",
        "revisions",
        "positions",
        "details",
        "read_token",
        "value",
      ])
        assert.equal(Object.hasOwn(failure, field), false);
      const neighbor = await fixture();
      const retargeted = await save(alice, neighbor, "Leave by door", initial.version, key);
      assert.equal(retargeted.error.code, "identity_conflict");
      assert.equal(await count(neighbor), 0);
    } else {
      const unresolved = await until(page, row.id, ["verify"], "save_note");
      assert.equal(unresolved.certainty, "unknown");
      assert.equal(unresolved.receipt, undefined);
      if (scenario === "revoked") {
        assert.equal(unresolved.reason, "access_denied");
        assert.ok(!JSON.stringify(arrived.reply).includes(initial.version));
        assert.equal(arrived.reply.value ?? null, null);
        const unknownParcel = await save(alice, randomUUID(), "old", initial.version);
        assert.equal(unknownParcel.error.code, arrived.reply.code);
        const denied = await save(alice, parcel, "old", initial.version);
        assert.ok(denied.error.kind === "authorization" || denied.error.code === "ACCESS_DENIED");
      } else {
        assert.equal(unresolved.reason, "epoch_retired");
      }
    }
    assert.equal(await count(parcel), 1);
  });
}

test("protected writes fail closed against the real pre-entity node", {
  skip: !process.env.FLOWER_LEGACY_ENDPOINT,
}, async () => {
  const { dispatcher, actionAlice } = JSON.parse(process.env.FLOWER_LEGACY_ROUTE_TOKENS);
  const legacy = routes(dispatcher, process.env.FLOWER_LEGACY_ENDPOINT);
  const driver = routes(actionAlice, process.env.FLOWER_LEGACY_ENDPOINT);
  const parcel = randomUUID();
  await call(legacy, "mutate", "assign", { parcel, driver: "Alice" });
  const result = await legacy.mutate(
    "assign",
    { parcel, driver: "Karim" },
    { expectedEntityVersion: "a-new-client-token" },
  );
  assert.equal(result.ok, false);
  assert.equal(result.error.status, 404);
  assert.deepEqual(await call(driver, "query", "my_route", {}), [parcel]);
});

test("the guarded journal preserves a v5 gesture and fences a live old worker", {
  skip: !process.env.FLOWER_LEGACY_BROWSER_DIST,
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  await call(dispatch, "mutate", "assign", { parcel, driver: "Alice" });
  const version = (await open(alice, parcel)).version;
  const proxy = await harness(t, undefined, async (req, res) => {
    const file = /^\/old\/([a-z-]+\.js)$/.exec(req.url)?.[1];
    if (!file) return false;
    const asset = await readFile(join(process.env.FLOWER_LEGACY_BROWSER_DIST, file));
    res.writeHead(200, { "content-type": "text/javascript" }).end(asset);
    return true;
  });
  const { page } = await profile(t, proxy.url);
  const history = await fetch(new URL("/v1/retry?db=sdk", process.env.FLOWER_ENDPOINT)).then((r) =>
    r.json(),
  );
  const expectedIncarnation = BigInt(`0x${history.incarnation}`).toString();
  const old = await page.evaluate(
    async ({ session, parcel, expectedIncarnation }) => {
      const { createActionQueue } = await import("/old/actions.js");
      window.oldQueue = createActionQueue({
        endpoint: new URL("/a", location.origin),
        module: "routes",
        db: "sdk",
        contract: "routes-delivery-v2",
        session: () => session,
      });
      window.oldQueue.pause();
      return window.oldQueue.enqueue(
        "mark_delivered",
        { parcel, intent: "legacy-intent", driver: "Alice" },
        { orderKey: parcel, expectedIncarnation },
      );
    },
    { session: sessionAlice, parcel, expectedIncarnation },
  );
  await startQueue(page, { paused: true });
  const guarded = await enqueueNote(page, parcel, version);
  const restored = await page.evaluate((id) => window.q.get("mark_delivered", id), old.id);
  assert.equal(restored.argsJson, old.argsJson);
  assert.equal(restored.expectedIncarnation, expectedIncarnation);
  assert.equal(restored.expectedEntityVersion, undefined);
  assert.equal(restored.certainty, "never-sent");
  await assert.rejects(
    page.evaluate(() => window.oldQueue.resume()),
    /Cannot open/,
  );
  assert.equal(proxy.mutationCount, 0);
  await page.evaluate(() => window.q.resume());
  await until(page, old.id, ["confirmed"], "mark_delivered");
  await until(page, guarded.id, ["confirmed"], "save_note");
  assert.equal(await count(parcel), 1);
  assert.equal(await call(dispatch, "query", "delivery_count", { parcel, driver: "Alice" }), 1);
});

test("note saves and deliveries for the same parcel retain independent workers and journals", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture(JSON.stringify(["journal", "parcel-notes", randomUUID()]));
  await call(dispatch, "mutate", "assign", { parcel, driver: "Alice" });
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await startQueue(page, { paused: true });
  const delivery = await enqueue(page, parcel, randomUUID());
  await mount(page, parcel, sessionAlice);
  await page.getByLabel("Delivery note").fill("Back door");
  await page.getByRole("button", { name: "Save", exact: true }).click();
  await page.getByText("Saved. Reload to edit again.").waitFor();
  assert.equal(await count(parcel), 1);
  const pending = await page.evaluate(async (key) => {
    window.login.abort();
    window.delivery = window.q;
    return window.q.head(key);
  }, parcel);
  assert.equal(await page.locator("textarea").count(), 0);
  assert.equal(pending.id, delivery.id);
  assert.equal(pending.status, "queued");
  assert.equal(pending.certainty, "never-sent");

  await startQueue(page, { ...editorQueue, paused: true });
  const edit = await enqueueNote(page, parcel, (await open(alice, parcel)).version);
  await page.evaluate(() => window.delivery.resume());
  const saved = await page.evaluate(
    async ({ key, id }) => {
      const next = await window.q.head(key);
      await window.q.purge();
      const delivery = await window.delivery.get("mark_delivered", id);
      return [next.id, next.status, next.certainty, delivery.status];
    },
    { key: parcel, id: delivery.id },
  );
  assert.deepEqual(saved, [edit.id, "queued", "never-sent", "confirmed"]);
  assert.equal(await count(parcel), 1);
  assert.equal(await call(dispatch, "query", "delivery_count", { parcel, driver: "Alice" }), 1);
});

test("a same-value write delivers a version-only watch snapshot and the open draft stays stale", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await mount(page, parcel, sessionAlice);
  await page.getByLabel("Delivery note").fill("My draft");
  const initial = await page.evaluate(
    async ({ parcel, token }) => {
      const { createClient } = await import("/sdk/index.js");
      const client = createClient({
        endpoint: new URL("/a", location.origin),
        db: "sdk",
        module: "routes",
        credentials: () => token,
      });
      const first = Promise.withResolvers();
      window.snapshots = [];
      window.versionWatch = client.watch(
        "open_note",
        { parcel },
        {
          onSnapshot: ({ value }) => {
            window.snapshots.push(value);
            first.resolve(value);
          },
          onError: (err) => first.reject(new Error(err.code ?? err.kind)),
        },
      );
      return first.promise;
    },
    { parcel, token: tokens.actionAlice },
  );
  await replace(parcel, initial.value);
  const observed = await page.waitForFunction(
    (version) => window.snapshots.find((s) => s.version !== version),
    initial.version,
  );
  const updated = await observed.jsonValue();
  assert.equal(updated.value, initial.value);
  assert.notEqual(updated.version, initial.version);
  await page.getByText("This parcel changed on the server.").waitFor();
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "My draft");
  await page.getByRole("button", { name: "Save", exact: true }).click();
  await page.getByText("Conflict. Your draft is here. Reload to resolve.").waitFor();
  assert.equal(await count(parcel), 0);
});

test("logging out clears a retained input and an old form cannot blank its successor", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await mount(page, parcel, sessionAlice);
  await page.getByLabel("Delivery note").fill("Alice's private draft");
  await page.evaluate(
    async ({ parcel, token }) => {
      const { mountParcelEditor } = await import("/sdk/entity-editor.js");
      const root = document.querySelector("main");
      const previousInput = root.querySelector("textarea");
      const next = new AbortController();
      mountParcelEditor(root, {
        endpoint: new URL("/a", location.origin),
        parcel,
        session: { account: "K", organization: "depot", credentials: token },
        signal: next.signal,
      });
      window.login.abort();
      if (previousInput.value !== "") throw new Error("old field retained the draft");
      window.login = next;
    },
    { parcel, token: tokens.karim },
  );
  await page.getByText("Ready.", { exact: true }).waitFor();
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "Ring twice");
  await page.evaluate(() => window.login.abort());
  assert.equal(await page.locator("main").textContent(), "");
});

test("a null authorized read hides queued text, and a null watch clears the draft", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await mount(page, parcel, sessionAlice);
  await page.getByLabel("Delivery note").fill("Private earlier address");
  await replace(parcel, null);
  await page.getByText("Parcel unavailable.", { exact: true }).waitFor();
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "");
  assert.equal(await page.getByRole("button", { name: "Save", exact: true }).isDisabled(), true);
  await replace(parcel, "Ring twice");
  await page.getByRole("button", { name: "Reload current note" }).click();
  await page.getByText("Ready.", { exact: true }).waitFor();
  await page.evaluate(() => window.login.abort());
  const version = (await open(alice, parcel)).version;
  await startQueue(page, { ...editorQueue, paused: true });
  await page.evaluate(
    async ({ parcel, version }) => {
      await window.q.enqueue(
        "save_note",
        { parcel, note: "Never show this previous address" },
        { orderKey: parcel, expectedEntityVersion: version },
      );
      window.q.lock();
      const { actionStore } = await import("/sdk/action-store.js");
      const head = actionStore.heads.bind(actionStore);
      window.journalTransactions = 0;
      const transaction = IDBDatabase.prototype.transaction;
      IDBDatabase.prototype.transaction = function (...args) {
        if (this.name === "flower.offline-actions") ++window.journalTransactions;
        return transaction.apply(this, args);
      };
      window.headReads = 0;
      actionStore.heads = (...args) => {
        window.headReads++;
        return head(...args);
      };
    },
    { parcel, version },
  );
  await replace(parcel, null);
  await page.route("**/v1/mutate-entity", (route) => route.abort());
  await mount(page, parcel, sessionAlice, "Parcel unavailable.");
  assert.equal(await page.evaluate(() => window.headReads), 0);
  assert.equal(await page.evaluate(() => window.journalTransactions), 0);
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "");
  assert.equal(await page.getByRole("button", { name: "Save", exact: true }).isDisabled(), true);
});

test("reopening an unsent stale draft keeps its submitted text and token until explicit reload", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const version = (await open(alice, parcel)).version;
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  await startQueue(browser.page, { ...editorQueue, paused: true });
  const invalid = await browser.page.evaluate(
    async ({ parcel, version }) => {
      try {
        await window.q.enqueue(
          "save_note",
          { parcel, note: "invalid" },
          { orderKey: parcel, expectedEntityVersion: version, expectedRevision: 0n },
        );
      } catch (error) {
        return { code: error.code, head: await window.q.head(parcel) };
      }
    },
    { parcel, version },
  );
  assert.equal(invalid.code, "incompatible_preconditions");
  assert.equal(invalid.head, undefined);
  const row = await enqueueNote(browser.page, parcel, version);
  assert.equal(row.certainty, "never-sent");
  await browser.close();
  await replace(parcel, "New server address");

  const barrier = proxy.delayNextMutation(tokens.actionAlice);
  const page = await browser.open();
  await mount(page, parcel, sessionAlice, null);
  try {
    await barrier.arrived;
    assert.equal(await page.getByLabel("Delivery note").inputValue(), "Leave by door");
    await page.getByText("This parcel changed on the server.").waitFor();
  } finally {
    barrier.release();
  }
  await page.getByText("Conflict. Your draft is here. Reload to resolve.").waitFor();
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "Leave by door");
  assert.equal(await count(parcel), 0);
  await page.getByRole("button", { name: "Reload current note" }).click();
  await page.getByText("Ready.", { exact: true }).waitFor();
  assert.equal(await page.getByLabel("Delivery note").inputValue(), "New server address");
});

test("the editor can reopen local storage and still clears its draft on revocation", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await page.evaluate(async () => {
    const { actionStore } = await import("/sdk/action-store.js");
    const head = actionStore.heads;
    actionStore.heads = async () => {
      actionStore.heads = head;
      throw new Error("local read interrupted");
    };
  });
  await mount(page, parcel, sessionAlice, "Cannot open the local command queue.");
  await page.getByRole("button", { name: "Reload current note" }).click();
  await page.getByText("Ready.", { exact: true }).waitFor();
  await page.getByLabel("Delivery note").fill("Private draft");
  await grant(parcel, "Alice", false);
  await page.getByText("Access denied.", { exact: true }).waitFor();
  assert.equal(await page.locator("textarea").count(), 0);
});

test("the editor releases a cancelled draft and clears a purged command without resubmitting", {
  timeout: 60_000,
}, async (t) => {
  const parcel = await fixture();
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  // Keep the command in never-sent state while the other queue instance manages it.
  await page.route("**/v1/retry?*", (route) => route.abort());
  await mount(page, parcel, sessionAlice);
  await startQueue(page, { ...editorQueue, paused: true });
  const input = page.getByLabel("Delivery note");
  const saveButton = page.getByRole("button", { name: "Save", exact: true });
  const reload = page.getByRole("button", { name: "Reload current note" });
  await input.fill("Cancelled draft");
  await saveButton.click();
  await page.getByText("Save queued.", { exact: true }).waitFor();
  await page.evaluate(async (key) => {
    const row = await window.q.head(key);
    await window.q.cancel("save_note", row.id);
  }, parcel);
  await page.getByText("Save cancelled. Reload to edit again.").waitFor();
  await reload.click();
  await page.getByText("Ready.", { exact: true }).waitFor();
  await input.fill("Purged draft");
  await saveButton.click();
  await page.getByText("Save queued.", { exact: true }).waitFor();
  await page.evaluate(() => window.q.purge());
  await page.getByText("Local command removed. Its outcome is unavailable.").waitFor();
  assert.equal(await input.inputValue(), "");
  assert.equal(await saveButton.isDisabled(), true);
  assert.equal(await count(parcel), 0);
});
