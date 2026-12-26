import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { call, profile, routes } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

async function login(t, dispatch, driver) {
  const token = randomUUID();
  const digest = hash("sha256", token);
  await call(dispatch, "mutate", "grant", { digest, driver });
  t.after(() => call(dispatch, "mutate", "grant", { digest, driver: null }));
  return routes(token);
}

function routePage(client, limit = 100, after = null) {
  return call(client, "query", "route_page", { limit, after });
}

test("offline Wasm projects the authorized route before and after a delivery", {
  timeout: 60_000,
}, async (t) => {
  const dispatch = routes();
  const driverName = randomUUID();
  const otherName = randomUUID();
  const driver = await login(t, dispatch, driverName);
  const other = await login(t, dispatch, otherName);
  const prefix = `${randomUUID()}-é`;
  const first = `${prefix}1`;
  const second = `${prefix}2`;
  const foreign = `${prefix}300`;
  const distinct = `${prefix.normalize("NFD")}4`;
  const assign = (driver, parcels) => call(dispatch, "mutate", "assign_batch", { driver, parcels });
  const assigned = new Set([first, second, distinct, foreign]);
  t.after(() => assign("archive", [...assigned]));
  await assign(driverName, [second, first, distinct]);
  const original = await routePage(driver);
  await assign(otherName, [foreign]);
  const originalOther = await routePage(other);
  assert.deepEqual(await routePage(driver), original);

  const snapshot = await call(driver, "query", "route_snapshot", {});
  const otherSnapshot = await call(other, "query", "route_snapshot", {});
  assert.equal(snapshot.driver, driverName);
  assert.ok(!snapshot.parcels.includes(foreign));
  assert.ok(!otherSnapshot.parcels.includes(first));
  const search = () => call(driver, "query", "search_route", { prefix });
  const before = await search();
  assert.deepEqual(before, { remaining: [first, second], pending: [], complete: true });

  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = await browser.open(true);
  await page.evaluate(async () => {
    const { loadOfflineModel } = await import("/sdk/index.js");
    window.login = new AbortController();
    const url = new URL("/sdk/route-model.wasm", location.href);
    const signal = window.login.signal;
    window.model = await loadOfflineModel(url, { signal });
    window.smallModel = await loadOfflineModel(url, { signal, maxBytes: 1024 });
    window.largeModel = await loadOfflineModel(url, { signal, maxBytes: 2 << 20 });
  });
  const projector =
    (name) =>
    (snapshot, actions = [], filter = prefix) =>
      page.evaluate(({ name, input }) => window[name].evaluate(input), {
        name,
        input: { snapshot, actions, query: { prefix: filter } },
      });
  const project = projector("model");
  const small = projector("smallModel");
  // The native route-model test runs the same journal through the same ABI.
  const replay = JSON.parse(
    await readFile(new URL("./route-model/tests/journal.json", import.meta.url), "utf8"),
  );
  const evaluate = () => page.evaluate((input) => window.model.evaluate(input), replay);
  const projectedJournal = await evaluate();
  assert.deepEqual(projectedJournal, {
    remaining: ["back", "blocked", "review", "fresh"],
    pending: ["retry", "queued"],
    complete: false,
    receipts: [
      { parcel: "back", at: "18446744073709551615", assigned_here: true },
      { parcel: "delivered", at: "18446744073709551614" },
    ],
  });
  replay.query.journal.receipts = projectedJournal.receipts;
  assert.deepEqual(await evaluate(), projectedJournal);
  replay.query.journal.revision = "18446744073709551615";
  assert.deepEqual((await evaluate()).receipts, []);
  assert.deepEqual(await project(snapshot), before);
  assert.deepEqual(await small(snapshot), before);
  assert.deepEqual((await project(otherSnapshot)).remaining, [foreign]);
  assert.deepEqual((await project(snapshot, [], prefix.normalize("NFD"))).remaining, [distinct]);
  assert.deepEqual(await project({ ...snapshot, complete: false, parcels: [first] }), {
    remaining: [first],
    pending: [],
    complete: false,
  });
  const invalidView = /Offline model could not evaluate/;
  await assert.rejects(project({ ...snapshot, parcels: [first, first] }), invalidView);
  const largePrefix = "é".repeat(1 << 19);
  await assert.rejects(project(snapshot, [], largePrefix), /input exceeds/);
  assert.deepEqual(await projector("largeModel")(snapshot, [], largePrefix), {
    remaining: [],
    pending: [],
    complete: true,
  });

  const invalid = { parcel: first, intent: "", driver: driverName };
  await assert.rejects(project(snapshot, [invalid]), invalidView);
  const refusal = await driver.mutate("mark_delivered", invalid, {
    signal: AbortSignal.timeout(10_000),
  });
  assert.equal(refusal.ok, false);
  assert.equal(refusal.error.code, "INVALID_DELIVERY");
  assert.deepEqual(await search(), before);
  assert.deepEqual(await routePage(driver), original);

  const delivery = { parcel: first, intent: randomUUID(), driver: driverName };
  const wrongDriver = { ...delivery, driver: otherName };
  assert.deepEqual(await project(snapshot, [wrongDriver]), before);
  const mismatch = await driver.mutate("mark_delivered", wrongDriver);
  assert.equal(mismatch.ok, false);
  assert.equal(mismatch.error.code, "DRIVER_CHANGED");
  assert.deepEqual(await routePage(driver), original);
  const projected = await project(snapshot, [delivery]);
  await call(driver, "mutate", "mark_delivered", delivery);
  assigned.delete(first);
  const after = await search();
  assert.deepEqual(after, { remaining: [second], pending: [], complete: true });
  assert.deepEqual(projected, { ...after, pending: [first] });
  const refreshed = await call(driver, "query", "route_snapshot", {});
  assert.deepEqual(await project(refreshed), after);
  assert.deepEqual(await project(snapshot), before);
  const delivered = await routePage(driver);
  assert.notEqual(delivered.version, original.version);
  assert.deepEqual(await routePage(other), originalOther);

  for (const limit of [0, 10_001]) {
    const result = await other.query(
      "route_page",
      { limit, after: null },
      { signal: AbortSignal.timeout(10_000) },
    );
    assert.equal(result.ok, false);
    assert.equal(result.error.code, "INVALID_ARGUMENT");
  }

  // The driver's known parcel falls outside page one but stays in the full route.
  const earlier = Array.from({ length: 100 }, (_, i) => `${prefix}${String(i).padStart(3, "0")}`);
  for (const parcel of earlier) assigned.add(parcel);
  await assign(otherName, earlier);
  const head = await routePage(other);
  assert.equal(head.driver, otherName);
  assert.equal(typeof head.version, "string");
  assert.notEqual(head.version, originalOther.version);
  assert.deepEqual(head.parcels, earlier);
  assert.ok(head.cursor);
  const tail = await routePage(other, 100, head.cursor);
  assert.equal(tail.driver, head.driver);
  assert.equal(tail.version, head.version);
  assert.deepEqual(tail.parcels, [foreign]);
  assert.equal(tail.cursor, null);
  const partial = { driver: head.driver, parcels: head.parcels, complete: false };
  assert.deepEqual(await project(partial, [], foreign), {
    remaining: [],
    pending: [],
    complete: false,
  });

  const full = await call(other, "query", "route_snapshot", {});
  assert.deepEqual(full, {
    driver: otherName,
    parcels: [...head.parcels, ...tail.parcels],
    complete: true,
  });
  assert.deepEqual(await call(other, "query", "my_route", {}), full.parcels);
  assert.deepEqual((await routePage(other, 10_000)).parcels, full.parcels);
  const found = await call(other, "query", "search_route", { prefix: foreign });
  assert.deepEqual(found, { remaining: [foreign], pending: [], complete: true });
  assert.deepEqual(await project(full, [], foreign), found);
  assert.deepEqual((await project(full)).remaining, full.parcels);
  await assert.rejects(small(full), /input exceeds/);
  assert.deepEqual((await project(otherSnapshot, [], foreign)).remaining, [foreign]);

  // Adding a tail stop must invalidate the version even with the same first page.
  const extra = `${prefix}301`;
  assigned.add(extra);
  await assign(otherName, [extra]);
  const extended = await routePage(other);
  assert.deepEqual(extended.parcels, head.parcels);
  assert.notEqual(extended.version, head.version);
  assert.deepEqual((await routePage(other, 100, extended.cursor)).parcels, [foreign, extra]);
  assert.deepEqual(await routePage(driver), delivered);
  await assign(driverName, [extra]);
  const shortened = await routePage(other);
  assert.deepEqual(shortened.parcels, head.parcels);
  assert.notEqual(shortened.version, extended.version);
  assert.deepEqual((await routePage(other, 100, shortened.cursor)).parcels, [foreign]);
  const received = await routePage(driver);
  assert.notEqual(received.version, delivered.version);
  assert.ok(received.parcels.includes(extra));

  await page.evaluate(() => window.login.abort(new Error("login expired")));
  await assert.rejects(project(snapshot), /login expired/);
});
