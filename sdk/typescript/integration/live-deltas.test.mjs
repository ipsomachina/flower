import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";
import test from "node:test";
import { harness } from "./harness.mjs";
import { watchWire } from "./live-delta-wire.mjs";
import { launchPlaywright, portableTargets } from "./matrix-playwright.mjs";

async function fixture(t, target) {
  const wire = watchWire();
  const proxy = await harness(t, { "": process.env.FLOWER_ENDPOINT }, undefined, wire.observe);
  const driver = await launchPlaywright(target, proxy.url);
  t.after(() => driver.close());
  driver.page.setDefaultTimeout(10_000);
  const { createClient } = await import(process.env.FLOWER_TEST_ENTRY);
  const token = JSON.parse(process.env.FLOWER_ROUTE_TOKENS).dispatcher;
  const clientFor = (credential) =>
    createClient({
      endpoint: process.env.FLOWER_ENDPOINT,
      db: "sdk",
      module: "routes",
      credentials: () => credential,
    });
  return {
    wire,
    proxy,
    page: driver.page,
    clientFor,
    operator: clientFor(token),
    token,
    parcel: randomUUID(),
  };
}

for (const target of portableTargets()) {
  test(
    `installed SDK receives complete authorized results and starts fresh after disconnect on ${target}`,
    {
      timeout: 60_000,
    },
    async (t) => {
      const { wire, proxy, page, operator, clientFor, parcel } = await fixture(t, target);
      const token = randomUUID();
      const oracleClient = clientFor(token);
      const digest = hash("sha256", token);
      async function mutate(name, args) {
        const reply = await operator.mutate(name, args);
        assert.ok(reply.ok, reply.error?.message);
      }
      await mutate("grant", { digest, driver: "dispatcher" });
      await page.evaluate(
        async ({ parcel, token }) => {
          const { createClient } = await import("/sdk/index.js");
          const client = createClient({
            endpoint: location.origin,
            db: "sdk",
            module: "routes",
            credentials: () => token,
          });
          window.snapshots = [];
          window.errors = [];
          window.handle = client.watch(
            "watch_rows",
            { parcel },
            {
              deltas: true,
              onSnapshot: (update) => window.snapshots.push(update),
              onError: (error, reconnecting) =>
                window.errors.push({ kind: error.kind, status: error.status, reconnecting }),
            },
          );
        },
        { parcel, token },
      );

      async function verify(count, reset) {
        await page.waitForFunction((count) => window.snapshots.length >= count, count);
        const oracle = await oracleClient.query("watch_rows", { parcel });
        assert.ok(oracle.ok, oracle.error?.message);
        const update = await page.evaluate(() => window.snapshots.at(-1));
        assert.deepEqual(update.value, oracle.value);
        assert.equal(update.reset, reset);
      }
      await verify(1, true);
      await page.evaluate(() => {
        window.snapshots[0].value[0].label = "application edit";
      });
      await mutate("assign", { parcel, driver: "sparse" });
      await verify(2, false);
      await mutate("assign", { parcel, driver: "dense" });
      await verify(3, false);
      assert.deepEqual(
        wire.streams[0].frames.map((f) => f.kind),
        ["snapshot", "patch", "snapshot"],
      );
      assert.deepEqual(
        await page.evaluate(() => [
          window.snapshots[0].value[0].label,
          window.snapshots[0].value[512].delivered,
          window.snapshots[1].value[0].delivered,
        ]),
        ["application edit", false, false],
      );

      assert.equal(wire.streams[0].deltas, true);
      proxy.disconnect();
      await page.waitForFunction(() => window.errors.some((e) => e.reconnecting));
      await mutate("assign", { parcel, driver: "original" });
      proxy.reconnect();
      await verify(4, true);
      await mutate("assign", { parcel, driver: "sparse" });
      await verify(5, false);
      assert.deepEqual(
        wire.streams[1].frames.map((f) => f.kind),
        ["snapshot", "patch"],
      );

      assert.equal(wire.streams[1].deltas, true);
      await mutate("grant", { digest, driver: null });
      await page.waitForFunction(() => window.errors.some((e) => !e.reconnecting));
      const refusal = await page.evaluate(() => window.errors.at(-1));
      assert.equal(refusal.kind, "authorization");
      assert.ok([401, 403].includes(refusal.status));
      assert.equal(await page.evaluate(() => window.handle.latest), undefined);
      assert.equal(await page.evaluate(() => window.snapshots.length), 5);
      assert.equal(wire.streams[1].frames.at(-1).kind, "error");
    },
  );

  test(
    `opt-in and snapshot-only subscribers agree on binary64 values on ${target}`,
    { timeout: 60_000 },
    async (t) => {
      const { wire, page, operator, token, parcel } = await fixture(t, target);
      await page.evaluate(
        async ({ parcel, token }) => {
          const { createClient } = await import("/sdk/index.js");
          const app = createClient({
            endpoint: location.origin,
            db: "sdk",
            module: "routes",
            credentials: () => token,
          });
          window.numericFrames = [[], []];
          // Open in order so the proxy can associate the exact negotiation with each observer.
          for (const [i, deltas] of [false, true].entries()) {
            const first = Promise.withResolvers();
            app.watch(
              "watch_numbers",
              { parcel },
              {
                deltas,
                onSnapshot: (s) => {
                  window.numericFrames[i].push(s);
                  first.resolve();
                },
                onError: (e) => first.reject(new Error(e.message)),
              },
            );
            await first.promise;
          }
        },
        { token, parcel },
      );
      const reply = await operator.mutate("assign", { parcel, driver: "changed" });
      assert.ok(reply.ok, reply.error?.message);
      await page.waitForFunction(() => window.numericFrames.every((frames) => frames.length >= 2));
      const comparison = await page.evaluate(() => {
        const [oracle, optedIn] = window.numericFrames;
        const equal =
          oracle.length === optedIn.length &&
          oracle.every((s, i) => {
            const other = optedIn[i];
            return (
              s.value.length === other.value.length &&
              s.value.every((v, j) => Object.is(v, other.value[j])) &&
              s.revision === other.revision &&
              s.reset === other.reset
            );
          });
        return {
          equal,
          initialZero: Object.is(oracle[0].value[0], 0),
          changedZero: Object.is(oracle[1].value[0], -0),
          near: oracle[1].value[1],
          revision: oracle[1].revision,
          reset: oracle[1].reset,
        };
      });
      const { revision, ...semantics } = comparison;
      assert.ok(revision >= reply.revision);
      assert.deepEqual(semantics, {
        equal: true,
        initialZero: true,
        changedZero: true,
        near: 1.9999999999999998,
        reset: false,
      });
      assert.deepEqual(
        wire.streams.map((s) => s.deltas),
        [false, true],
      );
      assert.deepEqual(
        wire.streams.map((s) => s.frames.map((f) => f.kind)),
        [
          ["snapshot", "snapshot"],
          ["snapshot", "patch"],
        ],
      );
    },
  );

  test(
    `watchOffline persists a complete confirmed view across a page reload on ${target}`,
    {
      timeout: 60_000,
    },
    async (t) => {
      const { wire, proxy, page, operator, token, parcel } = await fixture(t, target);
      async function start() {
        await page.evaluate(
          async ({ parcel, token }) => {
            const { createClient } = await import("/sdk/index.js");
            const client = createClient({
              endpoint: location.origin,
              db: "sdk",
              module: "routes",
              credentials: () => token,
            });
            window.states = [];
            window.errors = [];
            window.subscription = client.watchOffline(
              "watch_rows",
              { parcel },
              {
                deltas: true,
                scope: { account: "test-dispatcher" },
                version: "1",
                onState: (state) => window.states.push(state),
                onError: (error) => window.errors.push(error.code),
                onStorageError: (error) => window.errors.push(String(error)),
              },
            );
          },
          { parcel, token },
        );
      }
      async function waitFor(kind, delivered) {
        await page.waitForFunction(
          ({ kind, delivered }) => {
            const state = window.states.at(-1);
            return state?.kind === kind && state.snapshot.value[512].delivered === delivered;
          },
          { kind, delivered },
        );
        return page.evaluate(() => window.states.at(-1).snapshot);
      }
      await start();
      await waitFor("confirmed", false);
      await page.evaluate(() => {
        window.firstOfflineView = window.subscription.latest.snapshot;
        window.firstOfflineView.value[0].label = "application edit";
      });
      const reply = await operator.mutate("assign", { parcel, driver: "sparse" });
      assert.ok(reply.ok, reply.error?.message);
      const confirmed = await waitFor("confirmed", true);
      const sparseOracle = await operator.query("watch_rows", { parcel });
      assert.ok(sparseOracle.ok, sparseOracle.error?.message);
      assert.deepEqual(confirmed.value, sparseOracle.value);
      assert.deepEqual(
        await page.evaluate(() => {
          window.subscription.latest.snapshot.value[1].label = "edited after persistence";
          return [
            window.firstOfflineView.value[0].label,
            window.firstOfflineView.value[512].delivered,
          ];
        }),
        ["application edit", false],
      );
      assert.deepEqual(
        wire.streams[0].frames.map((f) => f.kind),
        ["snapshot", "patch"],
      );

      proxy.offline(true);
      assert.deepEqual(await waitFor("cached", true), confirmed);
      await page.reload();
      await start();
      const cached = await waitFor("cached", true);
      assert.deepEqual(cached, confirmed);
      const changed = await operator.mutate("assign", { parcel, driver: "dense" });
      assert.ok(changed.ok, changed.error?.message);
      proxy.offline(false);
      await page.waitForFunction(() => window.states.at(-1)?.kind === "confirmed");
      const fresh = await page.evaluate(() => window.states.at(-1).snapshot);
      const oracle = await operator.query("watch_rows", { parcel });
      assert.ok(oracle.ok, oracle.error?.message);
      assert.deepEqual(fresh.value, oracle.value);
      assert.equal(fresh.reset, true);
      assert.deepEqual(
        wire.streams[1].frames.map((f) => f.kind),
        ["snapshot"],
      );
    },
  );
}
