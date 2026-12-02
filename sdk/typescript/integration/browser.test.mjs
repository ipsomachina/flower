import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

test(
  "browser clients observe live, recovered, cancelled and forbidden watches",
  { timeout: 60_000 },
  async (t) => {
    const proxy = await harness(t, { "/flower": process.env.FLOWER_ENDPOINT });
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const a = await browser.newPage();
    const b = await browser.newPage();
    for (const page of [a, b]) {
      page.setDefaultTimeout(10_000);
      await page.goto(proxy.url);
      await page.evaluate(async (bearer) => {
        const { createClient } = await import("/sdk/index.js");
        window.client = createClient({
          endpoint: `${location.origin}/flower`,
          db: "sdk",
          module: "pizza",
          credentials: () => ({ bearer }),
        });
        window.shop = ["garden", "store-0"];
      }, process.env.FLOWER_TEST_BEARER);
    }
    const before = await b.evaluate(async () => {
      const current = await window.client.query("pizza.shop", window.shop);
      if (!current.ok) throw new Error(current.error.message);
      return current.value.tips;
    });
    const tip = () =>
      b.evaluate(async () => {
        const reply = await window.client.mutate("pizza.tip", { shop: window.shop, amount: 1 });
        if (!reply.ok) throw new Error(reply.error.message);
        return reply.value;
      });

    await a.evaluate(() => {
      window.snapshots = [];
      window.errors = [];
      window.watch = window.client.watch("pizza.shop", window.shop, {
        onSnapshot: (snapshot) =>
          window.snapshots.push({ tips: snapshot.value.tips, reset: snapshot.reset }),
        onError: (error, reconnecting) => window.errors.push({ code: error.code, reconnecting }),
      });
    });
    await a.waitForFunction(() => window.snapshots.length > 0 || window.errors.length > 0);
    assert.deepEqual(await a.evaluate(() => window.errors), []);
    const initial = await a.evaluate(() => window.snapshots[0].tips);
    assert.equal(initial, before);
    assert.equal(await a.evaluate(() => window.snapshots[0].reset), true);
    assert.equal(await tip(), initial + 1);
    await a.waitForFunction((wanted) => window.snapshots.at(-1)?.tips === wanted, initial + 1);
    assert.equal(await a.evaluate(() => window.snapshots.at(-1).reset), false);
    assert.equal(proxy.attempts, 1);

    proxy.disconnect();
    await a.waitForFunction(() => window.errors.some((event) => event.reconnecting));
    assert.equal(await tip(), initial + 2);
    assert.equal(await a.evaluate(() => window.snapshots.at(-1).tips), initial + 1);
    proxy.reconnect();
    await a.waitForFunction((wanted) => window.snapshots.at(-1)?.tips === wanted, initial + 2);
    assert.equal(await a.evaluate(() => window.snapshots.at(-1).reset), true);
    assert.equal(await a.evaluate(() => window.watch.latest.value.tips), initial + 2);

    const closed = proxy.closed();
    const seen = await a.evaluate(() => {
      window.watch.cancel();
      return window.snapshots.length;
    });
    await closed;
    const attempts = proxy.attempts;
    assert.equal(await tip(), initial + 3);
    assert.equal(await a.evaluate(() => window.snapshots.length), seen);
    assert.equal(proxy.attempts, attempts);

    // The tenant's real JWT does not grant another kitchen's shop query.
    await a.evaluate(() => {
      window.deniedValues = 0;
      window.denial = window.client.watch("pizza.shop", ["another", "store-0"], {
        onSnapshot: () => window.deniedValues++,
        onError: (error, reconnecting) => {
          window.denied = {
            kind: error.kind,
            code: error.code,
            status: error.status,
            reconnecting,
          };
        },
      });
    });
    await a.waitForFunction(() => !!window.denied);
    assert.deepEqual(await a.evaluate(() => window.denied), {
      kind: "authorization",
      code: "unauthorized",
      status: 403,
      reconnecting: false,
    });
    assert.equal(await a.evaluate(() => window.deniedValues), 0);
    assert.equal(proxy.attempts, attempts + 1);
  },
);
