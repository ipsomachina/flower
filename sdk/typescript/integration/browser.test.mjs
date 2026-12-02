import assert from "node:assert/strict";
import test from "node:test";
import { harness } from "./harness.mjs";
import { launchPlaywright } from "./matrix-playwright.mjs";

for (const target of (process.env.FLOWER_MATRIX_TARGETS ?? "chrome")
  .split(",")
  .map((s) => s.trim())) {
  test(
    `live, recovered, cancelled and forbidden watches on ${target}`,
    { timeout: 60_000 },
    async (t) => {
      let stripBound = false;
      const proxy = await harness(t, { "/flower": process.env.FLOWER_ENDPOINT }, (req) => {
        if (stripBound && req.url === "/flower/v1/query") {
          assert.ok(req.headers["x-flower-at-least"]);
          delete req.headers["x-flower-at-least"];
        }
      });
      const driver = await launchPlaywright(target, proxy.url);
      t.after(() => driver.close());
      const a = driver.page;
      const b = await driver.openTab(proxy.url);
      for (const page of [a, b]) {
        page.setDefaultTimeout(10_000);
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
      await b.evaluate(() => {
        const button = document.createElement("button");
        button.textContent = "Tip the kitchen";
        button.addEventListener("touchstart", (event) => {
          window.trustedTouch = event.isTrusted;
        });
        button.addEventListener("click", () => {
          window.tip = window.client.mutate("pizza.tip", { shop: window.shop, amount: 1 });
        });
        document.body.append(button);
      });
      const tip = async () => {
        const mobile = target.endsWith("-emulated");
        const button = b.getByRole("button", { name: "Tip the kitchen" });
        if (mobile) await button.tap();
        else await button.click();
        if (mobile) assert.equal(await b.evaluate(() => window.trustedTouch), true);
        return b.evaluate(async () => {
          const reply = await window.tip;
          delete window.tip;
          if (!reply.ok) throw new Error(reply.error.message);
          window.committedToken = reply.readToken;
          return reply.value;
        });
      };

      await a.evaluate(() => {
        window.snapshots = [];
        window.errors = [];
        window.watch = window.client.watch("pizza.shop", window.shop, {
          onSnapshot: (snapshot) =>
            window.snapshots.push({ tips: snapshot.value.tips, reset: snapshot.reset }),
          onError: (error, reconnecting) => window.errors.push({ code: error.code, reconnecting }),
        });
      });
      // Animation frames can be suspended in a background tab.
      const wait = (predicate, arg) => a.waitForFunction(predicate, arg, { polling: 100 });
      await wait(() => window.snapshots.length > 0 || window.errors.length > 0);
      assert.deepEqual(await a.evaluate(() => window.errors), []);
      const initial = await a.evaluate(() => window.snapshots[0].tips);
      assert.equal(initial, before);
      assert.equal(await a.evaluate(() => window.snapshots[0].reset), true);
      assert.equal(await tip(), initial + 1);
      assert.ok(proxy.lastMutationReadToken);
      assert.deepEqual(await b.evaluate(() => window.committedToken), proxy.lastMutationReadToken);
      const causal = await b.evaluate(async () => {
        const read = (atLeast) => window.client.query("pizza.shop", window.shop, { atLeast });
        const current = await read(window.committedToken);
        if (!current.ok) throw new Error(current.error.message);
        const future = await read({ ...window.committedToken, revision: "18446744073709551615" });
        return {
          tips: current.value.tips,
          token: current.readToken,
          refusal: future.error?.status,
        };
      });
      assert.equal(causal.tips, initial + 1);
      assert.equal(causal.token.database, "sdk");
      assert.equal(causal.refusal, 503);
      t.diagnostic("Flower accepted its committed read token and refused a future revision (503)");
      stripBound = true;
      const dropped = await b.evaluate(async () => {
        // With a zero position the plain query token meets both numeric bounds.
        const atLeast = { ...window.committedToken, position: "0" };
        const reply = await window.client.query("pizza.shop", window.shop, { atLeast });
        return {
          kind: reply.error?.kind,
          ordinaryToken: reply.error?.headers?.has("x-flower-read-token"),
        };
      });
      stripBound = false;
      assert.deepEqual(dropped, { kind: "invalid-response", ordinaryToken: true });
      await wait((wanted) => window.snapshots.at(-1)?.tips === wanted, initial + 1);
      assert.equal(await a.evaluate(() => window.snapshots.at(-1).reset), false);
      assert.equal(proxy.attempts, 1);

      proxy.disconnect();
      await wait(() => window.errors.some((event) => event.reconnecting));
      assert.equal(await tip(), initial + 2);
      assert.equal(await a.evaluate(() => window.snapshots.at(-1).tips), initial + 1);
      proxy.reconnect();
      await wait((wanted) => window.snapshots.at(-1)?.tips === wanted, initial + 2);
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
      await wait(() => !!window.denied);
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
}
