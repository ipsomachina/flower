import assert from "node:assert/strict";
import test from "node:test";
import { harness } from "./harness.mjs";
import { launchPlaywright, portableTargets } from "./matrix-playwright.mjs";

for (const target of portableTargets()) {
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

test("numeric tuple keys cross the packed SDK, HTTP and the guest ABI", async (t) => {
  const proxy = await harness(t, { "/flower": process.env.FLOWER_ENDPOINT });
  const browser = await launchPlaywright("chrome", proxy.url);
  t.after(() => browser.close());
  const observed = await browser.page.evaluate(async (token) => {
    const { createClient } = await import("/sdk/index.js");
    const client = createClient({
      endpoint: new URL("/flower", location.origin).href,
      db: "sdk",
      module: "routes",
      credentials: () => token,
    });
    const signed = "-9223372036854775808";
    const unsigned = "18446744073709551615";
    const key = (n) => [signed, unsigned, 2, n];
    // This first coordinate has already been rounded to binary64 by JavaScript.
    const coordinates = [
      Number("1.9999999999999996170"),
      1.9999999999999998,
      2,
      2.0000000000000004,
      -0,
      0,
    ];
    const change = (key, marker) => client.mutate("change_numeric_key", { key, marker });
    const read = (key) => client.query("read_numeric_key", { key });
    const checked = (reply) => {
      if (!reply.ok) throw new Error(reply.error.message);
      return reply.value;
    };
    for (const [marker, coordinate] of coordinates.entries()) {
      const row = checked(await change(key(coordinate), marker));
      if (!Object.is(row[0], coordinate) || row[1] !== marker)
        throw new Error("staged tuple changed");
    }
    const rows = [];
    for (const coordinate of coordinates) rows.push(checked(await read(key(coordinate))));
    const [erased, neighbor] = [
      checked(await change(key(coordinates[1]), null)),
      checked(await read(key(coordinates[0]))),
    ];
    // Supply the actual JSON source to distinguish an exact integer from one
    // rounded by the client before it called Flower.
    const raw = async (path, name, args) => {
      const fields = JSON.stringify({ db: "sdk", module: "routes", name, credentials: token });
      const response = await fetch(`/flower/v1/${path}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: `${fields.slice(0, -1)},"args":${args}}`,
      });
      if (response.headers.get("content-type")?.startsWith("text/event-stream")) {
        await response.body.cancel();
        throw new Error("invalid integer opened a watch");
      }
      return response.json();
    };
    const exact = (integer, number) => `{"key":["${signed}","${unsigned}",${integer},${number}]}`;
    const float = await raw("query", "read_numeric_key", exact("2", "1.9999999999999996170"));
    const roundedFloat = await raw(
      "query",
      "read_numeric_key",
      exact("2", "1.99999999999999999999"),
    );
    const denied = await raw("query", "read_numeric_key", exact("1.99999999999999999999", "2"));
    const badWatch = await raw("watch", "read_numeric_key", exact("1.99999999999999999999", "2"));
    const badChange = await raw(
      "mutate",
      "change_numeric_key",
      exact("1.99999999999999999999", "2"),
    );
    const afterRefusal = checked(await read(key(2)));
    const overflow = await read(["9223372036854775808", unsigned, 2, 2]);
    const unsignedOverflow = await read([signed, "18446744073709551616", 2, 2]);
    return {
      rows,
      erased,
      neighbor,
      float: float.value,
      roundedFloat: roundedFloat.value,
      denied: denied.code,
      path: denied.details?.path,
      rejectedChange: badChange.code,
      rejectedWatch: badWatch.code,
      afterRefusal,
      overflow: overflow.error?.code,
      unsignedOverflow: unsignedOverflow.error?.code,
      negativeZero: Object.is(rows[4][0], -0),
      positiveZero: Object.is(rows[5][0], 0),
    };
  }, JSON.parse(process.env.FLOWER_ROUTE_TOKENS).dispatcher);
  const rows = [
    [1.9999999999999996, 0],
    [1.9999999999999998, 1],
    [2, 2],
    [2.0000000000000004, 3],
    [-0, 4],
    [0, 5],
  ];
  assert.deepEqual(observed, {
    rows,
    erased: null,
    neighbor: rows[0],
    float: rows[0],
    roundedFloat: rows[2],
    denied: "INVALID_ARGUMENT",
    path: ["key", 2],
    rejectedChange: "INVALID_ARGUMENT",
    rejectedWatch: "INVALID_ARGUMENT",
    afterRefusal: rows[2],
    overflow: "INVALID_ARGUMENT",
    unsignedOverflow: "INVALID_ARGUMENT",
    negativeZero: true,
    positiveZero: true,
  });
});
