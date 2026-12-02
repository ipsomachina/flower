import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import test from "node:test";
import { chromium } from "playwright-core";

// Serve the built ESM on the API origin and forward requests to the real node.
// Closing a watch socket affects A alone: B's calls still reach Flower.
async function harness(t) {
  const streams = new Set();
  let disconnected = false;
  let attempts = 0;
  const server = createServer(async (req, res) => {
    if (req.url === "/") {
      res
        .writeHead(200, { "content-type": "text/html" })
        .end("<!doctype html><title>SDK test</title>");
      return;
    }
    if (/^\/sdk\/[\w-]+\.js$/.test(req.url)) {
      try {
        const entry = new URL(process.env.FLOWER_TEST_ENTRY);
        const source = req.url === "/sdk/index.js" ? entry : new URL(req.url.slice(5), entry);
        const js = await readFile(source);
        res.writeHead(200, { "content-type": "text/javascript" }).end(js);
      } catch {
        res.writeHead(404).end();
      }
      return;
    }
    // Only the documented reverse-proxy mount reaches the real API.
    const path = req.url.startsWith("/flower/") ? req.url.slice("/flower".length) : "";
    if (!["/v1/query", "/v1/mutate", "/v1/watch"].includes(path)) {
      res.writeHead(404).end();
      return;
    }
    const watch = path === "/v1/watch";
    if (watch) {
      attempts++;
      if (disconnected) {
        res.destroy();
        return;
      }
    }
    const headers = {};
    for (const name of ["accept", "content-type", "authorization"]) {
      if (req.headers[name] !== undefined) headers[name] = req.headers[name];
    }
    const upstream = request(
      new URL(path, process.env.FLOWER_ENDPOINT),
      { method: req.method, headers },
      (reply) => {
        res.writeHead(reply.statusCode, reply.headers);
        if (watch && reply.statusCode === 200) streams.add(res);
        reply.on("error", () => res.destroy());
        reply.pipe(res);
      },
    );
    upstream.on("error", () => res.destroy());
    res.on("close", () => {
      streams.delete(res);
      upstream.destroy();
    });
    req.pipe(upstream);
  });
  const closed = once(server, "close");
  t.after(() => {
    server.closeAllConnections();
    server.close();
    return closed;
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    disconnect() {
      assert.equal(streams.size, 1);
      disconnected = true;
      for (const stream of streams) stream.destroy();
    },
    reconnect() {
      disconnected = false;
    },
    closed() {
      assert.equal(streams.size, 1);
      return once([...streams][0], "close", { signal: AbortSignal.timeout(10_000) });
    },
    get attempts() {
      return attempts;
    },
  };
}

test(
  "browser clients observe live, recovered, cancelled and forbidden watches",
  { timeout: 60_000 },
  async (t) => {
    const proxy = await harness(t);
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
