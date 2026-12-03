import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { text } from "node:stream/consumers";
import test from "node:test";
import { createClient } from "@flower-local/browser";

test("a stale database revision prevents both immediate and prepared writes", async () => {
  const app = createClient({
    endpoint: process.env.FLOWER_ENDPOINT,
    db: "sdk",
    module: "pizza",
    credentials: () => ({ bearer: process.env.FLOWER_TEST_BEARER }),
  });
  const shop = ["garden", "store-0"];
  const before = await app.query("pizza.shop", shop);
  assert.equal(before.ok, true);
  const options = { expectedRevision: 18446744073709551615n };
  const args = { shop, amount: 1 };
  const prepared = app.prepareMutation("pizza.tip", args, options);
  for (const result of [await prepared.send(), await app.mutate("pizza.tip", args, options)]) {
    assert.equal(result.ok, false);
    assert.equal(result.error.code, "stale_revision");
  }
  const after = await app.query("pizza.shop", shop);
  assert.equal(after.value.tips, before.value.tips);
});

test(
  "losing a committed tip and replaying its receipt pays the kitchen once",
  { timeout: 20_000 },
  async (t) => {
    const endpoint = process.env.FLOWER_ENDPOINT;
    const config = {
      endpoint,
      db: "sdk",
      module: "pizza",
      credentials: () => ({ bearer: process.env.FLOWER_TEST_BEARER }),
    };
    const observer = createClient(config);
    const shop = ["garden", "store-0"];
    async function tips() {
      const result = await observer.query("pizza.shop", shop);
      assert.equal(result.ok, true);
      return result.value.tips;
    }
    const before = await tips();

    // Forward both requests to Flower. On the first attempt wait for its
    // committed response, then break the socket before writing any reply.
    const deliveries = [];
    const receipts = [];
    const proxy = createServer(async (req, res) => {
      if (req.method !== "POST" || req.url !== "/v1/mutate") {
        res.writeHead(404).end();
        return;
      }
      try {
        const body = await text(req);
        deliveries.push(body);
        const response = await fetch(new URL(req.url, endpoint), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body,
          signal: AbortSignal.timeout(10_000),
        });
        const reply = await response.text();
        receipts.push(JSON.parse(reply));
        if (receipts.length === 1) res.destroy();
        else res.writeHead(response.status, { "content-type": "application/json" }).end(reply);
      } catch (error) {
        res.destroy(error);
      }
    });
    proxy.listen(0, "127.0.0.1");
    t.after(() => {
      proxy.closeAllConnections();
      return new Promise((resolve) => proxy.close(resolve));
    });
    await once(proxy, "listening");
    const writer = createClient({
      ...config,
      endpoint: `http://127.0.0.1:${proxy.address().port}`,
    });
    const intent = writer.prepareMutation("pizza.tip", { shop, amount: 7 });
    const lost = await intent.send();
    assert.equal(lost.ok, false);
    assert.equal(lost.error.kind, "transport");
    assert.equal(lost.error.execution, "unknown");
    assert.equal(lost.idempotencyKey, intent.idempotencyKey);
    assert.equal(receipts[0].ok, true);
    assert.equal(receipts[0].duplicate, false);
    assert.equal(await tips(), before + 7);
    const replay = await intent.send();
    assert.equal(replay.ok, true);
    assert.equal(replay.value, before + 7);
    assert.equal(replay.duplicate, true);
    // Compare the installed SDK with the actual receipt even on a node where
    // the database has no read token yet.
    const wire = receipts[1];
    if (wire.read_token) {
      assert.equal(replay.readToken.database, config.db);
      assert.equal(replay.readToken.revision, replay.revision.toString());
      assert.equal(replay.readToken.position, "0");
      assert.deepEqual(replay.readToken, wire.read_token);
      const current = await observer.query("pizza.shop", shop, { atLeast: replay.readToken });
      assert.equal(current.ok, true);
      assert.equal(current.value.tips, before + 7);
      const stale = await observer.query("pizza.shop", shop, {
        atLeast: { ...replay.readToken, revision: "18446744073709551615" },
      });
      assert.equal(stale.ok, false);
      assert.equal(stale.error.status, 503);
    } else {
      assert.equal(replay.readToken, wire.read_token);
    }
    assert.equal(deliveries.length, 2);
    // The envelopes contain a bearer token. Keep failure diagnostics credential-free.
    assert.ok(deliveries[0] === deliveries[1], "replay changed the request envelope");
    assert.equal(JSON.parse(deliveries[0]).idempotency_key, intent.idempotencyKey);
    assert.equal(await tips(), before + 7);
  },
);

test(
  "the provider returns null and preserves its declared TASK_DONE refusal",
  { timeout: 10_000 },
  async () => {
    const client = createClient({
      endpoint: process.env.FLOWER_ENDPOINT,
      db: "sdk",
      module: "provider",
    });
    const id = "complete";
    const task = { owner: "Pat", title: "Test", done: true };
    const missing = await client.query("get_task", { id });
    assert.equal(missing.ok, true);
    assert.equal(missing.value, null);
    const created = await client.mutate("put_task", { id, task });
    assert.equal(created.ok, true);
    assert.equal(created.value, null);
    const update = await client.mutate("put_task", { id, task: { ...task, done: false } });
    assert.equal(update.ok, false);
    assert.equal(update.error.kind, "business");
    assert.equal(update.error.status, 422);
    assert.equal(update.error.declared("TASK_DONE")?.code, "TASK_DONE");
    const current = await client.query("get_task", { id });
    assert.equal(current.ok, true);
    assert.deepEqual(current.value, task);
  },
);

test("the node rejects an oversized mutation before execution", { timeout: 10_000 }, async () => {
  const client = createClient({
    endpoint: process.env.FLOWER_ENDPOINT,
    db: "sdk",
    module: "provider",
  });
  const id = "oversized";
  // A v1 call envelope is limited to 2 MiB before application dispatch.
  const refused = await client.mutate("put_task", {
    id,
    task: { owner: "Pat", title: "x".repeat(3 * 1024 * 1024), done: true },
  });
  assert.equal(refused.ok, false);
  // Flower may close while the HTTP client is still uploading. Only a
  // received refusal can establish the outcome for the SDK.
  if (refused.error.kind === "transport") {
    assert.equal(refused.error.execution, "unknown");
  } else {
    assert.equal(refused.error.kind, "server");
    assert.equal(refused.error.status, 413);
    assert.equal(refused.error.message, "request body too large");
    assert.equal(refused.error.execution, "not_started");
  }
  const missing = await client.query("get_task", { id });
  assert.equal(missing.ok, true);
  assert.equal(missing.value, null);
});

test(
  "sign-out after Flower commits preserves the key for reconciliation",
  { timeout: 10_000 },
  async (t) => {
    const config = {
      endpoint: process.env.FLOWER_ENDPOINT,
      db: "sdk",
      module: "pizza",
      credentials: () => ({ bearer: process.env.FLOWER_TEST_BEARER }),
    };
    const received = Promise.withResolvers();
    const release = Promise.withResolvers();
    t.after(() => release.resolve());
    const client = createClient({
      ...config,
      async fetch(url, init) {
        try {
          const response = await fetch(url, init);
          const text = await response.text();
          received.resolve(JSON.parse(text));
          await release.promise;
          return new Response(text, response);
        } catch (error) {
          received.reject(error);
          throw error;
        }
      },
    });
    const args = { shop: ["garden", "store-0"], amount: 1 };
    const intent = client.prepareMutation("pizza.tip", args);
    const pending = intent.send();
    const committed = await received.promise;
    assert.equal(committed.ok, true);
    assert.equal(committed.duplicate, false);
    client.invalidateIdentity();
    const interrupted = await pending;
    assert.equal(interrupted.error.code, "client_identity_changed");
    assert.equal(interrupted.error.execution, "unknown");
    assert.equal(interrupted.idempotencyKey, intent.idempotencyKey);
    const originalAccount = createClient(config);
    const replay = await originalAccount.mutate("pizza.tip", args, {
      idempotencyKey: interrupted.idempotencyKey,
    });
    assert.equal(replay.ok, true);
    assert.equal(replay.duplicate, true);
    assert.equal(replay.value, committed.value);
    const current = await originalAccount.query("pizza.shop", args.shop);
    assert.equal(current.value.tips, committed.value);
  },
);
