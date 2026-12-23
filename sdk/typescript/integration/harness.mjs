import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { readdir, readFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { text } from "node:stream/consumers";

// Serve the installed tarball on the application origin and proxy Flower API calls.
// Closing a watch socket affects A alone: B's calls still reach Flower.
export async function harness(
  t,
  mounts = {
    "": process.env.FLOWER_ENDPOINT,
    "/a": process.env.FLOWER_ENDPOINT,
    "/b": process.env.FLOWER_SECONDARY_ENDPOINT,
  },
  extraRoute,
) {
  const entry = new URL(process.env.FLOWER_TEST_ENTRY);
  const calls = new Set();
  const streams = new Set();
  let disconnected = false;
  let offline = false;
  let attempts = 0;
  let mutationCount = 0;
  let duplicateCount = 0;
  let retryCount = 0;
  let mutationFault;
  let lastMutationReadToken;
  let gatewayTimeout;
  let replayDelayMs;
  const scripts = (await readdir(new URL(".", entry)))
    .filter((name) => /^[\w-]+\.js$/.test(name))
    .map((name) => `/sdk/${name}`);
  const assets = ["/", ...scripts];
  // The SQL-only suite doesn't build the delivery model.
  const model = process.env.FLOWER_ROUTE_MODEL
    ? await readFile(process.env.FLOWER_ROUTE_MODEL)
    : undefined;
  const modelPath = "/sdk/route-model.wasm";
  if (model) assets.push(modelPath);
  const revision = createHash("sha256")
    .update(model ?? "")
    .digest("hex");
  // Cache only the installed bundle, model and shell. Flower replies, credentials
  // and the independent connectivity probe never enter the application cache.
  const worker = `
    const assets = ${JSON.stringify(assets)};
    const cacheName = "shell-${revision}";
    self.addEventListener("install", e => e.waitUntil(caches.open(cacheName)
      .then(c => c.addAll(assets)).then(() => self.skipWaiting())));
    self.addEventListener("activate", e => e.waitUntil(self.clients.claim()));
    self.addEventListener("fetch", e => {
      const url = new URL(e.request.url);
      if (e.request.method === "GET" && url.origin === self.location.origin &&
          assets.includes(url.pathname) && !url.search)
        e.respondWith(caches.match(e.request, { cacheName }).then(hit => hit || fetch(e.request)));
    });
  `;
  const server = createServer(async (req, res) => {
    if (extraRoute && (await extraRoute(req, res))) return;
    if (model && req.url === modelPath) {
      res.writeHead(200, { "content-type": "application/wasm" }).end(model);
      return;
    }
    if (req.url === "/sw.js") {
      res
        .writeHead(200, { "content-type": "text/javascript", "cache-control": "no-store" })
        .end(worker);
      return;
    }
    if (req.url === "/probe") {
      res.writeHead(200, { "cache-control": "no-store" }).end("network");
      return;
    }
    if (req.url === "/") {
      res
        .writeHead(200, { "content-type": "text/html" })
        .end(
          "<!doctype html><meta name='viewport' content='width=device-width, initial-scale=1'><title>SDK test</title>",
        );
      return;
    }
    if (/^\/sdk\/[\w-]+\.js$/.test(req.url)) {
      try {
        const source = req.url === "/sdk/index.js" ? entry : new URL(req.url.slice(5), entry);
        const js = await readFile(source);
        res.writeHead(200, { "content-type": "text/javascript" }).end(js);
      } catch {
        res.writeHead(404).end();
      }
      return;
    }
    const requested = new URL(req.url, "http://loopback");
    const api = /^(\/[^/]+)?\/(v1\/(query|mutate(?:-entity)?|watch|retry))$/.exec(
      requested.pathname,
    );
    const endpoint = api && mounts[api[1] ?? ""];
    if (!endpoint) {
      res.writeHead(404).end();
      return;
    }
    if (offline) {
      res.destroy();
      return;
    }
    const [, , path, operation] = api;
    const headers = {};
    for (const name of ["accept", "content-type", "authorization", "x-flower-at-least"]) {
      if (req.headers[name] !== undefined) headers[name] = req.headers[name];
    }
    if (operation === "retry") retryCount++;
    if (operation === "mutate" || operation === "mutate-entity") {
      mutationCount++;
      const fault = mutationFault;
      mutationFault = undefined;
      try {
        const body = await text(req);
        if (gatewayTimeout && JSON.parse(body).idempotency_key === gatewayTimeout.key) {
          replayDelayMs = performance.now() - gatewayTimeout.sentAt;
          gatewayTimeout = undefined;
        }
        const response = await fetch(new URL(path, endpoint), {
          method: "POST",
          headers,
          body,
          signal: AbortSignal.timeout(15_000),
        });
        const bytes = await response.text();
        let reply;
        try {
          reply = JSON.parse(bytes);
        } catch {
          /* forward malformed responses too */
        }
        lastMutationReadToken = reply?.read_token;
        if (reply?.duplicate) duplicateCount++;
        if (fault) {
          // No credentials leave the proxy: only a match against the expected
          // test credential and the committed receipt are reported.
          const envelope = JSON.parse(body);
          fault.arrived.resolve({
            reply,
            key: envelope.idempotency_key,
            matched: envelope.credentials === fault.credential,
          });
          if (fault.timeout) {
            gatewayTimeout = { key: envelope.idempotency_key, sentAt: performance.now() };
            res.writeHead(504, { "content-type": "application/json", "retry-after": "1" }).end(
              JSON.stringify({
                ok: false,
                code: "gateway_timeout",
                message: "Gateway timed out awaiting Flower",
              }),
            );
            return;
          }
          if (fault.drop) {
            res.destroy();
            return;
          }
          await fault.release.promise;
        }
        const responseHeaders = {};
        for (const name of [
          "content-type",
          "retry-after",
          "x-flower-protocol-version",
          "x-flower-read-token",
          "x-flower-consistency",
        ]) {
          const value = response.headers.get(name);
          if (value !== null) responseHeaders[name] = value;
        }
        res.writeHead(response.status, responseHeaders).end(bytes);
      } catch (error) {
        fault?.arrived.reject(error);
        res.destroy();
      }
      return;
    }
    const watch = operation === "watch";
    if (watch) {
      attempts++;
      if (disconnected) {
        res.destroy();
        return;
      }
    }
    // The API can go offline before Flower has sent any response headers.
    calls.add(res);
    const upstream = request(
      new URL(path + requested.search, endpoint),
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
      calls.delete(res);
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
    offline(value) {
      offline = value;
      if (offline) for (const response of calls) response.destroy();
    },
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
    dropNextMutation(credential) {
      assert.equal(mutationFault, undefined);
      const arrived = Promise.withResolvers();
      mutationFault = { drop: true, credential, arrived };
      return arrived.promise;
    },
    timeoutNextMutation(credential) {
      assert.equal(mutationFault, undefined);
      const arrived = Promise.withResolvers();
      replayDelayMs = undefined;
      mutationFault = { timeout: true, credential, arrived };
      return arrived.promise;
    },
    get replayDelayMs() {
      return replayDelayMs;
    },
    delayNextMutation(credential) {
      assert.equal(mutationFault, undefined);
      const arrived = Promise.withResolvers();
      const release = Promise.withResolvers();
      mutationFault = { drop: false, credential, arrived, release };
      return { arrived: arrived.promise, release: release.resolve };
    },
    get lastMutationReadToken() {
      return lastMutationReadToken;
    },
    get mutationCount() {
      return mutationCount;
    },
    get retryCount() {
      return retryCount;
    },
    get duplicateCount() {
      return duplicateCount;
    },
    get attempts() {
      return attempts;
    },
  };
}
