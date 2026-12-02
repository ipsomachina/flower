import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer, request } from "node:http";

// Serve the installed tarball on the application origin and proxy Flower API calls.
// Closing a watch socket affects A alone: B's calls still reach Flower.
export async function harness(
  t,
  mounts = {
    "": process.env.FLOWER_ENDPOINT,
    "/a": process.env.FLOWER_ENDPOINT,
    "/b": process.env.FLOWER_SECONDARY_ENDPOINT,
  },
) {
  const entry = new URL(process.env.FLOWER_TEST_ENTRY);
  const calls = new Set();
  const streams = new Set();
  let disconnected = false;
  let offline = false;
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
        const source = req.url === "/sdk/index.js" ? entry : new URL(req.url.slice(5), entry);
        const js = await readFile(source);
        res.writeHead(200, { "content-type": "text/javascript" }).end(js);
      } catch {
        res.writeHead(404).end();
      }
      return;
    }
    const api = /^(\/[^/]+)?\/(v1\/(query|mutate|watch))$/.exec(req.url);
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
    const headers = {};
    for (const name of ["accept", "content-type", "authorization"]) {
      if (req.headers[name] !== undefined) headers[name] = req.headers[name];
    }
    const upstream = request(new URL(path, endpoint), { method: req.method, headers }, (reply) => {
      res.writeHead(reply.statusCode, reply.headers);
      if (watch && reply.statusCode === 200) streams.add(res);
      reply.on("error", () => res.destroy());
      reply.pipe(res);
    });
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
    get attempts() {
      return attempts;
    },
  };
}
