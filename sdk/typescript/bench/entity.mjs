// Measure local SDK CPU-path latency and real IndexedDB admission in Chromium.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { resolve } from "node:path";
import { chromium } from "playwright-core";

const builds = { base: process.argv[2], candidate: process.argv[3] };
if (!builds.base || !builds.candidate)
  throw new Error("Pass the base and candidate dist directories");
// Identify the exact SDK code served to Chromium, including uncommitted builds.
async function digestDist(directory) {
  const digest = createHash("sha256");
  for (const name of (await readdir(directory)).filter((file) => file.endsWith(".js")).sort()) {
    const bytes = await readFile(resolve(directory, name));
    digest.update(`${name}\0${bytes.length}\0`);
    digest.update(bytes);
  }
  return digest.digest("hex");
}
const distDigests = {
  base: await digestDist(builds.base),
  candidate: await digestDist(builds.candidate),
};
const server = createServer(async (req, res) => {
  const match = /^\/(base|candidate)\/(?:([a-z-]+\.js))?$/.exec(req.url);
  if (!match) return res.writeHead(404).end();
  if (!match[2])
    return res.writeHead(200, { "content-type": "text/html" }).end("<title>Edit benchmark</title>");
  try {
    const bytes = await readFile(resolve(builds[match[1]], match[2]));
    res.writeHead(200, { "content-type": "text/javascript" }).end(bytes);
  } catch {
    res.writeHead(404).end();
  }
});
await new Promise((ok) => server.listen(0, "127.0.0.1", ok));
let browser;
try {
  browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  for (let pass = 0; pass < 3; pass++) {
    const cases = [
      ["base", false],
      ["candidate", false],
      ["candidate", true],
    ];
    if (pass % 2) cases.reverse();
    for (const [build, guarded] of cases) {
      const page = await browser.newPage();
      try {
        await page.goto(`http://127.0.0.1:${server.address().port}/${build}/`);
        const result = await page.evaluate(async (guarded) => {
          const [{ createClient }, { createActionQueue }] = await Promise.all([
            import("./index.js"),
            import("./actions.js"),
          ]);
          const payload = { id: 1, note: "x".repeat(64) };
          const options = guarded ? { expectedEntityVersion: `e1.${"1".repeat(64)}` } : {};
          const enc = new TextEncoder();
          let requestBytes;
          const client = createClient({
            endpoint: location.origin,
            db: "parcels",
            module: "edit",
            fetch: async (url, init) => {
              const route = guarded ? "/v1/mutate-entity" : "/v1/mutate";
              if (
                new URL(url).pathname !== route ||
                JSON.parse(init.body).expected_entity_version !== options.expectedEntityVersion
              ) {
                throw new Error("The measured SDK sent a different precondition");
              }
              requestBytes = enc.encode(init.body).length;
              return Response.json({ ok: true, value: null, revision: 1, position: 1 });
            },
          });
          const queue = createActionQueue({
            endpoint: location.origin,
            db: "parcels",
            module: "edit",
            contract: "v1",
            session: () => ({ account: "operator" }),
          });
          queue.pause();
          let insertedRow,
            rowAdds = 0;
          const original = IDBObjectStore.prototype.add;
          IDBObjectStore.prototype.add = function (row, ...args) {
            if (this.name === "records") {
              insertedRow = row;
              rowAdds++;
            }
            return original.call(this, row, ...args);
          };
          try {
            const prepare = [],
              enqueue = [],
              rowBytes = [];
            for (let i = 0; i < 128; i++) {
              const start = performance.now();
              for (let j = 0; j < 32; j++) client.prepareMutation("save", payload, options);
              if (i >= 16) prepare.push(((performance.now() - start) * 1000) / 32);
              const begin = performance.now();
              await queue.enqueue("save", payload, options);
              if (i >= 16) {
                enqueue.push((performance.now() - begin) * 1000);
                if (insertedRow.data.expectedEntityVersion !== options.expectedEntityVersion) {
                  throw new Error("The measured journal stored a different precondition");
                }
                rowBytes.push(enc.encode(JSON.stringify(insertedRow)).length);
              }
            }
            const result = await client.prepareMutation("save", payload, options).send();
            if (!result.ok) throw new Error(result.error.message);
            function stats(values) {
              values.sort((a, b) => a - b);
              const q = (p) => values[Math.ceil(values.length * p) - 1];
              return { p50_us: q(0.5), p95_us: q(0.95), p99_us: q(0.99) };
            }
            return {
              prepare: stats(prepare),
              enqueue: stats(enqueue),
              requestBytes,
              storedRowBytes: rowBytes.sort((a, b) => a - b)[Math.ceil(rowBytes.length / 2) - 1],
              rowAdds,
            };
          } finally {
            IDBObjectStore.prototype.add = original;
            queue.lock();
          }
        }, guarded);
        assert.equal(result.rowAdds, 128);
        console.log(
          JSON.stringify({
            name: "browser",
            build,
            guarded,
            pass,
            browser: browser.version(),
            distSha256: distDigests[build],
            ...result,
          }),
        );
      } finally {
        await page.close();
      }
    }
  }
} finally {
  await browser?.close();
  server.close();
}
