// Temporary loopback node and same-origin application. No npm dependencies.
import { execFileSync, spawn } from "node:child_process";
import { hash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";

const build = (...args) => execFileSync("cargo", ["build", "--release", "--locked", ...args], { stdio: "inherit" });
build("-p", "cargo-flower");
build("-p", "offline-projections", "--target", "wasm32-unknown-unknown");
const { target_directory: target } = JSON.parse(execFileSync("cargo", ["metadata", "--no-deps", "--format-version=1"]));
const cli = join(target, "release/cargo-flower");
const wasm = join(target, "wasm32-unknown-unknown/release/offline_projections.wasm");
const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^FLOWER_/i.test(name)));
env.FLOWER_ADMIN_TOKEN = randomUUID();
const dir = mkdtempSync(join(tmpdir(), "flower-demo-"));
const node = spawn(cli, ["serve", "--dir", dir, "--id", "1", "--bootstrap", "1",
  "--http", "127.0.0.1:0", "--raft", "127.0.0.1:0"], {
  stdio: ["ignore", "pipe", "inherit"],
  env: { ...env, FLOWER_PROJECTION_KEY: randomBytes(32).toString("hex") },
});
const closed = once(node, "close").catch(error => console.error(error.message));
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => node.kill());

try {
  let endpoint;
  for await (const line of createInterface({ input: node.stdout })) {
    if (line.startsWith("listening http=")) {
      endpoint = "http://" + line.slice("listening http=".length);
      break;
    }
  }
  if (!endpoint) throw Error("Node did not start");
  const signal = AbortSignal.timeout(30_000);
  while (!(await fetch(endpoint + "/health/ready", { signal })).ok) await sleep(100);
  execFileSync(cli, ["deploy", "--db", "demo", "--module", "routes", "--wasm", wasm], {
    env: { ...env, FLOWER_ENDPOINT: endpoint },
    stdio: "inherit",
  });

  async function seed(name, args) {
    const response = await fetch(endpoint + "/v1/mutate", {
      method: "POST",
      headers: { authorization: "Bearer " + env.FLOWER_ADMIN_TOKEN, "content-type": "application/json" },
      body: JSON.stringify({ db: "demo", module: "routes", name, args, principal: { subject: "dispatcher" } }),
      signal,
    });
    const body = await response.json();
    if (!body.ok) throw Error(body.message);
  }
  const tokens = { Alice: randomUUID(), Karim: randomUUID(), dispatcher: randomUUID() };
  for (const [driver, token] of Object.entries(tokens)) await seed("grant", { driver, digest: hash("sha256", token) });
  await seed("put", { parcel: "P01", driver: "Alice", label: "Rose Lane", public_note: true, note: "Side entrance" });
  await seed("put", { parcel: "P02", driver: "Alice", label: "Oak Road", public_note: false, note: "Internal" });
  await seed("put", { parcel: "P03", driver: "Karim", label: "Birch Street", public_note: true });

  const app = createServer((req, res) => {
    res.setHeader("cache-control", "no-store");
    if (req.headers.host !== "127.0.0.1:" + app.address().port) return res.writeHead(403).end();
    if (req.url === "/accounts") return res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(tokens));
    const discovery = req.method === "GET" && req.url === "/v1/protocol";
    const call = req.method === "POST" && req.headers["content-type"] === "application/json" &&
      ["/v1/query", "/v1/mutate", "/v1/projection"].includes(req.url);
    if (!discovery && !call) return res.writeHead(404).end();
    const upstream = request(endpoint + req.url, {
      method: req.method, headers: { "content-type": "application/json" },
    }, reply => {
      res.writeHead(reply.statusCode, reply.headers);
      reply.pipe(res);
    });
    upstream.on("error", () => res.destroy());
    res.on("close", () => upstream.destroy());
    req.pipe(upstream);
  });
  app.listen(0, "127.0.0.1", () => console.log("Test endpoint http://127.0.0.1:" + app.address().port));
  await closed;
  app.close();
  app.closeAllConnections();
} finally {
  node.kill();
  await closed;
  rmSync(dir, { recursive: true, force: true });
}
