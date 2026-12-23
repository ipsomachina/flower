// Kill the installed exporter after one confirmed page. The second process must
// resume from exactly that checkpoint and publish the independently ordered inventory.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { appendFile, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import http2 from "node:http2";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { provision, root, org } from "./node.mjs";

const testDir = await mkdtemp(join(tmpdir(), "flower-export-crash-"));
const output = join(testDir, "inventory.ndjson");
let node, proxy, child, childExit;
const sessions = new Set();
try {
  const binary =
    process.env.FLOWER_TEST_EXPORTER ??
    resolve(root, "target/release/examples/inventory_export");
  if (!process.env.FLOWER_TEST_EXPORTER)
    execFileSync(
      "cargo",
      [
        "build",
        "--locked",
        "--release",
        "-p",
        "flower-client",
        "--example",
        "inventory_export",
      ],
      { cwd: root, stdio: "inherit" },
    );
  node = await provision();
  const args = { org, driver: "Alice" };
  const oracle = await node.call("query", {
    name: "reference",
    credentials: node.tokens.Alice,
    args,
  });
  assert.equal(oracle.status, 200);
  let hold = true,
    firstReplay;
  const waiting = Promise.withResolvers();
  proxy = http2.createServer(async (req, res) => {
    try {
      const parts = [];
      for await (const chunk of req) parts.push(chunk);
      const body = Buffer.concat(parts);
      const call = JSON.parse(body);
      assert.equal(req.url, "/v1/page");
      if (hold && call.cursor) {
        waiting.resolve(call.cursor);
        return; // Hold the response at a deterministic crash point.
      }
      if (!hold && firstReplay === undefined) firstReplay = call.cursor;
      const upstream = await fetch(node.endpoint + req.url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body,
      });
      res
        .writeHead(upstream.status, { "content-type": "application/json" })
        .end(Buffer.from(await upstream.arrayBuffer()));
    } catch {
      if (!res.headersSent) res.writeHead(502);
      res.end();
    }
  });
  proxy.on("session", (s) => {
    sessions.add(s);
    s.on("close", () => sessions.delete(s));
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  const env = {
    ...process.env,
    FLOWER_ENDPOINT: "http://127.0.0.1:" + proxy.address().port,
    FLOWER_CREDENTIALS: JSON.stringify(node.tokens.Alice),
    FLOWER_ARGS: JSON.stringify(args),
    FLOWER_DB: "dispatch",
    FLOWER_MODULE: "parcels",
    FLOWER_QUERY: "route",
    FLOWER_PAGE_SIZE: "25",
  };
  function run() {
    child = spawn(binary, [output], {
      env,
      stdio: ["ignore", "inherit", "inherit"],
    });
    childExit = once(child, "exit");
  }
  run();
  let timer;
  const cursor = await Promise.race([
    waiting.promise,
    childExit.then(() => {
      throw new Error("exporter exited before checkpoint");
    }),
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error("checkpoint timeout")), 10000);
      timer.unref();
    }),
  ]).finally(() => clearTimeout(timer));
  await assert.rejects(stat(output), (e) => e.code === "ENOENT");
  const checkpoint = JSON.parse(
    await readFile(output + ".flower-attempt/checkpoint", "utf8"),
  );
  assert.equal(checkpoint.cursor, cursor);
  const staged = output + ".flower-attempt/rows";
  assert.equal((await stat(staged)).size, checkpoint.bytes);
  child.kill("SIGKILL");
  const [, signal] = await childExit;
  assert.equal(signal, "SIGKILL");
  // A crash between syncing appended rows and replacing the checkpoint can leave this suffix.
  await appendFile(staged, '{"unconfirmed":');
  hold = false;
  run();
  assert.equal((await childExit)[0], 0);
  assert.equal(firstReplay, cursor);
  const actual = (await readFile(output, "utf8"))
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.deepEqual(actual, oracle.data.value);
  assert.equal(actual.length, 201);
  console.log(
    "Recovered a killed exporter and verified all 201 published rows",
  );
} finally {
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill("SIGKILL");
    await childExit;
  }
  for (const session of sessions) session.destroy();
  if (proxy?.listening) await new Promise((resolve) => proxy.close(resolve));
  if (node) await node.close();
  await rm(testDir, { recursive: true, force: true });
}
