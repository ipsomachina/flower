import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { chromium } from "playwright-core";
import { testRoutes } from "./routes.mjs";

const run = promisify(execFile);
const temp = await mkdtemp(join(tmpdir(), "flower-compose-"));
const cwd = join(temp, "flower-tasks-demo");
const env = { ...process.env };
let browser;

async function waitForWeb(url) {
  const deadline = Date.now() + 90_000;
  for (;;) {
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(2_000) });
      await response.body?.cancel();
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return;
    } catch (cause) {
      if (Date.now() >= deadline) throw new Error(`Demo did not become ready at ${url}`, { cause });
      await sleep(200);
    }
  }
}

// Ask the OS for separate loopback ports so concurrent test runs stay isolated.
async function reservePort() {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  return server;
}

let supervisor;
async function start() {
  supervisor = spawn("process-compose", ["up", "--no-server", "-t=false"], {
    cwd,
    env,
    stdio: "inherit",
  });
  await once(supervisor, "spawn");
}

async function stop() {
  if (supervisor?.kill("SIGTERM")) await once(supervisor, "exit");
  supervisor = undefined;
}

try {
  // Force both examples through multiple pages, including exact-size final pages.
  await run("bash", [join(import.meta.dirname, "../../../../scripts/build-tasks-demo.sh"), cwd], {
    env: { ...env, FLOWER_DEMO_PAGE_SIZE: "1" },
  });
  const [web, api] = await Promise.all([reservePort(), reservePort()]);
  env.FLOWER_DEMO_PORT = String(web.address().port);
  env.FLOWER_DEMO_SERVER_PORT = String(api.address().port);
  const url = `http://127.0.0.1:${env.FLOWER_DEMO_PORT}`;
  web.close();
  api.close();
  await start();
  await waitForWeb(url);
  assert.equal((await fetch(`${url}/admin`)).status, 404);
  assert.ok([404, 405].includes((await fetch(`${url}/v1/deploy`, { method: "POST" })).status));
  browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  const a = await browser.newPage();
  const b = await browser.newPage();
  const pages = [a, b];
  const status = (page, text) => page.getByText(text, { exact: true }).waitFor();
  const task = (page, text) => page.getByRole("checkbox", { name: text, exact: true });
  const add = async (page, text) => {
    await page.getByLabel("New task").fill(text);
    await page.getByRole("button", { name: "Add task" }).click();
    await task(page, text).waitFor();
  };

  await Promise.all(
    pages.map(async (page) => {
      page.setDefaultTimeout(30_000);
      await page.goto(url);
      await status(page, "Live");
    }),
  );
  await add(a, "Send the parcel");
  await task(b, "Send the parcel").click();
  await Promise.all(
    pages.map((page) => task(page, "Send the parcel").waitFor({ state: "detached" })),
  );
  // Flower commits the write, but the submitting tab loses the acknowledgement.
  let committedRequest;
  await a.route(
    "**/v1/mutate",
    async (route) => {
      committedRequest = route.request().postDataJSON();
      assert.ok((await route.fetch()).ok());
      await route.abort("connectionreset");
    },
    { times: 1 },
  );
  await a.getByLabel("New task").fill("Retry once");
  await a.getByRole("button", { name: "Add task" }).click();
  await a.getByRole("alert").waitFor();
  await task(b, "Retry once").waitFor();
  const [retry] = await Promise.all([
    a.waitForResponse((reply) => reply.url().endsWith("/v1/mutate")),
    a.getByRole("button", { name: "Add task" }).click(),
  ]);
  assert.ok(retry.ok());
  assert.deepEqual(retry.request().postDataJSON(), committedRequest);
  assert.equal(await task(b, "Retry once").count(), 1);
  await add(a, "Keep on disk");
  await task(b, "Keep on disk").waitFor();
  await run("node", ["provision.mjs"], { cwd, env });

  // Break real streams. B stays offline long enough to miss a new task.
  await stop();
  await Promise.all(pages.map((page) => status(page, "Reconnecting…")));
  await b.context().setOffline(true);
  // A new server process must recover the tasks from disk.
  await start();
  await waitForWeb(url);
  await status(a, "Live");
  await task(a, "Keep on disk").waitFor();
  await add(a, "Added while offline");
  await b.context().setOffline(false);
  await status(b, "Live");
  await task(b, "Keep on disk").waitFor();
  await task(b, "Added while offline").waitFor();
  assert.equal(await task(b, "Send the parcel").count(), 0);
  await testRoutes(url, browser, join(temp, "driver-profile"));
  console.log(
    "Tasks persisted and offline delivery survived a restart. Flower rejected Alice's delivery and confirmed Karim's.",
  );
} finally {
  try {
    await browser?.close();
  } finally {
    await stop();
    await rm(temp, { recursive: true, force: true });
  }
}
