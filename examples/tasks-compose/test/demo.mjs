// Exercise the downloadable archive in a fresh directory, like a user.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { chromium } from "playwright-core";
import { testRoutes } from "./routes.mjs";

if (!process.argv[2]) throw new Error("Usage: node demo.mjs BUNDLE.tar.gz");
const archive = resolve(process.argv[2]);
const run = promisify(execFile);
// The extraction directory must be shared with the Docker VM for bind mounts.
// Keep it beside the supplied bundle, including on macOS with Colima.
const temp = await mkdtemp(join(dirname(archive), "flower-compose-"));
const cwd = join(temp, "flower-tasks-demo");
const env = { ...process.env, FLOWER_DEMO_PORT: "0", COMPOSE_PROJECT_NAME: `flower-tasks-${process.pid}` };
const compose = (...args) => run("docker", ["compose", ...args], { cwd, env, timeout: 180_000 });
let browser;
let started = false;

// Compose can return before the browser-facing port is forwarded by the VM.
async function waitForWeb(url) {
  const deadline = Date.now() + 30_000;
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

try {
  await run("tar", ["-xzf", archive, "-C", temp]);
  started = true;
  await compose("up", "-d");
  const platform = env.DOCKER_DEFAULT_PLATFORM ||
    (await run("docker", ["version", "--format", "{{.Server.Os}}/{{.Server.Arch}}"], { env })).stdout.trim();
  const expectedMachine = { "linux/amd64": "x86_64", "linux/arm64": "aarch64" }[platform];
  assert.ok(expectedMachine, `Unsupported demo platform: ${platform}`);
  for (const service of ["flower", "web"]) {
    const { stdout } = await compose("exec", "-T", service, "uname", "-m");
    assert.equal(stdout.trim(), expectedMachine, `${service} should run on ${platform}`);
  }
  const { stdout } = await compose("port", "web", "8080");
  const url = "http://" + stdout.trim();
  await waitForWeb(url);
  assert.equal((await fetch(url + "/admin")).status, 404);
  assert.ok([404, 405].includes((await fetch(url + "/v1/deploy", { method: "POST" })).status));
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

  await Promise.all(pages.map(async page => {
    page.setDefaultTimeout(30_000);
    await page.goto(url);
    await status(page, "Live");
  }));
  await add(a, "Send the parcel");
  await task(b, "Send the parcel").click();
  await Promise.all(pages.map(page => task(page, "Send the parcel").waitFor({ state: "detached" })));
  // Flower commits the write, but the submitting tab loses the acknowledgement.
  let committedRequest;
  await a.route("**/v1/mutate", async route => {
    committedRequest = route.request().postDataJSON();
    assert.ok((await route.fetch()).ok());
    await route.abort("connectionreset");
  }, { times: 1 });
  await a.getByLabel("New task").fill("Retry once");
  await a.getByRole("button", { name: "Add task" }).click();
  await a.getByRole("alert").waitFor();
  await task(b, "Retry once").waitFor();
  const [retry] = await Promise.all([
    a.waitForResponse(reply => reply.url().endsWith("/v1/mutate")),
    a.getByRole("button", { name: "Add task" }).click(),
  ]);
  assert.ok(retry.ok());
  assert.deepEqual(retry.request().postDataJSON(), committedRequest);
  assert.equal(await task(b, "Retry once").count(), 1);
  await add(a, "Keep on disk");
  await task(b, "Keep on disk").waitFor();
  await compose("run", "--rm", "deploy");

  // Break real streams. B stays offline long enough to miss a new task.
  await compose("stop", "flower");
  await Promise.all(pages.map(page => status(page, "Reconnecting…")));
  await b.context().setOffline(true);
  // A new server container must recover the tasks from its named volume.
  await compose("rm", "-f", "flower");
  await compose("up", "-d");
  await status(a, "Live");
  await task(a, "Keep on disk").waitFor();
  await add(a, "Added while offline");
  await b.context().setOffline(false);
  await status(b, "Live");
  await task(b, "Keep on disk").waitFor();
  await task(b, "Added while offline").waitFor();
  assert.equal(await task(b, "Send the parcel").count(), 0);
  await testRoutes(url, browser, join(temp, "driver-profile"));
  console.log(`${platform}: tasks persisted; an offline action survived a browser restart, reassignment refused Alice and Flower confirmed Karim.`);
} catch (error) {
  if (started) console.error((await compose("logs", "--no-color").catch(e => e)).stdout);
  throw error;
} finally {
  try {
    await browser?.close();
    if (started) await compose("down", "-v", "--remove-orphans");
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}
