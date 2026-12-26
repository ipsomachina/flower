import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer as createHttpServer } from "node:http";
import { createServer } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const exec = promisify(execFile);

async function availablePort() {
  const socket = createServer();
  socket.listen(0, "127.0.0.1");
  await once(socket, "listening");
  const { port } = socket.address();
  await new Promise((resolve) => socket.close(resolve));
  return port;
}

// Safari's automation session owns its windows and its website data store.
export async function openSafari(url) {
  const port = await availablePort();
  const driver = spawn("/usr/bin/safaridriver", ["-p", String(port)], { stdio: "inherit" });
  await once(driver, "spawn");
  let session;
  const request = async (method, path, body) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method,
      ...(body && {
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      }),
      signal: AbortSignal.timeout(35_000),
    });
    const { value } = await response.json();
    if (!response.ok) throw new Error(`safaridriver ${method} ${path}: ${value.message}`);
    return value;
  };
  const page = (method, path, body) => request(method, `/session/${session}${path}`, body);
  const select = (handle) => page("POST", "/window", { handle });
  const navigate = (url) => page("POST", "/url", { url });
  const newTab = async () => {
    const { handle } = await page("POST", "/window/new", { type: "tab" });
    await select(handle);
    return handle;
  };
  const close = async () => {
    try {
      if (session) await page("DELETE", "");
    } finally {
      session = undefined;
      driver.kill();
    }
  };
  try {
    const deadline = Date.now() + 10_000;
    while (!(await request("GET", "/status").catch(() => undefined))?.ready) {
      if (driver.exitCode !== null || Date.now() > deadline) {
        throw new Error("safaridriver did not start listening on loopback");
      }
      await delay(50);
    }
    const value = await request("POST", "/session", {
      capabilities: {
        alwaysMatch: { browserName: "safari", platformName: "macOS", pageLoadStrategy: "none" },
      },
    });
    session = value.sessionId;
    await navigate(url);
    return {
      async reopen(url) {
        const old = await page("GET", "/window/handles");
        // The last window closes the isolated data store. Keep one empty
        // context open while destroying every previously running application page.
        const fresh = await newTab();
        for (const handle of old) {
          await select(handle);
          await page("DELETE", "/window");
        }
        await select(fresh);
        await navigate(url);
      },
      async openTab(url) {
        await newTab();
        await navigate(url);
      },
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

async function simctl(...args) {
  const { stdout } = await exec("xcrun", ["simctl", ...args], { timeout: 180_000 });
  return stdout.trim();
}

// After bootstatus returns, wait for Safari to execute JavaScript before timing the test.
async function waitForMobileSafari(id) {
  const ready = Promise.withResolvers();
  const server = createHttpServer((req, res) => {
    if (req.method === "POST" && req.url === "/ready") {
      res.writeHead(204).end();
      ready.resolve(true);
    } else {
      res.setHeader("content-type", "text/html; charset=utf-8");
      res.end(
        '<!doctype html><title>Safari startup</title><script>fetch("/ready",{method:"POST"})</script>',
      );
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const url = `http://127.0.0.1:${server.address().port}/`;
    const deadline = Date.now() + 180_000;
    do {
      try {
        await simctl("launch", id, "com.apple.mobilesafari");
        await simctl("openurl", id, url);
      } catch (error) {
        // During the first boot the OS may time out opening an app even
        // after migrations finish. Retry only this side-effect-free page.
        if (!/timed out|code=60/i.test(error.stderr ?? "")) throw error;
      }
      if (await Promise.race([ready.promise, delay(15_000, false, { ref: false })])) return;
    } while (Date.now() < deadline);
    throw new Error("MobileSafari did not execute its loopback startup page");
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

// Create a disposable phone even when the host already has booted simulators.
export async function openMobileSafari(url) {
  const { runtimes } = JSON.parse(await simctl("list", "-j", "runtimes"));
  const runtime = runtimes
    .filter((r) => r.isAvailable && r.platform === "iOS")
    .sort((a, b) => b.version.localeCompare(a.version, "en", { numeric: true }))[0];
  const phone = runtime?.supportedDeviceTypes.find((type) => type.productFamily === "iPhone");
  if (!phone) throw new Error("Install an iPhone Simulator runtime in Xcode");
  const id = await simctl(
    "create",
    `Flower matrix ${process.pid}`,
    phone.identifier,
    runtime.identifier,
  );
  const openTab = (next) => simctl("openurl", id, next);
  const close = async () => {
    try {
      await simctl("shutdown", id);
    } finally {
      await simctl("delete", id);
    }
  };
  try {
    await simctl("bootstatus", id, "-b");
    await waitForMobileSafari(id);
    await openTab(url);
    return {
      async reopen(next) {
        await simctl("terminate", id, "com.apple.mobilesafari");
        await openTab(next);
      },
      openTab,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
