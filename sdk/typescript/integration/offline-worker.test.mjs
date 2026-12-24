import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { call, enqueue, profile, routes, sessionAlice, tokens, until } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

async function openWatch(page, token = sessionAlice.credentials, script = true) {
  await page.evaluate(
    async ({ token, script }) => {
      const { createClient } = await import("/sdk/index.js");
      const app = createClient({
        endpoint: new URL("/a", location.origin),
        db: "sdk",
        module: "routes",
        sharedWorker: script === true ? true : new URL(script, location.origin),
        credentials: () => token,
      });
      window.updates = [];
      window.failures = [];
      window.watch = app.watch(
        "route_page",
        { limit: 100 },
        {
          onSnapshot: (value) => window.updates.push(value),
          onError: (error, retry) => window.failures.push({ code: error.code, retry }),
        },
      );
    },
    { token, script },
  );
  await page.waitForFunction(() => window.updates.length || window.failures.length);
  assert.deepEqual(await page.evaluate(() => window.failures), []);
  return page.evaluate(() => window.watch.latest);
}

async function pair(t, proxy) {
  const { page: a } = await profile(t, proxy.url);
  const b = await a.context().newPage();
  await b.goto(proxy.url);
  return [a, b];
}

test("one SharedWorker streams matching watches, replays a full result, and detaches each tab independently", async (t) => {
  const proxy = await harness(t);
  const [a, b] = await pair(t, proxy);
  assert.equal(await a.evaluate(() => typeof SharedWorker), "function");
  const first = await openWatch(a);
  assert.equal(first.value.driver, "Alice");
  const parcel = randomUUID();
  const assign = (driver) => call(routes(), "mutate", "assign", { parcel, driver });
  t.after(() => assign("archive"));
  await assign("Alice");
  await a.waitForFunction(() => window.updates.length === 2);
  const replay = await openWatch(b);
  assert.equal(replay.reset, true);
  assert.equal(replay.revision, await a.evaluate(() => window.watch.latest.revision));
  assert.ok(replay.revision > first.revision);
  assert.equal(proxy.attempts, 1);
  await a.evaluate(() => window.watch.cancel());
  await assign("Karim");
  await b.waitForFunction(() => window.updates.length === 2);
  assert.equal(await a.evaluate(() => window.updates.length), 2);
  assert.equal(proxy.attempts, 1);
  const closed = proxy.closed();
  await b.evaluate(() => window.watch.cancel());
  await closed;
});

test("different logins never share a watch", async (t) => {
  const proxy = await harness(t);
  const [a, b] = await pair(t, proxy);
  assert.equal((await openWatch(a)).value.driver, "Alice");
  assert.equal((await openWatch(b, tokens.karim)).value.driver, "Karim");
  assert.equal(proxy.attempts, 2);
});

test("a missing worker script falls back to the local transport", async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  assert.equal(
    (await openWatch(page, sessionAlice.credentials, "/missing.js")).value.driver,
    "Alice",
  );
  assert.equal(proxy.attempts, 1);
});

test("worker interruption reconnects using local transport if the worker has disappeared", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  await page.evaluate(() => {
    window.SharedWorker = class extends SharedWorker {
      constructor(...args) {
        super(...args);
        window.worker = this;
      }
    };
  });
  const first = await openWatch(page);
  await page.evaluate(() => {
    window.SharedWorker = undefined;
    window.worker.dispatchEvent(new ErrorEvent("error", { cancelable: true }));
  });
  await page.waitForFunction(() => window.updates.length === 2);
  assert.equal(await page.evaluate(() => window.watch.latest.revision), first.revision);
  assert.deepEqual(await page.evaluate(() => window.failures.map((e) => e.retry)), [true]);
  assert.equal(proxy.attempts, 2);
});

async function queue(page) {
  await page.evaluate(async (session) => {
    const { createActionQueue } = await import("/sdk/actions.js");
    window.events = [];
    window.requests = [];
    const request = window.fetch.bind(window);
    window.fetch = (url, init) => {
      window.requests.push(new URL(url).pathname);
      return request(url, init);
    };
    window.q = createActionQueue({
      endpoint: new URL("/a", location.origin),
      db: "sdk",
      module: "routes",
      sharedWorker: true,
      session: () => session,
      contract: "routes-delivery-v2",
    });
  }, sessionAlice);
}

test("a peer wakes the elected sender and takes over when it pauses", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const [a, b] = await pair(t, proxy);
  const parcels = [randomUUID(), randomUUID()];
  const assign = (driver) => call(routes(), "mutate", "assign_batch", { parcels, driver });
  t.after(() => assign("archive"));
  await assign("Alice");
  await queue(a);
  await a.waitForFunction(() => window.requests.length);
  await queue(b);
  async function deliver(parcel) {
    const row = await enqueue(b, parcel, randomUUID());
    await until(b, row.id, ["confirmed"]);
  }
  await deliver(parcels[0]);
  assert.equal(await a.evaluate(() => window.requests.includes("/a/v1/mutate")), true);
  assert.deepEqual(await b.evaluate(() => window.requests), []);
  await a.evaluate(() => window.q.pause());
  await deliver(parcels[1]);
  assert.equal(await b.evaluate(() => window.requests.includes("/a/v1/mutate")), true);
  assert.equal(proxy.mutationCount, 2);
});

test("resuming during an automatic turn request takes over on the next pass", {
  timeout: 30_000,
}, async (t) => {
  const proxy = await harness(t);
  const [a, b] = await pair(t, proxy);
  await queue(a);
  await a.waitForFunction(() => window.requests.length);
  await b.evaluate(() => {
    const resumed = Promise.withResolvers();
    window.resumed = resumed.promise;
    window.turns = [];
    window.SharedWorker = class extends SharedWorker {
      constructor(...args) {
        super(...args);
        this.port.addEventListener("message", ({ data }) => {
          if (data.type !== "turn") return;
          window.turns.push(data.granted);
          // Both calls race the first reply, before the SDK handles it.
          if (window.turns.length === 1)
            resumed.resolve(Promise.all([window.q.resume(), window.q.resume()]));
        });
      }
    };
  });
  await queue(b);
  const turns = await b.evaluate(async () => {
    await window.resumed;
    return window.turns;
  });
  assert.deepEqual(turns, [false, true]);
});

test("the delivery screen shares a saved route and retires a receipt across two tabs", {
  timeout: 45_000,
}, async (t) => {
  const proxy = await harness(t);
  const [a, b] = await pair(t, proxy);
  const parcel = randomUUID();
  const assign = (driver) => call(routes(), "mutate", "assign", { parcel, driver });
  t.after(() => assign("archive"));
  await assign("Alice");
  async function mount(page) {
    await page.evaluate(async (session) => {
      const { mountDeliveryScreen } = await import("/sdk/mark-delivered.js");
      window.screenHandle = mountDeliveryScreen(document.body, {
        endpoint: new URL("/a", location.origin),
        db: "sdk",
        module: "routes",
        session: () => session,
        signal: new AbortController().signal,
        sharedWorker: true,
      });
    }, sessionAlice);
    await page.getByText("Tournée confirmée par Flower").waitFor();
    await page.getByRole("searchbox").fill(parcel);
    await page.getByText("À livrer : 1 · En attente : 0", { exact: true }).waitFor();
  }
  // The initial request learns the driver. Subsequent requests carry the
  // same saved driver, so the complete wire requests are interchangeable.
  await mount(a);
  const closed = proxy.closed();
  await a.evaluate(() => window.screenHandle.close());
  await closed;
  await mount(a);
  await mount(b);
  assert.equal(proxy.attempts, 2);
  await b.getByRole("button", { name: "Marquer livré" }).click();
  await a.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
  await b.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
  a.once("dialog", (dialog) => dialog.accept());
  await a.getByRole("button", { name: "Effacer du journal" }).click();
  await a.getByText(/Action effacée du journal local/).waitFor();
  assert.equal(proxy.mutationCount, 1);
  assert.equal(await b.getByRole("button", { name: "Marquer livré" }).count(), 0);
});

test("late Rust projections cannot restore superseded search results or a closed screen", {
  timeout: 30_000,
}, async (t) => {
  const proxy = await harness(t);
  const { page } = await profile(t, proxy.url);
  const parcel = randomUUID();
  const assign = (driver) => call(routes(), "mutate", "assign", { parcel, driver });
  t.after(() => assign("archive"));
  await assign("Alice");
  await page.evaluate(async (session) => {
    const { mountDeliveryScreen } = await import("/sdk/mark-delivered.js");
    window.SharedWorker = class extends SharedWorker {
      constructor(...args) {
        super(...args);
        this.port.addEventListener("message", (event) => {
          if (!window.hold || event.data.type !== "result") return;
          event.stopImmediatePropagation();
          window.resumeProjection = () => {
            window.hold = false;
            this.port.dispatchEvent(new MessageEvent("message", { data: event.data }));
            window.resumeProjection = undefined;
          };
        });
      }
    };
    window.screenHandle = mountDeliveryScreen(document.body, {
      endpoint: new URL("/a", location.origin),
      db: "sdk",
      module: "routes",
      session: () => session,
      signal: new AbortController().signal,
      sharedWorker: true,
    });
  }, sessionAlice);
  await page.getByText("Tournée confirmée par Flower").waitFor();
  const search = page.getByRole("searchbox");
  const button = page.getByRole("button", { name: "Marquer livré" });
  await page.getByTestId("route-preview").filter({ hasText: "À livrer" }).waitFor();
  const hold = async () => {
    await page.evaluate(() => {
      window.hold = true;
    });
    await search.fill(parcel);
    await page.waitForFunction(() => window.resumeProjection !== undefined);
    assert.equal(await button.count(), 0);
  };
  await hold();
  await search.fill(`${parcel}-different`);
  await page.evaluate(() => window.resumeProjection());
  await page.getByText("À livrer : 0 · En attente : 0", { exact: true }).waitFor();
  assert.equal(await button.count(), 0);
  await hold();
  await page.evaluate(() => {
    window.screenHandle.close();
    window.resumeProjection();
  });
  assert.equal(await page.locator("body").innerText(), "");
});
