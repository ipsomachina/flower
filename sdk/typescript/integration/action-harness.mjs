import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { chromium } from "playwright-core";

const { createClient } = await import(process.env.FLOWER_TEST_ENTRY);
export const tokens = JSON.parse(process.env.FLOWER_ROUTE_TOKENS);
export const sessionAlice = {
  account: "A",
  organization: "depot",
  credentials: tokens.actionAlice,
};
export function routes(token = tokens.dispatcher, endpoint = process.env.FLOWER_ENDPOINT) {
  return createClient({ endpoint, db: "sdk", module: "routes", credentials: () => token });
}
export async function call(client, operation, name, args) {
  const result = await client[operation](name, args, { signal: AbortSignal.timeout(10_000) });
  assert.equal(result.ok, true, `${name} returned ${result.error?.code}`);
  return result.value;
}

export async function profile(t, url) {
  const directory = await mkdtemp(join(tmpdir(), "flower-queue-"));
  let context;
  async function close() {
    await context?.close();
    context = undefined;
  }
  t.after(async () => {
    try {
      await close();
    } finally {
      await rm(directory, { force: true, recursive: true });
    }
  });
  async function open(offline = false) {
    await close();
    context = await chromium.launchPersistentContext(directory, {
      executablePath: process.env.CHROME_BIN,
    });
    context.setDefaultTimeout(15_000);
    await context.setOffline(offline);
    const page = await context.newPage();
    await page.goto(url);
    return page;
  }
  // Install the app shell while it is actually reachable. A second cold launch
  // can now load it before the network comes back, including every SDK import.
  const page = await open();
  await page.evaluate(async () => {
    await navigator.serviceWorker.register("/sw.js");
    await navigator.serviceWorker.ready;
    if (!navigator.serviceWorker.controller)
      await new Promise((resolve) =>
        navigator.serviceWorker.addEventListener("controllerchange", resolve, { once: true }),
      );
  });
  return { page, open, close };
}

export async function startQueue(
  page,
  {
    session = sessionAlice,
    mount = "/a",
    contract = "routes-delivery-v2",
    journal,
    db = "sdk",
    fault,
    paused = false,
  } = {},
) {
  await page.evaluate(
    async ({ session, mount, contract, journal, db, fault, paused }) => {
      const { createActionQueue } = await import("/sdk/actions.js");
      window.session = session;
      window.events ??= [];
      window.errors ??= [];
      window.messages ??= [];
      if (!window.captureInstalled) {
        window.captureInstalled = true;
        const send = BroadcastChannel.prototype.postMessage;
        BroadcastChannel.prototype.postMessage = function (message) {
          window.messages.push(message);
          return send.call(this, message);
        };
      }
      const resume = Promise.withResolvers();
      window.releaseReply = resume.resolve;
      window.q = createActionQueue({
        endpoint: new URL(mount, location.origin),
        module: "routes",
        db,
        contract,
        journal,
        session: () => window.session,
        onError: (e) => window.errors.push(String(e)),
        async fetch(url, options) {
          if (new URL(url).pathname.endsWith("/mutate")) {
            if (fault === "before-fetch") {
              window.boundary = true;
              await resume.promise;
            }
            const response = await fetch(url, options);
            if (fault === "after-reply") {
              const body = await response.text();
              window.boundary = true;
              await resume.promise;
              return new Response(body, response);
            }
            if (fault === "receipt-storage") {
              // Abort the real IndexedDB transaction once its receipt write is
              // queued, after Flower has executed and answered successfully.
              const put = IDBObjectStore.prototype.put;
              IDBObjectStore.prototype.put = function (value, ...keys) {
                const result = put.call(this, value, ...keys);
                if (this.name === "records" && value?.data?.receipt) {
                  IDBObjectStore.prototype.put = put;
                  this.transaction.abort();
                  window.boundary = true;
                }
                return result;
              };
            }
            return response;
          }
          return fetch(url, options);
        },
      });
      if (paused) window.q.pause();
    },
    { session, mount, contract, journal, db, fault, paused },
  );
}

export async function enqueue(page, parcel, intent) {
  return page.evaluate(
    async ({ parcel, intent }) => {
      const row = await window.q.enqueue(
        "mark_delivered",
        { parcel, intent, driver: "Alice" },
        { intentId: intent, orderKey: parcel },
      );
      window.q.observe("mark_delivered", row.id, (s) => window.events.push(s));
      return row;
    },
    { parcel, intent },
  );
}
export async function until(page, id, statuses, alias = "mark_delivered") {
  return page.evaluate(
    ({ id, statuses, alias }) =>
      new Promise((resolve, reject) => {
        let last;
        let generation = -1;
        const timeout = setTimeout(() => {
          stop();
          reject(
            new Error(
              `Waiting for ${statuses}: ${JSON.stringify([last?.status, last?.reason, last?.certainty, window.errors])}`,
            ),
          );
        }, 22_000);
        const stop = window.q.observe(alias, id, (row) => {
          if (!row) return;
          if (row.generation < generation) {
            clearTimeout(timeout);
            stop();
            reject(new Error("Observer generation regressed"));
            return;
          }
          last = row;
          generation = row.generation;
          if (statuses.includes(row.status)) {
            clearTimeout(timeout);
            stop();
            resolve(row);
          }
        });
      }),
    { id, statuses, alias },
  );
}

export async function assertNoSecrets(page) {
  const inventory = await page.evaluate(async () => {
    const data = [
      document.body.textContent,
      Object.entries(localStorage),
      Object.entries(sessionStorage),
      window.messages,
      window.errors,
      window.events,
    ];
    function read(request) {
      return new Promise((resolve, reject) => {
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    }
    for (const { name } of await indexedDB.databases()) {
      const db = await read(indexedDB.open(name));
      data.push(name);
      try {
        for (const store of db.objectStoreNames) {
          const table = db.transaction(store).objectStore(store);
          data.push(...(await Promise.all([read(table.getAllKeys()), read(table.getAll())])));
        }
      } finally {
        db.close();
      }
    }
    for (const name of await caches.keys()) {
      const cache = await caches.open(name);
      for (const request of await cache.keys()) {
        const response = await cache.match(request);
        data.push(request.url, [...request.headers], [...response.headers], await response.text());
      }
    }
    return JSON.stringify(data, (_, value) => (typeof value === "bigint" ? String(value) : value));
  });
  assert.ok(
    Object.values(tokens).every((token) => !inventory.includes(token)),
    "credentials in browser state",
  );
}

export async function expireReceipts() {
  const endpoint = process.env.FLOWER_ENDPOINT;
  const status = () => fetch(new URL("/v1/retry?db=sdk", endpoint)).then((r) => r.json());
  const identity = await status();
  // Change the server policy during the outage, then fence and physically
  // collect the old epoch. No client clock or cached policy participates.
  const control = async (operation) => {
    const response = await fetch(new URL("/v1/admin/retention", endpoint), {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${process.env.FLOWER_TEST_RETENTION_OPERATOR}`,
      },
      body: JSON.stringify({ db: "sdk", ...operation }),
    });
    const output = await response.json();
    assert.equal(output.ok, true, `operator ${operation.operation} returned ${output.code}`);
    return output.retention;
  };
  await control({ operation: "rotate", epoch_ms: 3600000, keep_epochs: 3 });
  await control({
    operation: "advance",
    from_epoch: identity.epoch,
    current_epoch: identity.epoch + 1,
    min_epoch: identity.epoch + 1,
  });
  let page;
  do {
    page = await control({ operation: "collect", limit: 256 });
    assert.equal(typeof page.complete, "boolean");
  } while (!page.complete);
  assert.equal((await status()).min_epoch, identity.epoch + 1);
}
