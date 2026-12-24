import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";
import test from "node:test";
import { call, profile, routes } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

async function mount(page, session, maxRouteBytes, sharedWorker = false) {
  await page.evaluate(
    async ({ session, maxRouteBytes, sharedWorker }) => {
      const { mountDeliveryScreen } = await import("/sdk/mark-delivered.js");
      const request = window.fetch.bind(window);
      window.fetch = async (url, options) => {
        if (
          window.missingModel &&
          !navigator.onLine &&
          new URL(url, location.href).pathname === "/sdk/route-model.wasm"
        ) {
          if (window.missingModel === "delayed") {
            window.modelPending = true;
            await new Promise((resolve) =>
              window.addEventListener("online", resolve, { once: true }),
            );
          }
          throw new TypeError("Model missing from the offline shell");
        }
        if (window.denyNextPage && new URL(url, location.href).pathname === "/v1/query") {
          const { name, args } = JSON.parse(options.body);
          if (name === "route_page" && args.after) {
            return new Response(new ReadableStream({}), { status: 403 });
          }
        }
        if (window.holdNextPage && new URL(url, location.href).pathname === "/v1/query") {
          const { name, args } = JSON.parse(options.body);
          if (name === "route_page" && args.after) {
            window.holdNextPage = false;
            const response = await request(url, options);
            // Buffer the real response so it can arrive even after cancellation.
            const bytes = await response.arrayBuffer();
            window.heldSignal = options.signal;
            await new Promise((resolve) => {
              window.releasePage = resolve;
            });
            return new Response(bytes, response);
          }
        }
        return request(url, options);
      };
      const main = document.body.appendChild(document.createElement("main"));
      window.routeSession = session;
      window.screenHandle = mountDeliveryScreen(main, {
        endpoint: location.origin,
        db: "sdk",
        module: "routes",
        session: () => window.routeSession,
        signal: new AbortController().signal,
        pageSize: 2,
        maxRouteBytes,
        sharedWorker,
      });
      const list = main.querySelector("ul");
      window.stops = () => Array.from(list.children, (li) => li.firstChild.textContent.trim());
      window.renders = [];
      new MutationObserver(() => window.renders.push(window.stops())).observe(list, {
        childList: true,
      });
    },
    { session, maxRouteBytes, sharedWorker },
  );
}

async function displayed(page, parcels, partial = false) {
  const suffix = partial ? " · Tournée partielle" : "";
  const summary = `À livrer : ${parcels.length} · En attente : 0${suffix}`;
  await page.waitForFunction(
    (expected) => document.querySelector('[data-testid="route-preview"]').textContent === expected,
    summary,
  );
  const more = page.getByRole("button", { name: "Afficher plus de colis" });
  for (let visible = 2; visible < parcels.length && (await more.isVisible()); visible += 2)
    await more.click();
  assert.deepEqual(await page.evaluate(() => window.stops()), parcels);
}

async function routeFixture(t) {
  const dispatch = routes();
  const driver = randomUUID();
  const credentials = randomUUID();
  const digest = hash("sha256", credentials);
  const grant = (driver) => call(dispatch, "mutate", "grant", { digest, driver });
  const stops = [0, 1, 2].map((i) => `${driver}-${i}`);
  const assign = (parcels) => call(dispatch, "mutate", "assign_batch", { parcels, driver });
  await grant(driver);
  t.after(() => grant(null));
  await assign(stops.slice(0, 2));
  t.after(() => call(dispatch, "mutate", "assign_batch", { parcels: stops, driver: "archive" }));
  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const session = { account: driver, credentials };
  return { browser, proxy, session, stops, grant, extend: () => assign(stops.slice(2)) };
}

test("a driver can keep typing a parcel prefix as the route goes offline", async (t) => {
  const { browser, proxy, session, stops } = await routeFixture(t);
  const page = browser.page;
  await mount(page, session);
  await displayed(page, stops.slice(0, 2));
  const search = page.getByRole("searchbox");
  await search.fill(stops[1].slice(0, -1));
  proxy.disconnect();
  await page.getByText(/Dernière tournée enregistrée/).waitFor();
  // Continue typing without clicking or otherwise refocusing the field.
  await page.keyboard.type("1");
  assert.equal(await search.inputValue(), stops[1]);
  await displayed(page, [stops[1]]);
});

test("a cached route regains filtering when the missing model comes back online", async (t) => {
  const { browser, session, stops } = await routeFixture(t);
  await mount(browser.page, session);
  await displayed(browser.page, stops.slice(0, 2));
  const page = await browser.open(true);
  await page.evaluate(() => {
    window.missingModel = true;
  });
  await mount(page, { account: session.account });
  await page.getByText("Aperçu hors ligne indisponible.", { exact: true }).waitFor();
  const filter = page.getByRole("searchbox");
  assert.ok(await filter.isDisabled());
  assert.deepEqual(await page.evaluate(() => window.stops()), stops.slice(0, 2));

  await page.context().setOffline(false);
  await displayed(page, stops.slice(0, 2));
  await filter.fill(stops[1]);
  await displayed(page, [stops[1]]);
});

async function interceptModelWorker(page) {
  await page.evaluate(() => {
    window.missingModel = true;
    window.SharedWorker = class extends SharedWorker {
      constructor(...args) {
        super(...args);
        this.port.addEventListener("message", ({ data }) => {
          if (data.type === "loaded") window.modelWorker = this;
        });
      }
    };
  });
}

for (const sharedWorker of [false, true]) {
  const phase = sharedWorker ? "worker fallback" : "initial load";
  test(`reconnecting before an offline model failure still retries the ${phase}`, async (t) => {
    const { browser, session, stops } = await routeFixture(t);
    await mount(browser.page, session);
    await displayed(browser.page, stops.slice(0, 2));
    const page = await browser.open(!sharedWorker);
    if (sharedWorker) await interceptModelWorker(page);
    await page.evaluate(() => {
      window.missingModel = "delayed";
    });
    await mount(page, { account: session.account }, undefined, sharedWorker);
    if (sharedWorker) {
      await displayed(page, stops.slice(0, 2));
      await page.context().setOffline(true);
      await page.evaluate(() =>
        window.modelWorker.dispatchEvent(new ErrorEvent("error", { cancelable: true })),
      );
      await page.getByRole("searchbox").fill(stops[1]);
    }
    await page.waitForFunction(() => window.modelPending);
    await page.context().setOffline(false);
    await displayed(page, sharedWorker ? [stops[1]] : stops.slice(0, 2));
  });
}

test("reconnecting retries the current search after the worker and local fallback fail", async (t) => {
  const { browser, session, stops } = await routeFixture(t);
  await mount(browser.page, session);
  await displayed(browser.page, stops.slice(0, 2));
  const page = await browser.open();
  await interceptModelWorker(page);
  await mount(page, { account: session.account }, undefined, true);
  await displayed(page, stops.slice(0, 2));
  await page.context().setOffline(true);
  await page.evaluate(() =>
    window.modelWorker.dispatchEvent(new ErrorEvent("error", { cancelable: true })),
  );
  await page.getByRole("searchbox").fill(stops[1]);
  await page.getByText("Aperçu indisponible. Tournée sans filtre.", { exact: true }).waitFor();
  await page.context().setOffline(false);
  await displayed(page, [stops[1]]);
});

test("a locally signed-in tab can read the cache without revoking an authenticated tab", async (t) => {
  const { browser, session, stops, extend } = await routeFixture(t);
  await mount(browser.page, session);
  await displayed(browser.page, stops.slice(0, 2));
  const peer = await browser.page.context().newPage();
  await peer.goto(browser.page.url());
  const watches = [];
  peer.on("request", (req) => {
    if (new URL(req.url()).pathname === "/v1/watch") watches.push(req);
  });
  await mount(peer, { account: session.account });
  await peer.getByText(/Dernière tournée enregistrée/).waitFor();
  await displayed(peer, stops.slice(0, 2));
  assert.equal(watches.length, 0);
  await extend();
  await displayed(browser.page, stops);
  await peer.evaluate(async (session) => {
    window.routeSession = session;
    await window.screenHandle.credentialsChanged();
  }, session);
  await peer.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
  await displayed(peer, stops);
  assert.ok(watches.length > 0);
});

test("a cache-only tab picks up the first saved route and wider coverage at the same revision", async (t) => {
  const { browser, session, stops } = await routeFixture(t);
  const idle = browser.page;
  const watches = [];
  idle.on("request", (req) => {
    if (new URL(req.url()).pathname === "/v1/watch") watches.push(req);
  });
  await mount(idle, { account: session.account });
  await idle.getByText("Aucune tournée enregistrée.", { exact: true }).waitFor();

  const peer = await idle.context().newPage();
  await peer.goto(idle.url());
  const subset = stops.slice(0, 1);
  await mount(peer, session, Buffer.byteLength(JSON.stringify(subset)));
  await displayed(peer, subset, true);
  await displayed(idle, subset, true);

  // The driver and data are unchanged. Only the download budget grew.
  await peer.reload();
  await mount(peer, session);
  await displayed(peer, stops.slice(0, 2));
  await displayed(idle, stops.slice(0, 2));
  assert.equal(watches.length, 0);

  // A smaller download at this revision must leave the wider route on disk.
  await peer.reload();
  await mount(peer, session, Buffer.byteLength(JSON.stringify(subset)));
  await peer.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
  await displayed(peer, subset, true);
  const offline = await browser.open(true);
  await mount(offline, session);
  await displayed(offline, stops.slice(0, 2));
});

test("a smaller download keeps later pages across unrelated writes but drops them on a route change", async (t) => {
  const { browser, session, stops, extend } = await routeFixture(t);
  await extend();
  await mount(browser.page, session);
  await displayed(browser.page, stops);
  await browser.close();

  const subset = stops.slice(0, 1);
  const limitedRefresh = async () => {
    const limited = await browser.open();
    await mount(limited, session, Buffer.byteLength(JSON.stringify(subset)));
    await limited.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
    await displayed(limited, subset, true);
    const offline = await browser.open(true);
    await mount(offline, { account: session.account });
    await offline.getByText(/Dernière tournée enregistrée/).waitFor();
    return offline;
  };
  // Only another driver's route advances. The last page should still be searchable.
  await call(routes(), "mutate", "assign", { parcel: randomUUID(), driver: "archive" });
  const offline = await limitedRefresh();
  await offline.getByRole("searchbox").fill(stops[2]);
  await displayed(offline, [stops[2]]);

  // Same first page, but the unseen tail changed. Do not retain it.
  await call(routes(), "mutate", "assign", { parcel: stops[2], driver: "archive" });
  await displayed(await limitedRefresh(), subset, true);
});

test("a cache-only tab follows a reassignment after the last parcel departs", async (t) => {
  const { browser, session, stops, extend } = await routeFixture(t);
  const page = browser.page;
  await mount(page, session);
  await displayed(page, stops.slice(0, 2));
  const peer = await page.context().newPage();
  await peer.goto(page.url());
  await mount(peer, { account: session.account });
  await displayed(peer, stops.slice(0, 2));
  await call(routes(), "mutate", "assign_batch", { parcels: stops.slice(0, 2), driver: "archive" });
  await displayed(page, []);
  await displayed(peer, []);
  await extend();
  await displayed(page, stops.slice(2));
  await displayed(peer, stops.slice(2));
});

test("a cache-only tab rejects a peer's newer route for a different driver", (t) =>
  changeDriverDuringWatch(t, false));

test("a delayed watch rejects a different driver after its journal poll learns the saved driver", (t) =>
  changeDriverDuringWatch(t, true));

async function changeDriverDuringWatch(t, peerPolls) {
  const { browser, session, stops, grant } = await routeFixture(t);
  const page = browser.page;
  const peer = await page.context().newPage();
  await peer.goto(page.url());
  // Both watches open before either tab has a saved driver. Delay the peer's
  // first request until the same login has been reassigned.
  await peer.evaluate(() => {
    const request = window.fetch.bind(window);
    window.fetch = async (url, options) => {
      if (new URL(url, location.href).pathname === "/v1/watch") {
        window.expectedDriver = JSON.parse(options.body).args.expected_driver;
        await new Promise((resolve) => {
          window.sendWatch = resolve;
        });
      }
      return request(url, options);
    };
  });
  await mount(peer, session);
  await peer.waitForFunction(() => !!window.sendWatch);
  assert.equal(await peer.evaluate(() => window.expectedDriver), null);
  if (!peerPolls) {
    // Keep the delayed watch unaware of the first driver's route. Otherwise
    // a journal poll can read it before the response and reverse which tab
    // detects the reassignment. The cache-only tab still polls normally.
    await peer.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const read = offlineStore.read.bind(offlineStore);
      offlineStore.read = async (lease, newerThan, observe) =>
        newerThan ? undefined : read(lease, newerThan, observe);
    });
  }
  await mount(page, session);
  await displayed(page, stops.slice(0, 2));
  // Reopen without credentials so the only driver check is against the cache.
  await page.reload();
  await mount(page, { account: session.account });
  await displayed(page, stops.slice(0, 2));
  const replacement = randomUUID();
  await call(routes(), "mutate", "assign", { parcel: stops[2], driver: replacement });
  await grant(replacement);
  if (peerPolls) await displayed(peer, stops.slice(0, 2));
  await peer.evaluate(() => window.sendWatch());
  const rejecting = peerPolls ? peer : page;
  await rejecting.getByText("Synchronisation interrompue.", { exact: true }).waitFor();
  for (const tab of [page, peer]) {
    await tab.getByText("Aucune tournée enregistrée.", { exact: true }).waitFor();
    assert.deepEqual(await tab.evaluate(() => window.stops()), []);
  }
  assert.equal(await page.evaluate((id) => window.renders.flat().includes(id), stops[2]), false);
  if (peerPolls)
    assert.equal(await peer.evaluate((id) => window.renders.flat().includes(id), stops[2]), false);
}

for (const mode of ["reconnect", "restart"]) {
  test(`a changed driver on ${mode} clears the old route before a failing second page`, async (t) => {
    const { browser, proxy, session, stops, grant } = await routeFixture(t);
    let page = browser.page;
    const intercept = (target) =>
      target.evaluate((mode) => {
        const request = window.fetch.bind(window);
        window.continuations = 0;
        window.fetch = async (url, options) => {
          if (!window.remapped) return request(url, options);
          const path = new URL(url, location.href).pathname;
          if (path === "/v1/watch") {
            const body = JSON.parse(options.body);
            window.expectedDriver = body.args.expected_driver;
            if (mode === "reconnect") {
              // Exercise the client check even if a server returns the new
              // principal's first page instead of refusing the original driver.
              delete body.args.expected_driver;
              options = { ...options, body: JSON.stringify(body) };
            }
          }
          if (path === "/v1/query" && JSON.parse(options.body).args.after) {
            window.continuations++;
            return new Response("Unavailable", { status: 503 });
          }
          return request(url, options);
        };
      }, mode);
    if (mode === "reconnect") await intercept(page);
    await mount(page, session);
    await displayed(page, stops.slice(0, 2));
    if (mode === "reconnect") {
      proxy.disconnect();
      await page.getByText(/Dernière tournée enregistrée/).waitFor();
    } else await browser.close();
    const replacement = randomUUID();
    await call(routes(), "mutate", "assign_batch", { parcels: stops, driver: replacement });
    await grant(replacement);
    if (mode === "restart") {
      page = await browser.open();
      await intercept(page);
    }
    await page.evaluate(() => {
      window.remapped = true;
    });
    if (mode === "restart") await mount(page, session);
    else proxy.reconnect();
    await page.getByText("Synchronisation interrompue.", { exact: true }).waitFor();
    assert.equal(await page.evaluate(() => window.expectedDriver), session.account);
    assert.equal(await page.evaluate(() => window.continuations), 0);
    assert.deepEqual(await page.evaluate(() => window.stops()), []);
    const offline = await browser.open(true);
    await mount(offline, session);
    await offline.getByText("Aucune tournée enregistrée.", { exact: true }).waitFor();
    assert.deepEqual(await offline.evaluate(() => window.stops()), []);
  });
}

for (const first of ["continuation", "watch"]) {
  test(`a changed driver clears the saved route when the ${first} responds first`, async (t) => {
    const { browser, session, stops, grant, extend } = await routeFixture(t);
    // Gate the real HTTP and SSE responses independently during a refresh.
    const page = browser.page;
    await page.evaluate((first) => {
      const request = window.fetch.bind(window);
      window.fetch = async (url, options) => {
        const path = new URL(url, location.href).pathname;
        if (path === "/v1/watch" && first === "continuation") {
          const response = await request(url, options);
          const body = response.body.pipeThrough(
            new TransformStream({
              async transform(chunk, controller) {
                if (window.holdStream) await window.holdStream.promise;
                controller.enqueue(chunk);
              },
            }),
          );
          return new Response(body, response);
        }
        if (window.pausePage && path === "/v1/query" && JSON.parse(options.body).args.after) {
          window.holdStream = Promise.withResolvers();
          window.pageSignal = options.signal;
          await new Promise((resolve) => {
            window.sendPage = resolve;
          });
        }
        return request(url, options);
      };
    }, first);
    await mount(page, session);
    await displayed(page, stops.slice(0, 2));
    await page.evaluate(() => {
      window.pausePage = true;
    });
    await extend();
    await page.waitForFunction(() => !!window.sendPage);
    await grant(randomUUID());
    if (first === "continuation") await page.evaluate(() => window.sendPage());
    await page.getByText("Synchronisation interrompue.", { exact: true }).waitFor();
    assert.deepEqual(await page.evaluate(() => window.stops()), []);
    await page.evaluate(() => {
      window.holdStream.resolve();
      window.sendPage();
    });
    if (first === "watch") assert.equal(await page.evaluate(() => window.pageSignal.aborted), true);
    const offline = await browser.open(true);
    await mount(offline, session);
    await offline.getByText("Aucune tournée enregistrée.", { exact: true }).waitFor();
    assert.deepEqual(await offline.evaluate(() => window.stops()), []);
  });
}

test("the delivery screen replaces a whole route when only a later page changes", {
  timeout: 90_000,
}, async (t) => {
  const dispatch = routes();
  const driver = randomUUID();
  const credentials = randomUUID();
  const digest = hash("sha256", credentials);
  const session = { account: driver, credentials };
  await call(dispatch, "mutate", "grant", { digest, driver });
  t.after(() => call(dispatch, "mutate", "grant", { digest, driver: null }));
  const prefix = `${randomUUID()}-${"é".repeat(24)}-`;
  const stops = Array.from({ length: 6 }, (_, i) => `${prefix}${i}`);
  const assigned = new Set(stops);
  const assign = (driver, parcels) => call(dispatch, "mutate", "assign_batch", { driver, parcels });
  t.after(() => assign("archive", [...assigned]));
  await assign(driver, stops.slice(0, 5));

  const proxy = await harness(t);
  const browser = await profile(t, proxy.url);
  const page = browser.page;
  await mount(page, session);
  await displayed(page, stops.slice(0, 5));
  await assign(driver, [stops[5]]);
  await displayed(page, stops);

  // Hold page two of [1,2,3,4,5]. The prior [0,1,2,3,4,5] must stay visible
  // until a newer traversal finishes, even though its first page also reads [1,2].
  await page.evaluate(() => {
    window.renders = [];
    window.holdNextPage = true;
  });
  await assign("archive", [stops[0]]);
  assigned.delete(stops[0]);
  await page.waitForFunction(() => typeof window.releasePage === "function");
  assert.deepEqual(await page.evaluate(() => window.stops()), stops);
  await call(routes(credentials), "mutate", "mark_delivered", {
    parcel: stops[3],
    intent: randomUUID(),
    driver,
  });
  assigned.delete(stops[3]);
  const current = [stops[1], stops[2], stops[4], stops[5]];
  await displayed(page, current);
  const renders = await page.evaluate(async () => {
    window.releasePage();
    await new Promise(requestAnimationFrame);
    return { cancelled: window.heldSignal.aborted, lists: window.renders };
  });
  assert.equal(renders.cancelled, true);
  let replaced = false;
  for (const list of renders.lists) {
    if (list.length === current.length) replaced = true;
    assert.deepEqual(list, replaced ? current : stops);
  }
  assert.ok(replaced);

  const offline = await browser.open(true);
  await mount(offline, session);
  await offline.getByText(/Dernière tournée enregistrée/).waitFor();
  await displayed(offline, current);

  // The byte budget ends in the middle of page two. Four IDs fit by JS
  // character count, but only three fit in the UTF-8 encoded JSON array.
  const subset = current.slice(0, 3);
  const maxRouteBytes = Buffer.byteLength(JSON.stringify(subset));
  const smaller = await browser.open(true);
  await mount(smaller, session, maxRouteBytes);
  await displayed(smaller, subset, true);
  const limited = await browser.open();
  await mount(limited, session, maxRouteBytes);
  await limited.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
  await displayed(limited, subset, true);
  const cached = await browser.open(true);
  await mount(cached, session, maxRouteBytes);
  await cached.getByText(/Dernière tournée enregistrée/).waitFor();
  await displayed(cached, subset, true);
  await cached.getByRole("searchbox").fill(current[3]);
  await displayed(cached, [], true);

  // A denial while refreshing a later page erases the entire saved snapshot,
  // including when the error body never arrives.
  const denied = await browser.open();
  await mount(denied, session);
  await denied.getByText("Tournée confirmée par Flower", { exact: true }).waitFor();
  await displayed(denied, current);
  await denied.evaluate(() => {
    window.denyNextPage = true;
  });
  await assign("archive", [current[3]]);
  await denied.getByText("Synchronisation interrompue.", { exact: true }).waitFor();
  assert.deepEqual(await denied.evaluate(() => window.stops()), []);
  const reopened = await browser.open(true);
  await mount(reopened, session, maxRouteBytes);
  await reopened.getByText("Aucune tournée enregistrée.", { exact: true }).waitFor();
  assert.deepEqual(await reopened.evaluate(() => window.stops()), []);
});
