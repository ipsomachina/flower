import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

for (const [configuration, restrictedWriter, restrictedReader] of [
  ["with Web Storage", false, false],
  ["without writer Web Storage", true, false],
  ["without reader Web Storage", false, true],
]) {
  test(
    `a closing logout tab fences a pending admission and an idle screen ${configuration}`,
    { timeout: 30_000 },
    async (t) => {
      const proxy = await harness(t);
      const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
      t.after(() => browser.close());
      const context = await browser.newContext();
      context.setDefaultTimeout(5000);
      const [idle, pending, eraser] = await Promise.all(
        Array.from({ length: 3 }, () => context.newPage()),
      );
      for (const page of [idle, pending, eraser]) {
        await page.goto(proxy.url);
        await page.evaluate(async () => {
          const { createClient } = await import("/sdk/index.js");
          window.sent = 0;
          window.states = [];
          window.errors = [];
          window.scope = { account: "active-driver" };
          window.client = createClient({
            endpoint: location.origin,
            db: "db",
            module: "routes",
            async fetch() {
              window.sent++;
              return new Response(
                new ReadableStream({
                  start(out) {
                    out.enqueue(
                      new TextEncoder().encode(
                        'event: snapshot\ndata: {"id":1,"history":null,"value":["parcel"],"revision":1}\n\n',
                      ),
                    );
                  },
                }),
                { headers: { "content-type": "text/event-stream" } },
              );
            },
          });
          window.openView = () =>
            window.client.watchOffline(
              "mine",
              {},
              {
                scope: window.scope,
                version: "1",
                onState: (state) => window.states.push(state.kind),
                onError: (error, reconnecting) => window.errors.push([error.code, reconnecting]),
              },
            );
        });
      }
      await idle.evaluate(() => {
        window.openView();
      });
      await idle.waitForFunction(() => window.states.includes("confirmed"));
      await pending.evaluate((restricted) => {
        if (restricted) {
          Object.defineProperty(window, "localStorage", {
            get() {
              throw new DOMException("Web Storage unavailable", "SecurityError");
            },
          });
        }
        // Only durable evidence can stop this tab. The idle peer still receives messages.
        window.BroadcastChannel = undefined;
        window.addEventListener("storage", (e) => e.stopImmediatePropagation(), true);
        const queue = navigator.locks.request.bind(navigator.locks);
        const gate = new Promise((resolve) => {
          window.release = resolve;
        });
        navigator.locks.request = async (name, options, grant) => {
          if (options.mode === "shared") await gate;
          return queue(name, options, grant);
        };
        window.openView();
      }, restrictedReader);
      await eraser.evaluate(async (restricted) => {
        if (restricted) {
          Object.defineProperty(window, "localStorage", {
            get() {
              throw new DOMException("Web Storage unavailable", "SecurityError");
            },
          });
        }
        const { offlineStore } = await import("/sdk/offline-store.js");
        const erase = offlineStore.invalidateScope.bind(offlineStore);
        offlineStore.invalidateScope = async (...args) => {
          await erase(...args);
          window.committed = true;
          // The renderer disappears before the adapter can perform any post-commit work.
          return new Promise(() => {});
        };
        void window.client.invalidateOfflineScope(window.scope);
      }, restrictedWriter);
      await eraser.waitForFunction(() => window.committed);
      await eraser.close();
      await idle.waitForFunction(() => window.states.at(-1) === "empty");
      assert.equal(await idle.evaluate(() => window.sent), 1);
      if (restrictedWriter) {
        // Another tab observes the durable fence before the old caller gets its lock.
        await idle.evaluate(() => {
          window.states = [];
          window.openView();
        });
        await idle.waitForFunction(() => window.states.length > 0);
        assert.deepEqual(await idle.evaluate(() => [window.sent, window.states]), [1, ["empty"]]);
      }
      await pending.evaluate(() => window.release());
      await pending.waitForFunction(() => window.states.length > 0);
      assert.deepEqual(await pending.evaluate(() => [window.sent, window.states]), [0, ["empty"]]);
      assert.deepEqual(await pending.evaluate(() => window.errors), [
        ["client_offline_view_changed", false],
      ]);
      // After observing the erasure, a new admission under the current identity works.
      await pending.evaluate(() => {
        window.openView();
      });
      await pending.waitForFunction(() => window.states.at(-1) === "confirmed");
      assert.equal(await pending.evaluate(() => window.sent), 1);
    },
  );
}
