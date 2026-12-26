import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { text } from "node:stream/consumers";
import test from "node:test";
import { call, expireReceipts, routes, tokens } from "./action-harness.mjs";
import { harness } from "./harness.mjs";
import { launchPlaywright } from "./matrix-playwright.mjs";
import { openMobileSafari, openSafari } from "./safari-matrix.mjs";

const html =
  '<!doctype html><meta name="viewport" content="width=device-width, initial-scale=1"><title>Flower action check</title><main></main><script type="module" src="/matrix/page.mjs"></script>';
const script = await readFile(new URL("./matrix-page.mjs", import.meta.url));
const dispatch = routes();

function experiment(scenario) {
  const events = new Map();
  const failure = Promise.withResolvers();
  void failure.promise.catch(() => {});
  function event(name) {
    if (!events.has(name)) events.set(name, Promise.withResolvers());
    return events.get(name);
  }
  return {
    run: randomUUID(),
    scenario,
    parcel: randomUUID(),
    id: undefined,
    go: Promise.withResolvers(),
    report({ phase, slot, event: type, data }) {
      if (type === "error") failure.reject(new Error(`${phase}/${slot}: ${data.message}`));
      else event(`${phase}/${slot}/${type}`).resolve(data);
    },
    async wait(phase, slot = "A", type = "done") {
      const key = `${phase}/${slot}/${type}`;
      let timer;
      try {
        return await Promise.race([
          event(key).promise,
          failure.promise,
          new Promise((_, reject) => {
            timer = setTimeout(
              () => reject(new Error(`No browser report for ${scenario}/${key}`)),
              45_000,
            );
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    },
  };
}

const drivers = { safari: openSafari, "safari-ios": openMobileSafari };
for (const target of (process.env.FLOWER_MATRIX_TARGETS ?? "chrome,firefox")
  .split(",")
  .map((s) => s.trim())) {
  test(`installed offline queue on ${target}`, { timeout: 600_000 }, async (t) => {
    let state, driver;
    const proxy = await harness(t, undefined, async (req, res) => {
      const url = new URL(req.url, "http://loopback");
      if (process.env.FLOWER_MATRIX_TRACE)
        console.log(target, req.method, url.pathname, url.searchParams.get("phase") ?? "");
      if (url.pathname !== "/matrix" && !url.pathname.startsWith("/matrix/")) return false;
      res.setHeader("cache-control", "no-store");
      if (url.pathname === "/matrix/page.mjs") {
        res.writeHead(200, { "content-type": "text/javascript" }).end(script);
        return true;
      }
      if (!state || url.searchParams.get("run") !== state.run) {
        res.writeHead(404).end();
        return true;
      }
      const current = state;
      switch (url.pathname) {
        case "/matrix":
          res.writeHead(200, { "content-type": "text/html; charset=utf-8" }).end(html);
          break;
        case "/matrix/config":
          res.writeHead(200, { "content-type": "application/json" }).end(
            JSON.stringify({
              scenario: current.scenario,
              id: current.id,
              parcel: current.parcel,
              credential: current.id ? tokens.actionRenewed : tokens.actionAlice,
            }),
          );
          break;
        case "/matrix/go":
          await current.go.promise;
          res.writeHead(204).end();
          break;
        case "/matrix/report":
          if (req.method !== "POST") {
            res.writeHead(405).end();
            break;
          }
          try {
            const message = JSON.parse(await text(req));
            if (process.env.FLOWER_MATRIX_TRACE)
              console.log(target, current.scenario, message.phase, message.slot, message.event);
            if (message.phase === "record" && message.event === "disconnect") proxy.offline(true);
            current.report(message);
            res.writeHead(204).end();
          } catch {
            res.writeHead(400).end();
          }
          break;
        default:
          res.writeHead(404).end();
      }
      return true;
    });
    try {
      for (const scenario of ["reassigned", "lost", "expired"]) {
        state = experiment(scenario);
        const { run, parcel } = state;
        const url = (phase, slot = "A") =>
          `${proxy.url}/matrix?run=${run}&phase=${phase}&slot=${slot}`;
        const assign = (driver) => call(dispatch, "mutate", "assign", { parcel, driver });
        const count = () => call(dispatch, "query", "delivery_count", { parcel, driver: "Alice" });
        await assign("Alice");
        proxy.offline(false);
        const start = proxy.mutationCount,
          duplicates = proxy.duplicateCount;
        if (driver) await driver.reopen(url("record"));
        else
          driver = await (Object.hasOwn(drivers, target)
            ? drivers[target](url("record"))
            : launchPlaywright(target, url("record")));
        const record = await state.wait("record");
        state.id = record.id;
        assert.ok(record.intent);
        assert.equal(record.certainty, "never-sent");
        if (scenario === "reassigned")
          t.diagnostic(
            `${target} browser: ${record.ua}; viewport=${record.viewport}; touch=${record.touchPoints}`,
          );
        if (scenario === "reassigned") await assign("Karim");
        const lost =
          scenario === "reassigned"
            ? undefined
            : proxy.dropNextMutation(tokens.actionRenewed).then((receipt) => {
                proxy.offline(true);
                return receipt;
              });
        if (lost) void lost.catch(() => {});
        proxy.offline(false);
        await driver.reopen(url("send"));
        const sent = await state.wait("send");
        assert.match(sent.key, /^f1:/);
        if (!lost) {
          assert.deepEqual(
            [sent.status, sent.reason, sent.certainty],
            ["rejected", "PARCEL_REASSIGNED", "decided"],
          );
          assert.equal(await count(), 0);
          assert.equal(proxy.mutationCount - start, 1);
          t.diagnostic(`${target} reassigned: visible PARCEL_REASSIGNED, posts=1, effects=0`);
          continue;
        }
        const original = await lost;
        assert.equal(original.matched, true);
        assert.equal(original.reply.ok, true);
        assert.equal(original.reply.duplicate, false);
        assert.deepEqual(original.reply.value, { parcel, intent: record.intent, driver: "Alice" });
        assert.equal(sent.key, original.key);
        assert.equal(sent.certainty, "unknown");
        assert.equal(await count(), 1);
        // A second execution would increment the independent counter again.
        await assign("Alice");
        if (scenario === "expired") await expireReceipts();
        await driver.reopen(url("recover"));
        await state.wait("recover", "A", "ready");
        await driver.openTab(url("recover", "B"));
        await state.wait("recover", "B", "ready");
        proxy.offline(false);
        state.go.resolve();
        const [a, b] = await Promise.all([state.wait("recover", "A"), state.wait("recover", "B")]);
        assert.deepEqual(a, b);
        assert.equal(a.key, original.key);
        if (scenario === "expired") {
          assert.deepEqual(
            [a.status, a.certainty, a.reason],
            ["verify", "unknown", "epoch_retired"],
          );
          await driver.reopen(url("inspect"));
          const reopened = await state.wait("inspect");
          assert.deepEqual(
            [reopened.status, reopened.reason, reopened.key],
            ["verify", "epoch_retired", a.key],
          );
        } else {
          assert.deepEqual([a.status, a.certainty, a.duplicate], ["confirmed", "decided", true]);
        }
        assert.equal(await count(), 1);
        assert.equal(proxy.duplicateCount - duplicates, Number(scenario === "lost"));
        assert.equal(proxy.mutationCount - start, 2);
        t.diagnostic(
          `${target} ${scenario}: two tabs, ${a.status}/${a.reason}, posts=2, duplicates=${proxy.duplicateCount - duplicates}, effects=1`,
        );
      }
    } finally {
      state?.go.resolve();
      await driver?.close();
    }
  });
}
