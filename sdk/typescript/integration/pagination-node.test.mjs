// SQLite stores the test's committed versions so a coalesced frame can be
// checked at its own revision, even if another mutation has already finished.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { promisify } from "node:util";
import { chromium } from "playwright-core";
import { fixtureParcel, org, provision, root } from "../../../examples/sql-pagination/node.mjs";
import { serve } from "../../../examples/sql-pagination/serve.mjs";
import { createClient } from "../dist/index.js";

class Oracle {
  db = new DatabaseSync(":memory:");
  constructor() {
    this.db.exec(
      "CREATE TABLE history(id TEXT, org TEXT, driver TEXT, priority INTEGER, label TEXT, start INTEGER, stop INTEGER)",
    );
  }
  write(revision, changes) {
    for (const { id, parcel: p } of changes) {
      this.db.prepare("UPDATE history SET stop=? WHERE id=? AND stop IS NULL").run(revision, id);
      if (p)
        this.db
          .prepare("INSERT INTO history VALUES(?,?,?,?,?,?,NULL)")
          .run(id, p.org, p.driver, p.priority, p.label, revision);
    }
  }
  rows(driver, revision, order = "priority ASC, id ASC", limit = 10000) {
    return this.db
      .prepare(`SELECT id,priority,label FROM history WHERE org=? AND driver=?
      AND start<=? AND (stop IS NULL OR stop>?) ORDER BY ${order} LIMIT ?`)
      .all(org, driver, revision, revision, limit)
      .map((r) => ({ ...r }));
  }
}
function verify(screen, expected) {
  const size = 25;
  const pages = Math.ceil(expected.length / size);
  assert.equal(screen.pages, pages);
  assert.equal(screen.total, expected.length);
  assert.ok(screen.page >= 1 && screen.page <= Math.max(1, pages));
  assert.equal(screen.previous, screen.page > 1);
  assert.equal(screen.next, screen.page < pages);
  assert.deepEqual(screen.rows, expected.slice((screen.page - 1) * size, screen.page * size));
}

// A TCP fault at the read-only example gateway keeps the document and its
// subscription alive. Writes still go directly to the real node.
async function faultyRelay(endpoint) {
  let offline = false;
  const server = createServer((req, res) => {
    if (offline) {
      res.destroy();
      return;
    }
    const up = request(
      new URL(req.url, endpoint),
      { method: req.method, headers: { "content-type": "application/json" } },
      (r) => {
        res.writeHead(r.statusCode, r.headers);
        res.flushHeaders();
        r.on("error", () => res.destroy());
        r.pipe(res);
      },
    );
    res.on("close", () => up.destroy());
    up.on("error", () => res.destroy());
    req.pipe(up);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    endpoint: `http://127.0.0.1:${server.address().port}`,
    offline(value) {
      offline = value;
      if (value) server.closeAllConnections();
    },
    close() {
      server.closeAllConnections();
      return new Promise((ok) => server.close(ok));
    },
  };
}

test(
  "deployed SQL order, live navigation and validated export",
  { timeout: 240_000 },
  async (t) => {
    const n = await provision();
    t.after(n.close);
    const oracle = new Oracle();
    t.after(() => oracle.db.close());
    oracle.write(
      0,
      Array.from({ length: 201 }, (_, i) => fixtureParcel(i + 1)),
    );
    const write = async (changes) => {
      const { revision } = await n.update(changes);
      oracle.write(revision, changes);
      return revision;
    };
    const relay = await faultyRelay(n.endpoint);
    t.after(relay.close);
    const proxy = await serve(relay.endpoint);
    t.after(proxy.close);
    const viaGateway = await fetch(new URL("/flower/v1/page", proxy.url), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        db: "dispatch",
        module: "parcels",
        name: "route",
        args: { org, driver: "Alice" },
        credentials: n.tokens.Alice,
        mode: "numbered",
        page: 1,
        page_size: 25,
      }),
    });
    assert.equal(viaGateway.headers.get("cache-control"), "no-store");
    assert.equal(viaGateway.headers.get("x-flower-protocol-version"), "1");
    assert.equal((await viaGateway.json()).total, 201);
    const browser = await chromium.launch({
      executablePath: process.env.CHROME_BIN || undefined,
      headless: true,
      ignoreDefaultArgs: ["--disable-back-forward-cache"],
    });
    t.after(() => browser.close());
    const pageErrors = [];
    async function screen(driver) {
      const tab = await browser.newPage();
      tab.setDefaultTimeout(15000);
      await tab.addInitScript(() => {
        window.framesSeen = [];
        window.addEventListener("flower-page-applied", ({ detail }) => {
          const el = (id) => document.getElementById(id);
          window.framesSeen.push({
            ...detail,
            pages: Number(el("pages").textContent),
            next: !el("next").disabled,
            previous: !el("previous").disabled,
            rows: [...el("rows").rows].map((row) => {
              const [id, priority, label] = [...row.cells].map((cell) => cell.textContent);
              return { id, priority: Number(priority), label };
            }),
          });
        });
      });
      tab.on("pageerror", (err) => pageErrors.push(err.message));
      await tab.goto(proxy.url);
      await tab.locator("#driver").fill(driver);
      await tab.locator("#credential").fill(n.tokens[driver]);
      await tab.locator("#connect").click();
      return tab;
    }
    const alice = await screen("Alice");
    const karim = await screen("Karim");
    const until = async (tab, page, total, revision = 0) => {
      await tab.waitForFunction(
        ([page, total, rev]) => {
          const s = window.framesSeen.at(-1);
          return s?.page === page && s?.total === total && Number(s.revision) >= rev;
        },
        [page, total, revision],
      );
    };
    await until(alice, 1, 201);
    await until(karim, 1, 0);
    await alice.locator("#page").fill("9");
    await alice.locator("#go").click();
    await until(alice, 9, 201);
    let rev = await write([fixtureParcel(201, "Karim")]);
    await until(alice, 8, 200, rev);
    await until(karim, 1, 1, rev);
    const previousRows = await alice.evaluateHandle(
      () =>
        new Map(
          [...document.querySelector("#rows").rows].map((row) => [row.cells[0].textContent, row]),
        ),
    );
    const retainedRows = () =>
      alice.evaluate(
        (before) =>
          [...document.querySelector("#rows").rows].filter(
            (row) => before.get(row.cells[0].textContent) === row,
          ).length,
        previousRows,
      );
    rev = await write([fixtureParcel(300)]);
    await until(alice, 8, 201, rev); // total only; clamped target stays at eight
    assert.equal(await retainedRows(), 25, "a total change preserves the visible rows");
    const head = fixtureParcel(300);
    head.parcel.priority = 0;
    rev = await write([head]);
    await until(alice, 8, 201, rev); // a whole window shifts, without a write to its rows
    assert.equal(await retainedRows(), 24, "rows keep their identity when the window shifts");
    await previousRows.dispose();
    // Navigate away with a live SSE request. The pagehide observer runs after
    // the application's and records exactly what Chrome puts in its cache.
    await alice.evaluate(() => {
      window.addEventListener(
        "pagehide",
        (event) => {
          window.frozenPage = [
            event.persisted,
            document.querySelector("#rows").rows.length,
            document.querySelector("#total").textContent,
          ];
        },
        { once: true },
      );
    });
    await alice.goto(new URL("/?away=1", proxy.url).href, { waitUntil: "commit" });
    const edit = fixtureParcel(190);
    edit.parcel.label = "Fragile";
    rev = await write([edit]);
    await alice.goBack({ waitUntil: "commit" });
    await until(alice, 8, 201, rev);
    assert.deepEqual(await alice.evaluate(() => window.frozenPage), [true, 0, "—"]);
    const size = alice.locator("#size");
    await size.fill("");
    await size.blur();
    await alice.locator("#connect").click();
    assert.equal(await size.evaluate((input) => input.validity.valueMissing), true);
    // An unfinished resize must not block a jump in the currently shown size.
    await alice.locator("#page").fill("3");
    await alice.locator("#go").click();
    await until(alice, 3, 201, rev);
    await size.fill("25");
    await size.blur();
    await until(alice, 1, 201, rev);
    await alice.locator("#page").fill("8");
    await alice.locator("#go").click();
    await until(alice, 8, 201, rev);
    const before = await alice.evaluate(() => window.framesSeen.length);
    for (let i = 0; i < 6; i++) await write([fixtureParcel(500 + i, "Alice", "south")]);
    // One final relevant change after a burst. The unchanged tenant did not emit any frames.
    edit.parcel.label = "Final label";
    rev = await write([edit]);
    await until(alice, 8, 201, rev);
    assert.equal(await alice.evaluate(() => window.framesSeen.length), before + 1);
    // Interrupt a real stream and commit while the browser is offline.
    relay.offline(true);
    await alice.waitForFunction(() =>
      ["Offline", "Synchronizing"].includes(document.querySelector("#status").textContent),
    );
    await write([fixtureParcel(180, "Karim")]);
    rev = await write([fixtureParcel(202)]);
    relay.offline(false);
    await until(alice, 8, 201, rev);
    const clientFor = (credentials) =>
      createClient({
        endpoint: n.endpoint,
        db: "dispatch",
        module: "parcels",
        credentials: () => credentials,
      });
    const route = clientFor(n.tokens.Alice);
    const args = { org, driver: "Alice" };
    const after = (mode, pageSize, cursor) =>
      route.cursorPage("route", args, { mode, pageSize, ...(cursor && { cursor }) });
    function value(result) {
      assert.ok(result.ok, JSON.stringify(result.error));
      return result.value;
    }
    // SQL engine and independent SQLite both see precisely the fixture's committed rows.
    const got = await n.call("query", { name: "reference", credentials: n.tokens.Alice, args });
    assert.deepEqual(got.data.value, oracle.rows("Alice", rev));
    const reverse = value(await route.numberedPage("reverse", args, { page: 2, pageSize: 25 }));
    assert.deepEqual(
      reverse.rows,
      oracle.rows("Alice", rev, "priority DESC, id DESC", 50).slice(25),
    );
    assert.equal(reverse.total, 50);
    const mixed = value(await route.numberedPage("mixed", args, { page: 2, pageSize: 25 }));
    assert.deepEqual(mixed.rows, oracle.rows("Alice", rev, "priority DESC, id ASC", 50).slice(25));
    assert.equal(mixed.total, 50);
    for (const [name, order] of [
      ["mixed", "priority DESC, id ASC"],
      ["reverse", "priority DESC, id DESC"],
    ]) {
      const rows = [];
      let cursor;
      do {
        const part = value(
          await route.cursorPage(name, args, { mode: "export", pageSize: 2, cursor }),
        );
        rows.push(...part.rows);
        cursor = part.cursor;
      } while (cursor);
      assert.deepEqual(rows, oracle.rows("Alice", rev, order, 50));
    }

    const tied = ["Z", "a", "aa", "a\0", "a\0b", "é", "𐌰"].map((id) => ({
      id,
      parcel: { org, driver: "Alice", priority: 0, label: id },
    }));
    rev = await write(tied);
    const open = value(await after("export", 13));
    const result = [...open.rows];
    let page = open;
    while (!page.done) {
      const next = value(await after("export", 13, page.cursor));
      const replay = value(await after("export", 13, page.cursor));
      assert.deepEqual(next.rows, replay.rows);
      assert.equal(next.done, replay.done);
      result.push(...next.rows);
      page = next;
    }
    assert.deepEqual(result, oracle.rows("Alice", Number(open.revision)));
    // Moving past the old key can repeat or omit a moved row.
    const first = value(await after("moving", 13));
    const atOpen = oracle.rows("Alice", rev);
    const firstId = first.rows[0].id;
    const lastId = atOpen.at(-1).id;
    rev = await write([
      { id: firstId, parcel: { org, driver: "Alice", priority: 9999, label: "moved back" } },
      { id: lastId, parcel: { org, driver: "Alice", priority: 0, label: "moved ahead" } },
    ]);
    let moving = first;
    const later = [];
    while (!moving.done) {
      moving = value(await after("moving", 13, moving.cursor));
      later.push(...moving.rows);
    }
    assert.ok(later.some((r) => r.id === firstId));
    assert.ok(!later.some((r) => r.id === lastId));
    const invalid = await after("export", 13, open.cursor);
    assert.ok(!invalid.ok);
    assert.equal(invalid.error.code, "cursor_restart");
    const denied = await clientFor(n.tokens.South).numberedPage("route", args, {
      page: 1,
      pageSize: 25,
    });
    assert.ok(!denied.ok);
    await n.grant(n.tokens.Alice, null);
    await alice.waitForFunction(
      () => document.querySelector("#status").textContent === "Access lost",
    );
    assert.equal(await alice.locator("#rows tr").count(), 0);
    assert.equal(await alice.locator("#total").textContent(), "—");
    const lost = await after("export", 13, open.cursor);
    assert.ok(!lost.ok);
    await n.grant(n.tokens.Alice, "Alice");
    // Exercise the public native streaming/checkpoint implementation on this same node.
    const tmp = await mkdtemp(join(tmpdir(), "flower-export-check-"));
    t.after(() => rm(tmp, { force: true, recursive: true }));
    const output = join(tmp, "inventory.ndjson");
    await promisify(execFile)(
      process.env.FLOWER_TEST_EXPORTER || join(root, "target/release/examples/inventory_export"),
      [output],
      {
        env: {
          ...process.env,
          FLOWER_ENDPOINT: n.endpoint,
          FLOWER_DB: "dispatch",
          FLOWER_MODULE: "parcels",
          FLOWER_QUERY: "route",
          FLOWER_ARGS: JSON.stringify(args),
          FLOWER_CREDENTIALS: JSON.stringify(n.tokens.Alice),
          FLOWER_PAGE_SIZE: "13",
        },
        timeout: 30000,
      },
    );
    const published = (await readFile(output, "utf8"))
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line));
    assert.deepEqual(published, oracle.rows("Alice", rev));
    // Simulate an autofill change between persisted lifecycle events.
    const transition = (tab, name) =>
      tab.evaluate(
        (name) => window.dispatchEvent(new PageTransitionEvent(name, { persisted: true })),
        name,
      );
    await transition(karim, "pagehide");
    await karim.evaluate(() => {
      document.querySelector("#credential").value = "";
    });
    await transition(karim, "pageshow");
    assert.equal(await karim.locator("#status").textContent(), "Closed");
    assert.equal(await karim.locator("#rows tr").count(), 0);
    assert.equal(await karim.locator("#total").textContent(), "—");
    assert.deepEqual(pageErrors, []);
    for (const [tab, driver] of [
      [alice, "Alice"],
      [karim, "Karim"],
    ]) {
      for (const frame of await tab.evaluate(() => window.framesSeen))
        verify(frame, oracle.rows(driver, Number(frame.revision)));
    }
  },
);
