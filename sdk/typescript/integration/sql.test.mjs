import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { harness } from "./harness.mjs";
import { launchPlaywright } from "./matrix-playwright.mjs";

// The SQL example requires its owner to write. Only this fixture acts as a trusted gateway.
async function seed(endpoint, name, args) {
  const response = await fetch(new URL("/v1/mutate", endpoint), {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${process.env.FLOWER_SQL_FIXTURE_TOKEN}`,
    },
    body: JSON.stringify({
      db: "joins",
      module: "tasks",
      name,
      args,
      principal: { subject: "owner" },
    }),
  });
  const receipt = await response.json();
  assert.equal(receipt.ok, true, JSON.stringify(receipt));
}

test(
  "the packed client consumes JOIN policies, bounded writes and a replacement history",
  { timeout: 60_000 },
  async (t) => {
    const mounts = { "/flower": process.env.FLOWER_ENDPOINT };
    const client = await readFile(process.env.FLOWER_SQL_CLIENT);
    const proxy = await harness(t, mounts, (req, res) => {
      if (req.url !== "/sql-client.js") return false;
      res.writeHead(200, { "content-type": "text/javascript" }).end(client);
      return true;
    });
    const browser = await launchPlaywright("chrome", proxy.url);
    t.after(() => browser.close());
    const page = browser.page;
    page.setDefaultTimeout(10_000);
    await page.evaluate(async () => {
      const map = document.createElement("script");
      map.type = "importmap";
      map.textContent = JSON.stringify({ imports: { "@flower-local/browser": "/sdk/index.js" } });
      document.head.append(map);
      window.tasks = await import("/sql-client.js");
      window.subscription = window.tasks.watchTasks();
    });
    const snapshot = async (rows) => {
      await page.waitForFunction((wanted) => {
        const rows = window.tasks.snapshots.at(-1)?.value;
        return (
          rows?.length === wanted.length &&
          wanted.every(
            (row, i) =>
              Object.keys(row).length === Object.keys(rows[i]).length &&
              Object.entries(row).every(([key, value]) => rows[i][key] === value),
          )
        );
      }, rows);
      return page.evaluate(() => window.tasks.snapshots.at(-1));
    };
    const project = (shared, show_name) =>
      seed(mounts["/flower"], "put_project", {
        id: "p",
        project: { name: "Garden", owner: "owner", shared, show_name },
      });
    const original = await snapshot([]);
    await project(true, true);
    await seed(mounts["/flower"], "put_task", {
      id: "t",
      task: { title: "draft", owner: "owner", project: "p" },
    });
    const visible = [{ project_name: "Garden", task_title: "draft" }];
    await snapshot(visible);
    const read = await page.evaluate(() => window.tasks.innerTasks());
    assert.deepEqual(read.value, visible);
    assert.ok(read.readToken);
    await project(true, false);
    await snapshot([{ task_title: "draft" }]);
    await project(false, false);
    await snapshot([{ project_name: null, task_title: "draft" }]);
    assert.deepEqual((await page.evaluate(() => window.tasks.innerTasks())).value, []);

    const writes = await page.evaluate(() => window.tasks.changeProjectTasks());
    assert.equal(writes.stale.error.code, "stale_revision");
    assert.equal(writes.assignment.value, 2);
    assert.equal(writes.removed.value, 2);
    assert.equal(writes.replay.value, 2);
    assert.equal(writes.replay.duplicate, true);
    assert.equal(writes.empty.value, 0);

    // Remount two independently bootstrapped databases behind the same URL. Recovery
    // operator drills verify actual restoration; the browser handles its wire contract here.
    proxy.disconnect();
    mounts["/flower"] = process.env.FLOWER_SECONDARY_ENDPOINT;
    proxy.reconnect();
    const replacement = await snapshot([]);
    assert.equal(replacement.reset, true);
    assert.notEqual(replacement.history.incarnation, original.history.incarnation);
    const old = await page.evaluate((token) => window.tasks.innerTasks(token), read.readToken);
    assert.equal(old.error.status, 409);
    assert.equal(old.error.code, "wrong_history");
    const fresh = await page.evaluate(() => window.tasks.innerTasks());
    assert.equal(fresh.readToken.incarnation, replacement.history.incarnation);
    const confirmed = await page.evaluate(
      (token) => window.tasks.innerTasks(token),
      fresh.readToken,
    );
    assert.deepEqual(confirmed.value, []);
    await page.evaluate(() => window.subscription.cancel());
  },
);
