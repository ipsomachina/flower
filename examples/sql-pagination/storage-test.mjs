// Rebuild a ranked companion over a live unranked collection, then restore it
// from an authenticated backup with the same cursor encryption key.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import { fixtureParcel, org, provision, root } from "./node.mjs";

const dir = await mkdtemp(join(tmpdir(), "flower-rank-backup-"));
try {
  const backupDir = join(dir, "objects"),
    kek = join(dir, "kek"),
    cursorKey = join(dir, "cursors");
  await mkdir(backupDir);
  for (const path of [kek, cursorKey]) await writeFile(path, randomBytes(32), { mode: 0o600 });
  const nodeEnv = {
    FLOWER_BACKUP_DIR: backupDir,
    FLOWER_BACKUP_KEYSTORE: join(dir, "keys"),
    FLOWER_BACKUP_KEK_FILE: kek,
    FLOWER_SQL_CURSOR_KEY_FILE: cursorKey,
  };
  const n = await provision({
    ranked: false,
    initialWasm: process.env.FLOWER_UNRANKED_WASM,
    nodeEnv,
    count: 1000,
    executable: process.env.FLOWER_BASE_CLI,
  });
  try {
    const currentCli = process.env.FLOWER_TEST_CLI || resolve(root, "target/release/cargo-flower");
    const stagingCli = process.env.FLOWER_STAGING_CLI;
    if (process.env.FLOWER_BASE_CLI || stagingCli) await n.restart(undefined, stagingCli || currentCli);
    let ranked = process.env.FLOWER_RANKED_WASM;
    if (!ranked) {
      await n.operator(["build", "--locked", "-p", "pagination-parcels", "--out-dir", dir]);
      ranked = join(dir, "pagination-parcels.wasm");
    }
    const generated = join(dir, "parcels.d.ts");
    await n.operator(["contract", "typescript", "--manifest", ranked.replace(/\.wasm$/, ".manifest.json"), "--out", generated]);
    assert.equal(
      await readFile(generated, "utf8"),
      (await readFile(join(root, "examples/sql-pagination/parcels.d.ts"), "utf8")).replaceAll("\r\n", "\n"),
      "the browser contract must match the deployed guest",
    );
    const deployment = async (...args) =>
      (
        await n.operator(["deployment", "--db", "dispatch", "--module", "parcels", ...args])
      ).stdout.trim();
    const advance = (count) => deployment("advance", "--max-records", String(count));
    const reassignment = Array.from({ length: 80 }, (_, i) => fixtureParcel(1 + i, "Karim"));
    const body = {
      name: "route",
      credentials: n.tokens.Alice,
      args: { org, driver: "Alice" },
    };
    const request = { ...body, mode: "numbered", page: 36, page_size: 25 };
    const inactive = async () => {
      const { status, data } = await n.call("page", request);
      assert.equal(status, 422, JSON.stringify(data));
      assert.equal(data.code, "page_unsupported");
      assert.equal(data.rows, undefined);
      assert.equal(data.total, undefined);
    };
    const stage = (wasm) =>
      deployment("stage", "--wasm", wasm, "--manifest", wasm.replace(/\.wasm$/, ".manifest.json"));
    await stage(ranked);
    assert.match(await advance(17), /scanned=17\b/);
    if (stagingCli) {
      const cursor = await deployment("status");
      await n.restart(undefined, currentCli);
      assert.equal(await deployment("status"), cursor);
    }
    const pausedAt = await deployment("status");
    assert.match(await advance(0), /scanned=0\b/);
    assert.equal(await deployment("status"), pausedAt);
    // The durable cursor may disappear between two bounded steps.
    await n.update([{ id: reassignment[16].id, parcel: null }]);
    assert.match(await advance(1), /scanned=1\b/);
    await n.update(reassignment.slice(0, 40));
    await inactive();
    await assert.rejects(deployment("activate"), (err) => /HTTP 409 deployment/.test(err.stderr));
    const partial = await deployment("status");
    process.kill(n.pid, "SIGKILL");
    await n.restart();
    assert.equal(await deployment("status"), partial);
    await inactive();
    const [resumed] = await Promise.all([advance(61), n.update(reassignment.slice(40))]);
    let progress = resumed;
    let scanned = 18;
    for (;;) {
      const match = /scanned=(\d+)/.exec(progress);
      assert.ok(match, progress);
      scanned += Number(match[1]);
      assert.ok(scanned <= 1000, "resumed backfill revisited durable work");
      if (/ready=true/.test(progress)) break;
      assert.ok(Number(match[1]) > 0, "backfill must make progress");
      progress = await advance(83);
    }
    assert.equal(scanned, 1000);
    await inactive();
    await deployment("activate");
    const window = async () => {
      const { status, data } = await n.call("page", request);
      assert.equal(status, 200, JSON.stringify(data));
      const sql = await n.call("query", { ...body, name: "reference" });
      assert.deepEqual(data.rows, sql.data.value.slice(875, 900));
      assert.equal(data.total, 920);
      return data;
    };
    const original = await window();
    const sequential = { ...body, mode: "export", page_size: 25 };
    const first = await n.call("page", sequential);
    assert.ok(first.data.cursor);
    await n.restart();
    const replay = await n.call("page", {
      ...sequential,
      cursor: first.data.cursor,
    });
    assert.equal(replay.status, 200, JSON.stringify(replay.data));
    assert.deepEqual((await window()).rows, original.rows);
    // The change journal is process-local. A foreign account write plus a
    // restart removes any contiguous journal proof for the old export.
    await n.grant(randomBytes(32).toString("hex"), "Other", "south");
    await n.restart();
    const gap = await n.call("page", { ...sequential, cursor: first.data.cursor });
    assert.equal(gap.data.code, "cursor_restart");
    assert.equal(gap.data.rows, undefined);
    const atCut = await n.call("page", sequential);
    assert.ok(atCut.data.cursor);
    await n.operator(["backup"]);
    await n.restart((data) => n.operator(["backup", "restore", "--dir", data]));
    const recovered = await window();
    assert.notEqual(recovered.history.incarnation, original.history.incarnation);
    assert.deepEqual(recovered.rows, original.rows);
    const stale = await n.call("page", {
      ...sequential,
      cursor: atCut.data.cursor,
    });
    assert.equal(stale.data.code, "cursor_restart");
    const beforeRetirement = await n.call("page", sequential);
    assert.ok(beforeRetirement.data.cursor);
    assert.match(await stage(n.wasm), /ready=true/);
    await deployment("activate");
    await inactive();
    assert.match(await deployment("collect", "--max-keys", "1"), /collected=1\b/);

    // Reuse the retired companion name while its old tree is only partly
    // collected, then cancel a partially rebuilt tree and reuse it again.
    const early = fixtureParcel(1000);
    early.parcel.priority = 0;
    await n.update([early]);
    await stage(ranked);
    assert.match(await advance(7), /scanned=7\b/);
    await deployment("cancel");
    await inactive();
    const removed = fixtureParcel(970);
    await n.update([{ id: removed.id, parcel: null }, fixtureParcel(1200)]);
    await n.restart();
    await stage(ranked);
    let ready = false;
    for (let step = 0; step < 20 && !ready; step++) {
      ready = /ready=true/.test(await advance(83));
    }
    assert.ok(ready, "rebuilt rank becomes ready");
    await deployment("activate");
    const rebuilt = await window();
    assert.notDeepEqual(rebuilt.rows, original.rows);
    const obsolete = await n.call("page", {
      ...sequential,
      cursor: beforeRetirement.data.cursor,
    });
    assert.equal(obsolete.data.code, "cursor_restart");
    assert.equal(obsolete.data.rows, undefined);
    console.log(
      "Verified interrupted live backfill, durable resume, activation, backup restoration, retired rank reuse and obsolete-cursor refusal.",
    );
  } finally {
    await n.close();
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
