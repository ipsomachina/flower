// Only the provisioning process can assert a dispatcher principal over HTTP.
import { execFileSync } from "node:child_process";
import { hash, randomBytes } from "node:crypto";
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";

const endpoint = "http://127.0.0.1:" + (process.env.FLOWER_DEMO_SERVER_PORT || "18080");
const admin = readFileSync(".flower-demo/server/.demo-token", "utf8").trim();
for (const name of ["tasks", "routes"]) {
  execFileSync("cargo-flower", ["deploy", "--db", "demo", "--module", name, "--wasm", name + ".wasm"], {
    env: { ...process.env, FLOWER_ENDPOINT: endpoint, FLOWER_ADMIN_TOKEN: admin },
    stdio: "inherit",
  });
}

async function mutate(name, args, idempotency_key) {
  const response = await fetch(endpoint + "/v1/mutate", {
    method: "POST",
    headers: { authorization: "Bearer " + admin, "content-type": "application/json" },
    body: JSON.stringify({
      db: "demo", module: "routes", name, principal: { subject: "dispatcher" }, args, idempotency_key,
    }),
    signal: AbortSignal.timeout(15_000),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) throw new Error(name + " failed: " + (result.code ?? response.status));
}

// Keep the dispatcher credential and parcel assignment across restarts.
const dispatcher = ".flower-demo/sessions/dispatcher";
if (!existsSync(dispatcher)) {
  writeFileSync(dispatcher + ".tmp", randomBytes(32).toString("hex"), { mode: 0o600 });
  renameSync(dispatcher + ".tmp", dispatcher);
}
for (const driver of ["Alice", "Karim", "dispatcher"]) {
  const token = driver === "dispatcher" ? readFileSync(dispatcher, "utf8").trim() : "demo-driver:" + driver;
  await mutate("grant", { driver, digest: hash("sha256", token) });
}
const seeded = ".flower-demo/sessions/.seeded";
if (!existsSync(seeded)) {
  await mutate("assign", { parcel: "COLIS-001", driver: "Alice" }, "demo-routes-seed-1");
  writeFileSync(seeded, "");
}
