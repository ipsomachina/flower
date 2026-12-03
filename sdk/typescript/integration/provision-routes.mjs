// Only the provisioning process can assert a dispatcher principal. Tests get
// independent, random credentials that authorize calls to the test guest.
import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";

const tokens = {};
for (const [label, driver] of [
  ["actionAlice", "Alice"],
  ["actionRenewed", "Alice"],
  ["alice", "Alice"],
  ["aliceRenewed", "Alice"],
  ["karim", "Karim"],
  ["tabAlice", "tab-alice"],
  ["tabKarim", "tab-karim"],
  ["reauthenticated", "first-driver"],
  ["outage", "outage-driver"],
  ["dispatcher", "dispatcher"],
  ["mounts", "mount-driver"],
]) {
  const token = randomUUID();
  // Only the mounted-deployment test needs the same accounts on both nodes.
  const endpoints = [process.env.FLOWER_ENDPOINT];
  if (
    process.env.FLOWER_SECONDARY_ENDPOINT &&
    ["mounts", "dispatcher", "actionAlice", "actionRenewed"].includes(label)
  )
    endpoints.push(process.env.FLOWER_SECONDARY_ENDPOINT);
  for (const endpoint of endpoints) {
    const response = await fetch(new URL("/v1/mutate", endpoint), {
      method: "POST",
      headers: {
        authorization: `Bearer ${process.env.FLOWER_ADMIN_TOKEN}`,
        "content-type": "application/json",
      },
      signal: AbortSignal.timeout(10_000),
      body: JSON.stringify({
        db: "sdk",
        module: "routes",
        name: "grant",
        principal: { subject: "dispatcher" },
        args: { digest: hash("sha256", token), driver },
        idempotency_key: randomUUID(),
      }),
    });
    const result = await response.json();
    assert.equal(result.ok, true, `grant ${label}: ${response.status} ${result.code}`);
  }
  tokens[label] = token;
}
process.stdout.write(JSON.stringify(tokens));
