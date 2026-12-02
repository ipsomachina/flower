// Bootstrap the authenticated kitchen as a trusted gateway. Only the resulting
// tenant credential is passed to the SDK tests.
import assert from "node:assert/strict";
import { generateKeyPairSync, randomUUID, sign } from "node:crypto";

const { privateKey, publicKey } = generateKeyPairSync("ed25519");
const response = await fetch(new URL("/v1/mutate", process.env.FLOWER_ENDPOINT), {
  method: "POST",
  headers: {
    authorization: `Bearer ${process.env.FLOWER_ADMIN_TOKEN}`,
    "content-type": "application/json",
  },
  signal: AbortSignal.timeout(15_000),
  body: JSON.stringify({
    db: "sdk",
    module: "pizza",
    name: "pizza.setup",
    args: {
      tenants: ["garden"],
      storesPerTenant: 1,
      stockPerShop: 100,
      bakeMs: 1000,
      authKey: publicKey.export({ type: "spki", format: "der" }).toString("hex"),
    },
    principal: { subject: "setup", claims: { role: "admin" } },
    idempotency_key: randomUUID(),
  }),
});
const setup = await response.json();
assert.equal(setup.ok, true, JSON.stringify(setup));

const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
const iat = Math.floor(Date.now() / 1000);
const claims = {
  sub: "tester",
  tenant: "garden",
  iss: "goblin-pizza",
  aud: "goblin-pizza",
  iat,
  exp: iat + 3600,
};
const input = `${encode({ alg: "EdDSA", typ: "JWT" })}.${encode(claims)}`;
process.stdout.write(
  `${input}.${sign(null, Buffer.from(input), privateKey).toString("base64url")}`,
);
