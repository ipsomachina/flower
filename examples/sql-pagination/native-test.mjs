// Run the native SDK over TCP against the same deployed SQL guest as the browser.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { fixtureParcel, provision, root } from "./node.mjs";

const node = await provision();
let child;
try {
  const binary = process.env.FLOWER_TEST_NATIVE;
  const flags = ["--ignored", "--nocapture", "--test-threads=1"];
  child = spawn(
    binary ?? "cargo",
    binary
      ? flags
      : [
          "test",
          "--locked",
          "-p",
          "flower-client",
          "--test",
          "sql_pagination_node",
          "--",
          ...flags,
        ],
    {
      cwd: root,
      stdio: ["pipe", "pipe", "inherit"],
      env: {
        ...process.env,
        FLOWER_ENDPOINT: node.endpoint,
        FLOWER_ALICE: node.tokens.Alice,
      },
    },
  );
  const exit = once(child, "exit");
  const steps = [];
  for await (const line of createInterface({ input: child.stdout })) {
    console.log(line);
    const match = /FLOWER_STAGE (move|grow|revoke)$/.exec(line);
    if (!match) continue;
    steps.push(match[1]);
    const receipt =
      match[1] === "move"
        ? await node.update([fixtureParcel(201, "Karim")])
        : match[1] === "grow"
          ? await node.update([fixtureParcel(501)])
          : await node.grant(node.tokens.Alice, null);
    child.stdin.write(receipt.revision + "\n");
  }
  const [status] = await exit;
  assert.equal(status, 0, "native pagination conformance");
  assert.deepEqual(steps, ["move", "grow", "revoke"]);
} finally {
  child?.kill();
  await node.close();
}
