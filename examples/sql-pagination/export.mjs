// Run the native exporter against an isolated, seeded inventory.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { resolve } from "node:path";
import { org, provision, root } from "./node.mjs";

const destination = process.argv[2];
if (!destination)
  throw new Error(
    "Usage: node examples/sql-pagination/export.mjs OUTPUT.ndjson",
  );
const n = await provision();
try {
  const env = {
    ...process.env,
    FLOWER_ENDPOINT: n.endpoint,
    FLOWER_DB: "dispatch",
    FLOWER_MODULE: "parcels",
    FLOWER_QUERY: "route",
    FLOWER_ARGS: JSON.stringify({ org, driver: "Alice" }),
    FLOWER_CREDENTIALS: JSON.stringify(n.tokens.Alice),
    FLOWER_PAGE_SIZE: "25",
  };
  const binary = process.env.FLOWER_TEST_EXPORTER;
  const output = resolve(destination);
  const child = spawn(
    binary || "cargo",
    binary
      ? [output]
      : ["run", "--locked", "--release", "-p", "flower-client", "--example", "inventory_export", "--", output],
    { cwd: root, env, stdio: "inherit" },
  );
  const interrupt = () => child.kill("SIGINT");
  process.once("SIGINT", interrupt);
  process.once("SIGTERM", interrupt);
  try {
    const [code, signal] = await once(child, "exit");
    if (code || signal) process.exitCode = code || 1;
  } finally {
    process.off("SIGINT", interrupt);
    process.off("SIGTERM", interrupt);
  }
} finally {
  await n.close();
}
