import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const sdk = fileURLToPath(new URL("../", import.meta.url));
const consumer = mkdtempSync(join(tmpdir(), "flower-sdk-consumer-"));
function runNpm(args, cwd = consumer) {
  const cli = process.env.npm_execpath;
  if (cli) run(process.execPath, [cli, ...args], cwd);
  else run("npm", args, cwd);
}
function run(cmd, args, cwd = consumer) {
  execFileSync(cmd, args, { cwd, stdio: "inherit" });
}

try {
  runNpm(["pack", "--pack-destination", consumer], sdk);
  writeFileSync(join(consumer, "package.json"), JSON.stringify({ private: true, type: "module" }));
  runNpm([
    "install",
    "--offline",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    join(
      consumer,
      readdirSync(consumer).find((name) => name.endsWith(".tgz")),
    ),
  ]);
  for (const file of ["example.ts", "types.ts", "goblin-pizza.ts", "provider.ts"]) {
    copyFileSync(join(sdk, "test", file), join(consumer, file));
  }
  // Check the published declarations with both the oldest supported compiler
  // and the development compiler, using common ESM consumer resolutions.
  for (const compiler of ["typescript-minimum", "typescript"]) {
    for (const resolution of ["nodenext", "bundler"]) {
      run(process.execPath, [
        join(sdk, "node_modules", compiler, "bin/tsc"),
        "--strict",
        "--declaration",
        "--exactOptionalPropertyTypes",
        "--target",
        "es2022",
        "--module",
        resolution === "bundler" ? "esnext" : "nodenext",
        "--moduleResolution",
        resolution,
        "--outDir",
        resolution,
        "example.ts",
        "types.ts",
      ]);
    }
  }
  run(process.execPath, [
    "--input-type=module",
    "-e",
    'import {kitchen} from "./nodenext/example.js"; import {createClient} from "@flower-local/browser"; if (typeof kitchen("http://localhost", () => "user").query !== "function" || typeof createClient !== "function") throw new Error("Missing package export");',
  ]);
  console.log("Packed ESM import, example and strict consumer types passed.");
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
