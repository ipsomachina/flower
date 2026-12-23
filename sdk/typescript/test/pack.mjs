import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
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
  for (const file of [
    "example.ts",
    "projection-types.ts",
    "types.ts",
    "actions-types.ts",
    "routes.ts",
    "goblin-pizza.ts",
    "provider.ts",
  ]) {
    copyFileSync(join(sdk, "test", file), join(consumer, file));
  }
  // Compile the actual example shipped in the README, with its host UI bindings.
  const readme = readFileSync(
    join(consumer, "node_modules/@flower-local/browser/README.md"),
    "utf8",
  );
  const onlineExamples = [
    ...readme.split("## Watch a query")[0].matchAll(/```ts\n([\s\S]*?)\n```/g),
  ];
  if (onlineExamples.length !== 2)
    throw new Error("Missing packaged client or causal query example");
  writeFileSync(
    join(consumer, "online-example.ts"),
    ["declare function userToken(): string;", ...onlineExamples.map((match) => match[1])].join(
      "\n",
    ),
  );
  const section = readme
    .replaceAll("\r\n", "\n")
    .split("## Keep a personal view offline\n")[1]
    ?.split("\n## ")[0];
  const example = section?.match(/```ts\n([\s\S]*?)\n```/)?.[1];
  if (!example) throw new Error("Missing offline TypeScript example in the packed README");
  writeFileSync(
    join(consumer, "offline-example.ts"),
    [
      'import type { kitchen } from "./example.js";',
      "declare const app: ReturnType<typeof kitchen>;",
      "declare const session: {localAccountId: string; localOrganizationId: string; tenant: string};",
      "declare const panel: HTMLElement, storageNotice: HTMLElement;",
      example,
    ].join("\n"),
  );
  const modelSection = readme
    .split("## Query saved data with a Rust model\n")[1]
    ?.split("\n## ")[0];
  const modelExample = modelSection?.match(/```ts\n([\s\S]*?)\n```/)?.[1];
  if (!modelExample) throw new Error("Missing packaged offline model example");
  writeFileSync(join(consumer, "model-example.ts"), modelExample);
  const projection = readme
    .split("## Resume a declared projection\n")[1]
    ?.match(/```ts\n([\s\S]*?)\n```/)?.[1];
  if (!projection) throw new Error("Missing packaged projection example");
  writeFileSync(join(consumer, "projection-example.ts"), projection);
  const actionsSection = readme.split("## Record a mutation offline\n")[1]?.split("\n## ")[0];
  const snippets = [...(actionsSection ?? "").matchAll(/```ts\n([\s\S]*?)\n```/g)].map(
    (match) => match[1],
  );
  if (snippets.length < 3) throw new Error("Missing packaged action examples");
  writeFileSync(
    join(consumer, "queue-examples.ts"),
    [
      'import type { FlowerClient } from "@flower-local/browser";',
      'import type { Queries } from "./routes.js";',
      "declare const app: FlowerClient<Queries,Mutations>;",
      'declare function showDelivery(value:Mutations["mark_delivered"]["result"]):void;',
      "declare function showReason(text:string):void;",
      "declare function showPending(text:string):void;",
      ...snippets,
    ].join("\n"),
  );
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
        "online-example.ts",
        "offline-example.ts",
        "model-example.ts",
        "projection-example.ts",
        "projection-types.ts",
        "queue-examples.ts",
        "actions-types.ts",
      ]);
    }
  }
  run(process.execPath, [
    "--input-type=module",
    "-e",
    [
      'import { watchProjection } from "@flower-local/browser/projections";',
      'if (typeof watchProjection !== "function") throw new Error("Missing packaged projection API");',
      'import { createActionQueue } from "@flower-local/browser/actions";',
      'import { mountDeliveryScreen } from "@flower-local/browser/examples/mark-delivered";',
      'if (typeof createActionQueue !== "function" || typeof mountDeliveryScreen !== "function") throw new Error("Missing packaged action API or screen");',
      'import { kitchen } from "./nodenext/example.js";',
      'import { createClient } from "@flower-local/browser";',
      'if (typeof createClient !== "function") throw new Error("Missing packaged createClient");',
      'const app = kitchen("http://localhost", () => "user");',
      'for (const name of ["query", "mutate", "watch", "watchOffline", "invalidateOfflineScope"]) {',
      '  if (typeof app[name] !== "function") throw new Error("Missing packaged method " + name);',
      "}",
    ].join("\n"),
  ]);
  console.log("Packed ESM imports, README examples and strict consumer types passed.");
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
