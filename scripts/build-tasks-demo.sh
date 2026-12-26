#!/usr/bin/env bash
# Build the demo in a fresh directory, keeping the server data outside public/.
set -euo pipefail
out=${1:?usage: build-tasks-demo.sh NEW_DIRECTORY}
mkdir "$out"
demo=$(cd "$out" && pwd)
cd "$(dirname "$0")/.."
target=${CARGO_TARGET_DIR:-"$PWD/web/docs/examples/target"}
cargo build --locked --manifest-path web/docs/examples/Cargo.toml --package tasks \
  --lib --release --target wasm32-unknown-unknown --target-dir "$target"
cargo build --locked --package sdk-test-routes --lib --release \
  --target wasm32-unknown-unknown --target-dir "$target"
cargo build --locked --package flower-route-model --features browser --lib --release \
  --target wasm32-unknown-unknown --target-dir "$target"
npm run build --prefix sdk/typescript

cp -R examples/tasks-compose/public "$demo/"
cp examples/tasks-compose/{Caddyfile,README.md,provision.mjs,native.sh,process-compose.yaml} LICENSE "$demo/"
printf '/.flower-demo/\n' > "$demo/.gitignore"
cp "$target/wasm32-unknown-unknown/release/tasks.wasm" "$demo/"
cp "$target/wasm32-unknown-unknown/release/sdk_test_routes.wasm" "$demo/routes.wasm"
mkdir "$demo/public/sdk"
cp sdk/typescript/dist/*.js sdk/typescript/LICENSE "$demo/public/sdk/"
# Only the standalone route model runs in the browser. Both guests stay private.
cp "$target/wasm32-unknown-unknown/release/flower_route_model.wasm" "$demo/public/sdk/route-model.wasm"

node --input-type=module - "$demo/public" <<'JS'
import { createHash } from "node:crypto";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { deliveryDefaults, deliverySettings } from "./sdk/typescript/dist/mark-delivered.js";

const root = process.argv[2];
// Only public numeric demo settings belong in the browser bundle.
const overrides = {};
for (const key of Object.keys(deliveryDefaults)) {
  const name = "FLOWER_DEMO_" + key.replace(/[A-Z]/g, c => "_" + c).toUpperCase();
  if (process.env[name] !== undefined) overrides[key] = Number(process.env[name]);
}
writeFileSync(root + "/settings.js", "export default " + JSON.stringify(deliverySettings(overrides)) + ";\n");
const assets = ["/routes.html", "/routes.js", "/settings.js", "/style.css", "/sdk/route-model.wasm"];
for (const file of readdirSync(root + "/sdk").sort()) {
  if (file.endsWith(".js")) assets.push("/sdk/" + file);
}
const digest = createHash("sha256");
for (const path of assets) {
  digest.update(path + "\0").update(createHash("sha256").update(readFileSync(root + path)).digest());
}
const template = readFileSync("examples/tasks-compose/sw.template.js", "utf8");
writeFileSync(root + "/sw.js", template
  .replace("__DIGEST__", JSON.stringify(digest.digest("hex")))
  .replace("__ASSETS__", JSON.stringify(assets)));
JS
printf 'Tasks demo built in %s\n' "$demo"
