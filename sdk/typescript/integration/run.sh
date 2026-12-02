#!/usr/bin/env bash
# Build the Rust examples and serve them on OS-assigned loopback ports.
set -euo pipefail
cd "$(dirname "$0")/../../.."
temp=$(mktemp -d)
servers=()
test_suite=${1:-integration}
cleanup() {
  for server in "${servers[@]-}"; do
    if [[ -n "$server" ]]; then
      kill "$server" 2>/dev/null || true
      wait "$server" 2>/dev/null || true
    fi
  done
  rm -rf "$temp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

# Install exactly what an application receives. The consumer has no development
# dependencies and resolves the SDK by its public package name.
mkdir "$temp/consumer"
archive=$(cd sdk/typescript && npm pack --silent --pack-destination "$temp")
node -e 'const fs = require("node:fs"), { createHash } = require("node:crypto");
  console.log("Installed SDK archive SHA-256", createHash("sha256").update(fs.readFileSync(process.argv[1])).digest("hex"))' "$temp/$archive"
(
  cd "$temp/consumer"
  printf '%s\n' '{"type":"module","private":true}' > package.json
  npm install --offline --ignore-scripts --no-audit --no-fund "$temp/$archive"
)
cp sdk/typescript/integration/calls.test.mjs "$temp/consumer/"

cargo build --locked -p cargo-flower
target=$(cargo metadata --format-version 1 --no-deps | node -pe 'JSON.parse(require("fs").readFileSync(0)).target_directory')
cli="$target/debug/cargo-flower"
check_contract() {
  "$cli" contract typescript --manifest "$temp/$1.manifest.json" --out "$temp/contract.ts"
  diff -u "sdk/typescript/test/$2.ts" "$temp/contract.ts"
}
if [[ "$test_suite" != "--browsers" ]]; then
  "$cli" build --locked --package goblin-pizza --features auth --out-dir "$temp"
  "$cli" build --locked --package typed-modules-provider --out-dir "$temp"
  check_contract goblin-pizza goblin-pizza
  check_contract typed-modules-provider provider
fi
"$cli" build --locked --package sdk-test-routes --out-dir "$temp"
check_contract sdk-test-routes routes

# The operator credential stays in server-side processes, outside the browser.
admin=$(node -p 'crypto.randomUUID()')
start_node() {
  local name=$1 log="$temp/$1.log" server address attempt
  : > "$log"
  FLOWER_ADMIN_TOKEN="$admin" "$cli" serve --dir "$temp/$name" --id 1 --bootstrap 1 \
    --http 127.0.0.1:0 --raft 127.0.0.1:0 > "$log" 2>&1 &
  server=$!
  servers+=("$server")
  for ((attempt=0; attempt<150; attempt++)); do
    address=$(sed -n 's/^listening http=//p' "$log")
    if [[ -n "$address" ]] && curl --silent --fail --max-time 1 "http://$address/health/ready" > /dev/null; then
      node_endpoint="http://$address"
      return 0
    fi
    kill -0 "$server" 2>/dev/null || break
    sleep 0.2
  done
  cat "$log" >&2
  return 1
}

start_node a
export FLOWER_ENDPOINT="$node_endpoint"
endpoints=("$FLOWER_ENDPOINT")
unset FLOWER_SECONDARY_ENDPOINT
if [[ "$test_suite" != "--browsers" ]]; then
  start_node b
  export FLOWER_SECONDARY_ENDPOINT="$node_endpoint"
  endpoints+=("$node_endpoint")
  FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db sdk --module pizza --wasm "$temp/goblin-pizza.wasm"
  FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db sdk --module provider --wasm "$temp/typed-modules-provider.wasm"
fi
for endpoint in "${endpoints[@]}"; do
  FLOWER_ENDPOINT="$endpoint" FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy \
    --db sdk --module routes --wasm "$temp/sdk-test-routes.wasm"
done
cd sdk/typescript
if [[ "$test_suite" != "--browsers" ]]; then
  export FLOWER_TEST_BEARER
  FLOWER_TEST_BEARER=$(FLOWER_ADMIN_TOKEN="$admin" node integration/provision.mjs)
fi
export FLOWER_ROUTE_TOKENS
FLOWER_ROUTE_TOKENS=$(FLOWER_ADMIN_TOKEN="$admin" node integration/provision-routes.mjs)
export FLOWER_TEST_ENTRY
FLOWER_TEST_ENTRY=$(cd "$temp/consumer" && node --input-type=module -e 'console.log(import.meta.resolve("@flower-local/browser"))')
# Initialize scoped retention on each deployment before any queued delivery.
for endpoint in "${endpoints[@]}"; do
  curl --silent --fail --max-time 10 -H "Authorization: Bearer $admin" \
    -H 'content-type: application/json' --data '{"db":"sdk","operation":"rotate","keep_epochs":2}' \
    "$endpoint/v1/admin/retention" | node -e 'if (!JSON.parse(require("fs").readFileSync(0)).ok) process.exit(1)'
done
if [[ "$test_suite" == "--browsers" ]]; then
  FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test integration/matrix.test.mjs
  exit
fi
if [[ -n "${FLOWER_BENCH_FILE:-}" ]]; then
  node --test "$FLOWER_BENCH_FILE"
  exit
fi
FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test --test-concurrency=1 "$temp/consumer/calls.test.mjs" integration/browser.test.mjs integration/offline-*.test.mjs
