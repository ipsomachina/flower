#!/usr/bin/env bash
# Build the Rust examples and serve them on OS-assigned loopback ports.
set -euo pipefail
# Resolve a supplied archive relative to the caller's working directory.
archive=${FLOWER_TEST_ARCHIVE:-}
if [[ -n "$archive" ]]; then
  archive=$(node -e 'console.log(require("node:path").resolve(process.argv[1]))' "$archive")
fi
cd "$(dirname "$0")/../../.."
temp=$(mktemp -d)
supervisor=
test_suite=${1:-integration}
cleanup() {
  if [[ -n "$supervisor" ]]; then
    kill "$supervisor" 2>/dev/null || true
    wait "$supervisor" 2>/dev/null || true
  fi
  rm -rf "$temp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

# Install exactly what an application receives. The consumer has no development
# dependencies and resolves the SDK by its public package name.
mkdir "$temp/consumer"
if [[ -z "$archive" ]]; then
  name=$(cd sdk/typescript && npm pack --silent --pack-destination "$temp")
  archive="$temp/$name"
else
  cp "$archive" "$temp/sdk.tgz"
  archive="$temp/sdk.tgz"
fi
node -e 'const fs = require("node:fs"), { createHash } = require("node:crypto");
  console.log("Installed SDK archive SHA-256", createHash("sha256").update(fs.readFileSync(process.argv[1])).digest("hex"))' "$archive"
(
  cd "$temp/consumer"
  printf '%s\n' '{"type":"module","private":true}' > package.json
  npm install --offline --ignore-scripts --no-audit --no-fund "$archive"
)
cp sdk/typescript/integration/calls.test.mjs "$temp/consumer/"

cargo build --locked -p cargo-flower
target=$(cargo metadata --format-version 1 --no-deps | node -pe 'JSON.parse(require("fs").readFileSync(0)).target_directory')
cli="$target/debug/cargo-flower"
check_contract() {
  "$cli" contract typescript --manifest "$temp/$1.manifest.json" --out "$temp/contract.ts"
  diff -u "sdk/typescript/test/$2.ts" "$temp/contract.ts"
}
if [[ "$test_suite" == "integration" ]]; then
  "$cli" build --locked --package goblin-pizza --features auth --out-dir "$temp"
  "$cli" build --locked --package typed-modules-provider --out-dir "$temp"
  check_contract goblin-pizza goblin-pizza
  check_contract typed-modules-provider provider
fi
unset FLOWER_ROUTE_MODEL
if [[ "$test_suite" != "--sql" ]]; then
  "$cli" build --locked --package sdk-test-routes --out-dir "$temp"
  check_contract sdk-test-routes routes
  cargo build --locked -p flower-route-model --features browser --lib --release \
    --target wasm32-unknown-unknown
  export FLOWER_ROUTE_MODEL="$target/wasm32-unknown-unknown/release/flower_route_model.wasm"
fi

# Only the supervised servers and provisioning commands need the operator token.
admin=$(node -p 'crypto.randomUUID()')
nodes=(primary)
if [[ "$test_suite" == "--test-entity" && -n "${FLOWER_LEGACY_CLI:-}" ]]; then
  ln -s "$FLOWER_LEGACY_CLI" "$temp/legacy-cli"
  nodes+=(legacy)
elif [[ "$test_suite" != "--browsers" && "$test_suite" != "--test-entity" && "$test_suite" != "--entity-editor" ]]; then
  nodes+=(secondary)
fi
cp sdk/typescript/integration/process-compose.yaml "$temp/"
(
  cd "$temp"
  export PATH="$target/debug:$PATH" FLOWER_ADMIN_TOKEN="$admin"
  exec process-compose up --no-server --disable-dotenv -t=false "${nodes[@]}"
) &
supervisor=$!

wait_for_node() {
  local log="$temp/$1.log" address attempt
  for ((attempt=0; attempt<150; attempt++)); do
    kill -0 "$supervisor" 2>/dev/null || break
    if [[ -s "$log" ]]; then
      address=$(sed -n 's/^listening http=//p' "$log")
      if [[ -n "$address" ]] && curl --silent --fail --max-time 1 "http://$address/health/ready" > /dev/null; then
        echo "http://$address"
        return 0
      fi
    fi
    sleep 0.2
  done
  cat "$log" >&2
  return 1
}

export FLOWER_ENDPOINT
FLOWER_ENDPOINT=$(wait_for_node primary)
endpoints=("$FLOWER_ENDPOINT")
unset FLOWER_SECONDARY_ENDPOINT
if [[ "${nodes[1]:-}" == "secondary" ]]; then
  export FLOWER_SECONDARY_ENDPOINT
  FLOWER_SECONDARY_ENDPOINT=$(wait_for_node secondary)
  endpoints+=("$FLOWER_SECONDARY_ENDPOINT")
fi
export FLOWER_TEST_ENTRY
FLOWER_TEST_ENTRY=$(cd "$temp/consumer" && node --input-type=module -e 'console.log(import.meta.resolve("@flower-local/browser"))')
if [[ "$test_suite" == "--sql" || ( "$test_suite" == "integration" && -z "${FLOWER_BENCH_FILE:-}" ) ]]; then
  "$cli" build --locked --package sql-queries --out-dir "$temp"
  "$cli" contract typescript --manifest "$temp/sql-queries.manifest.json" --out "$temp/consumer/sql-queries.ts"
  cp sdk/typescript/integration/sql-client.ts "$temp/consumer/"
  node sdk/typescript/node_modules/typescript/bin/tsc --strict --exactOptionalPropertyTypes \
    --target ES2022 --module NodeNext --outDir "$temp/consumer/compiled" "$temp/consumer/sql-client.ts"
  export FLOWER_SQL_CLIENT="$temp/consumer/compiled/sql-client.js"
  for endpoint in "${endpoints[@]}"; do
    FLOWER_ENDPOINT="$endpoint" FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db joins --module tasks --wasm "$temp/sql-queries.wasm"
    # Initialize distinct histories for the remount under the same browser origin.
    curl --silent --fail --max-time 10 -H "Authorization: Bearer $admin" \
      -H 'content-type: application/json' --data '{"db":"joins","operation":"rotate","keep_epochs":2}' \
      "$endpoint/v1/admin/retention" | node -e 'if (!JSON.parse(require("fs").readFileSync(0)).ok) process.exit(1)'
  done
  FLOWER_SQL_FIXTURE_TOKEN="$admin" node --test sdk/typescript/integration/sql.test.mjs
  if [[ "$test_suite" == "--sql" ]]; then exit; fi
fi
if [[ "$test_suite" == "integration" ]]; then
  FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db sdk --module pizza --wasm "$temp/goblin-pizza.wasm"
  FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db sdk --module provider --wasm "$temp/typed-modules-provider.wasm"
fi
for endpoint in "${endpoints[@]}"; do
  FLOWER_ENDPOINT="$endpoint" FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy \
    --db sdk --module routes --wasm "$temp/sdk-test-routes.wasm"
done
cd sdk/typescript
if [[ -n "${FLOWER_SECONDARY_ENDPOINT:-}" ]]; then
  export FLOWER_TEST_BEARER
  FLOWER_TEST_BEARER=$(FLOWER_ADMIN_TOKEN="$admin" node integration/provision.mjs)
fi
export FLOWER_ROUTE_TOKENS
FLOWER_ROUTE_TOKENS=$(FLOWER_ADMIN_TOKEN="$admin" node integration/provision-routes.mjs)
# Initialize scoped retention on each deployment before any queued delivery.
for endpoint in "${endpoints[@]}"; do
  curl --silent --fail --max-time 10 -H "Authorization: Bearer $admin" \
    -H 'content-type: application/json' --data '{"db":"sdk","operation":"rotate","keep_epochs":2}' \
    "$endpoint/v1/admin/retention" | node -e 'if (!JSON.parse(require("fs").readFileSync(0)).ok) process.exit(1)'
done
if [[ "$test_suite" == "--test-entity" ]]; then
  if [[ "${nodes[1]:-}" == "legacy" ]]; then
    export FLOWER_LEGACY_ENDPOINT FLOWER_LEGACY_ROUTE_TOKENS
    FLOWER_LEGACY_ENDPOINT=$(wait_for_node legacy)
    FLOWER_ENDPOINT="$FLOWER_LEGACY_ENDPOINT" FLOWER_ADMIN_TOKEN="$admin" "$FLOWER_LEGACY_CLI" deploy \
      --db sdk --module routes --wasm "$(dirname "$FLOWER_LEGACY_CLI")/sdk-test-routes.wasm"
    FLOWER_LEGACY_ROUTE_TOKENS=$(FLOWER_ENDPOINT="$FLOWER_LEGACY_ENDPOINT" FLOWER_ADMIN_TOKEN="$admin" \
      node integration/provision-routes.mjs)
  fi
  FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test integration/entity-editor.test.mjs
  exit
fi
if [[ "$test_suite" == "--entity-editor" ]]; then
  node integration/serve-entity-editor.mjs
  exit
fi
if [[ "$test_suite" == "--browsers" ]]; then
  FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test integration/matrix.test.mjs
  exit
fi
if [[ -n "${FLOWER_BENCH_FILE:-}" ]]; then
  node --test "$FLOWER_BENCH_FILE"
  exit
fi
FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test --test-concurrency=1 "$temp/consumer/calls.test.mjs" integration/browser.test.mjs integration/offline-*.test.mjs
