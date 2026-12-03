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
servers=()
test_suite=${1:-integration}
sql_examples=false
# These fixtures ship with the branches that expose the two guest contracts.
if [[ -f crates/flower-engine/tests/fixtures/sql_joins.rs && -f web/docs/examples/snippets/tests/sql_writes.rs ]]; then
  sql_examples=true
fi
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
if [[ "$test_suite" == "--sql" && "$sql_examples" != true ]]; then
  echo "The SQL browser test needs the reactive joins and bounded set-writes examples in this checkout." >&2
  exit 2
fi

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
digest_file() {
  node -e 'const fs = require("node:fs"), { hash } = require("node:crypto");
    console.log(hash("sha256", fs.readFileSync(process.argv[1])))' "$1"
}
export FLOWER_TEST_ARCHIVE_SHA
FLOWER_TEST_ARCHIVE_SHA=$(digest_file "$archive")
echo "Installed SDK archive SHA-256 $FLOWER_TEST_ARCHIVE_SHA"
(
  cd "$temp/consumer"
  printf '%s\n' '{"type":"module","private":true}' > package.json
  npm install --offline --ignore-scripts --no-audit --no-fund "$archive"
)
cp sdk/typescript/integration/calls.test.mjs "$temp/consumer/"

cli=${FLOWER_TEST_CLI:-}
if [[ -z "$cli" ]]; then
  cargo build --locked -p cargo-flower
  target=$(cargo metadata --format-version 1 --no-deps | node -pe 'JSON.parse(require("fs").readFileSync(0)).target_directory')
  cli="$target/debug/cargo-flower"
fi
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
if [[ "$test_suite" != "--sql" ]]; then
  "$cli" build --locked --package sdk-test-routes --out-dir "$temp"
  check_contract sdk-test-routes routes
  if [[ -n "${FLOWER_BENCH_FILE:-}" ]]; then
    export FLOWER_TEST_GUEST_SHA FLOWER_TEST_CLI_SHA
    FLOWER_TEST_GUEST_SHA=$(digest_file "$temp/sdk-test-routes.wasm")
    FLOWER_TEST_CLI_SHA=$(digest_file "$cli")
  fi
fi

# The operator credential stays in server-side processes, outside the browser.
admin=$(node -p 'crypto.randomUUID()')
start_node() {
  local name=$1 log="$temp/$1.log" server address attempt
  : > "$log"
  FLOWER_ADMIN_TOKEN="$admin" "${2:-$cli}" serve --dir "$temp/$name" --id 1 --bootstrap 1 \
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
if [[ "$test_suite" != "--browsers" && "$test_suite" != "--watch-deltas" && "$test_suite" != "--test-entity" && "$test_suite" != "--entity-editor" ]]; then
  start_node b
  export FLOWER_SECONDARY_ENDPOINT="$node_endpoint"
  endpoints+=("$node_endpoint")
fi
export FLOWER_TEST_ENTRY
FLOWER_TEST_ENTRY=$(cd "$temp/consumer" && node --input-type=module -e 'console.log(import.meta.resolve("@flower-local/browser"))')
if [[ "$sql_examples" == true && ( "$test_suite" == "--sql" || ( "$test_suite" == "integration" && -z "${FLOWER_BENCH_FILE:-}" ) ) ]]; then
  "$cli" build --locked --package sql-queries --out-dir "$temp"
  "$cli" build --locked --manifest-path web/docs/examples/Cargo.toml --package doc-snippets --out-dir "$temp"
  for package in sql-queries doc-snippets; do
    "$cli" contract typescript --manifest "$temp/$package.manifest.json" --out "$temp/consumer/$package.ts"
  done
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
  FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy --db writes --module tasks --wasm "$temp/doc-snippets.wasm"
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
if [[ "$test_suite" != "--browsers" && "$test_suite" != "--watch-deltas" && "$test_suite" != "--test-entity" && "$test_suite" != "--entity-editor" ]]; then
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
  if [[ -n "${FLOWER_LEGACY_CLI:-}" ]]; then
    start_node pre-entity "$FLOWER_LEGACY_CLI"
    export FLOWER_LEGACY_ENDPOINT="$node_endpoint"
    FLOWER_ENDPOINT="$node_endpoint" FLOWER_ADMIN_TOKEN="$admin" "$cli" deploy \
      --db sdk --module routes --wasm "$temp/sdk-test-routes.wasm"
    export FLOWER_LEGACY_ROUTE_TOKEN
    FLOWER_LEGACY_ROUTE_TOKEN=$(FLOWER_ENDPOINT="$node_endpoint" FLOWER_ADMIN_TOKEN="$admin" \
      node integration/provision-routes.mjs | node -pe 'JSON.parse(require("fs").readFileSync(0)).dispatcher')
  fi
  FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test integration/entity-editor.test.mjs
  exit
fi
if [[ "$test_suite" == "--entity-editor" ]]; then
  node integration/serve-entity-editor.mjs
  exit
fi
if [[ "$test_suite" == "--watch-deltas" ]]; then
  FLOWER_TEST_METRICS_TOKEN="$admin" node --test "${FLOWER_BENCH_FILE:-integration/live-deltas.test.mjs}"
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
FLOWER_TEST_RETENTION_OPERATOR="$admin" node --test --test-concurrency=1 "$temp/consumer/calls.test.mjs" integration/browser.test.mjs integration/entity-editor.test.mjs integration/live-deltas.test.mjs integration/offline-*.test.mjs
