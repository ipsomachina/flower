#!/usr/bin/env bash
# Build the host, Wasm guest and local Rust operator from their lockfiles.
set -euo pipefail
example=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$example/../.." && pwd)
cd "$repo"
export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-1.99.1}
export CARGO_INCREMENTAL=0
target=${CARGO_TARGET_DIR:-"$repo/target"}
cargo build --locked --release --target-dir "$target" -p cargo-flower
cargo build --locked --release --target-dir "$target" --target wasm32-unknown-unknown -p delivery-transfer
cargo build --locked --release --target-dir "$target" --manifest-path "$example/connector/Cargo.toml"
exec "$target/release/delivery-connector" rehearse --node "$target/release/cargo-flower" \
    --wasm "$target/wasm32-unknown-unknown/release/delivery_transfer.wasm" "$@"
