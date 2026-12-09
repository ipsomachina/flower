#!/usr/bin/env bash
# Build the same host and guest used for the real-process rehearsal.
set -euo pipefail
example=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$example/../.." && pwd)
cd "$repo"
export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-1.99.1}
export CARGO_INCREMENTAL=0
cargo build --locked --release -p cargo-flower
cargo build --locked --release --target wasm32-unknown-unknown --manifest-path "$example/guest/Cargo.toml"
target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
uv run --python 3.13 --no-project --with-requirements "$example/requirements.txt" \
    python "$example/rehearsal.py" --node "$target/release/cargo-flower" \
    --wasm "$target/wasm32-unknown-unknown/release/delivery_transfer.wasm" "$@"
