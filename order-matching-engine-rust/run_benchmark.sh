#!/bin/bash
set -e
cd "$(dirname "$0")"

# Build release
cargo build --release

# Run standard benchmark
./target/release/benchmark "$@"
