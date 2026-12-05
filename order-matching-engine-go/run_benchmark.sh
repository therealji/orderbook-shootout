#!/bin/bash
set -e
cd "$(dirname "$0")"

# Build optimized binary
go build -o bin/benchmark ./cmd/benchmark

# Run
./bin/benchmark "$@"
