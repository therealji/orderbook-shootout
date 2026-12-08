# Order book shootout: C++ vs Rust vs Go

The same limit-order-book matching engine implemented three times, with one
benchmark harness and one verification suite across all of them.

| Directory | What it is |
|---|---|
| [`order-matching-engine-cpp/`](order-matching-engine-cpp) | C++20 engine (the reference the other two were ported from) |
| [`order-matching-engine-rust/`](order-matching-engine-rust) | Rust port, standard library only |
| [`order-matching-engine-go/`](order-matching-engine-go) | Go port, standard library only |
| [`scripts/`](scripts) | Cross-port verification runner and plotting scripts |
| [`results/`](results) | Raw benchmark output (CSV, logs, plots) |
| [`blog/`](blog) | The write-up |

## What the engines do

- Limit and market orders, price-time priority (FIFO within a price level).
- Time-in-force GTC / IOC / FOK, self-trade prevention (cancel-newest), and a
  cumulative spend cap on market buys.
- Cancel by order id, checked against the owning account.
- One book per symbol; each book is owned by exactly one shard worker, so the
  matching path takes no locks.

All three share the same data structures: a flat array of price levels with a
bitset for finding the next non-empty level, a per-level slot pool with an
intrusive FIFO list and free list, and an open-addressed hash map from order id
to book location. See each port's README for details and known limitations.

## Build

```bash
git clone https://github.com/therealji/orderbook-shootout.git
cd orderbook-shootout

# C++ (fetches GoogleTest at configure time)
(cd order-matching-engine-cpp && mkdir -p build && cd build && cmake .. && make -j)

# Rust (needs 1.95; rust-toolchain.toml makes rustup fetch it)
(cd order-matching-engine-rust && cargo build --release)

# Go
(cd order-matching-engine-go && go build -o bin/benchmark ./cmd/benchmark)
```

On Debian or Ubuntu: `build-essential`, `cmake` and `golang-go` from apt are
enough for C++ and Go. Install Rust through rustup, since the packaged
compiler is older than this crate needs. For the plotting scripts use
`apt install python3-matplotlib` or a virtualenv; system-wide `pip install` is
refused there.

## Verify

```bash
python3 scripts/run_verification.py
```

Runs each port's unit tests and its benchmark binary in `--verify` mode, and
prints a pass/fail summary for the six suites.

The three benchmarks generate their order pools with the same generator and
seeds, so for the same mode they must also report identical trade counts —
a quick cross-port sanity check.

## Benchmark

```bash
pip install -r scripts/requirements.txt
python3 scripts/latency_curve.py --passes 5   # --rate-curve on all three, five passes, medians, plot
python3 scripts/latency_curve.py --plot-only
```

See [`scripts/README.md`](scripts/README.md) for the other plots and for how
the CSVs in `results/` are produced. Throughput moves by 10 % or more from
one pass to the next, so compare medians over several passes, never single
runs. All three benchmarks run the same way on every platform: threads are
not pinned, and producers and workers each default to half the logical CPUs
(`--threads N` overrides that). `results/superseded/` holds earlier output recorded before two
harness problems were fixed; see the note there.

## Attribution and license

Everything in this repository is released under the MIT License; see
[`LICENSE`](LICENSE).

The C++ engine is derived from
[order-matching-engine](https://github.com/PIYUSH-KUMAR1809/order-matching-engine)
by Piyush Kumar, used under the MIT License (the original notice is kept in
[`order-matching-engine-cpp/LICENSE`](order-matching-engine-cpp/LICENSE)). It
has since been modified substantially: pooled allocation, eager removal of
cancelled and filled orders through a per-level free list, a hash-map order
index, the order semantics listed above, and new benchmark modes. The Rust and
Go engines are ports of that modified C++ engine.
