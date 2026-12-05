# Cross-port verification and latency curves

Python helpers that run across all three implementations
(`order-matching-engine-cpp`, `-rust`, `-go`). Run them from the repository
root.

## Setup

```bash
pip install -r scripts/requirements.txt
```

On Debian and Ubuntu, system-wide `pip install` is refused; use
`apt install python3-matplotlib` or a virtualenv instead.

Only one dependency: `matplotlib`, needed by the plotting scripts. The
verification runner is stdlib only.

## Build all three first

```bash
# C++
cd order-matching-engine-cpp && mkdir -p build && cd build && cmake .. && make -j

# Rust
cd order-matching-engine-rust && cargo build --release

# Go
cd order-matching-engine-go && go build -o bin/benchmark ./cmd/benchmark
```

## 1. Run all verification tests

```bash
python3 scripts/run_verification.py
```

For each port, runs:
- The language-native unit suite (matching semantics, book maintenance,
  cancellations, time-in-force, self-trade prevention, the threaded
  exchange paths)
- The benchmark binary's `--verify` mode (100k buy + 100k sell at the
  same price; expects exactly 100,000 trades / 100,000 volume)

Prints a pass/fail summary. Exits non-zero if any suite fails.

## 2. Run the latency-vs-saturation curve

```bash
python3 scripts/latency_curve.py --passes 5
```

For each port, runs the benchmark in `--rate-curve` mode. It sweeps 14
target submission rates from 1 M to 200 M orders/sec, pacing producer
threads to hit each rate using 256-order bursts with deadline scheduling.
Each point runs for one second or 10 M orders, whichever comes first, so
points above 10 M orders/sec last well under a second. At each rate point
it records end-to-end latency (submit_order → trade callback) for every
taker trade.

A single pass is noisy: throughput moves by 10 % or more between passes
and with whatever else the machine is doing. `--passes N` runs every port
N times, interleaved, keeps each pass in `results/rate_curve_passes/`, and
writes the per-target median to `results/<port>_rate_curve.csv`. The
summary it prints (saturated throughput with its range, latency below and
at saturation) is what the write-up quotes.

`--threads N` is passed through to each benchmark and sets the number of
producer threads, which is also the number of worker shards. The default is
half the logical CPUs, so producers plus workers occupy every CPU; on a
machine with hyper-threading you may prefer to set it by hand.

Output:
- `results/cpp_rate_curve.csv`, `results/rust_rate_curve.csv`, `results/go_rate_curve.csv`
- `results/rate_curve_passes/<port>_pass<k>.csv` — every individual pass
- `results/latency_vs_saturation.png` — three-panel matplotlib plot:
  1. Actual throughput vs target rate (shows the saturation cliff)
  2. P50 latency vs achieved throughput
  3. P99 latency vs achieved throughput

To re-plot from saved CSVs without re-running the benchmarks:

```bash
python3 scripts/latency_curve.py --plot-only
```

### CSV columns

```
target_rate, actual_throughput, trades, avg_lat_ns, p50_lat_ns,
p99_lat_ns, max_lat_ns, sample_count
```

All latencies are in nanoseconds, taken from each language's monotonic
clock. `actual_throughput` is total orders divided by wall-clock from
thread spawn to drain. `sample_count` is the number of trade-latency
samples (≤ `trades`; trades whose taker id falls outside the tracking
buffer are not recorded). The `trades` column is deterministic and must be
identical across the three ports.

## 3. Plots from saved CSVs

These two scripts only plot; they do not run anything.

```bash
python3 scripts/compare_memory_curve.py    # -> results/memory_curve.png
python3 scripts/compare_cpp_variants.py    # -> results/cpp_pool_vs_monotonic.png
```

`compare_memory_curve.py` reads `results/*_mem_curve*.csv`. Regenerate the
current engines' files with each benchmark's `--memory-curve` mode:

```bash
order-matching-engine-cpp/build/src/benchmark --memory-curve       > results/cpp_mem_curve_hashmap.csv
order-matching-engine-rust/target/release/benchmark --memory-curve > results/rust_mem_curve.csv
order-matching-engine-go/bin/benchmark --memory-curve              > results/go_mem_curve.csv
```

`compare_cpp_variants.py` reads the `results/cpp_rate_curve_*.csv` files for
the four C++ design checkpoints. The lazy-delete, free-list and monotonic
files (for both scripts) come from older C++ builds; see
`order-matching-engine-cpp/backups/ROLLBACK.md` for how to rebuild them.
Compare files only when they were recorded in the same session on the same
machine.
