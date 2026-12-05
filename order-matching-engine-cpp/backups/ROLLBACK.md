# Design checkpoints

Source snapshots of the C++ engine at each step of its redesign. Prebuilt
binaries are not kept in the repository; rebuild a checkpoint from these files.

| Checkpoint | Files | Design |
|---|---|---|
| `pre-parity/` | full `src/` and `tests/` | Final data structures (pool resource, free-list overlay, hash-map order index) before accounts, STP and time-in-force were added |
| `*.hashmap` | subset | Same as `pre-parity/` |
| `*.vec_idtoloc`, `*.freelist` | subset (identical to each other) | Pool resource + free-list overlay, order index is a vector indexed by order id |
| `*.lazydelete` | subset | Pool resource, cancelled and filled orders left in place |
| `*.monotonic` | subset | The original: 512 MB monotonic arena per book, lazy deletion, vector order index |

The partial checkpoints predate the current order semantics, so they apply on
top of `pre-parity/`, not on top of the current `src/`. Reconstruct one in a
scratch directory (run from `order-matching-engine-cpp/`):

```bash
mkdir -p /tmp/checkpoint && cp CMakeLists.txt /tmp/checkpoint/
cp -R backups/pre-parity/src backups/pre-parity/tests /tmp/checkpoint/
```

Then overlay the files for the checkpoint you want.

**Free-list overlay with a vector order index**

```bash
rm /tmp/checkpoint/src/IdLocationMap.hpp
for f in Order.hpp OrderBook.hpp OrderBook.cpp MatchingStrategy.hpp; do
  cp backups/$f.vec_idtoloc /tmp/checkpoint/src/$f
done
```

**Pool resource with lazy deletion**

```bash
rm /tmp/checkpoint/src/IdLocationMap.hpp
for f in Order.hpp OrderBook.hpp OrderBook.cpp MatchingStrategy.hpp TcpServer.cpp; do
  cp backups/$f.lazydelete /tmp/checkpoint/src/$f
done
```

**Original monotonic arena**

```bash
rm /tmp/checkpoint/src/IdLocationMap.hpp
for f in Order.hpp MatchingStrategy.hpp TcpServer.cpp; do
  cp backups/$f.lazydelete /tmp/checkpoint/src/$f
done
for f in OrderBook.hpp OrderBook.cpp; do
  cp backups/$f.monotonic /tmp/checkpoint/src/$f
done
```

Build and check:

```bash
cd /tmp/checkpoint && mkdir -p build && cd build && cmake .. && make -j benchmark unit_tests
./tests/unit_tests && ./src/benchmark --verify
```

Each of the four builds this way and passes its 8 unit tests and `--verify`.
The monotonic checkpoint reserves about 5 GB per `Exchange` with ten symbols.

Notes on the archived benchmark harness (`pre-parity/src/benchmark.cpp`):

- It carries three later fixes, without which the checkpoints could not be
  compared. The counters the worker threads update on every trade are padded
  onto their own cache lines; before that, `--rate-curve` and `--latency`
  throughput swung by tens of percent depending on where the stack happened
  to land. And it pauses after each `reset()`, because the vector-indexed
  checkpoints need far longer than the engine's fixed 20 ms to refill their
  order index and were otherwise doing it inside the timed region. And it
  registers one symbol per producer when there are more than ten producers
  (machines with more than 20 logical CPUs); with a fixed ten, the extra
  producers' orders were dropped but still counted.
- The checkpoints pin their threads on Linux; the current benchmarks do not
  unless asked. One more reason to compare checkpoints only with each other.
- The checkpoints predate thread-safe symbol registration, so the benchmark's
  warm-up phase has a data race. If a run exits without output, run it again.

Result files that correspond to these checkpoints:
`../results/cpp_rate_curve_monotonic.csv`, `cpp_rate_curve_pool_lazydelete.csv`,
`cpp_rate_curve_freelist.csv`, `cpp_rate_curve_hashmap.csv` and the matching
`cpp_mem_curve_*.csv` files.
