# Superseded results

Earlier benchmark output, kept for the record. Do not compare these files
with the ones in the parent directory.

They were recorded before two problems in the benchmark harnesses were fixed:

- In the C++ harness, a counter updated by the worker threads shared a cache
  line with data the producer threads read. Depending on where the stack
  happened to land, `--rate-curve` throughput came out anywhere between
  roughly 18 M and 31 M orders/sec for the same binary, and `--latency` mode
  was always on the slow side. The Go `--latency` mode had the same problem.
- The Rust and Go harnesses timed latency with the wall clock, which has
  microsecond resolution on macOS.

The C++ files also predate the switch to the order generator shared with Rust
and Go, so their trade counts differ slightly from the other two ports.

`parity_baseline_*` and `parity_after_*` were recorded immediately before and
after the order semantics (accounts, time-in-force, self-trade prevention,
spend cap) were added to each port. Their throughput-only sections (the
"STANDARD" runs in the `*_main.txt` files) are unaffected by the problems
above.
