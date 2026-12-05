# Order Matching Engine — Rust port

A port of [`order-matching-engine-cpp`](../order-matching-engine-cpp): the same
matching algorithm (price-time priority, FIFO within a price level), the same
data structures, the same benchmark modes and the same TCP commands.

No external dependencies — standard library only. Toolchain is pinned in
`rust-toolchain.toml` (1.95, edition 2024).

For measurements see [`../results`](../results) and the write-up in
[`../blog`](../blog).

## Order semantics

Identical to the C++ engine; the three ports produce the same trades, outcomes
and book state for the same input.

- **Accounts.** Orders carry an account and sub-account; trades carry both
  parties' accounts and the maker side.
- **Self-trade prevention** (cancel-newest). An aggressor that would match its
  own resting order is cancelled at that point; fills already made against
  other accounts stand.
- **Time-in-force.** GTC, IOC, and FOK (pre-walked; also rejected if STP would
  fire mid-sweep). Market orders are implicitly IOC.
- **`max_cost`.** A cumulative spend cap for market buys, applied per fill.
- **Outcomes.** `StandardMatchingStrategy::r#match` returns a `MatchOutcome`
  (filled / rested / IOC-cancelled / rejected / STP-aborted).
- **Cancel.** `cancel_order(account, order_id)` returns `Ok`,
  `UnknownOrderId` or `WrongAccount`.
- **Validation.** Zero quantity and prices outside 1..99,999 are rejected.
- **Best bid / ask** are re-derived from the price bitset after every sweep,
  including sweeps cut short by STP or the spend cap.

The sources from before these semantics were added are archived in
`backups/pre-parity/`. Before/after benchmark output is in
`../results/superseded/` (`parity_baseline_rust_*`, `parity_after_rust_*`);
see the note there before reading it.

## Layout

```
src/
├── order.rs            Order, Trade, OrderSide, OrderType, TimeInForce
├── bitset.rs           PriceBitset (find_first_set / find_first_set_down)
├── id_location_map.rs  open-addressed order-id → location map
├── orderbook.rs        OrderBook + PriceLevel (slot pool, FIFO list, free list)
├── matching.rs         StandardMatchingStrategy
├── ringbuf.rs          SpinLock + RingBuffer<T>
├── exchange.rs         Exchange, Shard, Command, worker_loop
├── tcp_server.rs       TcpServer (BUY/SELL/CANCEL/SUBSCRIBE/GET_BOOK)
├── lib.rs              public re-exports
└── bin/
    ├── server.rs       TCP server on :8080
    └── benchmark.rs    benchmark driver
tests/
├── orderbook.rs        8 tests through the threaded Exchange
├── matching.rs         56 tests of matching semantics and book maintenance
└── exchange_query.rs   10 tests of live book queries, registration, GET_BOOK
```

## Build & run

```bash
cargo build --release
cargo test --release                                  # 74 tests
cargo run --release --bin server                      # TCP server on :8080

./target/release/benchmark                  # throughput, 10 runs, no latency tracking
./target/release/benchmark --latency        # same, recording submit-to-trade latency
./target/release/benchmark --verify         # 100k buys x 100k sells, checks the counts
./target/release/benchmark --rate-curve     # CSV: throughput and latency per target rate
./target/release/benchmark --memory-curve   # CSV: match latency vs cancelled-order count
./target/release/benchmark --replay FILE    # replay a recorded CSV
```

`--threads N` sets the number of producer threads (and worker shards) for the
throughput, latency and rate-curve modes; the default is half the logical
CPUs.

The benchmark modes, workload and order generator are the same as the C++
port's, so for the same mode the two must report identical trade counts. See
the C++ README for what to keep in mind when reading the numbers.

## Integration tests (Python)

The C++ port's Python scripts speak the same protocol. Start this server, then
run them against `localhost:8080`:

```bash
python3 ../order-matching-engine-cpp/tests/verify_get_book.py
python3 ../order-matching-engine-cpp/tests/verify_market_data.py
python3 ../order-matching-engine-cpp/scripts/seed_orders.py
streamlit run ../order-matching-engine-cpp/dashboard.py
```

## Differences from C++

- No PMR pool. Each `PriceLevel` owns a `Vec<Order>` from the global allocator.
- `pin_thread` is a no-op on every platform (standard library only). The C++
  port can pin on Linux but leaves that off by default, so the benchmarks run
  unpinned in all three ports.
- A new symbol's book is created by the owning worker when it reaches the
  queued `Register` command, and the symbol id is published only after that
  command is queued, so orders for the symbol always arrive behind it. (C++
  builds the book on the registering thread and hands it over the same way.)
- Live book reads go through `Exchange::with_book`, which runs a closure on the
  shard's worker thread; `get_order_book` returns `None` until `stop()` has
  returned. The C++ equivalents are `queryBook` and `getOrderBook`.
- The TCP server reads newline-terminated requests; the C++ server treats each
  `read()` as one request.

## Known limitations

- The TCP server is a demo: one thread per connection, no authentication (any
  client may pass another account id), and every new symbol name allocates a
  book of about 72 MB. Trades are broadcast from the matching thread, so a
  subscriber that stops reading stalls its shard.
- Order ids must be unique among live orders. This is not checked; reusing the
  id of a resting order leaves the older order uncancellable by id.
- Commands are batched per producer thread. Call `flush()` (or `drain()`) or
  the tail of a batch never reaches the engine; a thread that exits without
  flushing loses it. Batches are keyed by shard index, so a thread should
  drive one `Exchange` at a time.
- `drain()` returns when the queues are empty, which can be slightly before
  the last batch has been processed. `reset()` waits a fixed 20 ms. Use
  `with_book` when a read must come after earlier commands.
- Clearing tombstones rehashes the whole order index: a pause of a few
  milliseconds on that shard for the default 64 MB table.
- A book's memory is reserved up front and never shrinks.
- `StpQualifier` is carried on orders but not consulted: cancel-newest always
  applies.
- `--replay` multiplies CSV prices by 100, so instruments priced above 999.99
  fall outside the price range and are rejected.
- The release profile uses `panic = "abort"`.
