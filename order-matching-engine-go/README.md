# Order Matching Engine — Go port

A port of [`order-matching-engine-cpp`](../order-matching-engine-cpp): the same
matching algorithm (price-time priority, FIFO within a price level), the same
data structures, the same benchmark modes and the same TCP commands.

No external dependencies — standard library only.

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
- **`MaxCost`.** A cumulative spend cap for market buys, applied per fill.
- **Outcomes.** `StandardMatchingStrategy.Match` returns a `MatchOutcome`
  (filled / rested / IOC-cancelled / rejected / STP-aborted).
- **Cancel.** `CancelOrder(account, orderID)` returns `CancelOK`,
  `CancelUnknownOrderID` or `CancelWrongAccount`.
- **Validation.** Zero quantity and prices outside 1..99,999 are rejected.
- **Best bid / ask** are re-derived from the price bitset after every sweep,
  including sweeps cut short by STP or the spend cap.

The sources from before these semantics were added are archived in
`backups/_pre-parity/`. Before/after benchmark output is in
`../results/superseded/` (`parity_baseline_go_*`, `parity_after_go_*`);
see the note there before reading it.

## Layout

```
internal/matchingengine/
├── order.go                 Order, Trade, OrderSide, OrderType, TimeInForce
├── bitset.go                PriceBitset (math/bits-backed)
├── id_location_map.go       open-addressed order-id → location map
├── orderbook.go             OrderBook + PriceLevel (slot pool, FIFO list, free list)
├── matching.go              StandardMatchingStrategy.Match
├── ringbuf.go               spinLock + RingBuffer[T]
├── exchange.go              Exchange, Shard, Command, Submitter, workerLoop
├── tcpserver.go             TcpServer (BUY/SELL/CANCEL/SUBSCRIBE/GET_BOOK)
├── orderbook_test.go        8 tests through the Exchange
├── matching_test.go         55 tests of matching semantics and book maintenance
├── exchange_query_test.go   8 tests of live book queries and registration
└── tcpserver_test.go        5 tests of GET_BOOK and request handling
cmd/
├── server/main.go           TCP server on :8080
└── benchmark/main.go        benchmark driver
```

## Build & run

```bash
go build ./...
go test -count=1 ./...                       # 76 tests
go run ./cmd/server                          # TCP server on :8080

go build -o bin/benchmark ./cmd/benchmark
./bin/benchmark                  # throughput, 10 runs, no latency tracking
./bin/benchmark --latency        # same, recording submit-to-trade latency
./bin/benchmark --verify         # 100k buys x 100k sells, checks the counts
./bin/benchmark --rate-curve     # CSV: throughput and latency per target rate
./bin/benchmark --memory-curve   # CSV: match latency vs cancelled-order count
./bin/benchmark --replay FILE    # replay a recorded CSV
```

`--threads N` sets the number of producer goroutines (and worker shards) for
the throughput, latency and rate-curve modes; the default is half the logical
CPUs.

The benchmark modes, workload and order generator are the same as the C++
port's, so for the same mode the two must report identical trade counts. See
the C++ README for what to keep in mind when reading the numbers. An
unrecognised flag is ignored, which runs the full standard benchmark.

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

- **No thread-locals.** Each producer goroutine creates its own `Submitter`
  (`engine.NewSubmitter()`), which owns the per-shard command batches.
- **Command record.** Go has no unions, so `Command` is a 96-byte struct where
  C++ and Rust use 72 bytes.
- **Allocation.** Level storage is ordinary slices on the garbage-collected
  heap; there is no pool allocator.
- `PinThread` is a no-op on every platform. The C++ port can pin on Linux but
  leaves that off by default, so the benchmarks run unpinned in all three
  ports.
- A new symbol's book is created by the owning worker when it reaches the
  queued register command, and the symbol id is published only after that
  command is queued, so orders for the symbol always arrive behind it.
- Live book reads go through `QueryBook` / `Submitter.QueryBook`, which run a
  func on the shard's worker goroutine; `GetOrderBook` returns nil until
  `Stop()` has returned. The C++ equivalents are `queryBook` and
  `getOrderBook`.
- The TCP server reads newline-terminated requests; the C++ server treats each
  `read()` as one request.

## Known limitations

- The TCP server is a demo: one goroutine per connection, no authentication
  (any client may pass another account id), numeric fields are parsed without
  error checks, and every new symbol name allocates a book of about 75 MB.
  Trades are broadcast from the matching goroutine, so a subscriber that
  stops reading stalls its shard.
- `cmd/server` starts one busy-spinning worker per CPU. That starves Go's
  network poller: a request through the shipped server takes on the order of
  20 ms, against tens of microseconds with a single worker.
- Order ids must be unique among live orders. This is not checked; reusing the
  id of a resting order leaves the older order uncancellable by id.
- Commands are batched per `Submitter`. Call `Flush()` (or `Drain()`) or the
  tail of a batch never reaches the engine; `Stop()` does not flush for you.
- `Drain()` returns when the queues are empty, which can be slightly before
  the last batch has been processed. `Reset()` waits a fixed 20 ms. Use
  `QueryBook` when a read must come after earlier commands.
- Clearing tombstones rehashes the whole order index: a pause of a few
  milliseconds on that shard for the default 64 MB table.
- A book's memory is reserved up front and never shrinks.
- `StpQualifier` is carried on orders but not consulted: cancel-newest always
  applies.
- `--replay` multiplies CSV prices by 100, so instruments priced above 999.99
  fall outside the price range and are rejected.
