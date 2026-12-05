# Order Matching Engine — C++

A sharded limit-order-book matching engine in C++20. This is the reference
implementation for the [Rust](../order-matching-engine-rust) and
[Go](../order-matching-engine-go) ports in this repository.

Derived from [order-matching-engine](https://github.com/PIYUSH-KUMAR1809/order-matching-engine)
by Piyush Kumar (MIT, see [LICENSE](LICENSE)) and modified substantially since;
the design described below is the current one, not the upstream one.

For measurements see [`../results`](../results) and the write-up in
[`../blog`](../blog). This README makes no performance claims of its own.

## Design

- **Sharding.** `Exchange` runs N worker threads. Each symbol's `OrderBook` is
  owned by exactly one worker, so matching takes no locks.
- **Queues.** One ring buffer of 65,536 commands per shard, guarded by a
  spinlock (multi-producer, not lock-free). Producers batch 256 commands per
  thread before pushing; workers pop up to 256 at a time.
- **Price levels.** Two flat arrays of 100,000 `PriceLevel`s (bids, asks)
  indexed by price. Valid limit prices are 1..99,999.
- **Finding the next level.** One bit per price; a linear scan over 64-bit
  words using `ctz` / `clz`.
- **Orders within a level.** A slot pool (`std::pmr::vector<Order>`) with an
  intrusive doubly-linked FIFO list of live orders and a free list of released
  slots. Cancels and fills unlink in O(1) and the slot is reused, so a level's
  storage is bounded by its peak number of live orders.
- **Order index.** `IdLocationMap`: open addressing, linear probing, SplitMix64
  hash, tombstones, at most 50% full. Each book reserves room for 1,000,000
  live orders up front (a 2,097,152-slot, 64 MB table), so memory follows live
  orders rather than the highest id ever seen.
- **Allocation.** Level storage comes from a per-book
  `std::pmr::unsynchronized_pool_resource`.

## Order semantics

- **Accounts.** Orders carry `accountId` / `subAccountId`; trades carry both
  parties' accounts and the maker side.
- **Self-trade prevention** (cancel-newest). An aggressor that would match its
  own resting order is cancelled at that point; fills already made against
  other accounts stand (`MatchOutcome::AbortedStp`).
- **Time-in-force.** GTC, IOC, and FOK (pre-walked; also rejected if STP would
  fire mid-sweep). Market orders are implicitly IOC.
- **`maxCost`.** A cumulative spend cap for market buys, applied per fill.
- **Outcomes.** `StandardMatchingStrategy::match` returns a `MatchOutcome`
  (filled / rested / IOC-cancelled / rejected / STP-aborted).
- **Cancel.** `cancelOrder(account, orderId)` returns `OK`, `UnknownOrderId` or
  `WrongAccount`.
- **Validation.** Zero quantity and prices outside 1..99,999 are rejected.
- **Best bid / ask** are re-derived from the price bitset after every sweep,
  including sweeps cut short by STP or the spend cap.

The sources from before these semantics were added (limit and market orders
only, no accounts) are archived in [`backups/pre-parity/`](backups/pre-parity).
Benchmark output from before and after that change is in
`../results/superseded/` (`parity_baseline_*`, `parity_after_*`); see the note
there before reading it.

## Build

Requires a C++20 compiler and CMake 3.14+. Configuring downloads GoogleTest.

```bash
mkdir -p build && cd build
cmake ..            # Release, -march=native, LTO by default
make -j
```

`-DENABLE_TSAN=ON` builds with ThreadSanitizer.

## Tests

```bash
./build/tests/unit_tests     # 69 GoogleTest cases
```

Matching semantics, book maintenance, a randomised price-time-priority check,
and the threaded `Exchange` paths (registration, live book queries, shutdown).

## Benchmark

```bash
./build/src/benchmark                  # throughput, 10 runs, no latency tracking
./build/src/benchmark --latency        # same, recording submit-to-trade latency
./build/src/benchmark --verify         # 100k buys x 100k sells, checks the counts
./build/src/benchmark --rate-curve     # CSV: throughput and latency per target rate
./build/src/benchmark --memory-curve   # CSV: match latency vs cancelled-order count
./build/src/benchmark --replay FILE    # replay a recorded CSV
```

Two options apply to the throughput, latency and rate-curve modes:
`--threads N` sets the number of producer threads (and worker shards), and
`--pin` pins workers and producers to CPUs. Pinning is Linux-only and exists
only in this port, so leave it off when comparing with Rust and Go.

Things worth knowing before reading the numbers:

- Producers and workers are each `hardware_concurrency() / 2` threads unless
  `--threads` says otherwise. Each producer feeds one shard and one symbol;
  ten symbols are registered, or one per producer if there are more than
  ten.
- The throughput modes submit limit orders only (no cancels) and replay a
  200,000-order pool 50 times with the same order ids each pass.
- Latency is measured from `submitOrder` to the trade callback and includes
  time spent queued. Once the engine is saturated it is dominated by the
  65,536-entry queue: roughly queue size divided by per-shard throughput.
- `--replay` multiplies CSV prices by 100, so instruments priced above 999.99
  fall outside the price range and are rejected. That includes the BTCUSDT
  feed that `scripts/record_l3_data.py` records.

## TCP server

```bash
./build/src/OrderMatchingEngine        # listens on :8080
```

```text
BUY AAPL 100 15000            -> ORDER_ACCEPTED_ASYNC 1
SELL AAPL 100 15000           -> ORDER_ACCEPTED_ASYNC 2
CANCEL AAPL 1                 -> CANCEL_REQUEST_SENT
SUBSCRIBE AAPL                -> SUBSCRIBED AAPL, then TRADE AAPL <price> <qty>
GET_BOOK AAPL                 -> BOOK AAPL BIDS <price> <qty> ... ASKS <price> <qty> ...
```

Format is `SIDE SYMBOL QTY PRICE [ACCOUNT]`. Without an account, each
connection gets its own, so two orders from the same connection will not trade
with each other; `scripts/seed_orders.py` therefore seeds the book but no
longer produces trades. `GET_BOOK` is answered on the matching thread, after
everything the connection has already sent.

`tests/verify_get_book.py` and `tests/verify_market_data.py` exercise a running
server; `dashboard.py` (Streamlit) polls it.

## Known limitations

- The TCP server is a demo: one thread per connection, each `read()` is
  treated as one request, no authentication (any client may pass another
  account id), and every new symbol name allocates a book of about 73 MB.
  Trades are broadcast from the matching thread, so a subscriber that stops
  reading stalls its shard.
- Order ids must be unique among live orders. This is not checked; reusing the
  id of a resting order leaves the older order uncancellable by id.
- Commands are batched per producer thread. Call `flush()` (or `drain()`) or
  the tail of a batch never reaches the engine; a thread that exits without
  flushing loses it. Batches are keyed by shard index, so a thread should
  drive one `Exchange` at a time.
- `drain()` returns when the queues are empty, which can be slightly before
  the last batch has been processed. `reset()` waits a fixed 20 ms. Use
  `queryBook()` when a read must come after earlier commands.
- Clearing tombstones rehashes the whole order index. For the default 64 MB
  table that is a pause of a few milliseconds on that shard, roughly once per
  million fills and cancels.
- A book's memory is reserved up front and never shrinks.
- Thread pinning is available on Linux only and is off by default
  (`Exchange::setThreadPinning`, or `--pin` in the benchmark). The server
  binary turns it on.
- `StpQualifier` is carried on orders but not consulted: cancel-newest always
  applies.
