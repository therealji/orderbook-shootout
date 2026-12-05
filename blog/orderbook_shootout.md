# The Order Book Shootout: C++ vs Rust vs Go

*Three functionally identical limit-order-book matching engines, head to head*

I had a C++ matching engine sitting in a repo from a previous project — a
fork of Piyush Kumar's open-source
[order-matching-engine](https://github.com/PIYUSH-KUMAR1809/order-matching-engine)
that I had been reworking — and a decision to make: stick with C++, or move
to Rust or Go for the larger system I was building next. The honest answer
was "I don't know" — every language-comparison post I read either
cherry-picked a microbenchmark or hand-waved past the bits I actually cared
about. So I built the same engine three times, made them all pass
equivalent unit suites and the same verification harness, fed them the
identical order stream, and measured.

This post walks through the architecture, four design iterations on the
C++ side (which the Rust and Go ports inherit), and the saturation and
memory-pressure benchmarks across all three implementations. The code and
the raw results are at
[github.com/therealji/orderbook-shootout](https://github.com/therealji/orderbook-shootout).

The TL;DR, if you're in a hurry:

| Port | Throughput, no latency tracking | Throughput at saturation, latency tracked | Median latency below saturation |
|---|---:|---:|---:|
| **C++** | 61 M orders/sec | 31 M orders/sec | 41 µs |
| **Rust** | 50 M orders/sec | 30 M orders/sec | 34 µs |
| **Go** | 31 M orders/sec | 24 M orders/sec | 57 µs |

These are medians over repeated runs; the ranges are further down. With
latency tracking switched on, C++ and Rust are indistinguishable and Go is
about a fifth behind. With it off, C++ leads Rust by about a fifth and Go
runs at half of C++. All three are fed the identical order stream and
report identical trade counts, and in all three the memory used to index
orders stays the same size no matter how many order IDs go by.

---

## What we're building

A matching engine for a continuous limit-order book. The contract is the
classic one:

- Limit and market orders, two sides (buy / sell).
- **Price-time priority** — best price first, FIFO within a price level.
- Partial fills with the remainder posting at the limit price, or dropped
  for immediate-or-cancel orders; fill-or-kill orders fill completely or
  not at all.
- Self-trade prevention: an order that would match its own account's
  resting order is cancelled at that point.
- A spend cap on market buys.
- Cancellation by order ID, checked against the owning account.
- Multiple symbols, each with its own book.
- Trades emitted via callback as they match.

No hidden or iceberg orders, no stop orders, no auctions. The matching
nucleus around which more sophisticated systems are built.

---

## Architecture (shared across all three ports)

After several iterations the three implementations converged on the same
architecture and the same algorithms. Only the language and its runtime
differ.

```mermaid
flowchart TB
    Client[Producer Threads<br/>BUY · SELL · CANCEL]
    Router[Symbol → Shard<br/>routing]
    Batch[Thread-local 256-command<br/>producer batches]

    Client --> Router
    Router --> Batch

    subgraph S0[Shard 0]
        direction TB
        Q0[Ring Buffer<br/>spinlock MPMC<br/>65 536 commands]
        W0[Worker Thread / Goroutine<br/>pop_batch 256]
        OB0[OrderBook · Symbol A]
        OB0b[OrderBook · Symbol C]
        Q0 --> W0 --> OB0
        W0 --> OB0b
    end

    subgraph S1[Shard 1]
        direction TB
        Q1[Ring Buffer]
        W1[Worker Thread / Goroutine]
        OB1[OrderBook · Symbol B]
        OB1b[OrderBook · Symbol D]
        Q1 --> W1 --> OB1
        W1 --> OB1b
    end

    subgraph Sn[Shard N]
        direction TB
        Qn[Ring Buffer]
        Wn[Worker Thread / Goroutine]
        OBn[OrderBook · Symbol ...]
        Qn --> Wn --> OBn
    end

    Batch -->|push_batch| Q0
    Batch -->|push_batch| Q1
    Batch -->|push_batch| Qn

    OB0 --> Trades[Trade Callback]
    OB1 --> Trades
    OBn --> Trades

    Trades --> Subs[Subscribers · TCP broadcast]
```

Zoom into a single OrderBook:

```
OrderBook (one per registered symbol, lives on exactly one shard)
│
├── bid_mask : PriceBitset       (1 bit per price, 100k bits)
├── ask_mask : PriceBitset       u64::trailing_zeros / leading_zeros
│                                 to jump to the next non-empty level
├── bids[]   : PriceLevel * 100k   ──┐
│   ┌──────────────────────────────┐ │
│   │ orders[] : slot pool         │ │  Free-list overlay:
│   │ head_slot ──→ active queue   │ │  - active orders in FIFO
│   │ tail_slot ←─── linked        │ │    linked list via prev/next
│   │ free_head ──→ free slots     │ │  - freed slots in singly-linked
│   └──────────────────────────────┘ │    free list, reused on add
├── asks[]   : PriceLevel * 100k   ──┘
│
└── id_to_location : Flat hash map
    OrderID → (side, price, slot)
    Open-addressed, SplitMix64, linear probe,
    tombstones, never more than 50 % full.
    Memory tracks live orders, not history.
```

Key design choices and what they each buy you:

| Component | Choice | Why |
|---|---|---|
| Per-shard ownership | One OrderBook accessed by one worker | No locks in the matching path; share-by-communicating |
| Ring buffer | Spinlock MPMC, 256-batch push/pop | Producer-batched amortises the queue lock; spinlock survives x86 pause / arm yield |
| Price-level storage | Flat `Vec<PriceLevel>` indexed by price, 100k entries | O(1) level lookup; level-empty detection via bitset |
| Bitset scan | u64 word array + intrinsics | Skips empty prices 64 at a time: a linear scan over at most ~1 560 words, usually one or two |
| Order storage | Slot pool with intrusive doubly-linked list | O(1) insert / cancel / iterate, FIFO preserved |
| Free-list overlay | Cancelled / filled slots return to per-level free list | A level's storage is bounded by its peak number of *live* orders, not by cumulative history |
| ID index | Flat open-addressed hash map | Sparse 64-bit IDs (UUIDs, monotonic, whatever) cost nothing extra |

Same set of choices in all three languages. The architecture diagram and
the table above describe the C++, Rust, and Go ports equally.

---

## The four design iterations (C++)

The design work happened in C++, in four iterations. (The Rust and Go ports
were first written against an earlier one and then brought up to the final
design; their earlier versions are in each port's `backups/` too.) Each
iteration was driven by a specific failure mode for a long-running engine,
and each one is worth seeing because the numbers tell the story.

### Iteration 1 — `monotonic_buffer_resource` + lazy deletion

The starting point. Each `OrderBook` owns a 512 MB `std::pmr::monotonic_buffer_resource` for slab-style allocation, and cancelled / filled orders are marked `active = false` but never removed from their level's vector.

Problems:
- **5 GB per `Exchange`** at construction (10 books × 512 MB).
- `pool.release()` in `reset()` invalidates buffers while the `pmr::vector`s still hold capacity pointing into them — undefined behaviour that happens to work most of the time on the standard benchmark.
- Cancelled orders accumulate forever in any level that doesn't fully clear (the *iceberg + chaff* case).

### Iteration 2 — `unsynchronized_pool_resource`

Swap the monotonic arena for a pooled allocator with size-class buckets. Memory tracks the actual working set instead of pre-allocating 512 MB up front. The pool also recycles vector-growth buffers, so the 1→2→4→8 capacity doublings stop leaking.

Wins:
- The 5 GB of arenas is gone. Peak memory in the throughput benchmark drops from 6.6 GB to 2.4 GB; what remains is dominated by the order index, at this stage a vector of 10 M 16-byte entries (about 150 MB) per book.
- The `pool.release()` bug goes away because we don't call it any more.

### Iteration 3 — Free-list overlay

The pool-resource change fixes allocator-level concerns but doesn't address lazy deletion. A level with one persistent resting order and a stream of cancellations grows monotonically in the slot vector.

Fix: every `PriceLevel` gets an intrusive doubly-linked list embedded in its slot vector. Active orders form the FIFO queue; freed slots form a free list. Cancel and fill both unlink in O(1) and return the slot to the free list — which is reused on the next add.

The matcher walks via `head_slot → next → next → …`. It never iterates past corpses again.

### Iteration 4 — Hash-map `idToLocation`

The last remaining unbounded-growth source. The original `std::vector<OrderLocation>` was indexed by `OrderId`. A `static atomic<OrderId> nextId` in the TCP server (mirrored by whatever sequencer you'd run in production) climbs without recycling, and the vector is resized to twice the ID whenever an ID falls outside it, so it ends up sized to as much as `2 × max-ID-ever-seen` at 16 bytes per entry. At 10 k orders/sec for a week, that's about 180 GB per book.

Replacement: a custom open-addressed flat hash map with linear probing, SplitMix64 finalising hash, tombstones, and a 50 % load-factor ceiling. The match path now also calls `id_to_location.erase(filled_id)` so the map tracks live orders, not history.

This is the iteration that removed the last thing growing without bound. It was not free — the cost shows up in the numbers below.

### What each iteration cost and bought

All four checkpoints, rebuilt from `backups/` and run in one session with
the same harness. Every figure is a median over repeated runs:

| Checkpoint | Throughput, no latency tracking | Median latency below saturation | Peak memory in that benchmark | Match latency behind 50 000 cancelled orders |
|---|---:|---:|---:|---:|
| 1. Monotonic arena, lazy delete | 139 M orders/sec | 17.4 µs | 6.6 GB | — |
| 2. Pool resource, lazy delete | 146 M orders/sec | 18.0 µs | 2.4 GB | 115 µs |
| 3. + free-list overlay | 102 M orders/sec | 18.5 µs | 2.4 GB | 4.6 µs |
| 4. + hash-map order index | 64 M orders/sec | 33.4 µs | 1.6 GB | — |

(Checkpoints 1 and 2 are the same speed to within run-to-run noise. The
cancelled-order test was only run on checkpoints 2 and 3: nothing in the
fourth changes how a level is walked, and the current engines, which
carry the fourth design, are in the results below.)

The safety work was not free. The free-list overlay costs about 30 % of
raw throughput, and the hash map costs a further 37 % and roughly doubles
the median latency below saturation: every order that rests or is removed
now touches a 64 MB table at an effectively random spot, where the vector
it replaced was indexed sequentially. The final design runs at less than
half the speed of the original. What that buys is an engine whose latency
does not degrade behind cancelled orders and whose memory does not grow
with the number of orders it has ever seen.

One more cost of the hash map: once live entries and tombstones together
fill half the table, it is rebuilt at the same size to drop the
tombstones. For the default 64 MB table that is a pause of a few
milliseconds on that shard, roughly once per million fills and cancels.

![C++ design iterations](images/cpp_design_iterations.png)

The saturation chart for the same four checkpoints, this time with latency
tracking on. Below saturation the extra per-order cost of the hash map is
visible as the higher P50 line. At saturation the picture inverts: the
three vector-indexed checkpoints level off at about 26 M orders/sec and
the hash-map one at about 31 M, even though without tracking the former
are far faster. I have not run that down. What it does show is that at
saturation this benchmark is limited by the latency tracking itself, not
by the engine — more on that below — so the throughput column above is
the one to judge the designs by.

These checkpoints predate the order semantics (time-in-force, self-trade
prevention, accounts) and use that era's harness and a smaller order
record. Compare them with each other, not with the three-way numbers in
the rest of this post.

---

## What the Rust and Go ports look like

Both carry the final C++ design — free-list overlay, custom open-
addressed hash map, eager erase-on-fill, 1 M live-order reserve in
the hash map at construction. The hash map implementations are the same
algorithm line for line: same SplitMix64 finaliser, same linear
probing, same tombstone strategy, same load-factor threshold.

Where they necessarily differ:

| Concern | C++ | Rust | Go |
|---|---|---|---|
| Allocation strategy | `std::pmr::unsynchronized_pool_resource` | System allocator + `Vec` growth | Runtime allocator + GC |
| Concurrency primitives | `std::jthread`, custom spinlock | `std::thread`, custom spinlock | `goroutine`, custom spinlock + atomics |
| Thread-local batching | `thread_local` `CommandBatch[N]` | `thread_local!` `RefCell<Vec<…>>` | Explicit `Submitter` per goroutine |
| Borrow checker workaround | n/a | Disjoint-field `&mut` split in matcher | n/a |
| Pin to core | optional, Linux only (`pthread_setaffinity_np`), off by default | not available (standard library only) | not available (we avoided `golang.org/x/sys/unix`) |
| Command record | 72-byte union | 72-byte enum | 96-byte struct (no unions) |
| Latency clock | `steady_clock` | `Instant` | `time.Since` (monotonic) |
| ID type | `uint64_t` | `u64` | `uint64` |

The Go port's main structural concession to the language: there's
no real thread-local storage for goroutines, so each producer goroutine
holds a `Submitter` object that owns its per-shard command batches. In
the benchmark and TCP server this is set up at goroutine entry. Same
correctness, slightly different shape.

Nothing is pinned in any of the benchmarks. The C++ engine can pin its
threads on Linux, but that is off unless asked for, so that the three
ports run the same way everywhere.

---

## How we measure

Three benchmark modes drive the rest of the post. In all of them every
order is a limit order from the same seeded generator — 21 price levels,
quantities 1–100, an even split of buys and sells, no cancels — so each
port processes exactly the same stream and must report exactly the same
number of trades. They do.

### Standard mode — throughput with nothing else going on

Each producer thread replays a pool of 200 000 pre-generated orders 50
times, 10 M orders per thread, as fast as the queues will take them. No
timestamps are taken. The binary does ten such runs; I report the median
run and the range.

One caveat. Because the pool is replayed, order IDs repeat, and a resting
order's index entry is simply overwritten when its ID comes round again.
The order index therefore stays much smaller here than it would with
unique IDs. Read this number as an upper bound.

### `--rate-curve` — the saturation curve

For each of 14 target submission rates from 1 M to 200 M orders/sec:

1. Spawn `hardware_concurrency() / 2` producer threads.
2. Each thread paces submissions with deadline scheduling — submit
   256-order bursts, then spin-wait until the next batch deadline.
3. For every taker order whose match generates a trade, record latency
   from `submit_order` call to trade callback firing.
4. After 1 s of running (or 2 M orders per thread, whichever comes
   first), report P50 / P99 / max / avg latency and actual achieved
   throughput. Order IDs are unique within a run.

The point is to see where the engine stops being able to keep up — when
actual throughput peels off the y=x line — and what happens to tail
latency as you approach and exceed that point.

Three things to know before reading these numbers:

- **The latency is end to end.** It includes the time an order waits in
  the producer's 256-order batch and in the shard's queue, not just the
  match. Below saturation the median is mostly the time the worker takes
  to get through the burst an order arrived in.
- **Past saturation the latency is the queue.** The 65 536-entry queue
  is simply full, so every order waits roughly queue size ÷ per-shard
  throughput. It says nothing more about the engine than the throughput
  figure already did.
- **Tracking latency is itself expensive.** It adds a clock read and a
  timestamp store for every order on the producer side, and on the worker
  side a timestamp load, an increment of a counter shared by all workers
  and a store, for every trade. Switching it on in standard mode
  (`--latency`), with nothing else changed, takes C++ from 61 M to 35 M
  orders/sec, Rust from 50 M to 31 M and Go from 31 M to 24 M.

A single pass of this sweep is not a measurement: the same binary can
move by 10 % or more from one pass to the next. So the whole sweep is run
five times with the three ports interleaved, and I report medians and
ranges.

### `--memory-curve` — the iceberg + chaff stress test

At a single price level:

1. Submit one persistent ask (the iceberg).
2. Submit `N` add-then-cancel pairs at the same price — these are the
   chaff that lazy-deletion accumulates forever.
3. Submit a second persistent ask.
4. Submit one big bid that fully fills both bookends, recording the
   match latency.
5. Reset and repeat 30 times to get a percentile.

Sweep `N` from 0 to 50 000. Lazy deletion makes the matcher walk past
every corpse on the big match — O(N) work. The free-list overlay
unlinks them on cancel — O(1) work regardless of N.

This is the workload that catches a failure mode a standard rate
benchmark hides: cancelled orders piling up at a level that never fully
clears. Note what is being timed: the bid's trip from the submitting
thread through the queue to the worker and back out through the callback.
The match itself is a small part of those few microseconds.

### Test hardware

- Apple M1 Max (8 performance + 2 efficiency cores), 64 GB, macOS 15
- 5 producer threads and 5 worker threads in one engine; nothing is pinned
- 10 symbols registered; each producer drives one symbol on its own
  shard, so five books are active
- C++ with Apple clang 17 at `-O3 -march=native` with LTO; Rust 1.95,
  edition 2024, fat LTO; Go 1.27
- Latency in nanoseconds from each language's monotonic clock, measured
  submit → callback
- A desktop in ordinary use, not an isolated benchmark host — one more
  reason for the repeated passes. Treat the absolute numbers as
  indicative and the comparisons between ports as the result.

---

## Results: throughput and saturation

Without latency tracking first, since that is the cleanest look at the
engines themselves (median of ten runs, range in brackets):

| | C++ | Rust | Go |
|---|---:|---:|---:|
| Throughput, M orders/sec | 61.3 (58.6–62.7) | 50.4 (46.3–54.6) | 31.2 (29.2–31.6) |

C++ is ahead of Rust by about a fifth, and Go runs at half of C++ and a
little over 60 % of Rust.

Now the saturation sweep, with latency tracked.

![Latency vs saturation](images/latency_vs_saturation.png)

**Top panel** — actual throughput vs target submission rate. All three
ports track the dashed `y = x` line up to 20 M orders/sec, then level
off: C++ and Rust at about 30 M, Go at about 24 M. Throwing more producer
rate at the engine past those points does nothing useful — the ring
buffers fill and the producers wait.

**Middle panel** — P50 latency vs achieved throughput. Below saturation
C++ and Rust sit between 30 and 46 µs and Go between 54 and 79 µs. That
is roughly the time each takes to work through one 256-order burst,
because trades are reported once per batch. At the 20 M target all three
have started to queue, Go much more so (a 2.7 ms median against about
0.35 ms). Past saturation they jump to 9–12 ms: the queue is full.

**Bottom panel** — P99 latency. Below saturation the P99s are 3–8 ms for
all three, two orders of magnitude above the medians, with no consistent
ordering between the ports. I read that as scheduling noise rather than
anything in the engines — nothing is pinned, idle workers yield, and the
machine was in use — but I have not profiled it.

Selected rows (each cell is the median of five passes):

| target | **C++** actual | **C++** P50 | **C++** P99 | **Rust** actual | **Rust** P50 | **Rust** P99 | **Go** actual | **Go** P50 | **Go** P99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 M | 1.0 M | 33 µs | 4.6 ms | 1.0 M | 35 µs | 4.8 ms | 1.0 M | 54 µs | 3.3 ms |
| 5 M | 5.0 M | 38 µs | 7.6 ms | 5.0 M | 31 µs | 7.6 ms | 5.0 M | 56 µs | 6.1 ms |
| 10 M | 10.0 M | 46 µs | 7.9 ms | 10.0 M | 45 µs | 6.8 ms | 10.0 M | 79 µs | 8.0 ms |
| 20 M | 19.8 M | 0.34 ms | 10.9 ms | 19.9 M | 0.37 ms | 9.6 ms | 19.5 M | 2.7 ms | 17.4 ms |
| 40 M | 31.0 M | 9.4 ms | 15.9 ms | 29.8 M | 9.2 ms | 16.2 ms | 23.7 M | 12.0 ms | 20.9 ms |
| 100 M | 31.0 M | 9.3 ms | 18.6 ms | 28.7 M | 9.4 ms | 18.1 ms | 24.5 M | 12.0 ms | 18.7 ms |
| 200 M | 31.2 M | 9.5 ms | 16.1 ms | 30.2 M | 9.4 ms | 18.3 ms | 23.4 M | 12.1 ms | 21.5 ms |

And the summary over every saturated point (targets of 40 M and above,
five passes, so 45 samples per port) and every point at 10 M and below:

| | C++ | Rust | Go |
|---|---:|---:|---:|
| Saturated throughput, M orders/sec: median (range) | 30.7 (25.7–33.5) | 30.3 (27.9–32.9) | 24.2 (17.7–25.1) |
| P50 / P99 at saturation | 9.4 / 16.6 ms | 9.4 / 16.5 ms | 12.0 / 19.5 ms |
| P50 / P99 at 10 M and below | 41 µs / 6.5 ms | 34 µs / 6.4 ms | 57 µs / 4.9 ms |

The take-away: **with latency tracked, C++ and Rust cannot be told apart
— their medians differ by about 1 % while a single port's own passes
differ by about 10 % — and Go is about 20 % behind.** Go's higher latency at
saturation is the same fact seen through a full queue of fixed size, not
a separate finding.

Put next to the untracked numbers, that says something about the
benchmark as much as about the languages. Tracking costs the faster
engine more, so it compresses the field: a 2× gap between C++ and Go
without tracking becomes a 1.27× gap with it. The older C++ checkpoints
made the same point from the other side — much faster untracked, no
faster tracked. The untracked figures are the better guide to what the
engines can do; the tracked ones are what you get while watching this
closely.

I have not profiled where Go's deficit comes from. One structural
difference is known: Go has no unions, so its command record is 96 bytes
against 72 in C++ and Rust, which is a third more memory through every
queue. Beyond that the usual suspects apply — bounds checks, the
scheduler, the collector — but that is a guess, not a measurement.

---

## Results: memory curve (the iceberg + chaff test)

![Memory curve](images/memory_curve.png)

Latency of a single match as the number of orders added and then
cancelled at the matched price level grows.

The line to look at first is the blue one that climbs away from the rest.
That's the C++ checkpoint with lazy deletion. Beyond a few hundred
cancelled orders it grows linearly, about 2.2 ns per cancelled order —
the matcher really does walk every corpse. At 50 000 corpses we're at
115 µs per match, and there is no upper bound.

The other C++ lines and the Rust line stay within a microsecond or two
of where they started across the whole range. The matcher never sees the
cancelled orders because they were unlinked from the active queue the
moment they were cancelled.

Go's line is not flat: it drifts from about 4 µs up to about 12 µs. That
is not the matcher walking anything — the level holds the same two
orders however large N is — so the extra time is somewhere on the
hand-off between the submitting goroutine and the worker, after a long
run of add-and-cancel traffic. I have not pinned down where. It grows
more than ten times more slowly than the lazy-delete line, and
sub-linearly, but it is there.

Numerical version (median latency in microseconds; each value is the
median over three passes of 30 trials):

| N | C++ checkpoint, lazy delete | C++ checkpoint, free list | C++ | Rust | Go |
|---:|---:|---:|---:|---:|---:|
| 0 | 4.3 | 4.1 | 4.8 | 4.5 | 3.9 |
| 100 | 4.6 | 4.2 | 4.5 | 4.8 | 2.9 |
| 1 000 | 6.6 | 4.7 | 4.5 | 5.3 | 6.0 |
| 10 000 | 26.7 | 4.9 | 6.2 | 5.1 | 8.5 |
| 50 000 | **115.0** | 4.6 | 6.1 | 5.2 | 11.6 |

At 50 000 cancelled orders the lazy-delete design is 19× slower than the
current C++ engine, 22× slower than Rust and 10× slower than Go, and the
gap widens for as long as the level stays occupied. This isn't a "ship
faster hardware" problem — it's an algorithmic one, and it has the same
shape in any language. Don't carry corpses.

---

## Memory at scale

Each `Exchange` here has 10 symbols and 5 worker threads. The first
column is what a book reserves before it has seen an order; the second
is the peak resident memory of the whole throughput benchmark, which
leaves a couple of million orders resting in each active book.

| Design | Reserved up front | Peak in the throughput benchmark |
|---|---:|---:|
| 1. Original C++ (monotonic arena, lazy delete, vector index) | 6.6 GB (10 × (512 MB arena + 153 MB index + 9 MB of levels)) | 6.6 GB |
| 2. C++ pool resource | 1.6 GB (10 × (153 MB + 9 MB)) | 2.4 GB |
| 3. C++ pool + free-list | 1.6 GB | 2.4 GB |
| 4. C++ + hash-map index | 0.7 GB (10 × (64 MB + 9 MB)) | 1.6 GB |
| **Current C++ / Rust / Go** | **about 0.75 GB** | **1.9 / 1.8 / 2.2 GB** |

(Sizes in this section use 1 GB = 1024 MB.)

(The current engines peak higher than checkpoint 4. The obvious suspect
is the order record, which grew from 48 to 64 bytes when accounts and
time-in-force were added, but I have not broken the difference down.)

None of that is the interesting part. The interesting part is what
happens over time. The vector-indexed designs resize the index to twice
any order ID that falls outside it, at 16 bytes per entry, so with a
global ID sequence a book's index heads towards `2 × max-ID-ever-seen ×
16 bytes`. At 10 k orders/sec sustained:

| Duration | Vector index (per book), up to | Hash-map index (per book) |
|---|---:|---:|
| 8 hours | 8.6 GB | 64 MB |
| 24 hours | 25.7 GB | 64 MB |
| 7 days | 180 GB | 64 MB |
| 30 days | 772 GB | 64 MB |

The hash map's size is set by *concurrent live orders*, not by
*cumulative orders ever submitted*. It is sized up front, 64 MB per
book, and grows only if a book holds more than about half a million
live orders at once. A unit test pins this down: three million order
lifecycles with IDs climbing past 10¹², two thousand live at a time, and
the table is the same size at the end as at the start.

---

## Performance summary

Pulling everything together for the three current engines (medians, with
ranges where there are several runs):

| Metric | C++ | Rust | Go |
|---|---:|---:|---:|
| Throughput, no latency tracking (M orders/sec) | 61.3 (58.6–62.7) | 50.4 (46.3–54.6) | 31.2 (29.2–31.6) |
| **Throughput at saturation, latency tracked (M orders/sec)** | **30.7 (25.7–33.5)** | **30.3 (27.9–32.9)** | **24.2 (17.7–25.1)** |
| P50 latency below saturation | 41 µs | 34 µs | 57 µs |
| P99 latency below saturation | 6.5 ms | 6.4 ms | 4.9 ms |
| P50 / P99 latency at saturation | 9.4 / 16.6 ms | 9.4 / 16.5 ms | 12.0 / 19.5 ms |
| Match latency behind 50 000 cancelled orders | 6.1 µs | 5.2 µs | 11.6 µs |
| Peak memory in the throughput benchmark | 1.9 GB | 1.8 GB | 2.2 GB |
| Order index grows with ID history | no | no | no |
| Unit tests | 69 | 74 | 76 |
| `--verify` (100 000 buys × 100 000 sells) | ✓ | ✓ | ✓ |
| Same trade counts on the shared order stream | ✓ | ✓ | ✓ |
| External dependencies | GoogleTest, tests only | none | none |
| Measured on | macOS | macOS | macOS |

The first row is the number you would see in a post that didn't measure
latency: what the engine does when nothing is watching it. The second is
what it does while every trade is being timed, and it is a lower number
for all three — much lower for the faster two. Which one matters depends
on whether your production system will be doing that kind of per-order
bookkeeping on the hot path.

Nothing here was measured on Linux. The code is written to build there,
and the benchmarks run unpinned there too, but that is outside what this
post tested.

---

## Lessons

A few things I wasn't sure of when I started this and now am.

**Algorithm choice moved the numbers more than language choice did.**
The four C++ iterations took the iceberg test from 115 µs and climbing
to about 6 µs and flat, and took a book's order index from tens of
gigabytes after a day to a fixed 64 MB. They also cost more than half of
the engine's raw throughput. Each of those swings is bigger than the gap
between C++ and Rust, and the last is as big as the gap between C++ and
Go. None of them came from changing language.

**Rust is close to C++; how close depends on what you measure.** With
latency tracked, the two are indistinguishable. Without it, C++ is about
20 % ahead on this workload — Rust 1.95, edition 2024, fat LTO, against
clang at `-O3 -march=native` with LTO. The borrow checker's price was
small: the matcher has to split the book into disjoint field borrows so
that the level, the bitset and the id-map can be mutated in the same
scope, which is a few lines of code.

**Go's gap depends on what you measure too.** About 20 % behind with
latency tracked; half of C++'s throughput without. That buys goroutines,
easier concurrency primitives and no manual lifetimes. Whether it's a
good trade depends on what you're optimising for — if your bottleneck is
engineer time, Go is a strong choice and the gap is invisible behind
whatever your real bottleneck is. If your bottleneck is the matching
path itself and you can afford the engineering overhead, C++ or Rust.

**Benchmark the benchmark.** An earlier version of the C++ harness kept
a counter that the workers update on every trade next to variables the
producer threads read. Depending on where the stack happened to land —
which depends on things as irrelevant as the size of the environment —
the same binary reported anything from 18 M to 31 M orders/sec. A
difference that size is easy to mistake for a difference between designs
or between languages; it was false sharing in the measuring code.
Padding the counter onto its own cache line fixed it. Re-running the old
checkpoints afterwards then showed that latency tracking itself, not the
engine, sets the ceiling at saturation. I now only trust a number that survives being run several
times, and I want to know what the instrumentation costs before I read
anything into it.

**The biggest win was understanding the workload.** The original
benchmark — small dense IDs, no cancels, most orders matching quickly —
was a best case for almost every data structure. It ran straight past
three problems: the `pool.release()` aliasing bug, the unbounded
`idToLocation` growth, and cancelled orders piling up inside a level.
The first two I found by reading the code with a long-running session
in mind; the third only became visible, and measurable, once the
iceberg-plus-chaff micro-benchmark modelled it. If you're going to
benchmark a system, model the failure modes, not the happy path.

**Choose your allocator strategy carefully.** The journey from
`monotonic_buffer_resource` to `unsynchronized_pool_resource` to a
custom flat hash map looked at first like three independent
optimisations. It was actually one decision repeated three times: stop
pre-allocating for the maximum case and start sizing for the live case.
A 5 GB up-front allocation is "fast" only until you realise how
little of it is ever hot.

---

## Reproducing

The code, the benchmarks, and the plotting scripts are in one repository,
[therealji/orderbook-shootout](https://github.com/therealji/orderbook-shootout):
three sibling directories — `order-matching-engine-cpp`,
`order-matching-engine-rust`, and `order-matching-engine-go` — plus
`scripts/` and `results/`. The Rust and Go ports use only their standard
libraries; the C++ build fetches GoogleTest for its unit tests.

```bash
git clone https://github.com/therealji/orderbook-shootout.git
cd orderbook-shootout

# Build all three
(cd order-matching-engine-cpp && mkdir -p build && cd build && cmake .. && make -j)
(cd order-matching-engine-rust && cargo build --release)
(cd order-matching-engine-go && go build -o bin/benchmark ./cmd/benchmark)

# Verify correctness across all three
python3 scripts/run_verification.py

# Saturation benchmark: five interleaved passes, medians, plot
pip install -r scripts/requirements.txt   # just matplotlib (Debian/Ubuntu: apt install python3-matplotlib)
python3 scripts/latency_curve.py --passes 5

# Memory benchmark, then plot
order-matching-engine-cpp/build/src/benchmark --memory-curve       > results/cpp_mem_curve_hashmap.csv
order-matching-engine-rust/target/release/benchmark --memory-curve > results/rust_mem_curve.csv
order-matching-engine-go/bin/benchmark --memory-curve              > results/go_mem_curve.csv
python3 scripts/compare_memory_curve.py
```

Six suites should pass (unit tests plus `--verify` for each port), and
the `trades` column of the three rate-curve CSVs should be identical.
The five-pass saturation run takes a few minutes. The lazy-delete and
free-list lines in the memory plot, and the four-iteration chart, come
from older C++ checkpoints; `order-matching-engine-cpp/backups/ROLLBACK.md`
shows how to rebuild each one.

The architecture is the same in all three languages, and so are the data
structures. What's left to compare is the language and its runtime —
which is exactly what I wanted to know in the first place.

---

*Benchmark CSVs and the iterative C++ history are all preserved in the
[repo](https://github.com/therealji/orderbook-shootout). If you want to
retread the four-step C++ design journey yourself, every checkpoint is in
`backups/` with instructions for rebuilding it.*
