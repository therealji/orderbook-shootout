#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <numeric>
#include <sstream>
#include <thread>
#include <vector>

#include "Exchange.hpp"

namespace {
// A counter that the worker threads update on every trade must not share a
// cache line with anything the producer threads read in their submit loop.
// When it does, the two sides fight over the line and measured throughput
// swings by tens of percent depending on where the stack happens to land.
// 128 bytes covers Apple Silicon's 128-byte lines as well as x86's 64.
template <typename T>
struct alignas(128) Isolated : std::atomic<T> {
  using std::atomic<T>::atomic;
  using std::atomic<T>::operator=;
};

static std::unique_ptr<std::atomic<int64_t>[]> submissionTimes;
static std::vector<long long> latencies;
static Isolated<size_t> latencyIndex{0};
static bool measureLatency = false;

// SplitMix64 with a plain modulo for ranges. The Rust and Go benchmarks use
// the identical generator and draw order (side, price, quantity), so all
// three ports are fed the same order stream and must report the same trade
// counts. (std::uniform_int_distribution is implementation-defined, so it
// cannot be reproduced portably in the other languages.)
struct ThreadRng {
  uint64_t state;
  explicit ThreadRng(uint64_t seed) : state(seed + 0x9E3779B97F4A7C15ULL) {}
  uint64_t next() {
    state += 0x9E3779B97F4A7C15ULL;
    uint64_t z = state;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }
  uint64_t uniformInclusive(uint64_t low, uint64_t high) {
    if (high <= low) return low;
    return low + next() % (high - low + 1);
  }
};

// Set by --threads N; 0 means "half the logical CPUs".
static int threadOverride = 0;

// Number of producer threads, which is also the number of worker shards.
int producerThreads() {
  if (threadOverride > 0) return threadOverride;
  return std::max(1, static_cast<int>(std::thread::hardware_concurrency()) / 2);
}

// Producer i drives symbol i on shard i, so there must be at least one
// symbol per producer. Ten are registered when there are fewer producers
// than that. (With a fixed ten, producers beyond the tenth would be sending
// to shards that hold no book for their symbol, and those orders would be
// dropped while still being counted as throughput.)
int symbolCount(int numThreads) { return std::max(10, numThreads); }

// Only has an effect with --pin, and then only on Linux.
void pinThreadWithOffset(int threadId) {
  Exchange::pinThread(threadId + producerThreads());
}

void benchmarkWorker(Exchange &engine, const std::vector<Order> &orders,
                     int threadId, int iterations,
                     std::chrono::nanoseconds *totalWait = nullptr) {
  pinThreadWithOffset(threadId);

  std::chrono::nanoseconds localWait{0};

  for (int i = 0; i < iterations; ++i) {
    for (const auto &order : orders) {
      if (measureLatency) {
        submissionTimes[order.id].store(
            std::chrono::steady_clock::now().time_since_epoch().count(),
            std::memory_order_relaxed);
      }
      engine.submitOrder(order, threadId);
    }
  }

  engine.drain();

  if (totalWait) {
    *totalWait = localWait;
  }
}

void runVerification() {
  std::cout << "\n=== Running Deterministic Verification Mode ===\n";

  int numThreads = 2;
  Exchange engine(numThreads);

  std::atomic<long long> totalTrades{0};
  std::atomic<Quantity> totalVolume{0};

  engine.setTradeCallback([&](const std::vector<Trade> &trades) {
    totalTrades.fetch_add(static_cast<long long>(trades.size()),
                          std::memory_order_relaxed);
    for (const auto &t : trades) {
      totalVolume.fetch_add(t.quantity, std::memory_order_relaxed);
    }
  });

  const int ORDER_COUNT = 100000;
  const Price PRICE = 100;
  const std::string SYMBOL = "VERIFY";

  int32_t symbolId = engine.registerSymbol(SYMBOL, 0);

  std::vector<Order> buyOrders;
  std::vector<Order> sellOrders;
  buyOrders.reserve(ORDER_COUNT);
  sellOrders.reserve(ORDER_COUNT);

  // Buyers and sellers use distinct accounts so STP (production
  // semantics) never fires and the 100k×100k determinism check holds.
  const AccountId BUY_ACCOUNT = 1;
  const AccountId SELL_ACCOUNT = 2;
  for (int i = 0; i < ORDER_COUNT; ++i) {
    buyOrders.emplace_back((OrderId)(i + 1), BUY_ACCOUNT, symbolId,
                           OrderSide::Buy, OrderType::Limit, PRICE, 1);
    sellOrders.emplace_back((OrderId)(i + 1 + ORDER_COUNT), SELL_ACCOUNT,
                            symbolId, OrderSide::Sell, OrderType::Limit, PRICE,
                            1);
  }

  std::cout << "Submitting " << ORDER_COUNT << " BUY orders...\n";
  benchmarkWorker(engine, buyOrders, 0, 1);

  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  std::cout << "Submitting " << ORDER_COUNT << " SELL orders...\n";
  benchmarkWorker(engine, sellOrders, 0, 1);
  std::cout << "Waiting for matching...\n";
  std::this_thread::sleep_for(std::chrono::seconds(2));

  long long trades = totalTrades.load();
  long long vol = totalVolume.load();

  std::cout << "Verification Results:\n";
  std::cout << "  Expected Trades: " << ORDER_COUNT << "\n";
  std::cout << "  Actual Trades:   " << trades << "\n";
  std::cout << "  Expected Volume: " << ORDER_COUNT << "\n";
  std::cout << "  Actual Volume:   " << vol << "\n";

  if (trades == ORDER_COUNT && vol == ORDER_COUNT) {
    std::cout << "[PASS] Verification Successful!\n";
  } else {
    std::cout << "[FAIL] Verification Failed!\n";
    exit(1);
  }
}
}  // namespace

std::vector<std::string> splitString(const std::string &s, char delimiter) {
  std::vector<std::string> tokens;
  std::string token;
  std::istringstream tokenStream(s);
  while (std::getline(tokenStream, token, delimiter)) {
    tokens.push_back(token);
  }
  return tokens;
}

std::vector<Order> readCsv(const std::string &filename, int32_t symbolId) {
  std::vector<Order> orders;
  std::ifstream file(filename);
  if (!file.is_open()) {
    std::cerr << "Failed to open file: " << filename << "\n";
    return orders;
  }

  std::string line;
  // Skip header
  std::getline(file, line);

  OrderId nextId = 1;
  while (std::getline(file, line)) {
    if (line.empty()) continue;
    auto tokens = splitString(line, ',');
    if (tokens.size() < 5) continue;

    std::string typeStr = tokens[1];
    std::string sideStr = tokens[2];
    double priceFloat = std::stod(tokens[3]);
    double qtyFloat = std::stod(tokens[4]);

    Price price = static_cast<Price>(priceFloat * 100.0);
    Quantity qty = static_cast<Quantity>(qtyFloat * 10000.0);
    if (qty == 0) qty = 1;

    OrderSide side = (sideStr == "B") ? OrderSide::Buy : OrderSide::Sell;
    OrderType type = OrderType::Limit;

    if (typeStr == "C") continue;

    // Unique account per order: STP is exercised but never fires, so
    // replay behaviour matches the pre-parity engine.
    OrderId id = nextId++;
    orders.emplace_back(id, static_cast<AccountId>(id), symbolId, side, type,
                        price, qty);
  }

  std::cout << "Loaded " << orders.size() << " orders from " << filename
            << "\n";
  return orders;
}

void runReplay(const std::string &filename) {
  std::cout << "=== Running Replay Mode ===\n";
  std::cout << "Loading market data from " << filename << "...\n";

  int numThreads = 1;
  Exchange engine(numThreads);
  int32_t symbolId = engine.registerSymbol("REPLAY", 0);

  auto orders = readCsv(filename, symbolId);
  if (orders.empty()) {
    std::cerr << "No orders loaded. Exiting.\n";
    return;
  }

  std::cout << "Starting replay of " << orders.size() << " orders...\n";

  int iterations = 10000000 / std::max(1, (int)orders.size());
  if (iterations < 1) iterations = 1;

  std::cout << "Replaying dataset " << iterations << " times ("
            << (orders.size() * iterations) << " total ops)...\n";

  auto start = std::chrono::steady_clock::now();

  benchmarkWorker(engine, orders, 0, iterations);

  auto end = std::chrono::steady_clock::now();
  std::chrono::duration<double> diff = end - start;

  long long totalOps = (long long)orders.size() * iterations;
  long long tput =
      static_cast<long long>(static_cast<double>(totalOps) / diff.count());

  std::cout << "Replay Complete:\n";
  std::cout << "  Time: " << diff.count() << "s\n";
  std::cout << "  Total Ops: " << totalOps << "\n";
  std::cout << "  Throughput: " << tput << " orders/sec\n";
}

void runRateCurve() {
  std::cout << "target_rate,actual_throughput,trades,avg_lat_ns,p50_lat_ns,p99_lat_ns,max_lat_ns,sample_count\n";
  std::cout.flush();
  std::vector<long long> rates = {
      1000000LL,   2000000LL,   5000000LL,   10000000LL,  20000000LL,
      40000000LL,  60000000LL,  80000000LL,  100000000LL, 120000000LL,
      140000000LL, 160000000LL, 180000000LL, 200000000LL};

  int numThreads = producerThreads();
  const int numSymbols = symbolCount(numThreads);
  std::cerr << "Running rate-curve benchmark with " << numThreads
            << " threads...\n";

  const long long MAX_ORDERS_PER_TEST = 10000000LL;
  const long long MAX_ORDERS_PER_THREAD = MAX_ORDERS_PER_TEST / numThreads;
  const double MAX_DURATION_PER_TEST = 1.0;
  const long long POOL_SIZE = 200000LL;
  const long long PACE_BATCH = 256LL;

  // Pre-generate order pool
  std::vector<std::vector<Order>> threadOrders(numThreads);
  for (int i = 0; i < numThreads; ++i) {
    threadOrders[i].reserve(POOL_SIZE);
    ThreadRng rng(static_cast<uint64_t>(i));
    for (long long j = 0; j < POOL_SIZE; ++j) {
      OrderSide side = (rng.uniformInclusive(0, 1) == 0) ? OrderSide::Buy
                                                         : OrderSide::Sell;
      Price price = static_cast<Price>(rng.uniformInclusive(10000, 10020));
      Quantity qty = static_cast<Quantity>(rng.uniformInclusive(1, 100));
      int32_t symbolId = i % numSymbols;
      // Unique account per pool entry (entries have a fixed side, so a
      // reused entry can never self-cross): STP never fires, keeping the
      // workload identical to the pre-parity engine.
      AccountId account =
          static_cast<AccountId>(i) * POOL_SIZE + static_cast<AccountId>(j) + 1;
      threadOrders[i].emplace_back((OrderId)0, account, symbolId, side,
                                   OrderType::Limit, price, qty);
    }
  }

  // Allocate latency tracking buffers (reused across rate tests)
  auto submissionTimes =
      std::make_unique<std::atomic<int64_t>[]>(MAX_ORDERS_PER_TEST + 1);
  std::vector<long long> latencyBuf(MAX_ORDERS_PER_TEST);

  // Warmup
  std::cerr << "Warmup...\n";
  {
    Exchange warmup(numThreads);
    std::vector<std::jthread> threads;
    for (int i = 0; i < numThreads; ++i) {
      threads.emplace_back([&warmup, id = i]() {
        int32_t sym = warmup.registerSymbol("WARMUP", 0);
        for (int j = 0; j < 200000; ++j) {
          warmup.submitOrder({(OrderId)j, 0, sym, OrderSide::Buy,
                              OrderType::Limit, 100, 1},
                             id);
        }
      });
    }
  }

  Exchange engine(numThreads);
  for (int s = 0; s < numSymbols; ++s) {
    engine.registerSymbol("SYM-" + std::to_string(s), -1);
  }

  for (long long target_rate : rates) {
    engine.reset();

    for (long long i = 0; i <= MAX_ORDERS_PER_TEST; ++i) {
      submissionTimes[i].store(0, std::memory_order_relaxed);
    }

    Isolated<size_t> latencyIndex{0};
    Isolated<long long> totalTrades{0};

    engine.setTradeCallback([&](const std::vector<Trade> &trades) {
      totalTrades.fetch_add(trades.size(), std::memory_order_relaxed);
      long long now = std::chrono::steady_clock::now().time_since_epoch().count();
      for (const auto &trade : trades) {
        if (trade.takerOrderId > (OrderId)MAX_ORDERS_PER_TEST) continue;
        long long submit_time = submissionTimes[trade.takerOrderId].load(
            std::memory_order_relaxed);
        if (submit_time > 0) {
          size_t idx = latencyIndex.fetch_add(1, std::memory_order_relaxed);
          if (idx < latencyBuf.size()) latencyBuf[idx] = now - submit_time;
        }
      }
    });

    long long per_thread_rate = std::max(1LL, target_rate / numThreads);
    long long target_orders =
        static_cast<long long>(per_thread_rate * MAX_DURATION_PER_TEST);
    long long per_thread_orders =
        std::max(1LL, std::min(target_orders, MAX_ORDERS_PER_THREAD));

    auto start = std::chrono::steady_clock::now();

    {
      std::vector<std::jthread> threads;
      threads.reserve(numThreads);
      for (int i = 0; i < numThreads; ++i) {
        threads.emplace_back([&, threadId = i]() {
          Exchange::pinThread(threadId + numThreads);
          auto t_start = std::chrono::steady_clock::now();
          double batch_delta_ns =
              PACE_BATCH * 1e9 / static_cast<double>(per_thread_rate);
          OrderId id_offset =
              static_cast<OrderId>(threadId) * static_cast<OrderId>(MAX_ORDERS_PER_THREAD);
          long long j = 0;
          long long batch_idx = 0;
          while (j < per_thread_orders) {
            auto target_time =
                t_start + std::chrono::nanoseconds(static_cast<long long>(
                              batch_idx * batch_delta_ns));
            while (std::chrono::steady_clock::now() < target_time) {
            }
            long long burst_end = std::min(j + PACE_BATCH, per_thread_orders);
            for (; j < burst_end; ++j) {
              Order order = threadOrders[threadId][j % POOL_SIZE];
              order.id = id_offset + static_cast<OrderId>(j) + 1;
              if ((long long)order.id > MAX_ORDERS_PER_TEST) continue;
              submissionTimes[order.id].store(
                  std::chrono::steady_clock::now().time_since_epoch().count(),
                  std::memory_order_relaxed);
              engine.submitOrder(order, threadId);
            }
            batch_idx++;
          }
          engine.drain();
        });
      }
    }

    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    long long total_orders = static_cast<long long>(numThreads) * per_thread_orders;
    long long actual_tput =
        static_cast<long long>(static_cast<double>(total_orders) / elapsed);

    size_t num_lats = std::min((size_t)latencyIndex.load(), latencyBuf.size());
    long long p50 = 0, p99 = 0, max_lat = 0, avg = 0;
    if (num_lats > 0) {
      std::sort(latencyBuf.begin(),
                latencyBuf.begin() + static_cast<std::ptrdiff_t>(num_lats));
      p50 = latencyBuf[static_cast<size_t>(num_lats * 0.50)];
      p99 = latencyBuf[static_cast<size_t>(num_lats * 0.99)];
      max_lat = latencyBuf[num_lats - 1];
      long long sum = 0;
      for (size_t i = 0; i < num_lats; ++i) sum += latencyBuf[i];
      avg = sum / static_cast<long long>(num_lats);
    }

    std::cout << target_rate << "," << actual_tput << "," << totalTrades.load()
              << "," << avg << "," << p50 << "," << p99 << "," << max_lat << ","
              << num_lats << "\n";
    std::cout.flush();
    std::cerr << "  target=" << target_rate << " actual=" << actual_tput
              << " p99=" << p99 << "ns trades=" << totalTrades.load() << "\n";
  }
}

void runMemoryCurve() {
  // Workload: at a single price level, with a "bookend" of two persistent
  // ask orders, sandwich `chaff_count` add-then-cancel pairs between them.
  // Then submit one bid that consumes both bookends — the matcher must
  // traverse from head to the last bookend, walking past every cancelled
  // order along the way.
  //
  // With lazy deletion the matcher walks all chaff_count corpses on the
  // big match (O(N)). With the free-list overlay those corpses never
  // entered the active queue, so the matcher walks 2 slots (O(1)).
  //
  // Per chaff_count we run K_TRIALS independent trials (reset between
  // each) and report P50/P99/Max/Avg of the big-match latency.

  std::cout
      << "chaff_count,p50_match_lat_ns,p99_match_lat_ns,max_match_lat_ns,"
         "avg_match_lat_ns,trials\n";
  std::cout.flush();
  std::cerr << "Running memory-curve benchmark...\n";

  std::vector<int> chaff_counts = {0,    100,   500,    1000,
                                   5000, 10000, 20000, 50000};
  const int K_TRIALS = 30;
  const Price PRICE = 10000;
  const size_t MAX_IDS = 5'000'000;

  // submission_times[id] = nanoseconds when order `id` was submitted.
  auto submission_times = std::make_unique<std::atomic<int64_t>[]>(MAX_IDS);
  std::vector<long long> latencyBuf(K_TRIALS * 4);
  Isolated<size_t> latencyIndex{0};

  Exchange engine(1);
  int32_t sym = engine.registerSymbol("MEM", 0);

  engine.setTradeCallback([&](const std::vector<Trade> &trades) {
    int64_t now = std::chrono::steady_clock::now().time_since_epoch().count();
    for (const auto &t : trades) {
      OrderId tid = t.takerOrderId;
      if (tid >= MAX_IDS) continue;
      int64_t submit_time =
          submission_times[tid].load(std::memory_order_relaxed);
      if (submit_time > 0) {
        size_t idx = latencyIndex.fetch_add(1, std::memory_order_relaxed);
        if (idx < latencyBuf.size()) latencyBuf[idx] = now - submit_time;
      }
    }
  });

  OrderId nextId = 1;

  for (int chaff_count : chaff_counts) {
    std::vector<long long> trials;
    trials.reserve(K_TRIALS);

    for (int trial = 0; trial < K_TRIALS; ++trial) {
      engine.reset();

      // Accounts: asks (bookends + chaff) on account 1, the big bid on
      // account 2 — so the match is never STP-blocked.
      const AccountId ASK_ACCOUNT = 1;
      const AccountId BID_ACCOUNT = 2;

      // Bookend 1: first persistent ask
      OrderId ask_first = nextId++;
      engine.submitOrder(Order(ask_first, ASK_ACCOUNT, sym, OrderSide::Sell,
                               OrderType::Limit, PRICE, 1));

      // Chaff: add-then-cancel pairs at the same price
      for (int i = 0; i < chaff_count; ++i) {
        OrderId chaff = nextId++;
        engine.submitOrder(Order(chaff, ASK_ACCOUNT, sym, OrderSide::Sell,
                                 OrderType::Limit, PRICE, 1));
        engine.cancelOrder(sym, ASK_ACCOUNT, chaff);
      }

      // Bookend 2: last persistent ask
      OrderId ask_last = nextId++;
      engine.submitOrder(Order(ask_last, ASK_ACCOUNT, sym, OrderSide::Sell,
                               OrderType::Limit, PRICE, 1));

      engine.drain();

      // Reset latency counter and submit the big match.
      latencyIndex.store(0, std::memory_order_relaxed);
      OrderId bid = nextId++;
      if (bid >= MAX_IDS) {
        std::cerr << "  ran out of pre-allocated submission_times slots\n";
        break;
      }
      int64_t submit_time =
          std::chrono::steady_clock::now().time_since_epoch().count();
      submission_times[bid].store(submit_time, std::memory_order_relaxed);
      engine.submitOrder(Order(bid, BID_ACCOUNT, sym, OrderSide::Buy,
                               OrderType::Limit, PRICE, 2));
      engine.drain();

      // Both trades share the same taker (the bid) and the same callback
      // invocation, so the first recorded latency is what we want.
      if (latencyIndex.load() > 0) {
        trials.push_back(latencyBuf[0]);
      }
    }

    if (trials.empty()) {
      std::cerr << "  chaff=" << chaff_count << ": no samples\n";
      continue;
    }

    std::sort(trials.begin(), trials.end());
    long long p50 = trials[trials.size() * 50 / 100];
    size_t p99_idx = (trials.size() * 99) / 100;
    if (p99_idx >= trials.size()) p99_idx = trials.size() - 1;
    long long p99 = trials[p99_idx];
    long long maxLat = trials.back();
    long long sum = 0;
    for (auto l : trials) sum += l;
    long long avg = sum / static_cast<long long>(trials.size());

    std::cout << chaff_count << "," << p50 << "," << p99 << "," << maxLat
              << "," << avg << "," << trials.size() << "\n";
    std::cout.flush();
    std::cerr << "  chaff=" << chaff_count << " p50=" << p50
              << "ns p99=" << p99 << "ns trials=" << trials.size() << "\n";
  }
}

int main(int argc, char *argv[]) {
  bool verifyMode = false;
  bool rateCurveMode = false;
  bool memoryCurveMode = false;

  // Options that must take effect before any mode starts.
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--pin") {
      // C++ only, Linux only. The Rust and Go ports cannot pin, so do not
      // use this when comparing ports.
      Exchange::setThreadPinning(true);
    }
    if (arg == "--threads") {
      threadOverride = (i + 1 < argc) ? std::atoi(argv[i + 1]) : 0;
      if (threadOverride < 1) {
        std::cerr << "Error: --threads requires a positive number\n";
        return 1;
      }
    }
  }

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--latency" || arg == "-l") {
      measureLatency = true;
    }
    if (arg == "--verify" || arg == "-v") {
      verifyMode = true;
    }
    if (arg == "--rate-curve") {
      rateCurveMode = true;
    }
    if (arg == "--memory-curve") {
      memoryCurveMode = true;
    }
    if (arg == "--replay") {
      if (i + 1 < argc) {
        std::string filename = argv[i + 1];
        runReplay(filename);
        return 0;
      } else {
        std::cerr << "Error: --replay requires a filename\n";
        return 1;
      }
    }
  }

  if (memoryCurveMode) {
    runMemoryCurve();
    return 0;
  }

  if (rateCurveMode) {
    runRateCurve();
    return 0;
  }

  if (verifyMode) {
    runVerification();
    return 0;
  }

  int numThreads = producerThreads();
  const int numSymbols = symbolCount(numThreads);

  long long ordersPerThread = 10000000;
  long long poolSize = 200000;
  long long iterations = ordersPerThread / poolSize;

  long long totalOrders = static_cast<long long>(numThreads) * ordersPerThread;

  std::cout << "Running Warmup Phase with " << numThreads << " threads...\n";
  {
    Exchange warmupEngine(numThreads);
    std::vector<std::jthread> threads;
    threads.reserve(numThreads);

    volatile int64_t spin = 0;
    for (int k = 0; k < 100000000; ++k) spin += k;

    for (int i = 0; i < numThreads; ++i) {
      threads.emplace_back([&warmupEngine, id = i]() {
        int32_t warmupSymId = warmupEngine.registerSymbol("WARMUP", 0);
        for (int j = 0; j < 200000; ++j) {
          warmupEngine.submitOrder({(OrderId)j, 0, warmupSymId, OrderSide::Buy,
                                    OrderType::Limit, 100, 1},
                                   id);
        }
      });
    }
  }
  std::cout << "Warmup complete.\n";

  std::cout << "Preparing benchmark with " << numThreads << " threads...\n";
  poolSize = 200000;

  if (measureLatency) {
    std::cout << "Latency measurement ENABLED (expect lower throughput).\n";
  } else {
    std::cout << "Latency measurement DISABLED (max throughput).\n";
  }

  std::cout << "Pre-generating orders...\n";

  if (measureLatency) {
    submissionTimes = std::make_unique<std::atomic<int64_t>[]>(
        static_cast<size_t>(totalOrders + 1));
    latencies.resize(static_cast<size_t>(totalOrders));
  }

  std::vector<std::vector<Order>> threadOrders(numThreads);

  for (int i = 0; i < numThreads; ++i) {
    threadOrders[i].reserve(static_cast<size_t>(poolSize));
    ThreadRng rng(static_cast<uint64_t>(i));

    for (long long j = 0; j < poolSize; ++j) {
      OrderSide side = (rng.uniformInclusive(0, 1) == 0) ? OrderSide::Buy
                                                         : OrderSide::Sell;
      Price price = static_cast<Price>(rng.uniformInclusive(10000, 10020));

      Quantity qty = static_cast<Quantity>(rng.uniformInclusive(1, 100));
      OrderId id = static_cast<OrderId>((i * poolSize) + j + 1);
      int32_t symbolId = i % numSymbols;

      // Account = order id: unique per pool entry, so STP is exercised
      // but never fires and the matched flow equals the pre-parity run.
      threadOrders[i].emplace_back(id, static_cast<AccountId>(id), symbolId,
                                   side, OrderType::Limit, price, qty);
    }
  }

  std::cout << "Starting benchmark (10 runs)....\n";

  std::vector<long long> throughputs;
  std::vector<double> durations;
  throughputs.reserve(10);
  durations.reserve(10);

  {
    Exchange engine(numThreads);
    for (int s = 0; s < numSymbols; ++s) {
      engine.registerSymbol("SYM-" + std::to_string(s), -1);
    }

    for (int run = 0; run < 10; ++run) {
      if (run > 0) engine.reset();

      auto start = std::chrono::steady_clock::now();
      std::vector<std::chrono::nanoseconds> threadWaits(numThreads);

      Isolated<long long> totalTrades{0};

      if (measureLatency) {
        latencyIndex = 0;
      }

      engine.setTradeCallback([&](const std::vector<Trade> &trades) {
        totalTrades.fetch_add(trades.size(), std::memory_order_relaxed);
        if (measureLatency) {
          long long now =
              std::chrono::steady_clock::now().time_since_epoch().count();
          for (const auto &trade : trades) {
            long long submitTime = submissionTimes[trade.takerOrderId].load(
                std::memory_order_relaxed);
            if (submitTime > 0) {
              size_t idx = latencyIndex.fetch_add(1, std::memory_order_relaxed);
              if (idx < latencies.size()) {
                latencies[idx] = now - submitTime;
              }
            }
          }
        }
      });

      std::vector<std::jthread> threads;
      threads.reserve(numThreads);

      for (int i = 0; i < numThreads; ++i) {
        threads.emplace_back(benchmarkWorker, std::ref(engine),
                             std::cref(threadOrders[i]), i, iterations,
                             &threadWaits[i]);
      }

      threads.clear();

      auto end = std::chrono::steady_clock::now();
      std::chrono::duration<double> diff = end - start;
      long long tput = static_cast<long long>(static_cast<double>(totalOrders) /
                                              diff.count());

      std::chrono::nanoseconds totalWaitSum{0};
      for (const auto &w : threadWaits) totalWaitSum += w;
      double avgWaitNs = static_cast<double>(totalWaitSum.count()) /
                         static_cast<double>(totalOrders);

      durations.push_back(diff.count());
      throughputs.push_back(tput);

      std::cout << "Run " << (run + 1) << ": " << diff.count()
                << " seconds. Throughput: " << tput << " orders/second\n";
      std::cout << "  Trades Executed: " << totalTrades.load() << "\n";
      std::cout << "  Backpressure (Wait): Total=" << totalWaitSum.count()
                << "ns Avg=" << avgWaitNs << "ns/order\n";

      if (measureLatency) {
        size_t numLatencies =
            std::min((size_t)latencyIndex.load(), latencies.size());
        if (numLatencies > 0) {
          std::sort(
              latencies.begin(),
              latencies.begin() + static_cast<std::ptrdiff_t>(numLatencies));
          long long p50 = latencies[static_cast<size_t>(
              static_cast<double>(numLatencies) * 0.50)];
          long long p99 = latencies[static_cast<size_t>(
              static_cast<double>(numLatencies) * 0.99)];
          long long maxLat = latencies[numLatencies - 1];
          long long avgLat =
              std::reduce(
                  latencies.begin(),
                  latencies.begin() + static_cast<std::ptrdiff_t>(numLatencies),
                  0LL) /
              static_cast<long long>(numLatencies);
          std::cout << "  Latency (ns): Avg=" << avgLat << " P50=" << p50
                    << " P99=" << p99 << " Max=" << maxLat << "\n";
        } else {
          std::cout << "  No trades recorded (latencies).\n";
        }
      }
    }
  }

  long long minTput = throughputs[0];
  long long maxTput = throughputs[0];
  long long sumTput = 0;

  for (long long t : throughputs) {
    if (t < minTput) minTput = t;
    if (t > maxTput) maxTput = t;
    sumTput += t;
  }
  long long avgTput = sumTput / static_cast<long long>(throughputs.size());

  std::cout << "\n--- Benchmark Summary (10 Runs) ---\n";
  std::cout << "Average Throughput: " << avgTput << " orders/second\n";
  std::cout << "Minimum Throughput: " << minTput << " orders/second\n";
  std::cout << "Maximum Throughput: " << maxTput << " orders/second\n";

  return 0;
}
