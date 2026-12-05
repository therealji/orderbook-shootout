#include "Exchange.hpp"

#include <condition_variable>
#include <iostream>
#include <mutex>

namespace {
// State shared between a queryBook() caller and the worker that serves it.
// Held by shared_ptr on both sides so neither can outlive it.
struct PendingQuery {
  const Exchange::BookQuery *fn = nullptr;
  std::mutex mu;
  std::condition_variable cv;
  bool finished = false;
  bool ok = false;
};

void finishQuery(void *raw, const OrderBook *book) {
  // Takes back the reference the caller parked in the command.
  std::unique_ptr<std::shared_ptr<PendingQuery>> ref(
      static_cast<std::shared_ptr<PendingQuery> *>(raw));
  PendingQuery &q = **ref;
  if (book != nullptr) (*q.fn)(*book);
  {
    std::lock_guard<std::mutex> lock(q.mu);
    q.ok = (book != nullptr);
    q.finished = true;
  }
  q.cv.notify_all();
}
}  // namespace

Exchange::Exchange(int numWorkers) {
  if (numWorkers <= 0) {
    numWorkers = static_cast<int>(std::thread::hardware_concurrency());
  }
  if (numWorkers == 0) numWorkers = 1;

  shards_.resize(numWorkers);
  for (int i = 0; i < numWorkers; ++i) {
    shards_[i] = std::make_unique<Shard>();
  }

  for (int i = 0; i < numWorkers; ++i) {
    workers_.emplace_back(&Exchange::workerLoop, this, i);
  }
}

Exchange::~Exchange() { stop(); }

void Exchange::stop() {
  if (stopped_.load(std::memory_order_acquire)) return;
  flush();
  for (auto &shard : shards_) {
    Command stopCmd;
    stopCmd.type = Command::Stop;
    shard->queue.push_block(stopCmd);
  }
  workers_.clear();  // joins every worker
  // Only now may other threads touch shard-owned state (getOrderBook).
  stopped_.store(true, std::memory_order_release);
}

int32_t Exchange::registerSymbol(const std::string &symbol, int shardId) {
  // Fast path: already known.
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    auto existing = symbolNameToId_.find(symbol);
    if (existing != symbolNameToId_.end()) return existing->second;
  }

  // New registrations are serialised by registerMu_. The symbol tables are
  // only locked briefly, never while pushing to a shard queue: that push can
  // block when the queue is full, and the worker that would drain it may be
  // inside a trade callback that needs getSymbolName().
  std::lock_guard<std::mutex> registering(registerMu_);

  int32_t symbolId = 0;
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    auto existing = symbolNameToId_.find(symbol);
    if (existing != symbolNameToId_.end()) return existing->second;
    symbolId = static_cast<int32_t>(symbolIdToName_.size());
  }

  if (shardId < 0 || shardId >= static_cast<int>(shards_.size())) {
    shardId = symbolId % shards_.size();
  }

  // Build the book on this thread (it is a large allocation), then hand it
  // to the worker that owns the shard.
  auto book = std::make_unique<OrderBook>();
  auto &shard = *shards_[shardId];
  if (stopped_.load(std::memory_order_acquire)) {
    // No worker is running: install directly.
    if (shard.books.size() <= static_cast<size_t>(symbolId)) {
      shard.books.resize(symbolId + 1);
    }
    shard.books[symbolId] = std::move(book);
  } else {
    Command cmd;
    cmd.type = Command::Register;
    cmd.reg.book = book.release();
    cmd.reg.symbolId = symbolId;
    shard.queue.push_block(cmd);
  }

  // Publish the id only now that the hand-off is queued: any thread that
  // learns it will push its orders behind the book, never ahead of it.
  {
    std::unique_lock<std::shared_mutex> lock(symbolsMu_);
    symbolIdToName_.push_back(symbol);
    symbolNameToId_[symbol] = symbolId;
    symbolIdToShardId_.push_back(shardId);
  }

  return symbolId;
}

std::string Exchange::getSymbolName(int32_t symbolId) const {
  std::shared_lock<std::shared_mutex> lock(symbolsMu_);
  if (symbolId >= 0 &&
      symbolId < static_cast<int32_t>(symbolIdToName_.size())) {
    return symbolIdToName_[symbolId];
  }
  return "UNKNOWN";
}

namespace {
static constexpr size_t PRODUCER_BATCH_SIZE = 256;
struct CommandBatch {
  std::array<Exchange::Command, PRODUCER_BATCH_SIZE> commands;
  size_t count = 0;
};
static thread_local std::vector<CommandBatch> localBatches;
}  // namespace

void Exchange::flush() {
  if (localBatches.empty()) return;

  for (size_t i = 0; i < localBatches.size(); ++i) {
    if (localBatches[i].count > 0 && i < shards_.size()) {
      while (!shards_[i]->queue.push_batch(localBatches[i].commands.data(),
                                           localBatches[i].count)) {
        std::this_thread::yield();
      }
      localBatches[i].count = 0;
    }
  }
}

void Exchange::drain() {
  flush();

  for (auto &shard : shards_) {
    while (shard->queue.size() > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
}

void Exchange::submitOrder(const Order &order, int shardHint,
                           std::chrono::nanoseconds *wait_duration) {
  int32_t symbolId = order.symbolId;
  size_t shardId = 0;

  if (shardHint >= 0 && shardHint < static_cast<int>(shards_.size())) {
    shardId = shardHint;
  } else {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    if (symbolId >= 0 &&
        symbolId < static_cast<int32_t>(symbolIdToShardId_.size())) {
      shardId = symbolIdToShardId_[symbolId];
    } else {
      return;
    }
  }

  if (localBatches.size() != shards_.size()) {
    localBatches.resize(shards_.size());
  }

  auto &batch = localBatches[shardId];
  Command &cmd = batch.commands[batch.count++];
  cmd.type = Command::Add;
  cmd.add.order = order;

  if (wait_duration) {
    *wait_duration = std::chrono::nanoseconds(0);
  }

  if (batch.count == PRODUCER_BATCH_SIZE) {
    if (wait_duration) {
      auto start = std::chrono::steady_clock::now();
      while (!shards_[shardId]->queue.push_batch(batch.commands.data(),
                                                 batch.count)) {
        std::this_thread::yield();
      }
      auto end = std::chrono::steady_clock::now();
      *wait_duration = (end - start);
    } else {
      while (!shards_[shardId]->queue.push_batch(batch.commands.data(),
                                                 batch.count)) {
        std::this_thread::yield();
      }
    }
    batch.count = 0;
  }
}

void Exchange::submitOrders(const std::vector<Order> &orders, int shardHint) {
  if (localBatches.size() != shards_.size()) {
    localBatches.resize(shards_.size());
  }

  const bool useHint =
      shardHint >= 0 && shardHint < static_cast<int>(shards_.size());

  for (const auto &order : orders) {
    int32_t symbolId = order.symbolId;
    size_t shardId = 0;

    if (useHint) {
      shardId = shardHint;
    } else {
      std::shared_lock<std::shared_mutex> lock(symbolsMu_);
      if (symbolId >= 0 &&
          symbolId < static_cast<int32_t>(symbolIdToShardId_.size())) {
        shardId = symbolIdToShardId_[symbolId];
      } else {
        continue;
      }
    }

    auto &batch = localBatches[shardId];
    Command &cmd = batch.commands[batch.count++];
    cmd.type = Command::Add;
    cmd.add.order = order;

    if (batch.count == PRODUCER_BATCH_SIZE) {
      while (!shards_[shardId]->queue.push_batch(batch.commands.data(),
                                                 batch.count)) {
        std::this_thread::yield();
      }
      batch.count = 0;
    }
  }
}

void Exchange::cancelOrder(int32_t symbolId, AccountId accountId,
                           OrderId orderId) {
  size_t shardId = 0;
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    if (symbolId >= 0 &&
        symbolId < static_cast<int32_t>(symbolIdToShardId_.size())) {
      shardId = symbolIdToShardId_[symbolId];
    } else {
      return;
    }
  }

  if (localBatches.size() != shards_.size()) {
    localBatches.resize(shards_.size());
  }

  auto &batch = localBatches[shardId];
  Command &cmd = batch.commands[batch.count++];

  cmd.type = Command::Cancel;
  cmd.cancel.orderId = orderId;
  cmd.cancel.accountId = accountId;
  cmd.cancel.symbolId = symbolId;

  if (batch.count == PRODUCER_BATCH_SIZE) {
    while (!shards_[shardId]->queue.push_batch(batch.commands.data(),
                                               batch.count)) {
      std::this_thread::yield();
    }
    batch.count = 0;
  }
}

void Exchange::reset() {
  for (auto &shard : shards_) {
    Command cmd;
    cmd.type = Command::Reset;
    shard->queue.push_block(cmd);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
}

void Exchange::setTradeCallback(TradeCallback cb) { onTrade_ = std::move(cb); }

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/thread_policy.h>
#endif

namespace {
std::atomic<bool> pinningEnabled{false};
}  // namespace

void Exchange::setThreadPinning(bool enabled) {
  pinningEnabled.store(enabled, std::memory_order_relaxed);
}

void Exchange::pinThread(int coreId) {
  if (!pinningEnabled.load(std::memory_order_relaxed)) return;
#ifdef __linux__
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(coreId, &cpuset);
  pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
#elif defined(__APPLE__)
  thread_affinity_policy_data_t policy = {static_cast<integer_t>(coreId + 1)};
  thread_policy_set(mach_thread_self(), THREAD_AFFINITY_POLICY,
                    reinterpret_cast<thread_policy_t>(&policy),
                    THREAD_AFFINITY_POLICY_COUNT);
#endif
}

void Exchange::workerLoop(int shardId) {
  pinThread(shardId);

  auto &shard = *shards_[shardId];

  const size_t BATCH_SIZE = 256;
  std::array<Command, BATCH_SIZE> cmdBuffer;

  while (true) {
    size_t count = shard.queue.pop_batch(cmdBuffer.data(), BATCH_SIZE);

    if (count == 0) {
      std::this_thread::yield();
      continue;
    }

    for (size_t i = 0; i < count; ++i) {
      auto &cmd = cmdBuffer[i];

      if (cmd.type == Command::Stop) {
        if (!shard.tradeBuffer.empty() && onTrade_) {
          onTrade_(shard.tradeBuffer);
        }
        // Orders queued behind the Stop are dropped, as before. Book
        // hand-offs and queries are still honoured so no caller is left
        // waiting and no book is leaked.
        auto settle = [&shard](Command &late) {
          if (late.type == Command::Register) {
            int32_t symId = late.reg.symbolId;
            if (shard.books.size() <= static_cast<size_t>(symId)) {
              shard.books.resize(symId + 1);
            }
            shard.books[symId].reset(late.reg.book);
          } else if (late.type == Command::Query) {
            finishQuery(late.query.pending, nullptr);
          }
        };
        for (size_t j = i + 1; j < count; ++j) settle(cmdBuffer[j]);
        while ((count = shard.queue.pop_batch(cmdBuffer.data(), BATCH_SIZE)) >
               0) {
          for (size_t j = 0; j < count; ++j) settle(cmdBuffer[j]);
        }
        return;
      }

      if (cmd.type == Command::Type::Add) {
        int32_t symId = cmd.add.order.symbolId;
        if (symId >= shard.books.size() || !shard.books[symId]) {
          continue;
        }
        OrderBook *book = shard.books[symId].get();
        // Outcome is dropped here — the demo shell has no reject path.
        // A wrapping wire layer would map it onto accept/reject events.
        (void)shard.matchingStrategy.match(*book, cmd.add.order,
                                           shard.tradeBuffer);
      } else if (cmd.type == Command::Type::Cancel) {
        int32_t symId = cmd.cancel.symbolId;
        if (symId >= shard.books.size() || !shard.books[symId]) {
          continue;
        }
        OrderBook *book = shard.books[symId].get();
        (void)book->cancelOrder(cmd.cancel.accountId, cmd.cancel.orderId);
      } else if (cmd.type == Command::Type::Reset) {
        for (auto &b : shard.books) {
          if (b) b->reset();
        }
      } else if (cmd.type == Command::Type::Register) {
        int32_t symId = cmd.reg.symbolId;
        if (shard.books.size() <= static_cast<size_t>(symId)) {
          shard.books.resize(symId + 1);
        }
        shard.books[symId].reset(cmd.reg.book);
      } else if (cmd.type == Command::Type::Query) {
        int32_t symId = cmd.query.symbolId;
        const OrderBook *book = nullptr;
        if (symId >= 0 && static_cast<size_t>(symId) < shard.books.size()) {
          book = shard.books[symId].get();
        }
        finishQuery(cmd.query.pending, book);
      }
    }

    if (!shard.tradeBuffer.empty()) {
      if (onTrade_) {
        onTrade_(shard.tradeBuffer);
      }
      shard.tradeBuffer.clear();
    }
  }
}

bool Exchange::queryBook(int32_t symbolId, const BookQuery &fn) {
  size_t shardId = 0;
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    if (symbolId < 0 ||
        symbolId >= static_cast<int32_t>(symbolIdToShardId_.size())) {
      return false;
    }
    shardId = symbolIdToShardId_[symbolId];
  }
  auto &shard = *shards_[shardId];

  if (stopped_.load(std::memory_order_acquire)) {
    // Workers have been joined; nothing else can touch the book.
    if (static_cast<size_t>(symbolId) >= shard.books.size() ||
        !shard.books[symbolId]) {
      return false;
    }
    fn(*shard.books[symbolId]);
    return true;
  }

  // Keep this thread's ordering: everything it has submitted so far must
  // reach the shards before the query does.
  flush();

  auto pending = std::make_shared<PendingQuery>();
  pending->fn = &fn;

  Command cmd;
  cmd.type = Command::Query;
  cmd.query.pending = new std::shared_ptr<PendingQuery>(pending);
  cmd.query.symbolId = symbolId;
  shard.queue.push_block(cmd);

  std::unique_lock<std::mutex> lock(pending->mu);
  while (!pending->finished) {
    pending->cv.wait_for(lock, std::chrono::milliseconds(20));
    if (!pending->finished && stopped_.load(std::memory_order_acquire)) {
      // The workers exited without serving the query and can no longer
      // call `fn`.
      return false;
    }
  }
  return pending->ok;
}

void Exchange::printOrderBook(int32_t symbolId) {
  const std::string name = getSymbolName(symbolId);
  const bool found = queryBook(symbolId, [&](const OrderBook &book) {
    std::cout << "Symbol ID: " << symbolId << " (" << name << ")\n";
    book.printBook();
  });
  if (!found) {
    std::cout << "OrderBook for Symbol ID " << symbolId << " not found.\n";
  }
}

void Exchange::printAllOrderBooks() {
  size_t symbols = 0;
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    symbols = symbolIdToName_.size();
  }
  for (size_t sid = 0; sid < symbols; ++sid) {
    printOrderBook(static_cast<int32_t>(sid));
  }
}

const OrderBook *Exchange::getOrderBook(int32_t symbolId) const {
  // Books belong to the worker threads until stop() has joined them.
  if (!stopped_.load(std::memory_order_acquire)) return nullptr;

  size_t shardId = 0;
  {
    std::shared_lock<std::shared_mutex> lock(symbolsMu_);
    if (symbolId < 0 ||
        symbolId >= static_cast<int32_t>(symbolIdToShardId_.size())) {
      return nullptr;
    }
    shardId = symbolIdToShardId_[symbolId];
  }
  const auto &shard = *shards_[shardId];

  if (static_cast<size_t>(symbolId) < shard.books.size()) {
    return shard.books[symbolId].get();
  }
  return nullptr;
}
