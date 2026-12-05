#pragma once

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "MatchingStrategy.hpp"
#include "OrderBook.hpp"
#include "RingBuffer.hpp"

class Exchange {
 public:
  using TradeCallback = std::function<void(const std::vector<Trade> &)>;
  using BookQuery = std::function<void(const OrderBook &)>;

  Exchange(int numWorkers = 0);
  ~Exchange();

  Exchange(const Exchange &) = delete;
  Exchange &operator=(const Exchange &) = delete;
  Exchange(Exchange &&) = delete;
  Exchange &operator=(Exchange &&) = delete;

  struct Command {
    enum Type : uint8_t { Add, Cancel, Stop, Reset, Register, Query } type;
    union {
      struct {
        Order order;
      } add;
      struct {
        OrderId orderId;
        AccountId accountId;
        int32_t symbolId;
      } cancel;
      // Hands a freshly built book to the shard that will own it.
      struct {
        OrderBook *book;
        int32_t symbolId;
      } reg;
      // Asks the owning worker to run a read-only callback on a book.
      struct {
        void *pending;
        int32_t symbolId;
      } query;
    };
    Command() : type(Add) { std::memset(&add, 0, sizeof(add)); }
  };

  void submitOrder(const Order &order, int shardHint = -1,
                   std::chrono::nanoseconds *wait_duration = nullptr);
  void submitOrders(const std::vector<Order> &orders, int shardHint = -1);
  // Cancel is account-checked at the book: a cancel from the wrong account
  // is a no-op reject inside the shard.
  void cancelOrder(int32_t symbolId, AccountId accountId, OrderId orderId);
  void stop();
  void flush();
  void drain();
  void reset();

  // Thread-safe. The book is built on the calling thread and handed to the
  // owning shard through its queue, so it is in place before any order the
  // caller (or any thread that learns the id afterwards) submits for it.
  int32_t registerSymbol(const std::string &symbol, int shardId);
  std::string getSymbolName(int32_t symbolId) const;

  void setTradeCallback(TradeCallback cb);

  // Run `fn` against a symbol's book on the worker thread that owns it, after
  // every command already queued to that shard (including everything the
  // calling thread has submitted so far). Blocks until `fn` has run. This is
  // the only safe way to read a book while the exchange is running. Returns
  // false if the symbol is unknown or the exchange stopped before the query
  // was served. `fn` runs on the matching thread: keep it short.
  bool queryBook(int32_t symbolId, const BookQuery &fn);

  void printOrderBook(int32_t symbolId);
  void printAllOrderBooks();

  // Direct access to a book. Books belong to the worker threads while they
  // run, so this returns nullptr until stop() has joined them; use
  // queryBook() for a live read.
  const OrderBook *getOrderBook(int32_t symbolId) const;

  // Thread pinning (Linux only; a no-op elsewhere). Off by default: the Rust
  // and Go ports do not pin, and the benchmarks are only comparable across
  // ports when all three run the same way. Enable it before constructing an
  // Exchange; workers then pin themselves to CPU `shardId`.
  static void setThreadPinning(bool enabled);
  static void pinThread(int coreId);

 private:
  struct alignas(128) Shard {
    RingBuffer<Command> queue{65536};

    // Owned and mutated by the shard's worker thread only.
    std::vector<std::unique_ptr<OrderBook>> books;
    StandardMatchingStrategy matchingStrategy;
    std::vector<Trade> tradeBuffer;
  };

  void workerLoop(int shardId);

  std::vector<std::unique_ptr<Shard>> shards_;
  std::vector<std::jthread> workers_;
  TradeCallback onTrade_;
  // Set once stop() has joined every worker.
  std::atomic<bool> stopped_{false};

  // Serialises new symbol registrations (held across the queue hand-off).
  std::mutex registerMu_;
  // Guards the three symbol tables below. Held only briefly, and never
  // while pushing to a shard queue.
  mutable std::shared_mutex symbolsMu_;
  std::unordered_map<std::string, int32_t> symbolNameToId_;
  std::vector<std::string> symbolIdToName_;
  std::vector<int> symbolIdToShardId_;
};
