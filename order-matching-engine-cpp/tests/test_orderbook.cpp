#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "Exchange.hpp"
#include "OrderBook.hpp"

class ExchangeLogicTest : public ::testing::Test {
 protected:
  std::vector<Trade> capturedTrades;
  std::mutex tradeMutex;
  std::condition_variable tradeCv;
  Exchange engine;

  void SetUp() override {
    engine.setTradeCallback([this](const std::vector<Trade>& trades) {
      std::lock_guard<std::mutex> lock(tradeMutex);
      capturedTrades.insert(capturedTrades.end(), trades.begin(), trades.end());
      tradeCv.notify_all();
    });
  }

  void clearTrades() {
    std::lock_guard<std::mutex> lock(tradeMutex);
    capturedTrades.clear();
  }

  std::vector<Trade> waitForTrades(
      size_t count,
      std::chrono::milliseconds timeout = std::chrono::milliseconds(200)) {
    engine.flush();
    std::unique_lock<std::mutex> lock(tradeMutex);
    tradeCv.wait_for(lock, timeout,
                     [&] { return capturedTrades.size() >= count; });
    return capturedTrades;
  }

  void waitForProcessing() {
    engine.flush();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
};

namespace {
namespace {
int countActiveOrdersAt(OrderBook* book, Price price, OrderSide side) {
  const auto& level = book->getLevel(price, side);
  int count = 0;
  for (const auto& order : level.orders) {
    if (order.active) count++;
  }
  return count;
}

const Order* getFirstActive(const OrderBook* book, Price price,
                            OrderSide side) {
  const auto& level = book->getLevel(price, side);
  for (const auto& order : level.orders) {
    if (order.active) return &order;
  }
  return nullptr;
}
}  // namespace
}  // namespace

TEST_F(ExchangeLogicTest, AddOrder) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10000, 10));

  engine.stop();

  OrderBook* book = const_cast<OrderBook*>(engine.getOrderBook(symId));
  ASSERT_NE(book, nullptr);

  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Sell), 1);

  const Order* node = getFirstActive(book, 10000, OrderSide::Sell);
  ASSERT_NE(node, nullptr);
  ASSERT_EQ(node->quantity, 10);
}

TEST_F(ExchangeLogicTest, MatchFull) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10000, 10));
  engine.submitOrder(
      Order(2, 2, symId, OrderSide::Buy, OrderType::Limit, 10000, 10));

  auto trades = waitForTrades(1);
  ASSERT_EQ(trades.size(), 1);
  ASSERT_EQ(trades[0].quantity, 10);

  engine.stop();

  OrderBook* book = const_cast<OrderBook*>(engine.getOrderBook(symId));
  ASSERT_NE(book, nullptr);

  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Sell), 0);
  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Buy), 0);
}

TEST_F(ExchangeLogicTest, MatchPartial) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10000, 20));
  engine.submitOrder(
      Order(2, 2, symId, OrderSide::Buy, OrderType::Limit, 10000, 10));

  auto trades = waitForTrades(1);
  ASSERT_EQ(trades.size(), 1);
  ASSERT_EQ(trades[0].quantity, 10);

  engine.stop();

  OrderBook* book = const_cast<OrderBook*>(engine.getOrderBook(symId));
  ASSERT_NE(book, nullptr);

  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Sell), 1);
  const Order* node = getFirstActive(book, 10000, OrderSide::Sell);
  ASSERT_NE(node, nullptr);
  ASSERT_EQ(node->quantity, 10);
  ASSERT_EQ(node->id, 1);
}

TEST_F(ExchangeLogicTest, NoMatch) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10100, 10));
  engine.submitOrder(
      Order(2, 2, symId, OrderSide::Buy, OrderType::Limit, 10000, 10));

  auto loopTrades = waitForTrades(1, std::chrono::milliseconds(50));
  ASSERT_TRUE(loopTrades.empty());

  engine.stop();

  OrderBook* book = const_cast<OrderBook*>(engine.getOrderBook(symId));
  ASSERT_NE(book, nullptr);

  ASSERT_EQ(countActiveOrdersAt(book, 10100, OrderSide::Sell), 1);
  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Buy), 1);
}

TEST_F(ExchangeLogicTest, CancelOrder) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10000, 10));

  waitForProcessing();

  engine.cancelOrder(symId, /*accountId=*/1, /*orderId=*/1);

  engine.stop();

  OrderBook* book = const_cast<OrderBook*>(engine.getOrderBook(symId));
  ASSERT_NE(book, nullptr);

  ASSERT_EQ(countActiveOrdersAt(book, 10000, OrderSide::Sell), 0);
}

TEST_F(ExchangeLogicTest, MarketOrderFullFill) {
  int32_t symId = engine.registerSymbol("TEST", -1);
  engine.submitOrder(
      Order(1, 1, symId, OrderSide::Sell, OrderType::Limit, 10000, 10));

  waitForProcessing();

  engine.submitOrder(
      Order(2, 2, symId, OrderSide::Buy, OrderType::Market, 0, 10));

  auto trades = waitForTrades(1);

  ASSERT_EQ(trades.size(), 1);
  ASSERT_EQ(trades[0].quantity, 10);
  ASSERT_EQ(trades[0].price, 10000);
}

TEST(ExchangeTest, MultiAssetIsolation) {
  std::vector<Trade> captured;
  std::mutex mtx;
  std::condition_variable cv;
  Exchange engine;

  engine.setTradeCallback([&](const auto& trades) {
    std::lock_guard<std::mutex> lock(mtx);
    captured.insert(captured.end(), trades.begin(), trades.end());
    cv.notify_one();
  });

  int32_t aapl = engine.registerSymbol("AAPL", -1);
  int32_t goog = engine.registerSymbol("GOOG", -1);

  engine.submitOrder(
      Order(1, 1, aapl, OrderSide::Sell, OrderType::Limit, 15000, 100));

  engine.submitOrder(
      Order(2, 2, goog, OrderSide::Buy, OrderType::Limit, 15000, 100));

  engine.submitOrder(
      Order(3, 2, aapl, OrderSide::Buy, OrderType::Limit, 15000, 50));

  engine.flush();
  std::unique_lock<std::mutex> lock(mtx);
  cv.wait_for(lock, std::chrono::milliseconds(500),
              [&] { return !captured.empty(); });

  ASSERT_EQ(captured.size(), 1);
  ASSERT_EQ(captured[0].quantity, 50);
  ASSERT_EQ(captured[0].makerOrderId, 1);
  ASSERT_EQ(captured[0].takerOrderId, 3);
  ASSERT_EQ(captured[0].symbolId, aapl);
}

TEST(ExchangeTest, SmartSharding) {
  Exchange engine(2);

  int32_t symA = engine.registerSymbol("SYM_A", 0);
  int32_t symB = engine.registerSymbol("SYM_B", 1);

  engine.submitOrder(
      Order(1, 1, symA, OrderSide::Buy, OrderType::Limit, 100, 10));
  engine.submitOrder(
      Order(2, 2, symB, OrderSide::Buy, OrderType::Limit, 100, 10));

  engine.stop();

  const OrderBook* bookA = engine.getOrderBook(symA);
  const OrderBook* bookB = engine.getOrderBook(symB);

  ASSERT_NE(bookA, nullptr);
  ASSERT_NE(bookB, nullptr);
}

// ─── Live book access, registration and shutdown ───────────────────────

TEST(ExchangeTest, GetOrderBookIsOnlyAvailableAfterStop) {
  Exchange engine(1);
  int32_t sym = engine.registerSymbol("LIVE", 0);
  engine.submitOrder(
      Order(1, 1, sym, OrderSide::Buy, OrderType::Limit, 100, 10));

  // Books belong to the worker while it runs.
  EXPECT_EQ(engine.getOrderBook(sym), nullptr);

  engine.stop();
  const OrderBook* book = engine.getOrderBook(sym);
  ASSERT_NE(book, nullptr);
  EXPECT_EQ(book->getBestBid(), 100);
}

TEST(ExchangeTest, QueryBookSeesEverythingSubmittedBeforeIt) {
  Exchange engine(2);
  int32_t sym = engine.registerSymbol("QRY", 1);

  // Deliberately no flush(): the query itself must push this thread's
  // pending batch ahead of it.
  for (OrderId id = 1; id <= 10; ++id) {
    engine.submitOrder(Order(id, id, sym, OrderSide::Sell, OrderType::Limit,
                             500 + static_cast<Price>(id), 3));
  }

  size_t live = 0;
  Price bestAsk = 0;
  ASSERT_TRUE(engine.queryBook(sym, [&](const OrderBook& book) {
    live = book.activeOrderCount();
    bestAsk = book.getBestAsk();
  }));
  EXPECT_EQ(live, 10u);
  EXPECT_EQ(bestAsk, 501);

  EXPECT_FALSE(engine.queryBook(12345, [](const OrderBook&) {}));

  // Still served, directly, once the workers are gone.
  engine.stop();
  live = 0;
  ASSERT_TRUE(engine.queryBook(
      sym, [&](const OrderBook& book) { live = book.activeOrderCount(); }));
  EXPECT_EQ(live, 10u);
}

TEST(ExchangeTest, QueryBookIsConsistentWhileMatching) {
  Exchange engine(1);
  int32_t sym = engine.registerSymbol("BUSY", 0);
  std::atomic<bool> done{false};

  // Writer: repeatedly builds a deep ask level and sweeps it away, which
  // is exactly when an unsynchronised reader would see torn state.
  std::thread writer([&] {
    OrderId id = 1;
    for (int round = 0; round < 200; ++round) {
      for (int k = 0; k < 400; ++k) {
        engine.submitOrder(
            Order(id++, 1, sym, OrderSide::Sell, OrderType::Limit, 200, 1));
      }
      engine.submitOrder(
          Order(id++, 2, sym, OrderSide::Buy, OrderType::Limit, 200, 400));
      engine.flush();
    }
    done.store(true);
  });

  int queries = 0;
  while (!done.load()) {
    ASSERT_TRUE(engine.queryBook(sym, [&](const OrderBook& book) {
      const PriceLevel& level = book.getLevel(200, OrderSide::Sell);
      int walked = 0;
      Quantity qty = 0;
      for (int32_t slot = level.headSlot; slot >= 0;
           slot = level.orders[slot].next) {
        ASSERT_LT(static_cast<size_t>(slot), level.orders.size());
        ASSERT_TRUE(level.orders[slot].active);
        qty += level.orders[slot].quantity;
        ++walked;
      }
      EXPECT_EQ(walked, level.activeCount);
      EXPECT_EQ(qty, book.levelQuantity(OrderSide::Sell, 200));
      EXPECT_EQ(book.getAskMask().test(200), level.activeCount > 0);
      EXPECT_EQ(book.getBestAsk(), level.activeCount > 0 ? 200 : -1);
    }));
    ++queries;
  }
  writer.join();
  EXPECT_GT(queries, 0);

  size_t live = 1;
  ASSERT_TRUE(engine.queryBook(
      sym, [&](const OrderBook& book) { live = book.activeOrderCount(); }));
  EXPECT_EQ(live, 0u);
}

TEST(ExchangeTest, RegisterSymbolIsThreadSafe) {
  Exchange engine(4);
  constexpr int kThreads = 8;
  constexpr int kSymbols = 12;
  std::vector<std::vector<int32_t>> ids(kThreads,
                                        std::vector<int32_t>(kSymbols, -1));

  {
    std::vector<std::jthread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        for (int s = 0; s < kSymbols; ++s) {
          // Every thread races to register the same names, then trades on
          // the id it was given.
          ids[t][s] = engine.registerSymbol("RACE-" + std::to_string(s), -1);
          engine.submitOrder(Order(static_cast<OrderId>(t * kSymbols + s + 1),
                                   static_cast<AccountId>(t + 1), ids[t][s],
                                   OrderSide::Buy, OrderType::Limit,
                                   100 + static_cast<Price>(t), 1));
        }
        engine.flush();
      });
    }
  }

  for (int s = 0; s < kSymbols; ++s) {
    for (int t = 1; t < kThreads; ++t) {
      EXPECT_EQ(ids[t][s], ids[0][s]) << "symbol " << s;
    }
    EXPECT_EQ(engine.getSymbolName(ids[0][s]), "RACE-" + std::to_string(s));
  }

  engine.stop();
  for (int s = 0; s < kSymbols; ++s) {
    const OrderBook* book = engine.getOrderBook(ids[0][s]);
    ASSERT_NE(book, nullptr);
    // One resting bid per thread: nothing was dropped ahead of the book
    // being installed.
    EXPECT_EQ(book->activeOrderCount(), static_cast<size_t>(kThreads));
  }
}

