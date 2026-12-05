// Synchronous matching-semantics tests, ported from the production
// engine's suites (test_order_book / test_matching_basic /
// test_matching_tif / test_matching_stp / test_matching_max_cost /
// test_matching_property). These drive OrderBook +
// StandardMatchingStrategy directly — no Exchange threading — so every
// assertion is deterministic.

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <random>
#include <vector>

#include "MatchingStrategy.hpp"
#include "Order.hpp"
#include "OrderBook.hpp"

using MatchOutcome = StandardMatchingStrategy::MatchOutcome;

namespace {

constexpr int32_t SYM = 1;

Order makeOrder(OrderId id, AccountId acct, OrderSide side, OrderType type,
                Price p, Quantity q, TimeInForce tif = TimeInForce::GTC,
                int64_t maxCost = 0) {
  return Order(id, acct, SYM, side, type, p, q, tif, maxCost);
}

Order limitBuy(OrderId id, AccountId acct, Price p, Quantity q) {
  return makeOrder(id, acct, OrderSide::Buy, OrderType::Limit, p, q);
}
Order limitSell(OrderId id, AccountId acct, Price p, Quantity q) {
  return makeOrder(id, acct, OrderSide::Sell, OrderType::Limit, p, q);
}
Order restingAsk(OrderId id, AccountId acct, Price p, Quantity q) {
  return limitSell(id, acct, p, q);
}
Order marketBuy(OrderId id, AccountId acct, Quantity q, int64_t maxCost) {
  return makeOrder(id, acct, OrderSide::Buy, OrderType::Market, /*p=*/0, q,
                   TimeInForce::IOC, maxCost);
}

}  // namespace

// ─── Order index: memory follows live orders, not order ids ────────────

TEST(IdLocationMapTest, CapacityIsUnchangedByChurnOverSparseIds) {
  // 2,000 live orders at a time, three million order lifecycles, ids that
  // climb past 10^12. A vector indexed by id would need terabytes; the map
  // must stay at the size it was built with.
  IdLocationMap map(1'000'000);
  const size_t initialCapacity = map.capacity();
  constexpr size_t kLive = 2000;
  std::vector<uint64_t> live(kLive, 0);

  uint64_t id = 1;
  for (size_t i = 0; i < 3'000'000; ++i) {
    id += 1 + (i % 7) * 1'000'003ULL;
    const size_t slot = i % kLive;
    if (live[slot] != 0) ASSERT_TRUE(map.erase(live[slot]));
    map.insertOrAssign(
        id, OrderLocation{static_cast<Price>(1 + i % 1000),
                          static_cast<int32_t>(slot), OrderSide::Buy});
    live[slot] = id;
  }

  EXPECT_GT(id, 1'000'000'000'000ULL);
  EXPECT_EQ(map.size(), kLive);
  EXPECT_EQ(map.capacity(), initialCapacity);
  // Tombstones are cleaned up in place, so the table never fills.
  EXPECT_LT(map.tombstones(), map.capacity() / 2);
  for (uint64_t liveId : live) {
    ASSERT_NE(map.find(liveId), nullptr);
  }
}

// ─── OrderBook unit tests (add/cancel/iterate/reset, no matching) ──────

TEST(OrderBookTest, ConstructIsEmpty) {
  OrderBook book;
  EXPECT_EQ(book.getBestBid(), 0);
  EXPECT_EQ(book.getBestAsk(), -1);
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(OrderBookTest, AddBidUpdatesBestBid) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 10));
  EXPECT_EQ(book.getBestBid(), 5000);
  EXPECT_EQ(book.getBestAsk(), -1);
  EXPECT_EQ(book.activeOrderCount(), 1u);
}

TEST(OrderBookTest, AddAskUpdatesBestAsk) {
  OrderBook book;
  book.addOrder(limitSell(1, 100, 5500, 7));
  EXPECT_EQ(book.getBestBid(), 0);
  EXPECT_EQ(book.getBestAsk(), 5500);
  EXPECT_EQ(book.activeOrderCount(), 1u);
}

TEST(OrderBookTest, MultipleBidsRetainBestAtHighestPrice) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 4900, 10));
  EXPECT_EQ(book.getBestBid(), 4900);
  book.addOrder(limitBuy(2, 100, 5100, 5));
  EXPECT_EQ(book.getBestBid(), 5100);
  book.addOrder(limitBuy(3, 100, 5000, 3));
  EXPECT_EQ(book.getBestBid(), 5100);
}

TEST(OrderBookTest, MultipleAsksRetainBestAtLowestPrice) {
  OrderBook book;
  book.addOrder(limitSell(1, 100, 5500, 10));
  EXPECT_EQ(book.getBestAsk(), 5500);
  book.addOrder(limitSell(2, 100, 5300, 5));
  EXPECT_EQ(book.getBestAsk(), 5300);
  book.addOrder(limitSell(3, 100, 5400, 3));
  EXPECT_EQ(book.getBestAsk(), 5300);
}

TEST(OrderBookTest, RejectsInvalidPrice) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, -1, 10));
  book.addOrder(limitBuy(2, 100, OrderBook::MAX_PRICE, 10));
  book.addOrder(limitBuy(3, 100, OrderBook::MAX_PRICE + 5, 10));
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(OrderBookTest, RejectsPriceZero) {
  // Price 0 is reserved (it is the "no bids" sentinel), so the direct
  // add path refuses it just like the matcher does.
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 0, 10));
  book.addOrder(limitSell(2, 100, 0, 10));
  EXPECT_EQ(book.activeOrderCount(), 0u);
  EXPECT_EQ(book.getBestBid(), 0);
  EXPECT_EQ(book.getBestAsk(), -1);
  EXPECT_FALSE(book.getBidMask().test(0));
  EXPECT_FALSE(book.getAskMask().test(0));
}

TEST(OrderBookTest, RejectsZeroQuantity) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 0));
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(OrderBookTest, CancelOwnedOrderReturnsOK) {
  OrderBook book;
  book.addOrder(limitBuy(42, 100, 5000, 10));
  EXPECT_EQ(book.cancelOrder(/*account=*/100, /*orderId=*/42),
            CancelResult::OK);
  EXPECT_EQ(book.activeOrderCount(), 0u);
  EXPECT_EQ(book.getBestBid(), 0)
      << "Best-bid should revert to 0 sentinel when last bid cancels";
}

TEST(OrderBookTest, CancelUnknownOrderRejects) {
  OrderBook book;
  EXPECT_EQ(book.cancelOrder(100, 99), CancelResult::UnknownOrderId);
}

TEST(OrderBookTest, CancelFromWrongAccountRejects) {
  OrderBook book;
  book.addOrder(limitBuy(42, /*acct=*/100, 5000, 10));
  EXPECT_EQ(book.cancelOrder(/*account=*/999, 42), CancelResult::WrongAccount);
  EXPECT_EQ(book.activeOrderCount(), 1u)
      << "Wrong-account cancel must not mutate the book";
}

TEST(OrderBookTest, CancelLastAskAtBestUpdatesBestAsk) {
  OrderBook book;
  book.addOrder(limitSell(1, 100, 5500, 5));
  book.addOrder(limitSell(2, 100, 5700, 5));
  book.cancelOrder(100, 1);
  EXPECT_EQ(book.getBestAsk(), 5700)
      << "Best-ask should advance to the next remaining ask";
}

TEST(OrderBookTest, AddsAtSameLevelMaintainFifo) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 1));
  book.addOrder(limitBuy(2, 200, 5000, 2));
  book.addOrder(limitBuy(3, 300, 5000, 3));

  std::vector<OrderId> ids;
  book.forEachActiveOrder(
      [&](const Order& o, OrderSide) { ids.push_back(o.id); });
  ASSERT_EQ(ids.size(), 3u);
  EXPECT_EQ(ids[0], 1u);
  EXPECT_EQ(ids[1], 2u);
  EXPECT_EQ(ids[2], 3u);
}

TEST(OrderBookTest, ResetEmptiesEverything) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 10));
  book.addOrder(limitSell(2, 100, 5500, 10));
  EXPECT_EQ(book.activeOrderCount(), 2u);
  book.reset();
  EXPECT_EQ(book.activeOrderCount(), 0u);
  EXPECT_EQ(book.getBestBid(), 0);
  EXPECT_EQ(book.getBestAsk(), -1);
  // Re-add to verify the pool was not corrupted.
  book.addOrder(limitBuy(3, 100, 5200, 5));
  EXPECT_EQ(book.getBestBid(), 5200);
}

TEST(OrderBookTest, AddCancelAddSameSlotReused) {
  // Free-list overlay: after cancel, the slot returns to the level free
  // list; the next add at that price re-uses it.
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 10));
  book.cancelOrder(100, 1);
  book.addOrder(limitBuy(2, 100, 5000, 7));

  int active = 0;
  book.forEachActiveOrder([&](const Order&, OrderSide) { ++active; });
  EXPECT_EQ(active, 1);
  EXPECT_EQ(book.activeOrderCount(), 1u);
}

TEST(OrderBookTest, ForEachActiveOrderSpansBothSides) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 1));
  book.addOrder(limitSell(2, 200, 5500, 2));
  book.addOrder(limitBuy(3, 300, 4800, 3));

  int bids = 0, asks = 0;
  book.forEachActiveOrder([&](const Order&, OrderSide s) {
    if (s == OrderSide::Buy)
      ++bids;
    else
      ++asks;
  });
  EXPECT_EQ(bids, 2);
  EXPECT_EQ(asks, 1);
}

TEST(OrderBookTest, BidsAreVisitedAscendingByPrice) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 4500, 1));
  book.addOrder(limitBuy(2, 200, 4700, 1));
  book.addOrder(limitBuy(3, 300, 4600, 1));

  std::vector<Price> seen;
  book.forEachActiveOrder([&](const Order& o, OrderSide s) {
    if (s == OrderSide::Buy) seen.push_back(o.price);
  });
  ASSERT_EQ(seen.size(), 3u);
  EXPECT_LT(seen[0], seen[1]);
  EXPECT_LT(seen[1], seen[2]);
}

TEST(OrderBookTest, LevelQuantityAggregatesActiveOrders) {
  OrderBook book;
  book.addOrder(limitBuy(1, 100, 5000, 4));
  book.addOrder(limitBuy(2, 200, 5000, 6));
  EXPECT_EQ(book.levelQuantity(OrderSide::Buy, 5000), 10u);
  EXPECT_EQ(book.levelQuantity(OrderSide::Sell, 5000), 0u);
  book.cancelOrder(100, 1);
  EXPECT_EQ(book.levelQuantity(OrderSide::Buy, 5000), 6u);
}

// ─── Basic matching (limit + market) ────────────────────────────────────

TEST(MatchingBasicTest, NoCrossLimitOrderRestsAndUpdatesBBO) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order o = limitBuy(1, 100, 5000, 10);
  auto out = strat.match(book, o, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedRested);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.getBestBid(), 5000);
  EXPECT_EQ(o.quantity, 10u) << "Residual sits on the book";
  EXPECT_EQ(book.activeOrderCount(), 1u);
}

TEST(MatchingBasicTest, CrossingLimitFullyFillsAgainstResting) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5500, 10), trades);
  trades.clear();

  Order buy = limitBuy(2, 200, 5500, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].symbolId, SYM);
  EXPECT_EQ(trades[0].price, 5500);
  EXPECT_EQ(trades[0].quantity, 10u);
  EXPECT_EQ(trades[0].makerOrderId, 1u);
  EXPECT_EQ(trades[0].takerOrderId, 2u);
  EXPECT_EQ(trades[0].makerAccount, 100u);
  EXPECT_EQ(trades[0].takerAccount, 200u);
  EXPECT_EQ(trades[0].makerSide, OrderSide::Sell);
  EXPECT_EQ(book.getBestAsk(), -1) << "Ask side now empty";
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingBasicTest, PartialFillRestsResidualWhenGtc) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 3), trades);
  trades.clear();

  Order buy = limitBuy(2, 200, 5000, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedRested);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].quantity, 3u);
  EXPECT_EQ(buy.quantity, 7u);
  EXPECT_EQ(book.getBestBid(), 5000);
  EXPECT_EQ(book.activeOrderCount(), 1u);
}

TEST(MatchingBasicTest, SweepMultiLevelsInPriceTimeOrder) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 2), trades);
  strat.match(book, limitSell(2, 100, 5100, 2), trades);
  strat.match(book, limitSell(3, 100, 5200, 2), trades);
  trades.clear();

  Order buy = limitBuy(4, 200, 5200, 5);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  ASSERT_EQ(trades.size(), 3u);
  EXPECT_EQ(trades[0].price, 5000);
  EXPECT_EQ(trades[1].price, 5100);
  EXPECT_EQ(trades[2].price, 5200);
  EXPECT_EQ(trades[2].quantity, 1u);
  EXPECT_EQ(book.getBestAsk(), 5200) << "Remaining 1 at 5200";
}

TEST(MatchingBasicTest, FifoTimePriorityWithinSameLevel) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 3), trades);
  strat.match(book, limitSell(2, 200, 5000, 3), trades);
  strat.match(book, limitSell(3, 300, 5000, 3), trades);
  trades.clear();

  Order buy = limitBuy(4, 999, 5000, 7);
  strat.match(book, buy, trades);

  ASSERT_EQ(trades.size(), 3u);
  EXPECT_EQ(trades[0].makerOrderId, 1u);
  EXPECT_EQ(trades[1].makerOrderId, 2u);
  EXPECT_EQ(trades[2].makerOrderId, 3u);
  EXPECT_EQ(trades[0].quantity, 3u);
  EXPECT_EQ(trades[1].quantity, 3u);
  EXPECT_EQ(trades[2].quantity, 1u);
}

TEST(MatchingBasicTest, MarketBuyConsumesBestAsksToZeroLiquidity) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 3), trades);
  strat.match(book, limitSell(2, 100, 5300, 2), trades);
  trades.clear();

  Order buy = makeOrder(3, 200, OrderSide::Buy, OrderType::Market, 0, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedIocCanceled);
  ASSERT_EQ(trades.size(), 2u);
  EXPECT_EQ(buy.quantity, 5u) << "Residual 5 was not added to the book";
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingBasicTest, MarketBuyOnEmptyAsksReportsNoLiquidity) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order buy = makeOrder(1, 200, OrderSide::Buy, OrderType::Market, 0, 5);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::RejectedMarketNoLiquidity);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingBasicTest, MarketSellSweepsBidsHighToLow) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitBuy(1, 100, 4500, 2), trades);
  strat.match(book, limitBuy(2, 100, 4700, 2), trades);
  strat.match(book, limitBuy(3, 100, 4600, 2), trades);
  trades.clear();

  Order sell = makeOrder(4, 200, OrderSide::Sell, OrderType::Market, 0, 5);
  auto out = strat.match(book, sell, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  ASSERT_EQ(trades.size(), 3u);
  EXPECT_EQ(trades[0].price, 4700);
  EXPECT_EQ(trades[1].price, 4600);
  EXPECT_EQ(trades[2].price, 4500);
}

TEST(MatchingBasicTest, RejectsInvalidLimitPrice) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  Order o = limitBuy(1, 100, 0, 10);
  EXPECT_EQ(strat.match(book, o, trades), MatchOutcome::RejectedInvalid);
  Order o2 = limitBuy(2, 100, OrderBook::MAX_PRICE, 10);
  EXPECT_EQ(strat.match(book, o2, trades), MatchOutcome::RejectedInvalid);
}

TEST(MatchingBasicTest, RejectsZeroQuantity) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  Order o = limitBuy(1, 100, 5000, 0);
  EXPECT_EQ(strat.match(book, o, trades), MatchOutcome::RejectedInvalid);
}

TEST(MatchingBasicTest, RejectsFokOnMarketOrder) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  Order o = makeOrder(1, 100, OrderSide::Buy, OrderType::Market, 0, 5,
                      TimeInForce::FOK);
  EXPECT_EQ(strat.match(book, o, trades), MatchOutcome::RejectedInvalid);
}

// ─── TIF (IOC + FOK) ────────────────────────────────────────────────────

namespace {
Order tifOrd(OrderId id, AccountId acct, OrderSide side, Price p, Quantity q,
             TimeInForce tif) {
  return makeOrder(id, acct, side, OrderType::Limit, p, q, tif);
}
}  // namespace

TEST(MatchingTifTest, IocFillableInFullActsLikeGtcButNoRest) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, tifOrd(1, 100, OrderSide::Sell, 5000, 10, TimeInForce::GTC),
              trades);
  trades.clear();

  Order ioc = tifOrd(2, 200, OrderSide::Buy, 5000, 10, TimeInForce::IOC);
  auto out = strat.match(book, ioc, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  EXPECT_EQ(trades.size(), 1u);
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingTifTest, IocPartiallyFillsAndDropsResidual) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, tifOrd(1, 100, OrderSide::Sell, 5000, 3, TimeInForce::GTC),
              trades);
  trades.clear();

  Order ioc = tifOrd(2, 200, OrderSide::Buy, 5000, 10, TimeInForce::IOC);
  auto out = strat.match(book, ioc, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedIocCanceled);
  EXPECT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].quantity, 3u);
  EXPECT_EQ(ioc.quantity, 7u);
  EXPECT_EQ(book.getBestBid(), 0)
      << "IOC residual was dropped — bestBid stays at sentinel";
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingTifTest, IocAgainstEmptyBookIsCanceled) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order ioc = tifOrd(1, 200, OrderSide::Buy, 5000, 10, TimeInForce::IOC);
  auto out = strat.match(book, ioc, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedIocCanceled);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingTifTest, FokFillsAtomicallyOrRejects) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, tifOrd(1, 100, OrderSide::Sell, 5000, 3, TimeInForce::GTC),
              trades);
  strat.match(book, tifOrd(2, 100, OrderSide::Sell, 5100, 4, TimeInForce::GTC),
              trades);
  trades.clear();

  // Total available at price ≤ 5100 = 7. FOK qty 7 should fill.
  Order fokOk = tifOrd(3, 200, OrderSide::Buy, 5100, 7, TimeInForce::FOK);
  auto outOk = strat.match(book, fokOk, trades);
  EXPECT_EQ(outOk, MatchOutcome::AcceptedFullyFilled);
  EXPECT_EQ(trades.size(), 2u);

  // Reset for the failing case.
  book.reset();
  trades.clear();
  strat.match(book, tifOrd(4, 100, OrderSide::Sell, 5000, 3, TimeInForce::GTC),
              trades);
  trades.clear();

  // FOK qty 5 against available 3 — must reject atomically.
  Order fokBad = tifOrd(5, 200, OrderSide::Buy, 5000, 5, TimeInForce::FOK);
  auto outBad = strat.match(book, fokBad, trades);

  EXPECT_EQ(outBad, MatchOutcome::RejectedFokInsufficient);
  EXPECT_TRUE(trades.empty()) << "No partial fills on FOK reject";
  EXPECT_EQ(book.activeOrderCount(), 1u) << "Resting maker untouched";
  EXPECT_EQ(book.getBestAsk(), 5000);
}

TEST(MatchingTifTest, FokAgainstEmptyBookRejects) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order fok = tifOrd(1, 200, OrderSide::Buy, 5000, 1, TimeInForce::FOK);
  auto out = strat.match(book, fok, trades);
  EXPECT_EQ(out, MatchOutcome::RejectedFokInsufficient);
  EXPECT_TRUE(trades.empty());
}

TEST(MatchingTifTest, FokRejectsWhenStpWouldFireBeforeFillingFully) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  // Account 999 sells 2; account 100 sells 5 (further down the FIFO).
  // FOK BUY from acct 100 wants 5 — would need to pass through the
  // acct-999 maker (2) then would STP-collide with its own maker (5).
  // FOK must reject: it can't fully fill without crossing STP.
  strat.match(book, tifOrd(1, 999, OrderSide::Sell, 5000, 2, TimeInForce::GTC),
              trades);
  strat.match(book, tifOrd(2, 100, OrderSide::Sell, 5000, 5, TimeInForce::GTC),
              trades);
  trades.clear();

  Order fok = tifOrd(3, 100, OrderSide::Buy, 5000, 5, TimeInForce::FOK);
  auto out = strat.match(book, fok, trades);

  EXPECT_EQ(out, MatchOutcome::RejectedFokInsufficient);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.activeOrderCount(), 2u);
}

TEST(MatchingTifTest, FokMultiLevelSweepWhenFullyFillable) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, tifOrd(1, 100, OrderSide::Sell, 5000, 2, TimeInForce::GTC),
              trades);
  strat.match(book, tifOrd(2, 100, OrderSide::Sell, 5100, 2, TimeInForce::GTC),
              trades);
  strat.match(book, tifOrd(3, 100, OrderSide::Sell, 5200, 2, TimeInForce::GTC),
              trades);
  trades.clear();

  Order fok = tifOrd(4, 200, OrderSide::Buy, 5200, 6, TimeInForce::FOK);
  auto out = strat.match(book, fok, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  EXPECT_EQ(trades.size(), 3u);
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

// ─── STP (cancel-newest) ────────────────────────────────────────────────

TEST(MatchingStpTest, SameAccountSelfCrossCancelsAggressor) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 10), trades);
  trades.clear();

  Order buy = limitBuy(2, 100, 5000, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AbortedStp);
  EXPECT_TRUE(trades.empty()) << "No trade was recorded";
  EXPECT_EQ(book.activeOrderCount(), 1u)
      << "Resting maker untouched; aggressor not added to book";
  EXPECT_EQ(book.getBestAsk(), 5000);
}

TEST(MatchingStpTest, PriorFillsAgainstOthersStandBeforeStpAbort) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  // Three asks at 5000 in FIFO order: maker A (acct 999), maker B
  // (acct 999), then maker C (acct 100 — same as aggressor).
  strat.match(book, limitSell(1, 999, 5000, 2), trades);
  strat.match(book, limitSell(2, 999, 5000, 3), trades);
  strat.match(book, limitSell(3, 100, 5000, 5), trades);
  trades.clear();

  // Account 100 sweeps buy qty 20 — fills 2 + 3 against acct 999,
  // then STP-aborts at maker 3 (same account).
  Order buy = limitBuy(4, 100, 5000, 20);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AbortedStp);
  ASSERT_EQ(trades.size(), 2u);
  EXPECT_EQ(trades[0].makerOrderId, 1u);
  EXPECT_EQ(trades[1].makerOrderId, 2u);
  EXPECT_EQ(trades[0].quantity, 2u);
  EXPECT_EQ(trades[1].quantity, 3u);
  // Maker 3 still alive + untouched.
  EXPECT_EQ(book.activeOrderCount(), 1u);
  EXPECT_EQ(book.getBestAsk(), 5000);
}

TEST(MatchingStpTest, StpDoesNotFireOnDifferentAccounts) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, limitSell(1, 100, 5000, 10), trades);
  trades.clear();

  Order buy = limitBuy(2, 200, 5000, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  EXPECT_EQ(trades.size(), 1u);
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingStpTest, StpAbortsImmediatelyEvenAtFirstLevel) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  // Account 100 ask at 5000 (best); account 200 ask at 5100.
  strat.match(book, limitSell(1, 100, 5000, 5), trades);
  strat.match(book, limitSell(2, 200, 5100, 5), trades);
  trades.clear();

  // Account 100 buy at 5100 — would hit own resting at 5000 first.
  // STP fires, NOTHING fills (we don't skip past the STP collision
  // to match the next account's order).
  Order buy = limitBuy(3, 100, 5100, 10);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AbortedStp);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.activeOrderCount(), 2u) << "Both makers untouched";
}

// ─── Market BUY maxCost cap ─────────────────────────────────────────────

// A sweep that empties the best level and is then cut short (STP abort or
// budget stop) must still leave best bid/ask pointing at a live level.

TEST(MatchingStpTest, BestAskIsExactAfterStpAbortThatEmptiedBestLevel) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  strat.match(book, limitSell(1, /*acct=*/999, 5000, 2), trades);
  strat.match(book, limitSell(2, /*acct=*/100, 5100, 5), trades);
  ASSERT_EQ(book.getBestAsk(), 5000);

  // acct 100 lifts the 5000 level, then collides with its own ask at 5100.
  Order agg = limitBuy(3, /*acct=*/100, 5100, 10);
  EXPECT_EQ(strat.match(book, agg, trades), MatchOutcome::AbortedStp);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].quantity, 2u);
  EXPECT_EQ(book.levelQuantity(OrderSide::Sell, 5000), 0u);
  EXPECT_EQ(book.getBestAsk(), 5100);

  // Removing the last ask empties the side.
  EXPECT_EQ(book.cancelOrder(100, 2), CancelResult::OK);
  EXPECT_EQ(book.getBestAsk(), -1);

  // ...so a capped market buy is "no liquidity", not "budget blocked".
  trades.clear();
  Order mkt = marketBuy(4, /*acct=*/300, 1, /*maxCost=*/1000);
  EXPECT_EQ(strat.match(book, mkt, trades),
            MatchOutcome::RejectedMarketNoLiquidity);
  EXPECT_TRUE(trades.empty());
}

TEST(MatchingStpTest, BestBidIsExactAfterStpAbortThatEmptiedBestLevel) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  strat.match(book, limitBuy(1, /*acct=*/999, 5100, 2), trades);
  strat.match(book, limitBuy(2, /*acct=*/100, 5000, 5), trades);
  ASSERT_EQ(book.getBestBid(), 5100);

  Order agg = limitSell(3, /*acct=*/100, 5000, 10);
  EXPECT_EQ(strat.match(book, agg, trades), MatchOutcome::AbortedStp);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(book.levelQuantity(OrderSide::Buy, 5100), 0u);
  EXPECT_EQ(book.getBestBid(), 5000);

  EXPECT_EQ(book.cancelOrder(100, 2), CancelResult::OK);
  EXPECT_EQ(book.getBestBid(), 0);
}

TEST(MatchingMaxCostTest, BestAskIsExactAfterBudgetStop) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;
  strat.match(book, limitSell(1, 100, 5000, 5), trades);
  strat.match(book, limitSell(2, 200, 5500, 5), trades);

  // 30000 buys the whole 5000 level (25000) and then cannot afford one
  // unit at 5500.
  Order mkt = marketBuy(3, 300, 10, /*maxCost=*/30000);
  EXPECT_EQ(strat.match(book, mkt, trades), MatchOutcome::AcceptedIocCanceled);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].quantity, 5u);
  EXPECT_EQ(book.getBestAsk(), 5500);
}

TEST(MatchingMaxCostTest, BudgetBeyond32BitsOfQuantityIsNotTruncated) {
  // affordable = budget / price can exceed the 32-bit quantity range; it
  // must be compared in 64 bits, not narrowed first.
  const int64_t two32 = int64_t{1} << 32;
  for (int64_t budget : {two32 * 100, (two32 + 3) * 100}) {
    OrderBook book;
    StandardMatchingStrategy strat;
    std::vector<Trade> trades;
    strat.match(book, limitSell(1, 100, 100, 10), trades);

    Order mkt = marketBuy(2, 200, 10, budget);
    EXPECT_EQ(strat.match(book, mkt, trades), MatchOutcome::AcceptedFullyFilled)
        << "budget " << budget;
    ASSERT_EQ(trades.size(), 1u);
    EXPECT_EQ(trades[0].quantity, 10u);
    EXPECT_EQ(book.getBestAsk(), -1);
  }
}

TEST(MatchingMaxCostTest, MarketBuyFillsExactlyUnderCap) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 5000, 5), trades);  // 5 @ 5000 = 25000
  strat.match(book, restingAsk(2, 100, 5500, 5), trades);  // 5 @ 5500 = 27500
  trades.clear();

  // Market BUY qty 10 with maxCost = 30000.
  // After 5 @ 5000 (=25000), 5 remain. At 5500 each, only 5000 budget
  // left → 5000/5500 = 0 affordable. Stop.
  Order buy = marketBuy(3, 200, 10, /*maxCost=*/30000);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedIocCanceled);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].price, 5000);
  EXPECT_EQ(trades[0].quantity, 5u);
  EXPECT_EQ(buy.quantity, 5u) << "5 units couldn't fit under the cap";
}

TEST(MatchingMaxCostTest, MarketBuyExceedingCapEarlyRejected) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 5000, 5), trades);
  trades.clear();

  // maxCost smaller than even one unit at best ask → no fill at all.
  Order buy = marketBuy(2, 200, 5, /*maxCost=*/4000);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::RejectedMaxCost);
  EXPECT_TRUE(trades.empty());
  EXPECT_EQ(book.activeOrderCount(), 1u) << "Resting maker untouched";
}

TEST(MatchingMaxCostTest, MarketBuyZeroCapMeansNoCap) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 5000, 3), trades);
  strat.match(book, restingAsk(2, 100, 5500, 3), trades);
  strat.match(book, restingAsk(3, 100, 6000, 3), trades);
  trades.clear();

  Order buy = marketBuy(4, 200, 9, /*maxCost=*/0);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedFullyFilled);
  EXPECT_EQ(trades.size(), 3u);
  EXPECT_EQ(book.activeOrderCount(), 0u);
}

TEST(MatchingMaxCostTest, MarketBuyCapAlignsExactlyOnLevelBoundary) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 5000, 4), trades);
  strat.match(book, restingAsk(2, 100, 5500, 4), trades);
  trades.clear();

  // maxCost = 20000 → exactly 4 @ 5000 fills. The 5500 level requires
  // 5500 per unit, none affordable; stop.
  Order buy = marketBuy(3, 200, 10, /*maxCost=*/20000);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::AcceptedIocCanceled);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].quantity, 4u);
  EXPECT_EQ(buy.quantity, 6u);
}

TEST(MatchingMaxCostTest, MaxCostOnLimitOrderRejected) {
  // maxCost is a Market-only field; using it on Limit must reject.
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order limitWithMaxCost =
      makeOrder(1, 100, OrderSide::Buy, OrderType::Limit, 5000, 10,
                TimeInForce::GTC, /*maxCost=*/50000);
  auto out = strat.match(book, limitWithMaxCost, trades);
  EXPECT_EQ(out, MatchOutcome::RejectedInvalid);
}

TEST(MatchingMaxCostTest, MaxCostOnMarketSellRejected) {
  // maxCost is only supported on Market BUY.
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order sell = makeOrder(1, 100, OrderSide::Sell, OrderType::Market, 0, 10,
                         TimeInForce::IOC, /*maxCost=*/50000);
  auto out = strat.match(book, sell, trades);
  EXPECT_EQ(out, MatchOutcome::RejectedInvalid);
}

TEST(MatchingMaxCostTest, MaxCostCapsAveragePriceProperly) {
  // Stricter property: a Market BUY's cumulative spend MUST satisfy
  // `cumulativeCost <= maxCost`.
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 4900, 100), trades);
  strat.match(book, restingAsk(2, 100, 5050, 100), trades);
  strat.match(book, restingAsk(3, 100, 5200, 100), trades);
  trades.clear();

  const int64_t maxCost = 200000;
  Order buy = marketBuy(4, 200, /*q=*/100, maxCost);
  strat.match(book, buy, trades);

  int64_t spent = 0;
  for (const auto& t : trades) spent += int64_t{t.price} * int64_t{t.quantity};
  EXPECT_LE(spent, maxCost) << "Cumulative spend must stay under the cap";
}

// A market BUY carrying maxCost against an EMPTY ask book is "no
// liquidity", not "maxCost blocked any fill" — the budget can only block
// fills that liquidity actually offered.
TEST(MatchingMaxCostTest, MarketBuyWithCapOnEmptyBookReportsNoLiquidity) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  Order buy = marketBuy(1, 200, 5, /*maxCost=*/1'000'000);
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::RejectedMarketNoLiquidity)
      << "empty opposing book must classify as no-liquidity regardless of "
         "maxCost";
  EXPECT_TRUE(trades.empty());
}

// Budget-blocked classification is UNCHANGED when liquidity exists.
TEST(MatchingMaxCostTest, MarketBuyBudgetBlockedWithLiquidityStillMaxCost) {
  OrderBook book;
  StandardMatchingStrategy strat;
  std::vector<Trade> trades;

  strat.match(book, restingAsk(1, 100, 5000, 5), trades);
  trades.clear();

  Order buy = marketBuy(2, 200, 5, /*maxCost=*/4000);  // < 1 unit at 5000
  auto out = strat.match(book, buy, trades);

  EXPECT_EQ(out, MatchOutcome::RejectedMaxCost);
  EXPECT_TRUE(trades.empty());
}

// ─── Property tests: random flow preserves FIFO, STP, and no-cross ──────
//
//   (P1) FIFO time priority within a price level is preserved
//   (P2) quantity conservation is implied by the per-trade checks
//   (P3) no same-account self-trade ever happens (STP)
//   (P4) bestBid < bestAsk whenever both sides have orders
//   (P5) bestBid / bestAsk always equal the true best resting price

namespace {

constexpr int N_ACCOUNTS = 8;
constexpr int N_ITERS = 10'000;
constexpr Price P_LO = 4000;
constexpr Price P_HI = 6000;

struct ArrivalQueue {
  std::map<Price, std::vector<OrderId>> perPriceBids;
  std::map<Price, std::vector<OrderId>> perPriceAsks;
};

void noteRested(ArrivalQueue& q, const Order& o) {
  if (o.side == OrderSide::Buy)
    q.perPriceBids[o.price].push_back(o.id);
  else
    q.perPriceAsks[o.price].push_back(o.id);
}

void noteCancelled(ArrivalQueue& q, OrderId id, Price p, OrderSide s) {
  auto& v = (s == OrderSide::Buy) ? q.perPriceBids[p] : q.perPriceAsks[p];
  auto it = std::find(v.begin(), v.end(), id);
  if (it != v.end()) v.erase(it);
}

}  // namespace

class PriceTimePriorityTest : public ::testing::TestWithParam<uint64_t> {};

TEST_P(PriceTimePriorityTest, RandomFlowPreservesFifoAndStpAndCross) {
  const uint64_t seed = GetParam();
  std::mt19937_64 rng(seed);

  OrderBook book;
  StandardMatchingStrategy strat;
  ArrivalQueue q;

  struct ResterMeta {
    AccountId acct;
    OrderSide side;
    Price price;
  };
  std::map<OrderId, ResterMeta> rester;

  OrderId nextId = 1;
  auto pickAccount = [&]() {
    return static_cast<AccountId>(
        std::uniform_int_distribution<int>(1, N_ACCOUNTS)(rng));
  };
  auto pickPrice = [&]() {
    return static_cast<Price>(
        std::uniform_int_distribution<int>(P_LO, P_HI)(rng));
  };
  auto pickQty = [&]() {
    return static_cast<Quantity>(std::uniform_int_distribution<int>(1, 5)(rng));
  };
  auto pickSide = [&]() {
    return std::uniform_int_distribution<int>(0, 1)(rng) == 0 ? OrderSide::Buy
                                                              : OrderSide::Sell;
  };

  int nRest = 0, nCancel = 0, nIoc = 0, nCross = 0, nStpAborted = 0;

  for (int i = 0; i < N_ITERS; ++i) {
    std::vector<Trade> trades;
    // 70% submit, 15% cancel, 15% IOC-cross
    const int r = std::uniform_int_distribution<int>(0, 99)(rng);

    if (r < 70 || rester.empty()) {
      Order o(nextId++, pickAccount(), SYM, pickSide(), OrderType::Limit,
              pickPrice(), pickQty());
      auto out = strat.match(book, o, trades);
      if (out == MatchOutcome::AbortedStp) {
        ++nStpAborted;
      } else if (out == MatchOutcome::AcceptedRested) {
        rester[o.id] = {o.accountId, o.side, o.price};
        noteRested(q, o);
        ++nRest;
      } else if (out == MatchOutcome::AcceptedFullyFilled) {
        ++nCross;
      }

    } else if (r < 85) {
      // Cancel a random outstanding rester.
      auto it = rester.begin();
      std::advance(it, std::uniform_int_distribution<size_t>(
                           0, rester.size() - 1)(rng));
      const auto id = it->first;
      const auto meta = it->second;
      auto cr = book.cancelOrder(meta.acct, id);
      if (cr == CancelResult::OK) {
        noteCancelled(q, id, meta.price, meta.side);
        rester.erase(it);
        ++nCancel;
      }

    } else {
      // IOC cross.
      Order ioc(nextId++, pickAccount(), SYM, pickSide(), OrderType::Limit,
                pickPrice(), pickQty(), TimeInForce::IOC);
      strat.match(book, ioc, trades);
      ++nIoc;
    }

    // ── Process any trades emitted this round ──────────────────
    for (const auto& t : trades) {
      // (P3) STP: makerAccount != takerAccount.
      ASSERT_NE(t.makerAccount, t.takerAccount) << "STP violation at iter " << i;

      // (P1) FIFO time priority: matched maker id must equal the head
      // of the per-price arrival queue on the maker's side.
      auto& v = (t.makerSide == OrderSide::Buy) ? q.perPriceBids[t.price]
                                                : q.perPriceAsks[t.price];
      ASSERT_FALSE(v.empty())
          << "Trade at price " << t.price << " but arrival queue empty";
      EXPECT_EQ(v.front(), t.makerOrderId)
          << "Maker order at iter " << i << ": expected FIFO-head " << v.front()
          << " got " << t.makerOrderId;

      // If the maker is no longer in the book, pop from arrival queue +
      // rester.
      auto rit = rester.find(t.makerOrderId);
      if (rit != rester.end()) {
        bool stillActive = false;
        book.forEachActiveOrder([&](const Order& o, OrderSide) {
          if (o.id == t.makerOrderId) stillActive = true;
        });
        if (!stillActive) {
          v.erase(v.begin());
          rester.erase(rit);
        }
      } else {
        v.erase(v.begin());
      }
    }

    // (P4) bestBid < bestAsk whenever both sides populated.
    if (book.getBestBid() > 0 && book.getBestAsk() != -1) {
      EXPECT_LT(book.getBestBid(), book.getBestAsk())
          << "Crossed book at iter " << i;
    }

    // (P5) The reported best prices are exact, including after sweeps that
    // were cut short by STP.
    Price wantBid = 0;
    for (auto it = q.perPriceBids.rbegin(); it != q.perPriceBids.rend(); ++it) {
      if (!it->second.empty()) {
        wantBid = it->first;
        break;
      }
    }
    Price wantAsk = -1;
    for (const auto& [price, ids] : q.perPriceAsks) {
      if (!ids.empty()) {
        wantAsk = price;
        break;
      }
    }
    ASSERT_EQ(book.getBestBid(), wantBid) << "Stale best bid at iter " << i;
    ASSERT_EQ(book.getBestAsk(), wantAsk) << "Stale best ask at iter " << i;
  }

  ::testing::Test::RecordProperty("nRest", nRest);
  ::testing::Test::RecordProperty("nCancel", nCancel);
  ::testing::Test::RecordProperty("nIoc", nIoc);
  ::testing::Test::RecordProperty("nCross", nCross);
  ::testing::Test::RecordProperty("nStpAborted", nStpAborted);

  // Sanity: meaningful exercise of every code path.
  EXPECT_GT(nRest, 0);
  EXPECT_GT(nCancel, 0);
  EXPECT_GT(nIoc, 0);
  EXPECT_GT(nCross, 0);
}

INSTANTIATE_TEST_SUITE_P(MultiSeed, PriceTimePriorityTest,
                         ::testing::Values<uint64_t>(0xC0FFEE, 0xDEADBEEF,
                                                     0xCAFEBABE));
