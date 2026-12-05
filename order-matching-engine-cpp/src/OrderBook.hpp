#pragma once

#include <cstdint>
#include <memory_resource>
#include <vector>

#include "Bitset.hpp"
#include "IdLocationMap.hpp"
#include "Order.hpp"

struct Trade {
  int32_t symbolId = 0;
  Price price = 0;
  Quantity quantity = 0;
  OrderId makerOrderId = 0;
  OrderId takerOrderId = 0;
  AccountId makerAccount = 0;
  AccountId takerAccount = 0;
  // Sub-accounts of the two parties, carried through so a wrapping
  // ledger can book positions to the correct (account, subAccount)
  // tuple. Default 0 mirrors production's single-sub-account flows.
  SubAccountId makerSubAccount = 0;
  SubAccountId takerSubAccount = 0;
  OrderSide makerSide = OrderSide::Buy;  // resting side; taker is opposite

  Trade() = default;

  Trade(OrderId maker, AccountId makerAcct, OrderId taker,
        AccountId takerAcct, int32_t sym, Price p, Quantity q,
        OrderSide makerSide_, SubAccountId makerSub = 0,
        SubAccountId takerSub = 0)
      : symbolId(sym),
        price(p),
        quantity(q),
        makerOrderId(maker),
        takerOrderId(taker),
        makerAccount(makerAcct),
        takerAccount(takerAcct),
        makerSubAccount(makerSub),
        takerSubAccount(takerSub),
        makerSide(makerSide_) {}
};

// Result of cancelOrder. Mirrors production's CancelResult: the caller
// can turn this into an ack (OK) or a reject (the others).
enum class CancelResult : uint8_t {
  OK = 0,
  UnknownOrderId = 1,
  WrongAccount = 2,
};

struct PriceLevel {
  // `orders` is the slot pool. Active orders are linked in FIFO order via
  // (prev, next). Inactive (freed) slots are singly-linked via `next` only,
  // headed by `freeHead`. When the level fully empties, the vector is
  // cleared and head/tail/freeHead reset to -1.
  std::pmr::vector<Order> orders;
  int32_t activeCount = 0;
  int32_t headSlot = -1;
  int32_t tailSlot = -1;
  int32_t freeHead = -1;

  explicit PriceLevel(
      std::pmr::memory_resource* mr = std::pmr::get_default_resource())
      : orders(mr) {}

  PriceLevel(PriceLevel&&) = default;
  PriceLevel& operator=(PriceLevel&&) = default;
  PriceLevel(const PriceLevel&) = delete;
  PriceLevel& operator=(const PriceLevel&) = delete;
};

class OrderBook {
 public:
  static constexpr int MAX_PRICE = 100000;
  // Reserve enough hash-map capacity for ~1M concurrent live orders per book
  // at startup. Beyond that the map rehashes (doubling) — bounded by actual
  // live order count, not historical max ID.
  static constexpr size_t ID_MAP_RESERVE = 1'000'000;

  explicit OrderBook(size_t idMapReserve = ID_MAP_RESERVE);

  void addOrder(const Order& order);
  // Cancel by (account, id). Enforces account ownership, mirroring
  // production: UnknownOrderId for unknown/dead ids, WrongAccount when
  // the id belongs to someone else, OK on success.
  CancelResult cancelOrder(AccountId account, OrderId orderId);

  std::vector<PriceLevel>& getBids() { return bids; }
  std::vector<PriceLevel>& getAsks() { return asks; }
  const std::vector<PriceLevel>& getBids() const { return bids; }
  const std::vector<PriceLevel>& getAsks() const { return asks; }

  PriceBitset& getBidMask() { return bidMask; }
  PriceBitset& getAskMask() { return askMask; }
  const PriceBitset& getBidMask() const { return bidMask; }
  const PriceBitset& getAskMask() const { return askMask; }

  const PriceLevel& getLevel(Price price, OrderSide side) const {
    return (side == OrderSide::Buy) ? bids[price] : asks[price];
  }
  PriceLevel& getLevelMutable(Price price, OrderSide side) {
    return (side == OrderSide::Buy) ? bids[price] : asks[price];
  }

  Price getBestBid() const { return bestBid; }
  Price getBestAsk() const { return bestAsk; }

  // Aggregate remaining quantity of all active orders at one (side, price)
  // level. Returns 0 for an empty / out-of-range level. O(orders at level).
  Quantity levelQuantity(OrderSide side, Price price) const {
    const std::vector<PriceLevel>& levels =
        (side == OrderSide::Buy) ? bids : asks;
    if (price < 0 || static_cast<size_t>(price) >= levels.size()) return 0;
    const PriceLevel& lvl = levels[static_cast<size_t>(price)];
    Quantity sum = 0;
    int32_t s = lvl.headSlot;
    while (s >= 0) {
      const Order& o = lvl.orders[static_cast<size_t>(s)];
      if (o.active) sum += o.quantity;
      s = o.next;
    }
    return sum;
  }

  // Iterate every active order across both sides, in (price, slot) order.
  // The callback receives a const Order reference and the side it lives on.
  template <typename F>
  void forEachActiveOrder(F&& fn) const {
    for (size_t p = 0; p < bids.size(); ++p) {
      const auto& level = bids[p];
      if (level.activeCount == 0) continue;
      int32_t s = level.headSlot;
      while (s >= 0) {
        const Order& o = level.orders[s];
        if (o.active) fn(o, OrderSide::Buy);
        s = o.next;
      }
    }
    for (size_t p = 0; p < asks.size(); ++p) {
      const auto& level = asks[p];
      if (level.activeCount == 0) continue;
      int32_t s = level.headSlot;
      while (s >= 0) {
        const Order& o = level.orders[s];
        if (o.active) fn(o, OrderSide::Sell);
        s = o.next;
      }
    }
  }

  size_t activeOrderCount() const { return idToLocation.size(); }

  void reset();
  void printBook() const;

 private:
  // pool MUST be declared before bids/asks so it outlives them at destruction
  // time. Otherwise the pmr::vector members inside PriceLevel deallocate via
  // an already-destroyed pool. (With monotonic_buffer_resource this was a
  // harmless no-op; with unsynchronized_pool_resource it segfaults.)
  std::pmr::unsynchronized_pool_resource pool;

  std::vector<PriceLevel> bids;
  std::vector<PriceLevel> asks;

  PriceBitset bidMask;
  PriceBitset askMask;

  Price bestBid = 0;
  Price bestAsk = -1;

  IdLocationMap idToLocation;

  friend class StandardMatchingStrategy;
};
