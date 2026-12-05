#pragma once

#include <cstdint>
#include <memory_resource>
#include <vector>

#include "Bitset.hpp"
#include "IdLocationMap.hpp"
#include "Order.hpp"

struct Trade {
  int32_t symbolId;
  Price price;
  Quantity quantity;
  OrderId makerOrderId;
  OrderId takerOrderId;

  Trade(OrderId maker, OrderId taker, int32_t sym, Price p, Quantity q)
      : symbolId(sym),
        price(p),
        quantity(q),
        makerOrderId(maker),
        takerOrderId(taker) {}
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

  OrderBook();

  void addOrder(const Order& order);
  void cancelOrder(OrderId orderId);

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
