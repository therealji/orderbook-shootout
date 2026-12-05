#include "OrderBook.hpp"

#include <algorithm>
#include <cstddef>
#include <iostream>
#include <vector>

#include "Order.hpp"

OrderBook::OrderBook(size_t idMapReserve)
    : pool(),
      bidMask(MAX_PRICE),
      askMask(MAX_PRICE) {
  idToLocation.reserve(idMapReserve);

  bids.reserve(MAX_PRICE);
  asks.reserve(MAX_PRICE);

  for (int i = 0; i < MAX_PRICE; ++i) {
    bids.emplace_back(&pool);
    asks.emplace_back(&pool);
  }
}

void OrderBook::addOrder(const Order& order) {
  // Price 0 is reserved (it doubles as the "no bids" sentinel for bestBid)
  // and the matcher rejects it too, so the valid range is 1..MAX_PRICE-1.
  if (order.price <= 0 || order.price >= MAX_PRICE) return;
  if (order.quantity == 0) return;

  bool isBid = (order.side == OrderSide::Buy);
  auto& levels = isBid ? bids : asks;
  auto& level = levels[order.price];

  // Allocate a slot: prefer reusing a freed one to keep the vector bounded.
  int32_t slot;
  if (level.freeHead >= 0) {
    slot = level.freeHead;
    level.freeHead = level.orders[slot].next;
    level.orders[slot] = order;
  } else {
    slot = static_cast<int32_t>(level.orders.size());
    level.orders.push_back(order);
  }

  // Link the new slot at the tail of the active FIFO queue.
  Order& placed = level.orders[slot];
  placed.active = true;
  placed.prev = level.tailSlot;
  placed.next = -1;
  if (level.tailSlot >= 0) {
    level.orders[level.tailSlot].next = slot;
  } else {
    level.headSlot = slot;
  }
  level.tailSlot = slot;
  level.activeCount++;

  idToLocation.insertOrAssign(
      order.id,
      OrderLocation{order.price, slot,
                    isBid ? OrderSide::Buy : OrderSide::Sell});

  if (isBid) {
    bidMask.set(order.price);
    if (order.price > bestBid) bestBid = order.price;
  } else {
    askMask.set(order.price);
    if (bestAsk == -1 || order.price < bestAsk) bestAsk = order.price;
  }
}

namespace {

// Unlink `slot` from the active doubly-linked list inside `level` and push
// it onto the free list. Returns true if the level just became empty.
bool unlinkAndFree(PriceLevel& level, int32_t slot) {
  Order& o = level.orders[slot];
  if (o.prev >= 0) {
    level.orders[o.prev].next = o.next;
  } else {
    level.headSlot = o.next;
  }
  if (o.next >= 0) {
    level.orders[o.next].prev = o.prev;
  } else {
    level.tailSlot = o.prev;
  }
  o.active = false;
  o.next = level.freeHead;
  o.prev = -1;
  level.freeHead = slot;
  level.activeCount--;
  return level.activeCount == 0;
}

void clearLevelStorage(PriceLevel& level) {
  level.orders.clear();
  level.headSlot = -1;
  level.tailSlot = -1;
  level.freeHead = -1;
}

}  // namespace

CancelResult OrderBook::cancelOrder(AccountId account, OrderId orderId) {
  const OrderLocation* locPtr = idToLocation.find(orderId);
  if (locPtr == nullptr) return CancelResult::UnknownOrderId;
  const OrderLocation loc = *locPtr;  // copy; we erase below

  if (loc.price < 0 || loc.price >= MAX_PRICE) {
    return CancelResult::UnknownOrderId;
  }
  const int32_t slot = loc.index;
  if (slot < 0) return CancelResult::UnknownOrderId;

  auto& level = (loc.side == OrderSide::Buy) ? bids[loc.price] : asks[loc.price];
  if (static_cast<size_t>(slot) >= level.orders.size()) {
    return CancelResult::UnknownOrderId;
  }
  Order& o = level.orders[slot];
  if (o.id != orderId || !o.active) return CancelResult::UnknownOrderId;
  if (o.accountId != account) return CancelResult::WrongAccount;

  const bool becameEmpty = unlinkAndFree(level, slot);
  if (becameEmpty) {
    clearLevelStorage(level);
    if (loc.side == OrderSide::Buy) {
      bidMask.clear(loc.price);
      if (loc.price == bestBid) {
        size_t p = bidMask.findFirstSetDown(MAX_PRICE - 1);
        bestBid = (p >= static_cast<size_t>(MAX_PRICE)) ? 0 : (Price)p;
      }
    } else {
      askMask.clear(loc.price);
      if (loc.price == bestAsk) {
        size_t p = askMask.findFirstSet(0);
        bestAsk = (p >= static_cast<size_t>(MAX_PRICE)) ? -1 : (Price)p;
      }
    }
  }

  idToLocation.erase(orderId);
  return CancelResult::OK;
}

void OrderBook::reset() {
  for (auto& level : bids) {
    level.orders.clear();
    level.activeCount = 0;
    level.headSlot = -1;
    level.tailSlot = -1;
    level.freeHead = -1;
  }
  for (auto& level : asks) {
    level.orders.clear();
    level.activeCount = 0;
    level.headSlot = -1;
    level.tailSlot = -1;
    level.freeHead = -1;
  }

  // Intentionally no pool.release(): the cleared vectors still hold capacity
  // backed by the pool, and pool.release() would invalidate those buffers
  // while leaving the vectors with dangling pointers. With
  // unsynchronized_pool_resource the retained capacity is reused on subsequent
  // pushes, which is exactly what we want between benchmark runs.

  bidMask.clearAll();
  askMask.clearAll();
  bestBid = 0;
  bestAsk = -1;
  idToLocation.clear();
}

void OrderBook::printBook() const {
  size_t count = 0;
  for (const auto& level : bids) count += level.activeCount;
  for (const auto& level : asks) count += level.activeCount;
  std::cout << "OrderBook Active Orders: " << count << "\n";
}
