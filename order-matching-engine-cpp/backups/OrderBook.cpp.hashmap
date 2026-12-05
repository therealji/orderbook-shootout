#include "OrderBook.hpp"

#include <algorithm>
#include <cstddef>
#include <iostream>
#include <vector>

#include "Order.hpp"

OrderBook::OrderBook()
    : pool(),
      bidMask(MAX_PRICE),
      askMask(MAX_PRICE) {
  idToLocation.reserve(ID_MAP_RESERVE);

  bids.reserve(MAX_PRICE);
  asks.reserve(MAX_PRICE);

  for (int i = 0; i < MAX_PRICE; ++i) {
    bids.emplace_back(&pool);
    asks.emplace_back(&pool);
  }
}

void OrderBook::addOrder(const Order& order) {
  if (order.price < 0 || order.price >= MAX_PRICE) return;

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

  idToLocation.insertOrAssign(order.id, OrderLocation{order.price, slot});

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

void OrderBook::cancelOrder(OrderId orderId) {
  const OrderLocation* locPtr = idToLocation.find(orderId);
  if (locPtr == nullptr) return;
  OrderLocation loc = *locPtr;  // copy; we erase below

  if (loc.price < 0 || loc.price >= MAX_PRICE) return;
  int32_t slot = loc.index;
  if (slot < 0) return;

  bool found = false;

  // Try bids
  {
    auto& level = bids[loc.price];
    if (static_cast<size_t>(slot) < level.orders.size() &&
        level.orders[slot].id == orderId && level.orders[slot].active) {
      bool empty = unlinkAndFree(level, slot);
      if (empty) {
        clearLevelStorage(level);
        bidMask.clear(loc.price);
        if (loc.price == bestBid) {
          size_t p = bidMask.findFirstSetDown(MAX_PRICE);
          bestBid = (p >= MAX_PRICE) ? 0 : (Price)p;
        }
      }
      found = true;
    }
  }

  // Try asks if not bid
  if (!found) {
    auto& level = asks[loc.price];
    if (static_cast<size_t>(slot) < level.orders.size() &&
        level.orders[slot].id == orderId && level.orders[slot].active) {
      bool empty = unlinkAndFree(level, slot);
      if (empty) {
        clearLevelStorage(level);
        askMask.clear(loc.price);
        if (loc.price == bestAsk) {
          size_t p = askMask.findFirstSet(0);
          bestAsk = (p >= MAX_PRICE) ? -1 : (Price)p;
        }
      }
      found = true;
    }
  }

  if (found) {
    idToLocation.erase(orderId);
  }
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
