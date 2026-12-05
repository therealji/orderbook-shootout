#pragma once

#include <cstdint>
#include <cstring>

enum class OrderSide : uint8_t { Buy, Sell };

enum class OrderType : uint8_t { Limit, Market };

using OrderId = uint64_t;
using Price = int64_t;
using Quantity = uint32_t;

struct Order {
  OrderId id;
  Price price;
  uint64_t clientOrderId;
  int32_t symbolId;
  Quantity quantity;
  // Intrusive doubly-linked-list slot pointers used by PriceLevel's
  // free-list overlay. -1 means "no neighbor". Meaningless while the
  // order is in transit through a Command/RingBuffer; set during addOrder.
  int32_t next = -1;
  int32_t prev = -1;
  OrderSide side;
  OrderType type;
  bool active = true;

  Order() = default;

  Order(OrderId id, uint64_t clientOrderId, int32_t symbolId, OrderSide side,
        OrderType type, Price price, Quantity quantity)
      : id(id),
        price(price),
        clientOrderId(clientOrderId),
        symbolId(symbolId),
        quantity(quantity),
        side(side),
        type(type) {}
};
