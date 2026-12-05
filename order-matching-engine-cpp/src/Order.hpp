#pragma once

#include <cstdint>
#include <cstring>

enum class OrderSide : uint8_t { Buy, Sell };

enum class OrderType : uint8_t { Limit, Market };

// Time-in-force, mirroring the production engine:
//   GTC: rest residual after partial fill (default for Limit).
//   IOC: cancel residual after partial fill.
//   FOK: fill atomically (pre-walked) or reject the entire order.
// Market orders are implicitly IOC; FOK on Market is rejected.
enum class TimeInForce : uint8_t { GTC = 0, IOC = 1, FOK = 2 };

// Self-trade prevention qualifier. Cancel-newest is the only implemented
// behaviour: an aggressor that would match its own resting order is
// cancelled at the collision point; prior fills against other accounts
// stand. The qualifier is carried on the order but NOT consulted by the
// matcher — cancel-newest is applied to every order, including ones
// marked None.
enum class StpQualifier : uint8_t { None = 0, CancelNewest = 1 };

using OrderId = uint64_t;
using AccountId = uint64_t;
using SubAccountId = uint32_t;
using Price = int64_t;
using Quantity = uint32_t;

struct Order {
  // Must be unique among the orders currently live in a book. The engine
  // does not check this: re-using the id of a still-resting order leaves
  // the older order in the book but no longer cancellable by id.
  OrderId id = 0;
  AccountId accountId = 0;
  // Market BUY cumulative-spend cap: the sum of fill.price * fill.qty
  // stops here. 0 means "no cap". Must be 0 for every other order shape
  // (Limit, or Market SELL) — the matcher rejects otherwise.
  int64_t maxCost = 0;
  Price price = 0;
  int32_t symbolId = 0;
  Quantity quantity = 0;
  // Intrusive doubly-linked-list slot pointers used by PriceLevel's
  // free-list overlay. -1 means "no neighbor". Meaningless while the
  // order is in transit through a Command/RingBuffer; set during addOrder.
  int32_t next = -1;
  int32_t prev = -1;
  SubAccountId subAccountId = 0;
  OrderSide side = OrderSide::Buy;
  OrderType type = OrderType::Limit;
  TimeInForce tif = TimeInForce::GTC;
  StpQualifier stpQualifier = StpQualifier::CancelNewest;
  bool active = true;

  Order() = default;

  Order(OrderId id, AccountId accountId, int32_t symbolId, OrderSide side,
        OrderType type, Price price, Quantity quantity,
        TimeInForce tif = TimeInForce::GTC, int64_t maxCost = 0,
        SubAccountId subAccountId = 0,
        StpQualifier stpQualifier = StpQualifier::CancelNewest)
      : id(id),
        accountId(accountId),
        maxCost(maxCost),
        price(price),
        symbolId(symbolId),
        quantity(quantity),
        subAccountId(subAccountId),
        side(side),
        type(type),
        tif(tif),
        stpQualifier(stpQualifier) {}
};
