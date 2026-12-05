#include "MatchingStrategy.hpp"

#include <algorithm>
#include <cstdint>

namespace {

// Unlink the slot at `slot` from the active queue and push it onto the
// free list. Returns true iff the level just became empty.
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

bool StandardMatchingStrategy::canFullyFill(const OrderBook& book,
                                            const Order& incoming) const {
  Quantity needed = incoming.quantity;
  if (incoming.side == OrderSide::Buy) {
    if (book.getBestAsk() == -1) return false;
    Price p = book.getBestAsk();
    while (p < OrderBook::MAX_PRICE && needed > 0) {
      if (!book.getAskMask().test(static_cast<size_t>(p))) {
        size_t np = book.getAskMask().findFirstSet(static_cast<size_t>(p));
        if (np >= static_cast<size_t>(OrderBook::MAX_PRICE)) return false;
        p = static_cast<Price>(np);
      }
      if (p > incoming.price) return false;
      const auto& level = book.getAsks()[p];
      int32_t slot = level.headSlot;
      while (slot >= 0 && needed > 0) {
        const Order& maker = level.orders[slot];
        if (maker.accountId == incoming.accountId) {
          // Aggressor would STP-abort here; can't fully fill.
          return false;
        }
        needed -= std::min<Quantity>(needed, maker.quantity);
        slot = maker.next;
      }
      ++p;
    }
  } else {
    // SELL: walk bids from bestBid downward.
    if (book.getBestBid() == 0 && !book.getBidMask().test(0)) return false;
    Price p = book.getBestBid();
    while (p >= 0 && needed > 0) {
      if (!book.getBidMask().test(static_cast<size_t>(p))) {
        if (p == 0) return false;
        size_t np =
            book.getBidMask().findFirstSetDown(static_cast<size_t>(p) - 1);
        if (np >= static_cast<size_t>(OrderBook::MAX_PRICE)) return false;
        p = static_cast<Price>(np);
      }
      if (p < incoming.price) return false;
      const auto& level = book.getBids()[p];
      int32_t slot = level.headSlot;
      while (slot >= 0 && needed > 0) {
        const Order& maker = level.orders[slot];
        if (maker.accountId == incoming.accountId) return false;
        needed -= std::min<Quantity>(needed, maker.quantity);
        slot = maker.next;
      }
      if (p == 0) break;
      --p;
    }
  }
  return needed == 0;
}

StandardMatchingStrategy::MatchOutcome StandardMatchingStrategy::match(
    OrderBook& book, Order& incoming, std::vector<Trade>& trades) {
  // ─── Input validation the wire layer should have done but the
  // matcher re-checks defensively (mirrors production). ─────────────
  if (incoming.quantity == 0) return MatchOutcome::RejectedInvalid;
  if (incoming.type == OrderType::Limit) {
    if (incoming.price <= 0 || incoming.price >= OrderBook::MAX_PRICE) {
      return MatchOutcome::RejectedInvalid;
    }
    if (incoming.maxCost != 0) {
      // maxCost is a Market-only field.
      return MatchOutcome::RejectedInvalid;
    }
  } else {  // Market
    if (incoming.tif != TimeInForce::IOC && incoming.tif != TimeInForce::GTC) {
      // Market is implicitly IOC; reject FOK on Market explicitly.
      return MatchOutcome::RejectedInvalid;
    }
    if (incoming.maxCost < 0) return MatchOutcome::RejectedInvalid;
    if (incoming.maxCost > 0 && incoming.side != OrderSide::Buy) {
      // maxCost is only supported on Market BUY.
      return MatchOutcome::RejectedInvalid;
    }
  }

  // ─── FOK pre-walk ──────────────────────────────────────────────
  if (incoming.tif == TimeInForce::FOK) {
    if (!canFullyFill(book, incoming)) {
      return MatchOutcome::RejectedFokInsufficient;
    }
  }

  // ─── Market price ceiling/floor — the sweep runs to here. The
  // incoming order's own price is left untouched. ────────────────
  Price effectivePrice = incoming.price;
  if (incoming.type == OrderType::Market) {
    effectivePrice =
        (incoming.side == OrderSide::Buy) ? (OrderBook::MAX_PRICE - 1) : 0;
  }

  const Quantity initialQty = incoming.quantity;
  int64_t cumulativeCost = 0;  // Market BUY only
  bool abortedStp = false;
  // Captured at entry for outcome classification: a market order against
  // an EMPTY opposing book is "no liquidity", not "maxCost blocked".
  const bool opposingEmpty =
      (incoming.side == OrderSide::Buy)
          ? (book.bestAsk == -1)
          : (book.bestBid == 0 && !book.bidMask.test(0));

  // ─── BUY side: walk asks low → high ─────────────────────────────
  if (incoming.side == OrderSide::Buy) {
    if (book.bestAsk == -1) {
      goto residual;
    }
    {
      // Sweep-entry best ask. The book invariant guarantees no ask bit
      // below bestAsk, so re-deriving from here after the sweep is
      // observably identical to a from-scratch findFirstSet(0) — without
      // paying a full-domain bitset scan per match.
      const Price sweepStartAsk = book.bestAsk;
      Price p = book.bestAsk;
      while (p < OrderBook::MAX_PRICE) {
        if (!book.askMask.test(static_cast<size_t>(p))) {
          size_t np = book.askMask.findFirstSet(static_cast<size_t>(p));
          if (np >= static_cast<size_t>(OrderBook::MAX_PRICE)) break;
          p = static_cast<Price>(np);
        }
        if (p > effectivePrice) break;

        auto& level = book.asks[p];
        if (level.activeCount > 0) {
          int32_t slot = level.headSlot;
          while (slot >= 0) {
            Order& maker = level.orders[slot];
            int32_t next_slot = maker.next;

            // STP cancel-newest: abort the aggressor at the first
            // same-account collision. Prior fills stand.
            if (maker.accountId == incoming.accountId) {
              abortedStp = true;
              incoming.quantity = 0;  // suppress residual rest
              goto rederiveAsk;
            }

            // Determine matchable quantity at this maker:
            //   - base: min(incoming.qty, maker.qty)
            //   - maxCost cap (Market BUY only): cumulative cost +
            //     qty*p must not exceed maxCost
            Quantity qty = std::min(incoming.quantity, maker.quantity);
            if (incoming.type == OrderType::Market && incoming.maxCost > 0) {
              const int64_t remainingBudget = incoming.maxCost - cumulativeCost;
              if (remainingBudget <= 0) {
                // Budget exhausted. Stop matching.
                goto rederiveAsk;
              }
              const int64_t affordableAtP =
                  remainingBudget / static_cast<int64_t>(p);
              if (affordableAtP == 0) {
                // Even one unit at this price overshoots the budget.
                goto rederiveAsk;
              }
              // Compare in 64 bits: affordableAtP can exceed the 32-bit
              // Quantity range for large budgets, and narrowing it first
              // would wrap (a 2^32 * price budget would read as "0").
              if (affordableAtP < static_cast<int64_t>(qty)) {
                qty = static_cast<Quantity>(affordableAtP);
              }
            }
            if (qty == 0) goto rederiveAsk;

            trades.emplace_back(maker.id, maker.accountId, incoming.id,
                                incoming.accountId, incoming.symbolId,
                                maker.price, qty,
                                OrderSide::Sell,  // makerSide: this maker is an ask
                                maker.subAccountId, incoming.subAccountId);
            cumulativeCost +=
                static_cast<int64_t>(qty) * static_cast<int64_t>(maker.price);
            maker.quantity -= qty;
            incoming.quantity -= qty;

            if (maker.quantity == 0) {
              OrderId filledId = maker.id;
              maker.active = false;
              level.headSlot = next_slot;
              if (next_slot >= 0) {
                level.orders[next_slot].prev = -1;
              } else {
                level.tailSlot = -1;
              }
              maker.next = level.freeHead;
              maker.prev = -1;
              level.freeHead = slot;
              level.activeCount--;
              book.idToLocation.erase(filledId);

              if (level.activeCount == 0) {
                book.askMask.clear(static_cast<size_t>(p));
                clearLevelStorage(level);
                break;  // out of inner level-walk; continue outer at p+1
              }
            }
            if (incoming.quantity == 0) break;
            slot = next_slot;
          }
        }
        if (incoming.quantity == 0) break;
        ++p;
      }
      // Re-derive bestAsk after the sweep: lowest still-set bit. Starts
      // at the sweep-entry best (see sweepStartAsk note above). Every exit
      // from the sweep lands here — including the STP-abort and
      // budget-stop exits — because the sweep may already have emptied
      // the best level before stopping.
    rederiveAsk: {
        size_t np =
            book.askMask.findFirstSet(static_cast<size_t>(sweepStartAsk));
        book.bestAsk = (np >= static_cast<size_t>(OrderBook::MAX_PRICE))
                           ? -1
                           : static_cast<Price>(np);
      }
    }

    // ─── SELL side: walk bids high → low ────────────────────────────
  } else {
    if (book.bestBid == 0 && !book.bidMask.test(0)) {
      goto residual;
    }
    {
      // Sweep-entry best bid: no bid bit exists above it, so the
      // post-sweep re-derive can start here (mirror of sweepStartAsk).
      const Price sweepStartBid = book.bestBid;
      Price p = book.bestBid;
      while (p >= 0) {
        if (!book.bidMask.test(static_cast<size_t>(p))) {
          if (p == 0) break;
          size_t np = book.bidMask.findFirstSetDown(static_cast<size_t>(p) - 1);
          if (np >= static_cast<size_t>(OrderBook::MAX_PRICE)) {
            if (book.bidMask.test(0)) {
              p = 0;
            } else {
              break;
            }
          } else {
            p = static_cast<Price>(np);
          }
          if (!book.bidMask.test(static_cast<size_t>(p))) break;
        }
        if (p < effectivePrice) break;

        auto& level = book.bids[p];
        if (level.activeCount > 0) {
          int32_t slot = level.headSlot;
          while (slot >= 0) {
            Order& maker = level.orders[slot];
            int32_t next_slot = maker.next;

            if (maker.accountId == incoming.accountId) {
              abortedStp = true;
              incoming.quantity = 0;
              goto rederiveBid;
            }

            Quantity qty = std::min(incoming.quantity, maker.quantity);
            if (qty == 0) goto rederiveBid;

            trades.emplace_back(maker.id, maker.accountId, incoming.id,
                                incoming.accountId, incoming.symbolId,
                                maker.price, qty,
                                OrderSide::Buy,  // makerSide: this maker is a bid
                                maker.subAccountId, incoming.subAccountId);
            maker.quantity -= qty;
            incoming.quantity -= qty;

            if (maker.quantity == 0) {
              OrderId filledId = maker.id;
              maker.active = false;
              level.headSlot = next_slot;
              if (next_slot >= 0) {
                level.orders[next_slot].prev = -1;
              } else {
                level.tailSlot = -1;
              }
              maker.next = level.freeHead;
              maker.prev = -1;
              level.freeHead = slot;
              level.activeCount--;
              book.idToLocation.erase(filledId);

              if (level.activeCount == 0) {
                book.bidMask.clear(static_cast<size_t>(p));
                clearLevelStorage(level);
                break;
              }
            }
            if (incoming.quantity == 0) break;
            slot = next_slot;
          }
        }
        if (incoming.quantity == 0) break;
        if (p == 0) break;
        --p;
      }
      // Re-derive bestBid after the sweep, starting at the sweep-entry
      // best (see sweepStartBid note above). Reached from every sweep
      // exit, including the STP abort.
    rederiveBid: {
        size_t np =
            book.bidMask.findFirstSetDown(static_cast<size_t>(sweepStartBid));
        book.bestBid = (np >= static_cast<size_t>(OrderBook::MAX_PRICE))
                           ? 0
                           : static_cast<Price>(np);
      }
    }
  }

residual:
  // ─── Classify the outcome + handle the residual ────────────────
  if (abortedStp) {
    return MatchOutcome::AbortedStp;
  }

  const Quantity filled = initialQty - incoming.quantity;

  if (incoming.quantity == 0) {
    return MatchOutcome::AcceptedFullyFilled;
  }

  // Residual present.
  if (incoming.type == OrderType::Market) {
    // Market with residual = budget exhausted or no liquidity. An EMPTY
    // opposing book is NoLiquidity regardless of maxCost (a budget can
    // only "block" a fill that liquidity offered).
    if (filled == 0 && opposingEmpty) {
      return MatchOutcome::RejectedMarketNoLiquidity;
    }
    if (incoming.maxCost > 0 && filled == 0) {
      return MatchOutcome::RejectedMaxCost;
    }
    if (filled == 0) {
      return MatchOutcome::RejectedMarketNoLiquidity;
    }
    // Partial fill (Market is implicitly IOC).
    return MatchOutcome::AcceptedIocCanceled;
  }

  // Limit with residual.
  if (incoming.tif == TimeInForce::IOC) {
    return MatchOutcome::AcceptedIocCanceled;
  }
  // GTC (default): rest the residual.
  // FOK with residual is impossible — the pre-walk would have rejected.
  book.addOrder(incoming);
  return MatchOutcome::AcceptedRested;
}
