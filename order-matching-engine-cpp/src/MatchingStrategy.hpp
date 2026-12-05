#pragma once

#include <cstdint>
#include <vector>

#include "Order.hpp"
#include "OrderBook.hpp"

// Price-time-priority matcher. Ported to mirror the production engine's
// StandardMatchingStrategy: the upstream bitset-skip sweep with STP
// (cancel-newest), TIF (GTC/IOC/FOK with an FOK pre-walk), and the
// Market BUY maxCost cumulative-spend cap woven into the same per-match
// decision points. The virtual MatchingStrategy base class was dropped,
// matching production (no polymorphism on the hot path).
class StandardMatchingStrategy {
 public:
  enum class MatchOutcome : uint8_t {
    // ─── Accepted (any non-rejected order falls into one of these) ─
    AcceptedFullyFilled = 0,  // quantity drove to 0 inside the sweep
    AcceptedRested = 1,       // LIMIT GTC with residual that landed on the book
    AcceptedIocCanceled = 2,  // IOC (or Market) with residual that was dropped
    // ─── Rejected (no rests, no further matching) ─────────────────
    RejectedFokInsufficient = 10,    // FOK pre-walk found we couldn't fully fill
    RejectedMaxCost = 11,            // Market BUY where the best ask cost > maxCost
    RejectedMarketNoLiquidity = 12,  // Market against an empty opposite side
    RejectedInvalid = 13,            // price/qty/maxCost combo not allowed
    // ─── STP outcome ──────────────────────────────────────────────
    // Aggressor cancelled at first same-account collision. Prior fills
    // against other accounts (if any) stand and are present in `trades`.
    AbortedStp = 20,
  };

  // Apply `incoming` against `book`, emitting Trades into `trades`.
  // Mutates `incoming.quantity` to reflect the unfilled residual. The
  // book itself is mutated: maker orders may be unlinked + the residual
  // aggressor (for GTC limit) may be added to the book.
  //
  // Single-writer (one shard worker per book). No internal synchronisation.
  MatchOutcome match(OrderBook& book, Order& incoming,
                     std::vector<Trade>& trades);

  // Rvalue overload — convenient for scaffolding ("place this resting
  // order, I don't care about the resulting Order state"). Callers that
  // need the filled quantity should use the lvalue form.
  MatchOutcome match(OrderBook& book, Order&& incoming,
                     std::vector<Trade>& trades) {
    Order local = std::move(incoming);
    return match(book, local, trades);
  }

 private:
  // FOK pre-walk: returns true iff the full incoming.quantity can be
  // filled at price ≤ incoming.price (BUY) / ≥ incoming.price (SELL)
  // WITHOUT crossing a same-account resting order (because STP would
  // abort there). Pure read of book state; no mutation.
  bool canFullyFill(const OrderBook& book, const Order& incoming) const;
};
