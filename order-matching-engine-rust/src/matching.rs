use crate::order::{Order, OrderSide, OrderType, Price, Quantity, TimeInForce, Trade};
use crate::orderbook::{MAX_PRICE, OrderBook};

/// Outcome classification, mirroring the production engine.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MatchOutcome {
    // Accepted (any non-rejected order falls into one of these)
    AcceptedFullyFilled = 0, // quantity drove to 0 inside the sweep
    AcceptedRested = 1,      // LIMIT GTC with residual that landed on the book
    AcceptedIocCanceled = 2, // IOC (or Market) with residual that was dropped
    // Rejected (no rests, no further matching)
    RejectedFokInsufficient = 10, // FOK pre-walk found we couldn't fully fill
    RejectedMaxCost = 11,         // Market BUY where the best ask cost > max_cost
    RejectedMarketNoLiquidity = 12, // Market against an empty opposite side
    RejectedInvalid = 13,         // price/qty/max_cost combo not allowed
    // STP outcome: aggressor cancelled at first same-account collision.
    // Prior fills against other accounts (if any) stand in `trades`.
    AbortedStp = 20,
}

pub struct StandardMatchingStrategy;

impl StandardMatchingStrategy {
    pub fn new() -> Self {
        Self
    }

    /// FOK pre-walk: true iff the full incoming quantity can be filled at
    /// crossing prices WITHOUT hitting a same-account resting order
    /// (because STP would abort there). Pure read of book state.
    fn can_fully_fill(book: &OrderBook, incoming: &Order) -> bool {
        let mut needed: Quantity = incoming.quantity;
        if incoming.side == OrderSide::Buy {
            if book.best_ask() == -1 {
                return false;
            }
            let mut p = book.best_ask();
            while (p as usize) < MAX_PRICE && needed > 0 {
                if !book.ask_mask().test(p as usize) {
                    let np = book.ask_mask().find_first_set(p as usize);
                    if np >= MAX_PRICE {
                        return false;
                    }
                    p = np as Price;
                }
                if p > incoming.price {
                    return false;
                }
                let level = &book.asks()[p as usize];
                let mut slot = level.head_slot;
                while slot >= 0 && needed > 0 {
                    let maker = &level.orders[slot as usize];
                    if maker.account_id == incoming.account_id {
                        // Aggressor would STP-abort here; can't fully fill.
                        return false;
                    }
                    needed -= std::cmp::min(needed, maker.quantity);
                    slot = maker.next;
                }
                p += 1;
            }
        } else {
            if book.best_bid() == 0 && !book.bid_mask().test(0) {
                return false;
            }
            let mut p = book.best_bid();
            while p >= 0 && needed > 0 {
                if !book.bid_mask().test(p as usize) {
                    if p == 0 {
                        return false;
                    }
                    let np = book.bid_mask().find_first_set_down((p - 1) as usize);
                    if np >= MAX_PRICE {
                        return false;
                    }
                    p = np as Price;
                }
                if p < incoming.price {
                    return false;
                }
                let level = &book.bids()[p as usize];
                let mut slot = level.head_slot;
                while slot >= 0 && needed > 0 {
                    let maker = &level.orders[slot as usize];
                    if maker.account_id == incoming.account_id {
                        return false;
                    }
                    needed -= std::cmp::min(needed, maker.quantity);
                    slot = maker.next;
                }
                if p == 0 {
                    break;
                }
                p -= 1;
            }
        }
        needed == 0
    }

    /// Apply `incoming` against `book`, appending Trades. Mutates
    /// `incoming.quantity` to the unfilled residual; the book is mutated
    /// (makers unlinked, GTC residual rested). Ported from the production
    /// engine: STP cancel-newest, TIF GTC/IOC/FOK, Market BUY max_cost
    /// cap, and outcome classification, woven into the upstream
    /// bitset-skip sweep.
    pub fn r#match(
        &self,
        book: &mut OrderBook,
        incoming: &mut Order,
        trades: &mut Vec<Trade>,
    ) -> MatchOutcome {
        // Input validation the wire layer should have done but the matcher
        // re-checks defensively (mirrors production).
        if incoming.quantity == 0 {
            return MatchOutcome::RejectedInvalid;
        }
        if incoming.order_type == OrderType::Limit {
            if incoming.price <= 0 || (incoming.price as usize) >= MAX_PRICE {
                return MatchOutcome::RejectedInvalid;
            }
            if incoming.max_cost != 0 {
                // max_cost is a Market-only field.
                return MatchOutcome::RejectedInvalid;
            }
        } else {
            // Market
            if incoming.tif != TimeInForce::Ioc && incoming.tif != TimeInForce::Gtc {
                // Market is implicitly IOC; reject FOK on Market explicitly.
                return MatchOutcome::RejectedInvalid;
            }
            if incoming.max_cost < 0 {
                return MatchOutcome::RejectedInvalid;
            }
            if incoming.max_cost > 0 && incoming.side != OrderSide::Buy {
                // max_cost is only supported on Market BUY.
                return MatchOutcome::RejectedInvalid;
            }
        }

        // FOK pre-walk.
        if incoming.tif == TimeInForce::Fok && !Self::can_fully_fill(book, incoming) {
            return MatchOutcome::RejectedFokInsufficient;
        }

        // Market price ceiling/floor — the sweep runs to here. The
        // incoming order's own price is left untouched.
        let effective_price: Price = if incoming.order_type == OrderType::Market {
            if incoming.side == OrderSide::Buy {
                (MAX_PRICE - 1) as Price
            } else {
                0
            }
        } else {
            incoming.price
        };

        let initial_qty = incoming.quantity;
        let mut cumulative_cost: i64 = 0; // Market BUY only
        let mut aborted_stp = false;
        // Captured at entry for outcome classification: a market order
        // against an EMPTY opposing book is "no liquidity", not "max_cost
        // blocked".
        let opposing_empty = if incoming.side == OrderSide::Buy {
            book.best_ask() == -1
        } else {
            book.best_bid() == 0 && !book.bid_mask().test(0)
        };

        if incoming.side == OrderSide::Buy {
            // BUY side: walk asks low → high.
            if book.best_ask() != -1 {
                // Disjoint-field borrow so we can mutate id_to_location and
                // the level vectors at the same time.
                let OrderBook {
                    asks,
                    ask_mask,
                    best_ask,
                    id_to_location,
                    ..
                } = book;
                // Sweep-entry best ask: no ask bit exists below it, so the
                // post-sweep re-derive can start here instead of scanning
                // the whole bitset (observably identical; large-domain perf).
                let sweep_start_ask = *best_ask;
                let mut p = *best_ask;
                'buy_sweep: while (p as usize) < MAX_PRICE {
                    if !ask_mask.test(p as usize) {
                        let np = ask_mask.find_first_set(p as usize);
                        if np >= MAX_PRICE {
                            break;
                        }
                        p = np as Price;
                    }
                    if p > effective_price {
                        break;
                    }

                    let level = &mut asks[p as usize];
                    if level.active_count > 0 {
                        let mut slot = level.head_slot;
                        while slot >= 0 {
                            let next_slot = level.orders[slot as usize].next;
                            let maker_id = level.orders[slot as usize].id;
                            let maker_account = level.orders[slot as usize].account_id;
                            let maker_price = level.orders[slot as usize].price;
                            let maker_qty = level.orders[slot as usize].quantity;
                            let maker_sub = level.orders[slot as usize].sub_account_id;

                            // STP cancel-newest: abort the aggressor at the
                            // first same-account collision. Prior fills stand.
                            if maker_account == incoming.account_id {
                                aborted_stp = true;
                                incoming.quantity = 0; // suppress residual rest
                                break 'buy_sweep;
                            }

                            let mut qty = std::cmp::min(incoming.quantity, maker_qty);
                            if incoming.order_type == OrderType::Market && incoming.max_cost > 0 {
                                let remaining_budget = incoming.max_cost - cumulative_cost;
                                if remaining_budget <= 0 {
                                    // Budget exhausted. Stop matching.
                                    break 'buy_sweep;
                                }
                                let affordable_at_p = remaining_budget / p;
                                if affordable_at_p == 0 {
                                    // Even one unit at this price overshoots.
                                    break 'buy_sweep;
                                }
                                if affordable_at_p < qty as i64 {
                                    qty = affordable_at_p as Quantity;
                                }
                            }
                            if qty == 0 {
                                break 'buy_sweep;
                            }

                            trades.push(Trade::new(
                                maker_id,
                                maker_account,
                                incoming.id,
                                incoming.account_id,
                                incoming.symbol_id,
                                maker_price,
                                qty,
                                OrderSide::Sell, // maker_side: this maker is an ask
                                maker_sub,
                                incoming.sub_account_id,
                            ));
                            cumulative_cost += (qty as i64) * maker_price;
                            level.orders[slot as usize].quantity -= qty;
                            incoming.quantity -= qty;

                            if level.orders[slot as usize].quantity == 0 {
                                level.orders[slot as usize].active = false;
                                level.head_slot = next_slot;
                                if next_slot >= 0 {
                                    level.orders[next_slot as usize].prev = -1;
                                } else {
                                    level.tail_slot = -1;
                                }
                                level.orders[slot as usize].next = level.free_head;
                                level.orders[slot as usize].prev = -1;
                                level.free_head = slot;
                                level.active_count -= 1;
                                id_to_location.erase(maker_id);

                                if level.active_count == 0 {
                                    ask_mask.clear(p as usize);
                                    level.orders.clear();
                                    level.head_slot = -1;
                                    level.tail_slot = -1;
                                    level.free_head = -1;
                                    break; // out of level-walk; continue outer at p+1
                                }
                            }
                            if incoming.quantity == 0 {
                                break;
                            }
                            slot = next_slot;
                        }
                    }
                    if incoming.quantity == 0 {
                        break;
                    }
                    p += 1;
                }
                // Re-derive best_ask after the sweep: lowest still-set bit,
                // starting at the sweep-entry best. This runs on EVERY exit
                // from the sweep loop — normal completion, STP abort and
                // max_cost budget stop alike — because an early exit can
                // still have emptied one or more levels before it fired.
                let np = ask_mask.find_first_set(sweep_start_ask as usize);
                *best_ask = if np >= MAX_PRICE { -1 } else { np as Price };
            }
        } else {
            // SELL side: walk bids high → low.
            if book.best_bid() != 0 || book.bid_mask().test(0) {
                let OrderBook {
                    bids,
                    bid_mask,
                    best_bid,
                    id_to_location,
                    ..
                } = book;
                // Mirror of sweep_start_ask: no bid bit exists above it.
                let sweep_start_bid = *best_bid;
                let mut p = *best_bid;
                'sell_sweep: while p >= 0 {
                    if !bid_mask.test(p as usize) {
                        if p == 0 {
                            break;
                        }
                        let np = bid_mask.find_first_set_down((p - 1) as usize);
                        if np >= MAX_PRICE {
                            if bid_mask.test(0) {
                                p = 0;
                            } else {
                                break;
                            }
                        } else {
                            p = np as Price;
                        }
                        if !bid_mask.test(p as usize) {
                            break;
                        }
                    }
                    if p < effective_price {
                        break;
                    }

                    let level = &mut bids[p as usize];
                    if level.active_count > 0 {
                        let mut slot = level.head_slot;
                        while slot >= 0 {
                            let next_slot = level.orders[slot as usize].next;
                            let maker_id = level.orders[slot as usize].id;
                            let maker_account = level.orders[slot as usize].account_id;
                            let maker_price = level.orders[slot as usize].price;
                            let maker_qty = level.orders[slot as usize].quantity;
                            let maker_sub = level.orders[slot as usize].sub_account_id;

                            if maker_account == incoming.account_id {
                                aborted_stp = true;
                                incoming.quantity = 0;
                                break 'sell_sweep;
                            }

                            let qty = std::cmp::min(incoming.quantity, maker_qty);
                            if qty == 0 {
                                break 'sell_sweep;
                            }

                            trades.push(Trade::new(
                                maker_id,
                                maker_account,
                                incoming.id,
                                incoming.account_id,
                                incoming.symbol_id,
                                maker_price,
                                qty,
                                OrderSide::Buy, // maker_side: this maker is a bid
                                maker_sub,
                                incoming.sub_account_id,
                            ));
                            level.orders[slot as usize].quantity -= qty;
                            incoming.quantity -= qty;

                            if level.orders[slot as usize].quantity == 0 {
                                level.orders[slot as usize].active = false;
                                level.head_slot = next_slot;
                                if next_slot >= 0 {
                                    level.orders[next_slot as usize].prev = -1;
                                } else {
                                    level.tail_slot = -1;
                                }
                                level.orders[slot as usize].next = level.free_head;
                                level.orders[slot as usize].prev = -1;
                                level.free_head = slot;
                                level.active_count -= 1;
                                id_to_location.erase(maker_id);

                                if level.active_count == 0 {
                                    bid_mask.clear(p as usize);
                                    level.orders.clear();
                                    level.head_slot = -1;
                                    level.tail_slot = -1;
                                    level.free_head = -1;
                                    break;
                                }
                            }
                            if incoming.quantity == 0 {
                                break;
                            }
                            slot = next_slot;
                        }
                    }
                    if incoming.quantity == 0 {
                        break;
                    }
                    if p == 0 {
                        break;
                    }
                    p -= 1;
                }
                // Re-derive best_bid after the sweep, starting at the
                // sweep-entry best. Like the ask side, this runs on every
                // exit from the sweep loop, including the STP abort.
                let np = bid_mask.find_first_set_down(sweep_start_bid as usize);
                *best_bid = if np >= MAX_PRICE { 0 } else { np as Price };
            }
        }

        // Classify the outcome + handle the residual.
        if aborted_stp {
            return MatchOutcome::AbortedStp;
        }

        let filled = initial_qty - incoming.quantity;

        if incoming.quantity == 0 {
            return MatchOutcome::AcceptedFullyFilled;
        }

        // Residual present.
        if incoming.order_type == OrderType::Market {
            // Market with residual = budget exhausted or no liquidity. An
            // EMPTY opposing book is no-liquidity regardless of max_cost.
            if filled == 0 && opposing_empty {
                return MatchOutcome::RejectedMarketNoLiquidity;
            }
            if incoming.max_cost > 0 && filled == 0 {
                return MatchOutcome::RejectedMaxCost;
            }
            if filled == 0 {
                return MatchOutcome::RejectedMarketNoLiquidity;
            }
            // Partial fill (Market is implicitly IOC).
            return MatchOutcome::AcceptedIocCanceled;
        }

        // Limit with residual.
        if incoming.tif == TimeInForce::Ioc {
            return MatchOutcome::AcceptedIocCanceled;
        }
        // GTC (default): rest the residual.
        // FOK with residual is impossible — the pre-walk would have rejected.
        book.add_order(incoming);
        MatchOutcome::AcceptedRested
    }
}

impl Default for StandardMatchingStrategy {
    fn default() -> Self {
        Self::new()
    }
}
