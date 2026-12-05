use crate::order::{Order, OrderSide, OrderType, Price, Trade};
use crate::orderbook::{OrderBook, MAX_PRICE};

pub struct StandardMatchingStrategy;

impl StandardMatchingStrategy {
    pub fn new() -> Self {
        Self
    }

    pub fn r#match(&self, book: &mut OrderBook, incoming: &mut Order, trades: &mut Vec<Trade>) {
        if matches!(incoming.order_type, OrderType::Market) {
            if matches!(incoming.side, OrderSide::Buy) {
                incoming.price = MAX_PRICE as Price;
            } else {
                incoming.price = 0;
            }
        }

        // Disjoint-field borrow so we can mutate id_to_location and the level
        // vectors at the same time (the borrow checker accepts disjoint field
        // access through &mut).
        let OrderBook {
            bids,
            asks,
            bid_mask,
            ask_mask,
            best_bid,
            best_ask,
            id_to_location,
        } = book;

        if matches!(incoming.side, OrderSide::Buy) {
            if *best_ask == -1 {
                drop((bids, asks, bid_mask, ask_mask, best_bid, best_ask, id_to_location));
                if incoming.quantity > 0 && !matches!(incoming.order_type, OrderType::Market) {
                    book.add_order(incoming);
                }
                return;
            }

            let mut p: Price = *best_ask;

            while (p as usize) < MAX_PRICE {
                if !ask_mask.test(p as usize) {
                    let next = ask_mask.find_first_set(p as usize);
                    if next >= MAX_PRICE {
                        break;
                    }
                    p = next as Price;
                }

                if p > incoming.price && matches!(incoming.order_type, OrderType::Limit) {
                    break;
                }

                let level = &mut asks[p as usize];
                if level.active_count > 0 {
                    let mut slot = level.head_slot;
                    while slot >= 0 {
                        let next_slot = level.orders[slot as usize].next;
                        let book_id = level.orders[slot as usize].id;
                        let book_price = level.orders[slot as usize].price;
                        let book_qty = level.orders[slot as usize].quantity;

                        let qty = std::cmp::min(incoming.quantity, book_qty);
                        trades.push(Trade::new(
                            book_id,
                            incoming.id,
                            incoming.symbol_id,
                            book_price,
                            qty,
                        ));

                        level.orders[slot as usize].quantity -= qty;
                        incoming.quantity -= qty;

                        if level.orders[slot as usize].quantity == 0 {
                            // Unlink head, push to free list, erase id index entry.
                            let filled_id = book_id;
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
                            id_to_location.erase(filled_id);

                            if level.active_count == 0 {
                                ask_mask.clear(p as usize);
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
                p += 1;
                if p > *best_ask {
                    *best_ask = if (p as usize) < MAX_PRICE { p } else { -1 };
                }
            }
            if *best_ask >= 0 {
                let next = ask_mask.find_first_set(*best_ask as usize);
                if next >= MAX_PRICE {
                    *best_ask = -1;
                }
            }
        } else {
            // Sell side
            if *best_bid == 0 && !bid_mask.test(0) {
                drop((bids, asks, bid_mask, ask_mask, best_bid, best_ask, id_to_location));
                if incoming.quantity > 0 && !matches!(incoming.order_type, OrderType::Market) {
                    book.add_order(incoming);
                }
                return;
            }

            let mut p: Price = *best_bid;
            loop {
                if p < 0 {
                    break;
                }
                if !bid_mask.test(p as usize) {
                    if p == 0 {
                        break;
                    }
                    let next = bid_mask.find_first_set_down((p - 1) as usize);
                    if next >= MAX_PRICE {
                        if bid_mask.test(0) {
                            p = 0;
                        } else {
                            break;
                        }
                    } else {
                        p = next as Price;
                    }
                    if !bid_mask.test(p as usize) {
                        break;
                    }
                }

                if p < incoming.price && matches!(incoming.order_type, OrderType::Limit) {
                    break;
                }

                let level = &mut bids[p as usize];
                if level.active_count > 0 {
                    let mut slot = level.head_slot;
                    while slot >= 0 {
                        let next_slot = level.orders[slot as usize].next;
                        let book_id = level.orders[slot as usize].id;
                        let book_price = level.orders[slot as usize].price;
                        let book_qty = level.orders[slot as usize].quantity;

                        let qty = std::cmp::min(incoming.quantity, book_qty);
                        trades.push(Trade::new(
                            book_id,
                            incoming.id,
                            incoming.symbol_id,
                            book_price,
                            qty,
                        ));

                        level.orders[slot as usize].quantity -= qty;
                        incoming.quantity -= qty;

                        if level.orders[slot as usize].quantity == 0 {
                            let filled_id = book_id;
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
                            id_to_location.erase(filled_id);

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
                *best_bid = p;
            }
            if *best_bid > 0 && !bid_mask.test(*best_bid as usize) {
                let next = bid_mask.find_first_set_down(*best_bid as usize);
                *best_bid = if next >= MAX_PRICE { 0 } else { next as Price };
                if !bid_mask.test(*best_bid as usize) {
                    *best_bid = 0;
                }
            }
        }

        // After the disjoint borrows end, re-add a leftover limit-order
        // remainder. Borrow checker requires we drop the field refs first.
        if incoming.quantity > 0 && !matches!(incoming.order_type, OrderType::Market) {
            book.add_order(incoming);
        }
    }
}

impl Default for StandardMatchingStrategy {
    fn default() -> Self {
        Self::new()
    }
}
