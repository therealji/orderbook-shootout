use crate::bitset::PriceBitset;
use crate::id_location_map::IdLocationMap;
use crate::order::{AccountId, Order, OrderId, OrderSide, Price, Quantity};

pub const MAX_PRICE: usize = 100_000;
/// Reserve enough hash-map capacity for ~1M concurrent live orders per book.
/// Beyond that the map rehashes (doubling). Memory is bounded by actual live
/// order count, not historical max ID.
pub const ID_MAP_RESERVE: usize = 1_000_000;

#[derive(Copy, Clone, Debug)]
pub struct OrderLocation {
    pub price: Price,
    pub index: i32,
    /// Side lets the cancel-by-id path go straight to the right level
    /// instead of probing both sides (production semantics).
    pub side: OrderSide,
}

impl OrderLocation {
    pub const EMPTY: Self = Self {
        price: -1,
        index: -1,
        side: OrderSide::Buy,
    };
}

/// Result of `cancel_order`, mirroring production's cancel contract.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CancelResult {
    Ok = 0,
    UnknownOrderId = 1,
    WrongAccount = 2,
}

pub struct PriceLevel {
    /// Slot pool. Active orders are linked in FIFO order via (prev, next).
    /// Inactive (freed) slots are singly-linked via `next` only, headed by
    /// `free_head`. When the level fully empties, the vec is cleared and
    /// head/tail/free_head reset to -1.
    pub orders: Vec<Order>,
    pub active_count: i32,
    pub head_slot: i32,
    pub tail_slot: i32,
    pub free_head: i32,
}

impl PriceLevel {
    fn new() -> Self {
        Self {
            orders: Vec::new(),
            active_count: 0,
            head_slot: -1,
            tail_slot: -1,
            free_head: -1,
        }
    }
}

pub struct OrderBook {
    pub(crate) bids: Vec<PriceLevel>,
    pub(crate) asks: Vec<PriceLevel>,
    pub(crate) bid_mask: PriceBitset,
    pub(crate) ask_mask: PriceBitset,
    pub(crate) best_bid: Price,
    pub(crate) best_ask: Price,
    pub(crate) id_to_location: IdLocationMap,
}

impl OrderBook {
    pub fn new() -> Self {
        let mut bids = Vec::with_capacity(MAX_PRICE);
        let mut asks = Vec::with_capacity(MAX_PRICE);
        for _ in 0..MAX_PRICE {
            bids.push(PriceLevel::new());
            asks.push(PriceLevel::new());
        }
        let mut id_to_location = IdLocationMap::new();
        id_to_location.reserve(ID_MAP_RESERVE);
        Self {
            bids,
            asks,
            bid_mask: PriceBitset::new(MAX_PRICE),
            ask_mask: PriceBitset::new(MAX_PRICE),
            best_bid: 0,
            best_ask: -1,
            id_to_location,
        }
    }

    /// Rest `order` at the tail of its (side, price) level. No matching is
    /// done here; crossing orders must go through the matcher.
    ///
    /// Silently ignored when the price is outside `1..MAX_PRICE` (price 0
    /// is reserved: it doubles as the "no bid" sentinel of `best_bid`) or
    /// the quantity is 0.
    ///
    /// `order.id` must be unique among the orders currently live in this
    /// book. This is NOT checked: resting a second order under an id that
    /// is still live overwrites the id→location entry, so the earlier
    /// order can no longer be cancelled by id and `active_order_count`
    /// no longer matches the book.
    pub fn add_order(&mut self, order: &Order) {
        if order.price <= 0 || (order.price as usize) >= MAX_PRICE {
            return;
        }
        if order.quantity == 0 {
            return;
        }

        let is_bid = matches!(order.side, OrderSide::Buy);
        let levels = if is_bid {
            &mut self.bids
        } else {
            &mut self.asks
        };
        let level = &mut levels[order.price as usize];

        // Allocate a slot: prefer reusing a freed one to keep the vec bounded.
        let slot: i32;
        if level.free_head >= 0 {
            slot = level.free_head;
            level.free_head = level.orders[slot as usize].next;
            level.orders[slot as usize] = *order;
        } else {
            slot = level.orders.len() as i32;
            level.orders.push(*order);
        }

        // Link the new slot at the tail of the active FIFO queue.
        let placed = &mut level.orders[slot as usize];
        placed.active = true;
        placed.prev = level.tail_slot;
        placed.next = -1;
        if level.tail_slot >= 0 {
            level.orders[level.tail_slot as usize].next = slot;
        } else {
            level.head_slot = slot;
        }
        level.tail_slot = slot;
        level.active_count += 1;

        self.id_to_location.insert_or_assign(
            order.id,
            OrderLocation {
                price: order.price,
                index: slot,
                side: order.side,
            },
        );

        if is_bid {
            self.bid_mask.set(order.price as usize);
            if order.price > self.best_bid {
                self.best_bid = order.price;
            }
        } else {
            self.ask_mask.set(order.price as usize);
            if self.best_ask == -1 || order.price < self.best_ask {
                self.best_ask = order.price;
            }
        }
    }

    /// Cancel by (account, id), enforcing account ownership — production
    /// semantics: `UnknownOrderId` for unknown/dead ids, `WrongAccount`
    /// when the id belongs to someone else, `Ok` on success. The stored
    /// side routes the cancel straight to the right level.
    pub fn cancel_order(&mut self, account: AccountId, order_id: OrderId) -> CancelResult {
        let loc = match self.id_to_location.find(order_id) {
            Some(l) => l,
            None => return CancelResult::UnknownOrderId,
        };
        if loc.price < 0 || (loc.price as usize) >= MAX_PRICE {
            return CancelResult::UnknownOrderId;
        }
        let slot = loc.index;
        if slot < 0 {
            return CancelResult::UnknownOrderId;
        }
        let price_idx = loc.price as usize;
        let slot_idx = slot as usize;

        let level = if loc.side == OrderSide::Buy {
            &mut self.bids[price_idx]
        } else {
            &mut self.asks[price_idx]
        };
        if slot_idx >= level.orders.len() {
            return CancelResult::UnknownOrderId;
        }
        {
            let o = &level.orders[slot_idx];
            if o.id != order_id || !o.active {
                return CancelResult::UnknownOrderId;
            }
            if o.account_id != account {
                return CancelResult::WrongAccount;
            }
        }

        let empty = unlink_and_free(level, slot);
        if empty {
            clear_level_storage(level);
            if loc.side == OrderSide::Buy {
                self.bid_mask.clear(price_idx);
                if loc.price == self.best_bid {
                    let p = self.bid_mask.find_first_set_down(MAX_PRICE - 1);
                    self.best_bid = if p >= MAX_PRICE { 0 } else { p as Price };
                }
            } else {
                self.ask_mask.clear(price_idx);
                if loc.price == self.best_ask {
                    let p = self.ask_mask.find_first_set(0);
                    self.best_ask = if p >= MAX_PRICE { -1 } else { p as Price };
                }
            }
        }

        self.id_to_location.erase(order_id);
        CancelResult::Ok
    }

    /// Aggregate remaining quantity of all active orders at one
    /// (side, price) level. Returns 0 for an empty / out-of-range level.
    pub fn level_quantity(&self, side: OrderSide, price: Price) -> Quantity {
        if price < 0 || (price as usize) >= MAX_PRICE {
            return 0;
        }
        let level = match side {
            OrderSide::Buy => &self.bids[price as usize],
            OrderSide::Sell => &self.asks[price as usize],
        };
        let mut sum: Quantity = 0;
        let mut s = level.head_slot;
        while s >= 0 {
            let o = &level.orders[s as usize];
            if o.active {
                sum += o.quantity;
            }
            s = o.next;
        }
        sum
    }

    /// Iterate every active order across both sides, in (price, slot)
    /// order, bids first.
    pub fn for_each_active_order(&self, mut f: impl FnMut(&Order, OrderSide)) {
        for level in self.bids.iter() {
            if level.active_count == 0 {
                continue;
            }
            let mut s = level.head_slot;
            while s >= 0 {
                let o = &level.orders[s as usize];
                if o.active {
                    f(o, OrderSide::Buy);
                }
                s = o.next;
            }
        }
        for level in self.asks.iter() {
            if level.active_count == 0 {
                continue;
            }
            let mut s = level.head_slot;
            while s >= 0 {
                let o = &level.orders[s as usize];
                if o.active {
                    f(o, OrderSide::Sell);
                }
                s = o.next;
            }
        }
    }

    /// Number of live orders across both sides.
    pub fn active_order_count(&self) -> usize {
        self.id_to_location.size()
    }

    pub fn reset(&mut self) {
        for level in self.bids.iter_mut() {
            level.orders.clear();
            level.active_count = 0;
            level.head_slot = -1;
            level.tail_slot = -1;
            level.free_head = -1;
        }
        for level in self.asks.iter_mut() {
            level.orders.clear();
            level.active_count = 0;
            level.head_slot = -1;
            level.tail_slot = -1;
            level.free_head = -1;
        }
        self.bid_mask.clear_all();
        self.ask_mask.clear_all();
        self.best_bid = 0;
        self.best_ask = -1;
        self.id_to_location.clear();
    }

    pub fn print_book(&self) {
        let mut count: usize = 0;
        for level in &self.bids {
            count += level.active_count as usize;
        }
        for level in &self.asks {
            count += level.active_count as usize;
        }
        println!("OrderBook Active Orders: {count}");
    }

    pub fn bids(&self) -> &Vec<PriceLevel> {
        &self.bids
    }
    pub fn asks(&self) -> &Vec<PriceLevel> {
        &self.asks
    }
    pub fn bid_mask(&self) -> &PriceBitset {
        &self.bid_mask
    }
    pub fn ask_mask(&self) -> &PriceBitset {
        &self.ask_mask
    }

    pub fn level(&self, price: Price, side: OrderSide) -> &PriceLevel {
        let idx = price as usize;
        match side {
            OrderSide::Buy => &self.bids[idx],
            OrderSide::Sell => &self.asks[idx],
        }
    }

    pub fn best_bid(&self) -> Price {
        self.best_bid
    }
    pub fn best_ask(&self) -> Price {
        self.best_ask
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        Self::new()
    }
}

// Unlink `slot` from the active doubly-linked list inside `level` and push
// it onto the free list. Returns true if the level just became empty.
fn unlink_and_free(level: &mut PriceLevel, slot: i32) -> bool {
    let slot_idx = slot as usize;
    let (prev, next) = {
        let o = &level.orders[slot_idx];
        (o.prev, o.next)
    };
    if prev >= 0 {
        level.orders[prev as usize].next = next;
    } else {
        level.head_slot = next;
    }
    if next >= 0 {
        level.orders[next as usize].prev = prev;
    } else {
        level.tail_slot = prev;
    }
    let o = &mut level.orders[slot_idx];
    o.active = false;
    o.next = level.free_head;
    o.prev = -1;
    level.free_head = slot;
    level.active_count -= 1;
    level.active_count == 0
}

fn clear_level_storage(level: &mut PriceLevel) {
    level.orders.clear();
    level.head_slot = -1;
    level.tail_slot = -1;
    level.free_head = -1;
}
