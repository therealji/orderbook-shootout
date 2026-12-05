use crate::bitset::PriceBitset;
use crate::id_location_map::IdLocationMap;
use crate::order::{Order, OrderId, OrderSide, Price};

pub const MAX_PRICE: usize = 100_000;
/// Reserve enough hash-map capacity for ~1M concurrent live orders per book.
/// Beyond that the map rehashes (doubling). Memory is bounded by actual live
/// order count, not historical max ID.
pub const ID_MAP_RESERVE: usize = 1_000_000;

#[derive(Copy, Clone, Debug)]
pub struct OrderLocation {
    pub price: Price,
    pub index: i32,
}

impl OrderLocation {
    pub const EMPTY: Self = Self {
        price: -1,
        index: -1,
    };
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

    pub fn add_order(&mut self, order: &Order) {
        if order.price < 0 || (order.price as usize) >= MAX_PRICE {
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

    pub fn cancel_order(&mut self, order_id: OrderId) {
        let loc = match self.id_to_location.find(order_id) {
            Some(l) => l,
            None => return,
        };
        if loc.price < 0 || (loc.price as usize) >= MAX_PRICE {
            return;
        }
        let slot = loc.index;
        if slot < 0 {
            return;
        }
        let price_idx = loc.price as usize;
        let slot_idx = slot as usize;

        let mut found = false;

        // Try bids
        {
            let level = &mut self.bids[price_idx];
            if slot_idx < level.orders.len()
                && level.orders[slot_idx].id == order_id
                && level.orders[slot_idx].active
            {
                let empty = unlink_and_free(level, slot);
                if empty {
                    clear_level_storage(level);
                    self.bid_mask.clear(price_idx);
                    if loc.price == self.best_bid {
                        let p = self.bid_mask.find_first_set_down(MAX_PRICE);
                        self.best_bid = if p >= MAX_PRICE { 0 } else { p as Price };
                    }
                }
                found = true;
            }
        }

        // Try asks if not bid
        if !found {
            let level = &mut self.asks[price_idx];
            if slot_idx < level.orders.len()
                && level.orders[slot_idx].id == order_id
                && level.orders[slot_idx].active
            {
                let empty = unlink_and_free(level, slot);
                if empty {
                    clear_level_storage(level);
                    self.ask_mask.clear(price_idx);
                    if loc.price == self.best_ask {
                        let p = self.ask_mask.find_first_set(0);
                        self.best_ask = if p >= MAX_PRICE { -1 } else { p as Price };
                    }
                }
                found = true;
            }
        }

        if found {
            self.id_to_location.erase(order_id);
        }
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
