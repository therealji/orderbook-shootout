//! Open-addressing flat hash map specialised for OrderId -> OrderLocation.
//!
//! Mirrors the C++ port's `IdLocationMap`. Linear probing with tombstones.
//! Rehashes at 50% load factor (doubling) or same-size to clean tombstones.
//! Single-threaded; one map per OrderBook, owned by one shard worker.

use crate::orderbook::OrderLocation;

const MIN_CAPACITY: usize = 64;

#[derive(Copy, Clone, PartialEq, Eq)]
#[repr(u8)]
enum SlotState {
    Empty = 0,
    Occupied = 1,
    Tombstone = 2,
}

#[derive(Copy, Clone)]
struct Slot {
    key: u64,
    value: OrderLocation,
    state: SlotState,
}

impl Slot {
    const fn empty() -> Self {
        Self {
            key: 0,
            value: OrderLocation::EMPTY,
            state: SlotState::Empty,
        }
    }
}

pub struct IdLocationMap {
    slots: Vec<Slot>,
    num_occupied: usize,
    num_tombstones: usize,
    mask: usize,
}

impl IdLocationMap {
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            num_occupied: 0,
            num_tombstones: 0,
            mask: 0,
        }
    }

    /// Pre-allocate enough capacity to hold `live_orders_hint` entries
    /// without a rehash. Capacity rounds up to the next power-of-two large
    /// enough to keep load factor ≤ 50%.
    pub fn reserve(&mut self, live_orders_hint: usize) {
        let target = live_orders_hint * 2;
        let mut pow2 = MIN_CAPACITY;
        while pow2 < target {
            pow2 *= 2;
        }
        if pow2 > self.slots.len() {
            self.rehash_to(pow2);
        }
    }

    #[inline]
    fn hash_index(&self, key: u64) -> usize {
        // SplitMix64 finalising mix
        let mut x = key.wrapping_add(0x9E3779B97F4A7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D049BB133111EB);
        x ^= x >> 31;
        (x as usize) & self.mask
    }

    pub fn find(&self, key: u64) -> Option<OrderLocation> {
        if self.slots.is_empty() {
            return None;
        }
        let mut idx = self.hash_index(key);
        loop {
            let s = &self.slots[idx];
            match s.state {
                SlotState::Empty => return None,
                SlotState::Occupied if s.key == key => return Some(s.value),
                _ => {}
            }
            idx = (idx + 1) & self.mask;
        }
    }

    pub fn insert_or_assign(&mut self, key: u64, value: OrderLocation) {
        if self.slots.is_empty() {
            self.rehash_to(MIN_CAPACITY);
        } else if (self.num_occupied + self.num_tombstones) * 2 >= self.slots.len() {
            if self.num_tombstones * 4 > self.slots.len() {
                let n = self.slots.len();
                self.rehash_to(n);
            } else {
                let n = self.slots.len() * 2;
                self.rehash_to(n);
            }
        }
        self.insert_no_check(key, value);
    }

    fn insert_no_check(&mut self, key: u64, value: OrderLocation) {
        let mut idx = self.hash_index(key);
        let mut first_tombstone: Option<usize> = None;
        loop {
            let state = self.slots[idx].state;
            match state {
                SlotState::Empty => {
                    if let Some(t) = first_tombstone {
                        self.slots[t].key = key;
                        self.slots[t].value = value;
                        self.slots[t].state = SlotState::Occupied;
                        self.num_tombstones -= 1;
                    } else {
                        self.slots[idx].key = key;
                        self.slots[idx].value = value;
                        self.slots[idx].state = SlotState::Occupied;
                    }
                    self.num_occupied += 1;
                    return;
                }
                SlotState::Tombstone => {
                    if first_tombstone.is_none() {
                        first_tombstone = Some(idx);
                    }
                }
                SlotState::Occupied => {
                    if self.slots[idx].key == key {
                        self.slots[idx].value = value;
                        return;
                    }
                }
            }
            idx = (idx + 1) & self.mask;
        }
    }

    pub fn erase(&mut self, key: u64) -> bool {
        if self.slots.is_empty() {
            return false;
        }
        let mut idx = self.hash_index(key);
        loop {
            let s = &mut self.slots[idx];
            match s.state {
                SlotState::Empty => return false,
                SlotState::Occupied if s.key == key => {
                    s.state = SlotState::Tombstone;
                    self.num_occupied -= 1;
                    self.num_tombstones += 1;
                    return true;
                }
                _ => {}
            }
            idx = (idx + 1) & self.mask;
        }
    }

    pub fn clear(&mut self) {
        for s in self.slots.iter_mut() {
            s.state = SlotState::Empty;
        }
        self.num_occupied = 0;
        self.num_tombstones = 0;
    }

    pub fn size(&self) -> usize {
        self.num_occupied
    }

    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    fn rehash_to(&mut self, new_cap: usize) {
        let old = std::mem::take(&mut self.slots);
        self.slots = vec![Slot::empty(); new_cap];
        self.mask = new_cap - 1;
        self.num_occupied = 0;
        self.num_tombstones = 0;
        for s in old.iter() {
            if s.state == SlotState::Occupied {
                self.insert_no_check(s.key, s.value);
            }
        }
    }
}

impl Default for IdLocationMap {
    fn default() -> Self {
        Self::new()
    }
}
