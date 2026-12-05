#pragma once

#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

#include "Order.hpp"

// Location of an order inside a book: which side of the book, which
// price level it lives at, and which slot in that level's
// PriceLevel::orders vector. Carrying the side means the cancel-by-id
// path goes straight to the right level instead of probing both sides.
struct OrderLocation {
  Price price = -1;
  int32_t index = -1;
  OrderSide side = OrderSide::Buy;
};

// Open-addressing flat hash map specialised for OrderId -> OrderLocation.
//
// - Power-of-two capacity, linear probing.
// - Tombstones for erase; rehash same-size when tombstones get high, or
//   double when load factor (occupied + tombstones) reaches 50%.
// - Single-threaded: each OrderBook is owned by exactly one shard worker,
//   so no internal synchronisation.
// - Memory tracks live orders, not historical max ID — this is the whole
//   point of the swap. A book with N live orders uses about
//   2 * sizeof(Slot) * N bytes (50% load factor target).
class IdLocationMap {
 public:
  IdLocationMap() = default;

  explicit IdLocationMap(size_t initialLiveOrdersHint) {
    reserve(initialLiveOrdersHint);
  }

  // Pre-allocate enough capacity to hold `liveOrdersHint` entries without
  // a rehash. Capacity is rounded up to the next power of two large enough
  // to hold 2 * liveOrdersHint slots (50% load factor target).
  void reserve(size_t liveOrdersHint) {
    size_t target = liveOrdersHint * 2;
    size_t pow2 = MIN_CAPACITY;
    while (pow2 < target) pow2 *= 2;
    if (pow2 > slots_.size()) {
      rehashTo(pow2);
    }
  }

  // Returns a pointer to the value if present, otherwise nullptr. The
  // pointer is invalidated by any insert/erase/reserve.
  const OrderLocation* find(uint64_t key) const {
    if (slots_.empty()) return nullptr;
    size_t idx = hashIndex(key);
    while (true) {
      const Slot& s = slots_[idx];
      if (s.state == State::Empty) return nullptr;
      if (s.state == State::Occupied && s.key == key) return &s.value;
      idx = (idx + 1) & mask_;
    }
  }

  // Insert or overwrite. Triggers a rehash if the load factor exceeds 50%.
  void insertOrAssign(uint64_t key, OrderLocation value) {
    if (slots_.empty()) {
      rehashTo(MIN_CAPACITY);
    } else if ((numOccupied_ + numTombstones_) * 2 >= slots_.size()) {
      // Too full — either grow or clean tombstones.
      if (numTombstones_ * 4 > slots_.size()) {
        rehashTo(slots_.size());  // same-size rehash to drop tombstones
      } else {
        rehashTo(slots_.size() * 2);
      }
    }
    insertNoCheck(key, value);
  }

  // Remove the entry. Returns true if found-and-removed.
  bool erase(uint64_t key) {
    if (slots_.empty()) return false;
    size_t idx = hashIndex(key);
    while (true) {
      Slot& s = slots_[idx];
      if (s.state == State::Empty) return false;
      if (s.state == State::Occupied && s.key == key) {
        s.state = State::Tombstone;
        numOccupied_--;
        numTombstones_++;
        return true;
      }
      idx = (idx + 1) & mask_;
    }
  }

  // O(capacity) — flips every slot's state byte back to Empty. Capacity
  // and allocation are preserved, so a subsequent insert sees no rehash.
  void clear() {
    for (auto& s : slots_) s.state = State::Empty;
    numOccupied_ = 0;
    numTombstones_ = 0;
  }

  size_t size() const { return numOccupied_; }
  size_t capacity() const { return slots_.size(); }
  size_t tombstones() const { return numTombstones_; }

 private:
  enum class State : uint8_t { Empty = 0, Occupied = 1, Tombstone = 2 };

  struct Slot {
    uint64_t key = 0;
    OrderLocation value;
    State state = State::Empty;
  };

  static constexpr size_t MIN_CAPACITY = 64;

  std::vector<Slot> slots_;
  size_t numOccupied_ = 0;
  size_t numTombstones_ = 0;
  size_t mask_ = 0;

  size_t hashIndex(uint64_t key) const {
    // SplitMix64 finalising mix. Cheap, mixes well even when callers
    // hand us monotonic IDs (which is the common case).
    uint64_t x = key + 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    x ^= x >> 31;
    return x & mask_;
  }

  void insertNoCheck(uint64_t key, OrderLocation value) {
    // Standard open-addressing insert with tombstone reuse: walk the probe
    // chain. If we encounter the key already, overwrite. If we encounter
    // Empty, the key doesn't exist further down — place it at the first
    // tombstone we saw (if any), else at the Empty slot.
    size_t idx = hashIndex(key);
    size_t firstTombstone = static_cast<size_t>(-1);
    while (true) {
      Slot& s = slots_[idx];
      if (s.state == State::Empty) {
        if (firstTombstone != static_cast<size_t>(-1)) {
          Slot& t = slots_[firstTombstone];
          t.key = key;
          t.value = value;
          t.state = State::Occupied;
          numOccupied_++;
          numTombstones_--;
        } else {
          s.key = key;
          s.value = value;
          s.state = State::Occupied;
          numOccupied_++;
        }
        return;
      }
      if (s.state == State::Tombstone) {
        if (firstTombstone == static_cast<size_t>(-1)) firstTombstone = idx;
      } else if (s.key == key) {  // Occupied with same key — overwrite
        s.value = value;
        return;
      }
      idx = (idx + 1) & mask_;
    }
  }

  void rehashTo(size_t newCap) {
    std::vector<Slot> old = std::move(slots_);
    slots_.assign(newCap, Slot{});
    mask_ = newCap - 1;
    numOccupied_ = 0;
    numTombstones_ = 0;
    for (auto& s : old) {
      if (s.state == State::Occupied) {
        insertNoCheck(s.key, s.value);
      }
    }
  }
};
