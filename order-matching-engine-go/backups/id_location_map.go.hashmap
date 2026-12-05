package matchingengine

// IdLocationMap is an open-addressing flat hash map specialised for
// OrderID -> OrderLocation. Mirrors the C++ and Rust port implementations:
// linear probing with tombstones, doubling rehash at 50% load factor, or
// same-size rehash to drop tombstones. Single-threaded; one map per
// OrderBook, owned by one shard worker.

const (
	idMapSlotEmpty     uint8 = 0
	idMapSlotOccupied  uint8 = 1
	idMapSlotTombstone uint8 = 2
	idMapMinCapacity         = 64
)

type idMapSlot struct {
	Key   uint64
	Value OrderLocation
	State uint8
}

type IdLocationMap struct {
	slots         []idMapSlot
	numOccupied   int
	numTombstones int
	mask          int
}

func NewIdLocationMap() *IdLocationMap {
	return &IdLocationMap{}
}

// Reserve pre-allocates capacity for liveOrdersHint entries without rehashing.
// Rounds up to the next power-of-two large enough to keep load factor ≤ 50%.
func (m *IdLocationMap) Reserve(liveOrdersHint int) {
	target := liveOrdersHint * 2
	pow2 := idMapMinCapacity
	for pow2 < target {
		pow2 *= 2
	}
	if pow2 > len(m.slots) {
		m.rehashTo(pow2)
	}
}

func (m *IdLocationMap) hashIndex(key uint64) int {
	// SplitMix64 finalising mix.
	x := key + 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	x ^= x >> 31
	return int(x) & m.mask
}

func (m *IdLocationMap) Find(key uint64) (OrderLocation, bool) {
	if len(m.slots) == 0 {
		return OrderLocation{}, false
	}
	idx := m.hashIndex(key)
	for {
		s := &m.slots[idx]
		if s.State == idMapSlotEmpty {
			return OrderLocation{}, false
		}
		if s.State == idMapSlotOccupied && s.Key == key {
			return s.Value, true
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *IdLocationMap) InsertOrAssign(key uint64, value OrderLocation) {
	if len(m.slots) == 0 {
		m.rehashTo(idMapMinCapacity)
	} else if (m.numOccupied+m.numTombstones)*2 >= len(m.slots) {
		if m.numTombstones*4 > len(m.slots) {
			m.rehashTo(len(m.slots))
		} else {
			m.rehashTo(len(m.slots) * 2)
		}
	}
	m.insertNoCheck(key, value)
}

func (m *IdLocationMap) insertNoCheck(key uint64, value OrderLocation) {
	idx := m.hashIndex(key)
	firstTombstone := -1
	for {
		s := &m.slots[idx]
		switch s.State {
		case idMapSlotEmpty:
			if firstTombstone != -1 {
				t := &m.slots[firstTombstone]
				t.Key = key
				t.Value = value
				t.State = idMapSlotOccupied
				m.numTombstones--
			} else {
				s.Key = key
				s.Value = value
				s.State = idMapSlotOccupied
			}
			m.numOccupied++
			return
		case idMapSlotTombstone:
			if firstTombstone == -1 {
				firstTombstone = idx
			}
		case idMapSlotOccupied:
			if s.Key == key {
				s.Value = value
				return
			}
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *IdLocationMap) Erase(key uint64) bool {
	if len(m.slots) == 0 {
		return false
	}
	idx := m.hashIndex(key)
	for {
		s := &m.slots[idx]
		if s.State == idMapSlotEmpty {
			return false
		}
		if s.State == idMapSlotOccupied && s.Key == key {
			s.State = idMapSlotTombstone
			m.numOccupied--
			m.numTombstones++
			return true
		}
		idx = (idx + 1) & m.mask
	}
}

func (m *IdLocationMap) Clear() {
	for i := range m.slots {
		m.slots[i].State = idMapSlotEmpty
	}
	m.numOccupied = 0
	m.numTombstones = 0
}

func (m *IdLocationMap) Size() int { return m.numOccupied }

func (m *IdLocationMap) Capacity() int { return len(m.slots) }

func (m *IdLocationMap) rehashTo(newCap int) {
	old := m.slots
	m.slots = make([]idMapSlot, newCap)
	m.mask = newCap - 1
	m.numOccupied = 0
	m.numTombstones = 0
	for i := range old {
		if old[i].State == idMapSlotOccupied {
			m.insertNoCheck(old[i].Key, old[i].Value)
		}
	}
}
