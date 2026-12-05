package matchingengine

import "math/bits"

type PriceBitset struct {
	data []uint64
	size uint64
}

func NewPriceBitset(size uint64) *PriceBitset {
	return &PriceBitset{
		data: make([]uint64, (size+63)/64),
		size: size,
	}
}

func (b *PriceBitset) Set(index uint64) {
	if index < b.size {
		b.data[index/64] |= 1 << (index % 64)
	}
}

func (b *PriceBitset) Clear(index uint64) {
	if index < b.size {
		b.data[index/64] &^= 1 << (index % 64)
	}
}

func (b *PriceBitset) ClearAll() {
	for i := range b.data {
		b.data[i] = 0
	}
}

func (b *PriceBitset) Test(index uint64) bool {
	if index >= b.size {
		return false
	}
	return b.data[index/64]&(1<<(index%64)) != 0
}

// FindFirstSet returns the first set bit at index >= start, or size if none.
func (b *PriceBitset) FindFirstSet(start uint64) uint64 {
	if start >= b.size {
		return b.size
	}
	idx := start / 64
	bit := start % 64
	mask := ^uint64(0) << bit
	word := b.data[idx] & mask
	if word != 0 {
		return idx*64 + uint64(bits.TrailingZeros64(word))
	}
	for i := idx + 1; i < uint64(len(b.data)); i++ {
		if b.data[i] != 0 {
			return i*64 + uint64(bits.TrailingZeros64(b.data[i]))
		}
	}
	return b.size
}

// FindFirstSetDown returns the highest set bit <= start, or size if none.
func (b *PriceBitset) FindFirstSetDown(start uint64) uint64 {
	if start >= b.size {
		start = b.size - 1
	}
	idx := start / 64
	bit := start % 64
	var mask uint64
	if bit == 63 {
		mask = ^uint64(0)
	} else {
		mask = (uint64(1) << (bit + 1)) - 1
	}
	word := b.data[idx] & mask
	if word != 0 {
		return idx*64 + uint64(63-bits.LeadingZeros64(word))
	}
	i := idx
	for i > 0 {
		i--
		if b.data[i] != 0 {
			return i*64 + uint64(63-bits.LeadingZeros64(b.data[i]))
		}
	}
	return b.size
}
