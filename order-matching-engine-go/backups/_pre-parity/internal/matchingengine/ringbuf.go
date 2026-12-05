package matchingengine

import (
	"runtime"
	"sync/atomic"
)

type spinLock struct {
	flag atomic.Bool
}

func (l *spinLock) Lock() {
	for l.flag.Swap(true) {
		for l.flag.Load() {
			runtime.Gosched()
		}
	}
}

func (l *spinLock) Unlock() {
	l.flag.Store(false)
}

// RingBuffer is a fixed-capacity MPMC queue with a spinlock, transliterated
// from the C++ RingBuffer<T>.
type RingBuffer[T any] struct {
	size   int
	buffer []T
	head   int
	tail   int
	// Pad before the lock so it lives on its own 128-byte line. The
	// underscore field is referenced via _ = r._pad to keep the linter quiet.
	_pad [128]byte
	lock spinLock
}

func NewRingBuffer[T any](size int) *RingBuffer[T] {
	return &RingBuffer[T]{
		size:   size,
		buffer: make([]T, size),
		head:   0,
		tail:   0,
	}
}

func (r *RingBuffer[T]) Push(item T) bool {
	r.lock.Lock()
	nextTail := (r.tail + 1) % r.size
	if nextTail == r.head {
		r.lock.Unlock()
		return false
	}
	r.buffer[r.tail] = item
	r.tail = nextTail
	r.lock.Unlock()
	return true
}

func (r *RingBuffer[T]) Pop(item *T) bool {
	r.lock.Lock()
	if r.head == r.tail {
		r.lock.Unlock()
		return false
	}
	*item = r.buffer[r.head]
	r.head = (r.head + 1) % r.size
	r.lock.Unlock()
	return true
}

func (r *RingBuffer[T]) PushBlock(item T) {
	for {
		r.lock.Lock()
		nextTail := (r.tail + 1) % r.size
		if nextTail != r.head {
			r.buffer[r.tail] = item
			r.tail = nextTail
			r.lock.Unlock()
			return
		}
		r.lock.Unlock()
		runtime.Gosched()
	}
}

func (r *RingBuffer[T]) PushBatch(items []T) bool {
	count := len(items)
	if count == 0 {
		return true
	}
	r.lock.Lock()
	available := (r.size + r.head - r.tail - 1) % r.size
	if count > available {
		r.lock.Unlock()
		return false
	}
	firstChunk := count
	if firstChunk > r.size-r.tail {
		firstChunk = r.size - r.tail
	}
	copy(r.buffer[r.tail:r.tail+firstChunk], items[:firstChunk])
	if firstChunk < count {
		copy(r.buffer[:count-firstChunk], items[firstChunk:])
	}
	r.tail = (r.tail + count) % r.size
	r.lock.Unlock()
	return true
}

func (r *RingBuffer[T]) PopBatch(dest []T) int {
	maxCount := len(dest)
	r.lock.Lock()
	if r.head == r.tail {
		r.lock.Unlock()
		return 0
	}
	available := (r.size + r.tail - r.head) % r.size
	count := maxCount
	if count > available {
		count = available
	}
	firstChunk := count
	if firstChunk > r.size-r.head {
		firstChunk = r.size - r.head
	}
	copy(dest[:firstChunk], r.buffer[r.head:r.head+firstChunk])
	if firstChunk < count {
		copy(dest[firstChunk:count], r.buffer[:count-firstChunk])
	}
	r.head = (r.head + count) % r.size
	r.lock.Unlock()
	return count
}

func (r *RingBuffer[T]) Len() int {
	r.lock.Lock()
	count := (r.size + r.tail - r.head) % r.size
	r.lock.Unlock()
	return count
}

func (r *RingBuffer[T]) IsEmpty() bool {
	return r.Len() == 0
}
