// Package coremesh provides lock-free, pure-Go ring buffers and an N×N SPSC
// core mesh for cross-core message passing without Go channel locks or
// goroutine park/unpark overhead.
package coremesh

import (
	"math/bits"
	"sync/atomic"
)

// cacheLineSize separates independently mutated fields across both 64-byte
// x86-64 cache lines and 128-byte ARM64 (Apple Silicon) cache lines to avoid
// false sharing.
const cacheLineSize = 128

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	if n > 1<<(bits.UintSize-2) {
		panic("coremesh: capacity overflows power of two")
	}
	return 1 << bits.Len(uint(n-1))
}

// SPSC is a bounded, lock-free single-producer single-consumer ring buffer
// backed by a power-of-two slice.
//
// Producer state (head, cachedTail), consumer state (tail, cachedHead), and
// read-only ring metadata (slots, mask) reside on separate cache lines so
// steady-state handoff avoids false sharing.
type SPSC[T any] struct {
	_ [cacheLineSize]byte

	// Producer-owned state.
	head       atomic.Uint64
	cachedTail uint64
	_          [cacheLineSize - 16]byte

	// Consumer-owned state.
	tail       atomic.Uint64
	cachedHead uint64
	_          [cacheLineSize - 16]byte

	// Read-only shared ring metadata and backing slice.
	slots []T
	mask  uint64
	_     [cacheLineSize - 32]byte
}

// NewSPSC allocates a bounded SPSC ring buffer whose capacity is rounded up to
// the next power of two. It panics if capacity <= 0.
func NewSPSC[T any](capacity int) *SPSC[T] {
	var s SPSC[T]
	initSPSC(&s, capacity)
	return &s
}

func initSPSC[T any](s *SPSC[T], capacity int) {
	if capacity <= 0 {
		panic("coremesh: SPSC capacity must be positive")
	}
	size := nextPow2(capacity)
	s.slots = make([]T, size)
	s.mask = uint64(size - 1)
}

// TryPush enqueues v without blocking. It returns false when the ring is full.
// Only the single producer goroutine may call TryPush.
func (s *SPSC[T]) TryPush(v T) bool {
	head := s.head.Load()
	if head-s.cachedTail > s.mask {
		s.cachedTail = s.tail.Load()
		if head-s.cachedTail > s.mask {
			return false
		}
	}
	s.slots[head&s.mask] = v
	s.head.Store(head + 1)
	return true
}

// PushBatch enqueues as many leading elements of items as fit in the ring and
// returns the number of items pushed. Only the single producer goroutine may
// call PushBatch.
func (s *SPSC[T]) PushBatch(items []T) int {
	if len(items) == 0 {
		return 0
	}
	head := s.head.Load()
	capSize := s.mask + 1
	free := capSize - (head - s.cachedTail)
	if free < uint64(len(items)) {
		s.cachedTail = s.tail.Load()
		free = capSize - (head - s.cachedTail)
		if free == 0 {
			return 0
		}
	}
	n := len(items)
	if uint64(n) > free {
		n = int(free)
	}
	start := int(head & s.mask)
	first := copy(s.slots[start:], items[:n])
	if first < n {
		copy(s.slots, items[first:n])
	}
	s.head.Store(head + uint64(n))
	return n
}

// TryPop dequeues the oldest element and clears its slot so the GC does not
// retain dead pointers. It returns (zero, false) when the ring is empty. Only
// the single consumer goroutine may call TryPop.
func (s *SPSC[T]) TryPop() (T, bool) {
	tail := s.tail.Load()
	if s.cachedHead == tail {
		s.cachedHead = s.head.Load()
		if s.cachedHead == tail {
			var zero T
			return zero, false
		}
	}
	idx := tail & s.mask
	v := s.slots[idx]
	var zero T
	s.slots[idx] = zero
	s.tail.Store(tail + 1)
	return v, true
}

// Drain removes all items currently published in the ring, clears each popped
// slot, invokes fn (when non-nil) for each item in FIFO order, and returns the
// number of drained items. Only the single consumer goroutine may call Drain.
func (s *SPSC[T]) Drain(fn func(T)) int {
	tail := s.tail.Load()
	head := s.head.Load()
	s.cachedHead = head
	avail := head - tail
	if avail == 0 {
		return 0
	}
	var zero T
	if fn == nil {
		for i := range avail {
			s.slots[(tail+i)&s.mask] = zero
		}
	} else {
		for i := range avail {
			idx := (tail + i) & s.mask
			v := s.slots[idx]
			s.slots[idx] = zero
			fn(v)
		}
	}
	s.tail.Store(tail + avail)
	return int(avail)
}

// Len returns an approximate count of queued items. It is safe to call
// concurrently from any goroutine.
func (s *SPSC[T]) Len() int {
	head := s.head.Load()
	tail := s.tail.Load()
	diff := head - tail
	if diff > s.mask+1 {
		return 0
	}
	return int(diff)
}

// Cap returns the ring buffer capacity.
func (s *SPSC[T]) Cap() int {
	return int(s.mask + 1)
}

// Empty reports whether Len is zero.
func (s *SPSC[T]) Empty() bool {
	return s.Len() == 0
}
