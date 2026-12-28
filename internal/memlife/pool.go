package memlife

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/bufpoison"
)

// Pool is a typed, bounded, zero-allocation wrapper around sync.Pool.
// Callers supply an optional init constructor and an optional reset hook.
// Returning false from reset drops the item instead of returning oversized
// outliers or dirty state to the pool.
//
// Safe for concurrent use once constructed. Do not copy a Pool after first use.
type Pool[T any] struct {
	raw   sync.Pool
	init  func() *T
	reset func(*T) bool
}

// NewPool constructs a typed Pool. If init is nil, Get allocates new(T).
// If reset is nil, Put returns every non-nil value unchanged.
func NewPool[T any](init func() *T, reset func(*T) bool) Pool[T] {
	return Pool[T]{
		init:  init,
		reset: reset,
	}
}

// Get returns a pooled *T or allocates a fresh one via init (or new(T)).
func (p *Pool[T]) Get() *T {
	if v := p.raw.Get(); v != nil {
		return v.(*T)
	}
	if p.init != nil {
		return p.init()
	}
	return new(T)
}

// Put resets v and returns it to the pool. Nil values and values rejected by
// reset are dropped so oversized buffers cannot stay pinned in the pool.
func (p *Pool[T]) Put(v *T) {
	if v == nil {
		return
	}
	if p.reset != nil && !p.reset(v) {
		return
	}
	p.raw.Put(v)
}

// ResetSlice zeroes s's live elements (so GC cannot retain dead pointers) and
// returns s[:0]. If cap(s) exceeds maxCap, it returns nil so callers release
// oversized backing arrays.
func ResetSlice[S ~[]E, E any](s S, maxCap int) S {
	if maxCap >= 0 && cap(s) > maxCap {
		return nil
	}
	clear(s)
	return s[:0]
}

// ReuseCap returns s[:0] without clearing elements for scalar/pointer-free
// slices, or nil if cap(s) exceeds maxCap.
func ReuseCap[S ~[]E, E any](s S, maxCap int) S {
	if maxCap >= 0 && cap(s) > maxCap {
		return nil
	}
	return s[:0]
}

// ReuseBytes poisons b up to its capacity in race/bufpoison builds and returns
// b[:0], or nil if cap(b) exceeds maxCap.
func ReuseBytes(b []byte, maxCap int) []byte {
	if maxCap >= 0 && cap(b) > maxCap {
		return nil
	}
	bufpoison.Fill(b)
	return b[:0]
}

// BytePool is a bounded, poison-aware pool of reusable *[]byte buffers.
// Holding *[]byte lets sync.Pool store the pointer directly with zero
// interface boxing allocations on warm Get/Put cycles.
//
// Do not copy a BytePool after first use.
type BytePool struct {
	raw        sync.Pool
	defaultCap int
	maxCap     int
}

// NewBytePool constructs a BytePool whose fresh buffers start with defaultCap
// bytes and whose Put drops buffers with capacity greater than maxCap.
// If maxCap > 0 and defaultCap > maxCap, defaultCap is clamped to maxCap.
func NewBytePool(defaultCap, maxCap int) BytePool {
	if defaultCap < 0 {
		defaultCap = 0
	}
	if maxCap > 0 && defaultCap > maxCap {
		defaultCap = maxCap
	}
	return BytePool{
		defaultCap: defaultCap,
		maxCap:     maxCap,
	}
}

// Get returns a pooled buffer reset to length 0 with at least minCap capacity.
func (p *BytePool) Get(minCap int) *[]byte {
	if minCap < 0 {
		minCap = 0
	}
	if v := p.raw.Get(); v != nil {
		bp := v.(*[]byte)
		b := (*bp)[:0]
		if cap(b) < minCap {
			b = make([]byte, 0, minCap)
			*bp = b
		} else {
			*bp = b
		}
		return bp
	}
	allocCap := p.defaultCap
	if minCap > allocCap {
		allocCap = minCap
	}
	var b []byte
	if allocCap > 0 {
		b = make([]byte, 0, allocCap)
	}
	return &b
}

// Put poisons and returns bp to the pool, or drops it if nil or oversized.
func (p *BytePool) Put(bp *[]byte) {
	if bp == nil {
		return
	}
	if p.maxCap > 0 && cap(*bp) > p.maxCap {
		*bp = nil
		return
	}
	*bp = ReuseBytes(*bp, p.maxCap)
	p.raw.Put(bp)
}
