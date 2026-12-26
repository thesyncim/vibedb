// Package scratchlease holds a bounded number of idle scratch buffers.
// A checked-out buffer always belongs to a single caller.
package scratchlease

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
)

type poolSlot[T any] struct {
	ptr atomic.Pointer[T]
	_   [120]byte // 128-byte stride prevents false sharing on Apple Silicon and x86 prefetcher pairs
}

// Pool retains up to eight idle pointers. Its zero value is empty.
// Like sync.Pool it must not be copied after first use.
type Pool[T any] struct {
	idle [8]poolSlot[T]
}

// Get takes an idle buffer or returns nil without waiting.
func (p *Pool[T]) Get() *T {
	for i := range p.idle {
		if v := p.idle[i].ptr.Load(); v != nil && p.idle[i].ptr.CompareAndSwap(v, nil) {
			return v
		}
	}
	return nil
}

// Put releases a buffer. The caller must detach all borrowed data first.
// A false result means the pool declined to retain the buffer.
func (p *Pool[T]) Put(t *T) bool {
	if t == nil {
		return false
	}
	for i := range p.idle {
		if p.idle[i].ptr.Load() == nil && p.idle[i].ptr.CompareAndSwap(nil, t) {
			return true
		}
	}
	return false
}

// WithFirst provides one inline buffer and retains up to 64 more on demand.
// Use it for small, fixed layouts that can be reset by zeroing.
type WithFirst[T any] struct {
	first T
	busy  atomic.Bool
	spare Elastic[T]
}

func (l *WithFirst[T]) Acquire() *T {
	if !l.busy.Load() && l.busy.CompareAndSwap(false, true) {
		return &l.first
	}
	if b := l.spare.Get(); b != nil {
		return b
	}
	// The inline lease may have returned while we checked the spare stack.
	if !l.busy.Load() && l.busy.CompareAndSwap(false, true) {
		return &l.first
	}
	return new(T)
}

func (l *WithFirst[T]) Release(b *T) {
	if b == nil {
		memlife.RecordDoubleFree(memlife.TagScratchLease)
		return
	}
	var zero T
	*b = zero
	if b == &l.first {
		if !l.busy.CompareAndSwap(true, false) {
			memlife.RecordDoubleFree(memlife.TagScratchLease)
		}
	} else {
		l.spare.Put(b)
	}
}
