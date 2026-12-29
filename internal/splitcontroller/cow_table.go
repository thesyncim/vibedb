package splitcontroller

import (
	"sync"
	"sync/atomic"
)

type cowEntry[K comparable, V any] struct {
	key   K
	value V
}

// cowTable is a bounded lock-free-read copy-on-write snapshot map backed by a
// dense slice. Reads perform a single atomic pointer load with zero allocations.
type cowTable[K comparable, V any] struct {
	mu      sync.Mutex
	entries []cowEntry[K, V]
	snap    atomic.Pointer[[]cowEntry[K, V]]
	limit   int
}

func (t *cowTable[K, V]) init(limit int) {
	var empty []cowEntry[K, V]
	t.entries = make([]cowEntry[K, V], 0, min(limit, 64))
	t.limit = limit
	t.snap.Store(&empty)
}

func (t *cowTable[K, V]) snapshot() []cowEntry[K, V] {
	p := t.snap.Load()
	if p == nil {
		return nil
	}
	return *p
}

func findCowEntry[K comparable, V any](entries []cowEntry[K, V], key K) (int, bool) {
	for i := range entries {
		if entries[i].key == key {
			return i, true
		}
	}
	return -1, false
}

func (t *cowTable[K, V]) get(key K) (V, bool) {
	entries := t.snapshot()
	if idx, ok := findCowEntry(entries, key); ok {
		return entries[idx].value, true
	}
	var zero V
	return zero, false
}

func (t *cowTable[K, V]) publishLocked() {
	if len(t.entries) == 0 {
		var empty []cowEntry[K, V]
		t.snap.Store(&empty)
		return
	}
	next := make([]cowEntry[K, V], len(t.entries))
	copy(next, t.entries)
	t.snap.Store(&next)
}

func (t *cowTable[K, V]) upsertLocked(key K, value V) bool {
	if idx, ok := findCowEntry(t.entries, key); ok {
		t.entries[idx].value = value
		t.publishLocked()
		return true
	}
	if len(t.entries) >= t.limit {
		return false
	}
	t.entries = append(t.entries, cowEntry[K, V]{key: key, value: value})
	t.publishLocked()
	return true
}

func (t *cowTable[K, V]) deleteLocked(key K) (V, bool) {
	idx, ok := findCowEntry(t.entries, key)
	if !ok {
		var zero V
		return zero, false
	}
	removed := t.entries[idx].value
	last := len(t.entries) - 1
	t.entries[idx] = t.entries[last]
	t.entries[last] = cowEntry[K, V]{}
	t.entries = t.entries[:last]
	t.publishLocked()
	return removed, true
}
