package query

// Shared PostgreSQL-exact Top-K ordering, GREATEST timestamp, epoch-stamped
// deduplication, and bounded heap helpers reused across disjunctive OR+EXISTS,
// late-materialization semi-join, anti-join/OR-union, and multi-member bitmap
// Top-K engines. Zero unsafe is used; all warm operations allocate 0 B/op.

import "math"

// OrderSpec describes a deterministic total order over (valid, sortKey, id).
type OrderSpec struct {
	Desc        bool // higher sortKey ranks first when true
	NullsLast   bool // valid=false ranks after valid=true when true
	TieBreakAsc bool // lower id ranks first on ties when true
}

// DefaultRecencyOrder returns the canonical total order:
// ORDER BY GREATEST(last_event_at, created_at) DESC NULLS LAST, id ASC.
func DefaultRecencyOrder() OrderSpec {
	return OrderSpec{
		Desc:        true,
		NullsLast:   true,
		TieBreakAsc: true,
	}
}

// GreatestTS implements PostgreSQL GREATEST(a, b): NULL inputs are ignored,
// and valid=false is returned only when both inputs are NULL.
func GreatestTS(a int64, aValid bool, b int64, bValid bool) (key int64, valid bool) {
	if aValid && bValid {
		if a >= b {
			return a, true
		}
		return b, true
	}
	if aValid {
		return a, true
	}
	if bValid {
		return b, true
	}
	return 0, false
}

// Outranks reports whether candidate a strictly precedes candidate b under spec.
func (spec OrderSpec) Outranks(aKey int64, aValid bool, aID uint64, bKey int64, bValid bool, bID uint64) bool {
	if aValid != bValid {
		if spec.NullsLast {
			return aValid
		}
		return !aValid
	}
	if aValid && aKey != bKey {
		if spec.Desc {
			return aKey > bKey
		}
		return aKey < bKey
	}
	if spec.TieBreakAsc {
		return aID < bID
	}
	return aID > bID
}

// EpochSeen is a pointer-free generation-stamped seen table supporting O(1)
// reset (zero memory cleared on steady-state queries) and 0 B/op, 0 allocs/op
// warm membership checks.
type EpochSeen struct {
	stamps []uint32
	epoch  uint32
}

// Reset ensures capacity for n IDs in [0, n) and advances the active generation.
func (e *EpochSeen) Reset(n int) {
	if len(e.stamps) < n {
		e.stamps = make([]uint32, n)
		e.epoch = 1
		return
	}
	e.epoch++
	if e.epoch == 0 {
		clear(e.stamps[:n])
		e.epoch = 1
	}
}

// Has reports whether id was already marked during the current epoch.
func (e *EpochSeen) Has(id uint32) bool {
	return e.stamps[id] == e.epoch
}

// Mark marks id in the current epoch and returns true if it was previously unseen.
func (e *EpochSeen) Mark(id uint32) bool {
	if e.stamps[id] == e.epoch {
		return false
	}
	e.stamps[id] = e.epoch
	return true
}

// TopKSiftUp restores the bounded Top-K min-heap property (root = worst kept
// element according to better) after appending at index i.
func TopKSiftUp[T any](heap []T, i int, better func(a, b T) bool) {
	item := heap[i]
	for i > 0 {
		p := (i - 1) >> 1
		if !better(heap[p], item) {
			break
		}
		heap[i] = heap[p]
		i = p
	}
	heap[i] = item
}

// TopKSiftDown restores the bounded Top-K min-heap property (root = worst kept
// element according to better) from index i downward.
func TopKSiftDown[T any](heap []T, i int, better func(a, b T) bool) {
	n := len(heap)
	item := heap[i]
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && better(heap[worst], heap[r]) {
			worst = r
		}
		if !better(item, heap[worst]) {
			break
		}
		heap[i] = heap[worst]
		i = worst
	}
	heap[i] = item
}

// TopKPush inserts cand into a bounded Top-limit heap (root = worst retained
// item according to better). Returns the updated heap and whether cand was kept.
func TopKPush[T any](heap []T, limit int, cand T, better func(a, b T) bool) ([]T, bool) {
	if limit <= 0 {
		return heap, false
	}
	if len(heap) < limit {
		heap = append(heap, cand)
		TopKSiftUp(heap, len(heap)-1, better)
		return heap, true
	}
	if !better(cand, heap[0]) {
		return heap, false
	}
	heap[0] = cand
	TopKSiftDown(heap, 0, better)
	return heap, true
}

// TopKDrainAppend drains heap into best-first order appended to dst.
func TopKDrainAppend[T any](dst, heap []T, better func(a, b T) bool) []T {
	n := len(heap)
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		grown := make([]T, start+n)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+n]
	}
	for out := n - 1; out >= 0; out-- {
		dst[start+out] = heap[0]
		last := len(heap) - 1
		heap[0] = heap[last]
		heap = heap[:last]
		if len(heap) > 1 {
			TopKSiftDown(heap, 0, better)
		}
	}
	return dst
}

// TopKDrainInto drains heap into best-first order overwriting dst[:len(heap)].
func TopKDrainInto[T any](dst, heap []T, better func(a, b T) bool) []T {
	return TopKDrainAppend(dst[:0], heap, better)
}

// TopKPushMaxUint32 inserts rank into a bounded max-heap (root = worst/largest
// rank among the best maxK entries) and returns the updated heap and cutoff
// (math.MaxUint32 until len(heap) == maxK).
func TopKPushMaxUint32(heap []uint32, maxK int, rank uint32) ([]uint32, uint32) {
	if len(heap) < maxK {
		heap = append(heap, rank)
		i := len(heap) - 1
		for i > 0 {
			p := (i - 1) >> 1
			if heap[p] >= heap[i] {
				break
			}
			heap[p], heap[i] = heap[i], heap[p]
			i = p
		}
		if len(heap) == maxK {
			return heap, heap[0]
		}
		return heap, math.MaxUint32
	}
	if rank >= heap[0] {
		return heap, heap[0]
	}
	heap[0] = rank
	i := 0
	n := len(heap)
	for {
		l := i*2 + 1
		if l >= n {
			break
		}
		largest := l
		if r := l + 1; r < n && heap[r] > heap[l] {
			largest = r
		}
		if heap[i] >= heap[largest] {
			break
		}
		heap[i], heap[largest] = heap[largest], heap[i]
		i = largest
	}
	return heap, heap[0]
}
