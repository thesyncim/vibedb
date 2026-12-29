package query

// Shared PostgreSQL-exact Top-K ordering, GREATEST timestamp, epoch-stamped
// deduplication, hashing, bitset, and bounded heap helpers reused across the
// complex Top-K engines. Zero unsafe is used; warm operations allocate 0 B/op.

import (
	"math"
	"math/bits"
)

// OrderSpec describes a deterministic total order over (valid, sortKey, id).
type OrderSpec struct {
	Desc        bool // higher sortKey ranks first when true
	NullsLast   bool // valid=false ranks after valid=true when true
	TieBreakAsc bool // lower id ranks first on ties when true
}

// DefaultRecencyOrder returns the canonical total order:
// ORDER BY GREATEST(last_event_at, created_at) DESC NULLS LAST, id ASC.
func DefaultRecencyOrder() OrderSpec {
	return OrderSpec{Desc: true, NullsLast: true, TieBreakAsc: true}
}

// GreatestTS implements PostgreSQL GREATEST(a, b): NULL inputs are ignored,
// and valid=false is returned only when both inputs are NULL.
func GreatestTS(a int64, aValid bool, b int64, bValid bool) (key int64, valid bool) {
	switch {
	case aValid && bValid:
		if a >= b {
			return a, true
		}
		return b, true
	case aValid:
		return a, true
	case bValid:
		return b, true
	default:
		return 0, false
	}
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

// tkCmpNullableInt64 compares nullable int64 values with explicit DESC/NULLS FIRST order.
func tkCmpNullableInt64(av int64, aNull bool, bv int64, bNull bool, desc, nullsFirst bool) int {
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	if av == bv {
		return 0
	}
	if (av < bv) != desc {
		return -1
	}
	return 1
}

// Shared splitmix64 hashing and power-of-two sizing helpers.
func tkHash64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func tkHashPair(a, b uint64) uint64 {
	return tkHash64(b ^ (tkHash64(a) * 0x9e3779b97f4a7c15))
}

func tkNextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

// tkBitIsSet reports whether bit row (LSB-first) is set in bm.
func tkBitIsSet(bm []uint64, row uint32) bool {
	w := int(row >> 6)
	return w < len(bm) && (bm[w]&(uint64(1)<<(row&63))) != 0
}

// SetBit sets row's bit in a uint64 bitset slice.
func SetBit(bm []uint64, row int) { bm[row>>6] |= uint64(1) << (uint(row) & 63) }

// CountBits returns the number of set bits in bm.
func CountBits(bm []uint64) int {
	n := 0
	for _, w := range bm {
		n += bits.OnesCount64(w)
	}
	return n
}

// tkU64Map is a compact open-addressed uint64->uint32 build-time map.
type tkU64Map struct {
	keys    []uint64
	vals    []uint32
	hasZero bool
	zeroVal uint32
	mask    uint64
}

func newTKU64Map(hint int) tkU64Map {
	sz := tkNextPow2((hint*10)/7 + 1)
	return tkU64Map{keys: make([]uint64, sz), vals: make([]uint32, sz), mask: uint64(sz - 1)}
}

func (m *tkU64Map) put(k uint64, v uint32, unique bool) bool {
	if k == 0 {
		if unique && m.hasZero {
			return false
		}
		m.hasZero, m.zeroVal = true, v
		return true
	}
	for pos := tkHash64(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k {
			if unique {
				return false
			}
			m.vals[pos] = v
			return true
		}
		if cur == 0 {
			m.keys[pos], m.vals[pos] = k, v
			return true
		}
	}
}

func (m *tkU64Map) get(k uint64) (uint32, bool) {
	if k == 0 {
		return m.zeroVal, m.hasZero
	}
	for pos := tkHash64(k) & m.mask; ; pos = (pos + 1) & m.mask {
		cur := m.keys[pos]
		if cur == k {
			return m.vals[pos], true
		}
		if cur == 0 {
			return 0, false
		}
	}
}

// tkEpochSlot is a pointer-free generation-stamped open-addressed key slot.
type tkEpochSlot[K comparable] struct {
	epoch uint32
	_     uint32
	key   K
}

func tkEnsureEpochSlots[K comparable](slots []tkEpochSlot[K], need int) ([]tkEpochSlot[K], uint64) {
	sz := tkNextPow2(need * 2)
	if len(slots) < sz {
		slots = make([]tkEpochSlot[K], sz)
	}
	return slots, uint64(len(slots) - 1)
}

// EpochSeen is a pointer-free generation-stamped seen table supporting O(1)
// reset and 0 B/op, 0 allocs/op warm membership checks.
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
func (e *EpochSeen) Has(id uint32) bool { return e.stamps[id] == e.epoch }

// Mark marks id in the current epoch and returns true if it was previously unseen.
func (e *EpochSeen) Mark(id uint32) bool {
	if e.stamps[id] == e.epoch {
		return false
	}
	e.stamps[id] = e.epoch
	return true
}

// TopKSiftUp restores the bounded Top-K heap (root = worst kept element).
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

// TopKSiftDown restores the bounded Top-K heap (root = worst kept element).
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

// tkHeapSort builds a worst-at-root heap over h and sorts in place into
// best-first order (0 allocs).
func tkHeapSort[T any](h []T, better func(a, b T) bool) {
	for i := len(h)/2 - 1; i >= 0; i-- {
		TopKSiftDown(h, i, better)
	}
	for end := len(h) - 1; end > 0; end-- {
		h[0], h[end] = h[end], h[0]
		TopKSiftDown(h[:end], 0, better)
	}
}

// TopKPush inserts cand into a bounded Top-limit heap (root = worst retained).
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
// rank among the best maxK entries) and returns updated heap and cutoff.
func TopKPushMaxUint32(heap []uint32, maxK int, rank uint32) ([]uint32, uint32) {
	if len(heap) < maxK {
		heap = append(heap, rank)
		for i := len(heap) - 1; i > 0; {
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
	n := len(heap)
	for i := 0; ; {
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
