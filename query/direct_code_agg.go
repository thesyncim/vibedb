package query

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
)

// DirectCodeMax is the exclusive upper bound on dictionary codes handled by the
// zero-hash direct-indexed array tier. Any code >= DirectCodeMax triggers an
// automatic, lossless promotion into an open-addressed Swiss hash table.
const DirectCodeMax = 65536

const (
	swissEmpty uint8  = 0x80
	swissGroup int    = 8
	swissOnes  uint64 = 0x0101010101010101
	swissHighs uint64 = 0x8080808080808080
)

// DirectAggSlot holds running COUNT(*), COUNT(val), SUM(val), MIN(val), and
// MAX(val) accumulators for one group. All fields are scalar (zero GC pointers).
type DirectAggSlot struct {
	CountAll uint64
	CountVal uint64
	Sum      int64
	Min      int64
	Max      int64
}

// Avg returns the exact float64 arithmetic mean for non-NULL values, or
// (0, false) when CountVal == 0.
func (s DirectAggSlot) Avg() (float64, bool) {
	if s.CountVal == 0 {
		return 0, false
	}
	return float64(s.Sum) / float64(s.CountVal), true
}

func (s *DirectAggSlot) addVal(v int64) {
	s.CountAll++
	if s.CountVal == 0 {
		s.CountVal = 1
		s.Sum = v
		s.Min = v
		s.Max = v
		return
	}
	s.CountVal++
	s.Sum += v
	if v < s.Min {
		s.Min = v
	}
	if v > s.Max {
		s.Max = v
	}
}

func (s *DirectAggSlot) addNull() {
	s.CountAll++
}

// DirectAggResult is one emitted group row from DirectCodeAgg.
type DirectAggResult struct {
	Code    uint32
	NullKey bool
	Stats   DirectAggSlot
}

// DirectCodeAgg computes single-key GROUP BY aggregates (COUNT(*), COUNT(val),
// SUM, MIN, MAX, AVG) over uint32 dictionary codes with zero hashing for codes
// < 65,536 and automatic lossless promotion to a pointer-free Swiss hash table
// when any code >= 65,536 is observed.
//
// Reset and emit operate in O(active groups) via query/topk_common.go EpochSeen
// without zeroing untouched direct-array slots. Zero unsafe is used. Warm calls
// execute with 0 B/op, 0 allocs/op.
type DirectCodeAgg struct {
	seen         EpochSeen
	slots        []DirectAggSlot
	active       []uint32
	nullSlot     DirectAggSlot
	hasNullGroup bool
	promoted     bool

	// Tier 2: flat, pointer-free Swiss hash table (used iff promoted == true).
	swissCtrl  []uint8
	swissKeys  []uint32
	swissSlots []DirectAggSlot
	swissMask  uint64
	swissLen   int
	swissGrow  int
}

// NewDirectCodeAgg creates a DirectCodeAgg pre-sized for codes in [0, directCap)
// (clamped to DirectCodeMax). Pass 0 to size lazily on demand.
func NewDirectCodeAgg(directCap int) *DirectCodeAgg {
	a := &DirectCodeAgg{}
	a.ReserveDirect(directCap)
	return a
}

// ReserveDirect ensures the direct-indexed array can accommodate codes in
// [0, directCap) without reallocating, clamped to DirectCodeMax.
func (a *DirectCodeAgg) ReserveDirect(directCap int) {
	if directCap <= 0 {
		return
	}
	if directCap > DirectCodeMax {
		directCap = DirectCodeMax
	}
	if cap(a.slots) < directCap {
		grown := make([]DirectAggSlot, directCap)
		copy(grown, a.slots)
		a.slots = grown
	} else if len(a.slots) < directCap {
		a.slots = a.slots[:directCap]
	}
	a.seen.Reset(len(a.slots))
}

// Reset clears active group state in O(active) for the direct tier (no full
// array wipe) and returns to the direct tier after a Swiss promotion.
// Preserves all backing slice capacities (0 B/op, 0 allocs/op warm).
func (a *DirectCodeAgg) Reset() {
	if len(a.slots) > 0 {
		a.seen.Reset(len(a.slots))
	}
	a.active = a.active[:0]
	a.nullSlot = DirectAggSlot{}
	a.hasNullGroup = false
	if a.promoted {
		fillSwissCtrlEmpty(a.swissCtrl)
		a.swissLen = 0
		a.promoted = false
	}
}

// Promoted reports whether the accumulator has switched to the Swiss hash table.
func (a *DirectCodeAgg) Promoted() bool {
	return a.promoted
}

// GroupCount returns the number of active non-empty groups (including the NULL
// group when present).
func (a *DirectCodeAgg) GroupCount() int {
	n := len(a.active)
	if a.promoted {
		n = a.swissLen
	}
	if a.hasNullGroup {
		n++
	}
	return n
}

func (a *DirectCodeAgg) growDirect(needCode uint32) {
	target := int(needCode) + 1
	if target > DirectCodeMax {
		target = DirectCodeMax
	}
	newCap := max(len(a.slots)*2, 64)
	for newCap < target {
		newCap *= 2
	}
	if newCap > DirectCodeMax {
		newCap = DirectCodeMax
	}
	oldLen := len(a.slots)
	if cap(a.slots) < newCap {
		grown := make([]DirectAggSlot, newCap)
		copy(grown, a.slots)
		a.slots = grown
	} else {
		a.slots = a.slots[:newCap]
	}
	// Preserve active epoch stamps while growing seen table.
	if len(a.seen.stamps) < newCap {
		newStamps := make([]uint32, newCap)
		copy(newStamps, a.seen.stamps[:oldLen])
		a.seen.stamps = newStamps
		if a.seen.epoch == 0 {
			a.seen.epoch = 1
		}
	}
}

func (a *DirectCodeAgg) touchDirect(code uint32) *DirectAggSlot {
	if a.seen.Mark(code) {
		a.slots[code] = DirectAggSlot{}
		a.active = append(a.active, code)
	}
	return &a.slots[code]
}

// AddRow accumulates one row with optional NULL group key and NULL value.
func (a *DirectCodeAgg) AddRow(code uint32, keyNull bool, val int64, valNull bool) {
	if keyNull {
		a.hasNullGroup = true
		if valNull {
			a.nullSlot.addNull()
		} else {
			a.nullSlot.addVal(val)
		}
		return
	}
	var slot *DirectAggSlot
	if !a.promoted {
		if code >= DirectCodeMax {
			a.promote(len(a.active) + 16)
			slot = a.swissGetOrInsert(code)
		} else {
			if int(code) >= len(a.slots) {
				a.growDirect(code)
			}
			slot = a.touchDirect(code)
		}
	} else {
		slot = a.swissGetOrInsert(code)
	}
	if valNull {
		slot.addNull()
	} else {
		slot.addVal(val)
	}
}

// AddBatchInt64 accumulates non-NULL (code, val) pairs across all five
// aggregates (COUNT(*), COUNT(val), SUM, MIN, MAX, AVG). When unpromoted and
// every code fits within the direct array, executes a zero-hash direct loop.
func (a *DirectCodeAgg) AddBatchInt64(codes []uint32, vals []int64) {
	n := min(len(codes), len(vals))
	if n == 0 {
		return
	}
	i := 0
	for !a.promoted && i < n {
		if len(a.slots) == 0 {
			if codes[i] >= DirectCodeMax {
				a.promote(len(a.active) + 16)
				break
			}
			a.growDirect(codes[i])
		}
		slots := a.slots
		stamps := a.seen.stamps
		active := a.active
		epoch := a.seen.epoch
		limit := uint32(len(slots))
		_ = codes[n-1]
		_ = vals[n-1]
		for ; i < n; i++ {
			c := codes[i]
			if c >= limit {
				break
			}
			v := vals[i]
			if stamps[c] != epoch {
				stamps[c] = epoch
				slots[c] = DirectAggSlot{CountAll: 1, CountVal: 1, Sum: v, Min: v, Max: v}
				active = append(active, c)
				continue
			}
			s := &slots[c]
			s.CountAll++
			s.CountVal++
			s.Sum += v
			if v < s.Min {
				s.Min = v
			}
			if v > s.Max {
				s.Max = v
			}
		}
		a.active = active
		if i < n {
			if codes[i] >= DirectCodeMax {
				a.promote(len(a.active) + 16)
				break
			}
			a.growDirect(codes[i])
		}
	}
	if i < n && a.promoted {
		ctrl := a.swissCtrl
		keys := a.swissKeys
		slots := a.swissSlots
		mask := a.swissMask
		sLen := a.swissLen
		sGrow := a.swissGrow
		_ = codes[n-1]
		_ = vals[n-1]
		for ; i < n; i++ {
			key := codes[i]
			v := vals[i]
			h := swissHashU32(key)
			h2 := uint8(h>>57) & 0x7f
			g := int(h&mask) &^ (swissGroup - 1)
			for {
				word := binary.LittleEndian.Uint64(ctrl[g:])
				x := word ^ (uint64(h2) * swissOnes)
				match := (x - swissOnes) &^ x & swissHighs
				found := -1
				for match != 0 {
					idx := g + (bits.TrailingZeros64(match) >> 3)
					if keys[idx] == key {
						found = idx
						break
					}
					match &= match - 1
				}
				if found >= 0 {
					s := &slots[found]
					s.CountAll++
					s.CountVal++
					s.Sum += v
					if v < s.Min {
						s.Min = v
					}
					if v > s.Max {
						s.Max = v
					}
					break
				}
				empty := word & swissHighs
				if empty != 0 {
					if sLen >= sGrow {
						a.swissLen = sLen
						a.growSwiss()
						ctrl = a.swissCtrl
						keys = a.swissKeys
						slots = a.swissSlots
						mask = a.swissMask
						sLen = a.swissLen
						sGrow = a.swissGrow
						g = int(h&mask) &^ (swissGroup - 1)
						continue
					}
					idx := g + (bits.TrailingZeros64(empty) >> 3)
					ctrl[idx] = h2
					keys[idx] = key
					slots[idx] = DirectAggSlot{CountAll: 1, CountVal: 1, Sum: v, Min: v, Max: v}
					sLen++
					break
				}
				g = (g + swissGroup) & int(mask)
			}
		}
		a.swissLen = sLen
		return
	}
	for ; i < n; i++ {
		a.AddRow(codes[i], false, vals[i], false)
	}
}

// AddBatchSumOnly accumulates non-NULL (code, val) pairs updating only CountAll,
// CountVal, and Sum (skipping Min/Max branches for pure COUNT/SUM/AVG scans).
func (a *DirectCodeAgg) AddBatchSumOnly(codes []uint32, vals []int64) {
	n := min(len(codes), len(vals))
	if n == 0 {
		return
	}
	i := 0
	for !a.promoted && i < n {
		if len(a.slots) == 0 {
			if codes[i] >= DirectCodeMax {
				a.promote(len(a.active) + 16)
				break
			}
			a.growDirect(codes[i])
		}
		slots := a.slots
		stamps := a.seen.stamps
		active := a.active
		epoch := a.seen.epoch
		limit := uint32(len(slots))
		_ = codes[n-1]
		_ = vals[n-1]
		for ; i < n; i++ {
			c := codes[i]
			if c >= limit {
				break
			}
			v := vals[i]
			if stamps[c] != epoch {
				stamps[c] = epoch
				slots[c] = DirectAggSlot{CountAll: 1, CountVal: 1, Sum: v}
				active = append(active, c)
				continue
			}
			s := &slots[c]
			s.CountAll++
			s.CountVal++
			s.Sum += v
		}
		a.active = active
		if i < n {
			if codes[i] >= DirectCodeMax {
				a.promote(len(a.active) + 16)
				break
			}
			a.growDirect(codes[i])
		}
	}
	if i < n && a.promoted {
		ctrl := a.swissCtrl
		keys := a.swissKeys
		slots := a.swissSlots
		mask := a.swissMask
		sLen := a.swissLen
		sGrow := a.swissGrow
		_ = codes[n-1]
		_ = vals[n-1]
		for ; i < n; i++ {
			key := codes[i]
			v := vals[i]
			h := swissHashU32(key)
			h2 := uint8(h>>57) & 0x7f
			g := int(h&mask) &^ (swissGroup - 1)
			for {
				word := binary.LittleEndian.Uint64(ctrl[g:])
				x := word ^ (uint64(h2) * swissOnes)
				match := (x - swissOnes) &^ x & swissHighs
				found := -1
				for match != 0 {
					idx := g + (bits.TrailingZeros64(match) >> 3)
					if keys[idx] == key {
						found = idx
						break
					}
					match &= match - 1
				}
				if found >= 0 {
					s := &slots[found]
					s.CountAll++
					s.CountVal++
					s.Sum += v
					break
				}
				empty := word & swissHighs
				if empty != 0 {
					if sLen >= sGrow {
						a.swissLen = sLen
						a.growSwiss()
						ctrl = a.swissCtrl
						keys = a.swissKeys
						slots = a.swissSlots
						mask = a.swissMask
						sLen = a.swissLen
						sGrow = a.swissGrow
						g = int(h&mask) &^ (swissGroup - 1)
						continue
					}
					idx := g + (bits.TrailingZeros64(empty) >> 3)
					ctrl[idx] = h2
					keys[idx] = key
					slots[idx] = DirectAggSlot{CountAll: 1, CountVal: 1, Sum: v}
					sLen++
					break
				}
				g = (g + swissGroup) & int(mask)
			}
		}
		a.swissLen = sLen
		return
	}
	for ; i < n; i++ {
		c := codes[i]
		v := vals[i]
		var s *DirectAggSlot
		if !a.promoted {
			if c >= DirectCodeMax {
				a.promote(len(a.active) + 16)
				s = a.swissGetOrInsert(c)
			} else {
				if int(c) >= len(a.slots) {
					a.growDirect(c)
				}
				s = a.touchDirect(c)
			}
		} else {
			s = a.swissGetOrInsert(c)
		}
		s.CountAll++
		s.CountVal++
		s.Sum += v
	}
}

// AddBatchNullable accumulates rows with optional NULL key and value bitsets
// (bit i set means row i is valid/non-NULL; nil bitset means all rows valid).
func (a *DirectCodeAgg) AddBatchNullable(codes []uint32, keyValid []uint64, vals []int64, valValid []uint64) {
	n := min(len(codes), len(vals))
	if n == 0 {
		return
	}
	if keyValid == nil && valValid == nil {
		a.AddBatchInt64(codes[:n], vals[:n])
		return
	}
	codes = codes[:n]
	vals = vals[:n]
	if keyValid == nil {
		_ = valValid[(n-1)>>6]
		for i := range n {
			vNull := (valValid[i>>6] & (uint64(1) << uint(i&63))) == 0
			a.AddRow(codes[i], false, vals[i], vNull)
		}
		return
	}
	if valValid == nil {
		_ = keyValid[(n-1)>>6]
		for i := range n {
			kNull := (keyValid[i>>6] & (uint64(1) << uint(i&63))) == 0
			a.AddRow(codes[i], kNull, vals[i], false)
		}
		return
	}
	_ = keyValid[(n-1)>>6]
	_ = valValid[(n-1)>>6]
	for i := range n {
		w := i >> 6
		bit := uint64(1) << uint(i&63)
		kNull := (keyValid[w] & bit) == 0
		vNull := (valValid[w] & bit) == 0
		a.AddRow(codes[i], kNull, vals[i], vNull)
	}
}

// EmitInto overwrites dst[:0] with all active groups (plus the NULL group if
// present) in O(active) time and 0 B/op, 0 allocs/op warm.
func (a *DirectCodeAgg) EmitInto(dst []DirectAggResult) []DirectAggResult {
	total := a.GroupCount()
	if cap(dst) < total {
		dst = make([]DirectAggResult, 0, total)
	} else {
		dst = dst[:0]
	}
	if !a.promoted {
		for _, c := range a.active {
			dst = append(dst, DirectAggResult{
				Code:  c,
				Stats: a.slots[c],
			})
		}
	} else {
		for i, ctrl := range a.swissCtrl {
			if ctrl != swissEmpty {
				dst = append(dst, DirectAggResult{
					Code:  a.swissKeys[i],
					Stats: a.swissSlots[i],
				})
			}
		}
	}
	if a.hasNullGroup {
		dst = append(dst, DirectAggResult{
			NullKey: true,
			Stats:   a.nullSlot,
		})
	}
	return dst
}

// EmitSortedInto behaves like EmitInto and sorts groups deterministically by
// (NullKey ASC, Code ASC).
func (a *DirectCodeAgg) EmitSortedInto(dst []DirectAggResult) []DirectAggResult {
	dst = a.EmitInto(dst)
	slices.SortFunc(dst, func(x, y DirectAggResult) int {
		if x.NullKey != y.NullKey {
			if x.NullKey {
				return 1
			}
			return -1
		}
		return cmp.Compare(x.Code, y.Code)
	})
	return dst
}

// --- Tier 2: Flat pointer-free Swiss hash table -----------------------------

func swissHashU32(k uint32) uint64 {
	return swissMix64(uint64(k)^swissDefaultSeed, swissHashK1)
}

func (a *DirectCodeAgg) initSwiss(capacity int) {
	sz := 16
	for sz < capacity {
		sz <<= 1
	}
	if cap(a.swissCtrl) >= sz && len(a.swissCtrl) >= sz && (len(a.swissCtrl)&(len(a.swissCtrl)-1)) == 0 {
		// Preserve already-warmed Swiss capacity across Reset -> Promote cycles.
		sz = len(a.swissCtrl)
		if a.swissLen != 0 {
			fillSwissCtrlEmpty(a.swissCtrl)
		}
	} else if cap(a.swissCtrl) < sz {
		a.swissCtrl = make([]uint8, sz)
		a.swissKeys = make([]uint32, sz)
		a.swissSlots = make([]DirectAggSlot, sz)
		fillSwissCtrlEmpty(a.swissCtrl)
	} else {
		a.swissCtrl = a.swissCtrl[:sz]
		a.swissKeys = a.swissKeys[:sz]
		a.swissSlots = a.swissSlots[:sz]
		fillSwissCtrlEmpty(a.swissCtrl)
	}
	a.swissMask = uint64(sz - 1)
	a.swissLen = 0
	a.swissGrow = (sz * 3) / 4 // 75% max load factor
}

func (a *DirectCodeAgg) promote(hint int) {
	need := max(hint*2, len(a.active)*2, 64)
	a.initSwiss(need)
	ctrl := a.swissCtrl
	keys := a.swissKeys
	dstSlots := a.swissSlots
	srcSlots := a.slots
	mask := a.swissMask
	sLen := 0
	for _, c := range a.active {
		h := swissHashU32(c)
		h2 := uint8(h>>57) & 0x7f
		g := int(h&mask) &^ (swissGroup - 1)
		for {
			word := binary.LittleEndian.Uint64(ctrl[g:])
			empty := word & swissHighs
			if empty != 0 {
				idx := g + (bits.TrailingZeros64(empty) >> 3)
				ctrl[idx] = h2
				keys[idx] = c
				dstSlots[idx] = srcSlots[c]
				sLen++
				break
			}
			g = (g + swissGroup) & int(mask)
		}
	}
	a.swissLen = sLen
	a.active = a.active[:0]
	a.promoted = true
}

func (a *DirectCodeAgg) growSwiss() {
	oldCtrl := a.swissCtrl
	oldKeys := a.swissKeys
	oldSlots := a.swissSlots
	newSz := len(oldCtrl) * 2
	a.swissCtrl = make([]uint8, newSz)
	a.swissKeys = make([]uint32, newSz)
	a.swissSlots = make([]DirectAggSlot, newSz)
	fillSwissCtrlEmpty(a.swissCtrl)
	a.swissMask = uint64(newSz - 1)
	a.swissLen = 0
	a.swissGrow = (newSz * 3) / 4
	for i, ctrl := range oldCtrl {
		if ctrl != swissEmpty {
			slot := a.swissGetOrInsert(oldKeys[i])
			*slot = oldSlots[i]
		}
	}
}

func (a *DirectCodeAgg) swissGetOrInsert(key uint32) *DirectAggSlot {
	if a.swissLen >= a.swissGrow {
		a.growSwiss()
	}
	h := swissHashU32(key)
	h2 := uint8(h>>57) & 0x7f
	mask := a.swissMask
	g := int(h & mask)
	g &^= swissGroup - 1

	for {
		word := binary.LittleEndian.Uint64(a.swissCtrl[g:])

		// Match h2 tag across all 8 slots in parallel (SWAR).
		x := word ^ (uint64(h2) * swissOnes)
		match := (x - swissOnes) &^ x & swissHighs
		for match != 0 {
			lane := bits.TrailingZeros64(match) >> 3
			idx := g + lane
			if a.swissKeys[idx] == key {
				return &a.swissSlots[idx]
			}
			match &= match - 1
		}

		// Empty slot terminates probe cleanly (no tombstones).
		empty := word & swissHighs
		if empty != 0 {
			lane := bits.TrailingZeros64(empty) >> 3
			idx := g + lane
			a.swissCtrl[idx] = h2
			a.swissKeys[idx] = key
			a.swissSlots[idx] = DirectAggSlot{}
			a.swissLen++
			return &a.swissSlots[idx]
		}
		g = (g + swissGroup) & int(mask)
	}
}
