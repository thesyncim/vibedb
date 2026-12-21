package planner

import (
	"fmt"
	"math/bits"
	"slices"
	"strings"
)

// ColSet is a compact, inline-optimized set of ColumnIDs. Columns 0..63 are
// stored directly in a single uint64 word with zero heap allocations; higher
// column IDs spill into an optional dense word slice.
type ColSet struct {
	low   uint64
	extra []uint64
}

// NewColSet constructs a ColSet containing cols.
func NewColSet(cols ...ColumnID) ColSet {
	var s ColSet
	for _, c := range cols {
		s.Add(c)
	}
	return s
}

// Add inserts col into the set.
func (s *ColSet) Add(col ColumnID) {
	if col < 64 {
		s.low |= uint64(1) << col
		return
	}
	wordIdx := int(col/64) - 1
	if wordIdx >= len(s.extra) {
		grown := make([]uint64, wordIdx+1)
		copy(grown, s.extra)
		s.extra = grown
	}
	s.extra[wordIdx] |= uint64(1) << (col & 63)
}

// Remove deletes col from the set.
func (s *ColSet) Remove(col ColumnID) {
	if col < 64 {
		s.low &^= uint64(1) << col
		return
	}
	wordIdx := int(col/64) - 1
	if wordIdx < len(s.extra) {
		s.extra[wordIdx] &^= uint64(1) << (col & 63)
		s.trim()
	}
}

func (s *ColSet) trim() {
	n := len(s.extra)
	for n > 0 && s.extra[n-1] == 0 {
		n--
	}
	if n == 0 {
		s.extra = nil
	} else {
		s.extra = s.extra[:n]
	}
}

// Contains reports whether col is present in s.
func (s ColSet) Contains(col ColumnID) bool {
	if col < 64 {
		return s.low&(uint64(1)<<col) != 0
	}
	wordIdx := int(col/64) - 1
	if wordIdx >= len(s.extra) {
		return false
	}
	return s.extra[wordIdx]&(uint64(1)<<(col&63)) != 0
}

// Empty reports whether s has no elements.
func (s ColSet) Empty() bool {
	if s.low != 0 {
		return false
	}
	for _, w := range s.extra {
		if w != 0 {
			return false
		}
	}
	return true
}

// Len returns the number of elements in s.
func (s ColSet) Len() int {
	n := bits.OnesCount64(s.low)
	for _, w := range s.extra {
		n += bits.OnesCount64(w)
	}
	return n
}

// Clone returns an independent copy of s.
func (s ColSet) Clone() ColSet {
	if len(s.extra) == 0 {
		return ColSet{low: s.low}
	}
	return ColSet{low: s.low, extra: slices.Clone(s.extra)}
}

// Equal reports whether s and other contain the exact same columns.
func (s ColSet) Equal(other ColSet) bool {
	if s.low != other.low {
		return false
	}
	n := max(len(s.extra), len(other.extra))
	for i := 0; i < n; i++ {
		var a, b uint64
		if i < len(s.extra) {
			a = s.extra[i]
		}
		if i < len(other.extra) {
			b = other.extra[i]
		}
		if a != b {
			return false
		}
	}
	return true
}

// SubsetOf reports whether every column in s is also in other.
func (s ColSet) SubsetOf(other ColSet) bool {
	if s.low&^other.low != 0 {
		return false
	}
	for i, w := range s.extra {
		if w == 0 {
			continue
		}
		if i >= len(other.extra) || w&^other.extra[i] != 0 {
			return false
		}
	}
	return true
}

// Overlaps reports whether s and other share at least one column.
func (s ColSet) Overlaps(other ColSet) bool {
	if s.low&other.low != 0 {
		return true
	}
	n := min(len(s.extra), len(other.extra))
	for i := 0; i < n; i++ {
		if s.extra[i]&other.extra[i] != 0 {
			return true
		}
	}
	return false
}

// Union returns a new ColSet containing all columns in s or other.
func (s ColSet) Union(other ColSet) ColSet {
	out := ColSet{low: s.low | other.low}
	n := max(len(s.extra), len(other.extra))
	if n == 0 {
		return out
	}
	out.extra = make([]uint64, n)
	for i := 0; i < n; i++ {
		var w uint64
		if i < len(s.extra) {
			w |= s.extra[i]
		}
		if i < len(other.extra) {
			w |= other.extra[i]
		}
		out.extra[i] = w
	}
	out.trim()
	return out
}

// UnionWith mutates s in place to include all columns in other.
func (s *ColSet) UnionWith(other ColSet) {
	s.low |= other.low
	if len(other.extra) == 0 {
		return
	}
	if len(other.extra) > len(s.extra) {
		grown := make([]uint64, len(other.extra))
		copy(grown, s.extra)
		s.extra = grown
	}
	for i, w := range other.extra {
		s.extra[i] |= w
	}
}

// Intersect returns a new ColSet containing columns present in both s and other.
func (s ColSet) Intersect(other ColSet) ColSet {
	out := ColSet{low: s.low & other.low}
	n := min(len(s.extra), len(other.extra))
	if n == 0 {
		return out
	}
	out.extra = make([]uint64, n)
	for i := 0; i < n; i++ {
		out.extra[i] = s.extra[i] & other.extra[i]
	}
	out.trim()
	return out
}

// Difference returns a new ColSet containing columns in s that are not in other.
func (s ColSet) Difference(other ColSet) ColSet {
	out := ColSet{low: s.low &^ other.low}
	if len(s.extra) == 0 {
		return out
	}
	out.extra = make([]uint64, len(s.extra))
	for i, w := range s.extra {
		if i < len(other.extra) {
			out.extra[i] = w &^ other.extra[i]
		} else {
			out.extra[i] = w
		}
	}
	out.trim()
	return out
}

// First returns the lowest ColumnID in s, or (0, false) if empty.
func (s ColSet) First() (ColumnID, bool) {
	if s.low != 0 {
		return ColumnID(bits.TrailingZeros64(s.low)), true
	}
	for i, w := range s.extra {
		if w != 0 {
			return ColumnID((i+1)*64 + bits.TrailingZeros64(w)), true
		}
	}
	return 0, false
}

// ForEach invokes fn for each ColumnID in ascending order. Returning false
// stops iteration early.
func (s ColSet) ForEach(fn func(ColumnID) bool) {
	for w := s.low; w != 0; w &= w - 1 {
		if !fn(ColumnID(bits.TrailingZeros64(w))) {
			return
		}
	}
	for i, word := range s.extra {
		base := ColumnID((i + 1) * 64)
		for w := word; w != 0; w &= w - 1 {
			if !fn(base + ColumnID(bits.TrailingZeros64(w))) {
				return
			}
		}
	}
}

// ToSlice returns all columns in ascending order.
func (s ColSet) ToSlice() []ColumnID {
	n := s.Len()
	if n == 0 {
		return nil
	}
	out := make([]ColumnID, 0, n)
	s.ForEach(func(c ColumnID) bool {
		out = append(out, c)
		return true
	})
	return out
}

// hash mixes s into an index hash state.
func (s ColSet) hash(h, salt uint64) uint64 {
	h = indexHashAdd(h, salt, s.low)
	trimmed := len(s.extra)
	for trimmed > 0 && s.extra[trimmed-1] == 0 {
		trimmed--
	}
	h = indexHashAdd(h, salt, uint64(trimmed))
	for i := 0; i < trimmed; i++ {
		h = indexHashAdd(h, salt, s.extra[i])
	}
	return h
}

func (s ColSet) String() string {
	if s.Empty() {
		return "{}"
	}
	var b strings.Builder
	b.WriteByte('{')
	first := true
	s.ForEach(func(c ColumnID) bool {
		if !first {
			b.WriteByte(',')
		}
		first = false
		fmt.Fprintf(&b, "c%d", c)
		return true
	})
	b.WriteByte('}')
	return b.String()
}

// RelMask is a compact 64-bit relation bitset used by DPhyp hypergraph
// enumeration. Relations are indexed 0..63.
type RelMask uint64

// SingletonRel returns the RelMask containing only relation idx.
func SingletonRel(idx int) RelMask {
	return RelMask(1) << uint(idx)
}

func (m RelMask) Contains(idx int) bool       { return m&(RelMask(1)<<uint(idx)) != 0 }
func (m RelMask) Add(idx int) RelMask         { return m | (RelMask(1) << uint(idx)) }
func (m RelMask) Remove(idx int) RelMask      { return m &^ (RelMask(1) << uint(idx)) }
func (m RelMask) Union(o RelMask) RelMask     { return m | o }
func (m RelMask) Intersect(o RelMask) RelMask { return m & o }
func (m RelMask) Diff(o RelMask) RelMask      { return m &^ o }
func (m RelMask) SubsetOf(o RelMask) bool     { return m&^o == 0 }
func (m RelMask) Overlaps(o RelMask) bool     { return m&o != 0 }
func (m RelMask) Empty() bool                 { return m == 0 }
func (m RelMask) Count() int                  { return bits.OnesCount64(uint64(m)) }
func (m RelMask) LowestBit() int              { return bits.TrailingZeros64(uint64(m)) }
func (m RelMask) HighestBit() int             { return 63 - bits.LeadingZeros64(uint64(m)) }

// LowestBitMask returns a RelMask containing only the lowest set bit of m.
func (m RelMask) LowestBitMask() RelMask { return m & (-m) }

// PrefixMask returns the bitmask of all relations with index <= idx (B_idx in DPhyp).
func PrefixMask(idx int) RelMask {
	if idx < 0 {
		return 0
	}
	if idx >= 63 {
		return ^RelMask(0)
	}
	return (RelMask(1) << uint(idx+1)) - 1
}

// ForEach invokes fn for each relation index in ascending order.
func (m RelMask) ForEach(fn func(int) bool) {
	for w := uint64(m); w != 0; w &= w - 1 {
		if !fn(bits.TrailingZeros64(w)) {
			return
		}
	}
}
