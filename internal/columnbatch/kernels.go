package columnbatch

import (
	"bytes"
	"math"
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

// CompareOp selects a comparison predicate for FilterInt64 and FilterFloat64.
type CompareOp uint8

const (
	OpEQ CompareOp = iota
	OpNE
	OpLT
	OpLE
	OpGT
	OpGE
)

const (
	hashSeedA uint64 = 0x9e3779b97f4a7c15
	hashSeedB uint64 = 0xbf58476d1ce4e5b9
	hashSeedC uint64 = 0x94d049bb133111eb
	hashNull  uint64 = 0x243f6a8885a308d3
)

// mixHash64 mixes val into prev using a deterministic ARX avalanche function
// that lowers identically on AVX2, NEON, and scalar paths.
func mixHash64(prev, val uint64) uint64 {
	x := prev ^ (val + hashSeedA + (prev << 6) + (prev >> 2))
	x ^= x >> 30
	x += hashSeedB
	x ^= x >> 27
	x += (x << 13) ^ hashSeedC
	x ^= x >> 31
	return x
}

// MixHash64 exposes the exact scalar hash mixer used by HashColumn64 so
// single-column fast paths produce identical hashes to multi-column / nullable
// HashColumn64 paths across batches and workers.
func MixHash64(prev, val uint64) uint64 {
	return mixHash64(prev, val)
}

// canonicalFloat64Bits normalizes -0.0 to +0.0 and all NaNs to a single
// canonical NaN bit pattern so equal float64 keys hash identically.
func canonicalFloat64Bits(v float64) uint64 {
	if v == 0 {
		return 0
	}
	if math.IsNaN(v) {
		return 0x7ff8000000000001
	}
	return math.Float64bits(v)
}

// FilterInt64 evaluates (col[row] <op> target) for TypeInt64 or TypeDecimal
// columns. If selIn is nil, all rows [0, col.Rows) are scanned; otherwise only
// rows listed in selIn are evaluated. NULL rows never match.
// Matching row indices are written into selOut[:0] and returned.
// selOut may alias selIn for in-place filtering.
func FilterInt64(op CompareOp, col *Column, target int64, selIn, selOut []uint16) []uint16 {
	if col == nil || col.Rows == 0 {
		return selOut[:0]
	}
	if selIn != nil {
		return col.filterInt64SelScalar(op, target, selIn, selOut)
	}
	return col.filterInt64Dense(op, target, selOut)
}

// FilterFloat64 evaluates (col[row] <op> target) for TypeFloat64 columns using
// IEEE 754 semantics (comparisons with NaN are false except OpNE). NULL rows
// never match. Matching row indices are written into selOut[:0] and returned.
// selOut may alias selIn for in-place filtering.
func FilterFloat64(op CompareOp, col *Column, target float64, selIn, selOut []uint16) []uint16 {
	if col == nil || col.Rows == 0 {
		return selOut[:0]
	}
	if selIn != nil {
		return col.filterFloat64SelScalar(op, target, selIn, selOut)
	}
	return col.filterFloat64Dense(op, target, selOut)
}

// MaxDictFilterEntries is the maximum dictionary cardinality supported by the
// stack-allocated [32]uint64 dictionary match bitset (32 * 64 = 2048).
const MaxDictFilterEntries = maxDictEntries

// compressOffsets8 and compressCount8 form a 4.25 KiB L1-resident lookup table
// mapping every 8-bit match mask to contiguous lane offsets (0..7) and popcount
// for branchless SIMD selection-vector compaction across any selectivity.
var (
	compressOffsets8 [256][8]uint16
	compressCount8   [256]uint8
)

func init() {
	for m := 0; m < 256; m++ {
		k := 0
		for b := 0; b < 8; b++ {
			if m&(1<<uint(b)) != 0 {
				compressOffsets8[m][k] = uint16(b)
				k++
			}
		}
		compressCount8[m] = uint8(k)
	}
}

// FilterDictCodes emits active non-NULL row indices whose DictCodes entry is
// set in matchBits. matchCount is the number of set bits in matchBits, and
// singleCode is the sole matching code when matchCount == 1.
// selOut may alias selIn for in-place filtering.
func FilterDictCodes(col *Column, matchBits *[32]uint64, matchCount int, singleCode uint32, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 || matchCount == 0 || !col.HasDict() || len(col.DictRefs) > MaxDictFilterEntries {
		return out
	}
	if selIn != nil && len(selIn) == 0 {
		return out
	}
	if matchCount == len(col.DictRefs) {
		return FilterNotNull(col, selIn, selOut)
	}
	// Fast paths for dense scans with 1, 2, 3-4, or contiguous-range matching
	// dictionary codes (SIMD on amd64/arm64, 8-wide LUT compaction otherwise).
	if selIn == nil {
		if matchCount == 1 {
			return col.filterDictCodeSingleDense(singleCode, selOut)
		}
		if matchCount <= 4 {
			var cs [4]uint32
			found := 0
			words := (len(col.DictRefs) + 63) >> 6
			for w := 0; w < words && found < matchCount; w++ {
				word := matchBits[w]
				for word != 0 {
					tz := uint32(bits.TrailingZeros64(word))
					cs[found] = uint32(w<<6) + tz
					found++
					word &= word - 1
				}
			}
			if found == 2 {
				return col.filterDictCodeDualDense(cs[0], cs[1], selOut)
			}
			if found == 3 {
				return col.filterDictCodeIn4Dense(cs[0], cs[1], cs[2], cs[2], selOut)
			}
			if found == 4 {
				return col.filterDictCodeIn4Dense(cs[0], cs[1], cs[2], cs[3], selOut)
			}
		} else {
			// Detect contiguous code range [lo, hi] for SIMD range compare.
			words := (len(col.DictRefs) + 63) >> 6
			lo, hi := -1, -1
			for w := 0; w < words; w++ {
				word := matchBits[w]
				if word == 0 {
					continue
				}
				if lo < 0 {
					lo = (w << 6) + bits.TrailingZeros64(word)
				}
				hi = (w << 6) + 63 - bits.LeadingZeros64(word)
			}
			if lo >= 0 && hi-lo+1 == matchCount {
				return col.filterDictCodeRangeDense(uint32(lo), uint32(hi), selOut)
			}
		}
	}

	if matchCount == 1 && len(col.DictRefs) > 64 {
		return col.filterDictCodeSingleSelected(singleCode, selIn, selOut)
	}
	return col.filterDictBitset(matchBits, selIn, selOut)
}

func (col *Column) filterDictCodeSingleSelected(singleCode uint32, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	codes := col.DictCodes[:col.Rows]
	nulls := col.Nulls
	if !col.hasNulls {
		for _, r := range selIn {
			if codes[r] == singleCode {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		if codes[r] == singleCode && (nulls[r>>6]>>(uint(r)&63))&1 == 0 {
			out = append(out, r)
		}
	}
	return out
}

func (col *Column) filterDictBitset(matchBits *[32]uint64, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	codes := col.DictCodes[:col.Rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Fast path: <= 64 dictionary entries fit in a single uint64 register.
	// Uses 8-wide unrolled branchless bitset-lookup + LUT compaction to avoid
	// branch mispredictions at any selectivity.
	if len(col.DictRefs) <= 64 {
		m0 := matchBits[0]
		if selIn == nil {
			rows := len(codes)
			var dst []uint16
			if cap(selOut) >= rows {
				dst = selOut[:rows]
			} else {
				dst = make([]uint16, rows)
			}
			n := 0
			i := 0
			for ; i+8 <= rows; i += 8 {
				cs := codes[i : i+8 : i+8]
				mask := uint8(
					((m0 >> (cs[0] & 63)) & 1) |
						(((m0 >> (cs[1] & 63)) & 1) << 1) |
						(((m0 >> (cs[2] & 63)) & 1) << 2) |
						(((m0 >> (cs[3] & 63)) & 1) << 3) |
						(((m0 >> (cs[4] & 63)) & 1) << 4) |
						(((m0 >> (cs[5] & 63)) & 1) << 5) |
						(((m0 >> (cs[6] & 63)) & 1) << 6) |
						(((m0 >> (cs[7] & 63)) & 1) << 7),
				)
				if hasNulls {
					mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
				}
				if mask != 0 {
					n = emitMask8U16(dst, n, uint16(i), mask)
				}
			}
			for ; i < rows; i++ {
				if (m0>>(codes[i]&63))&1 != 0 && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
					dst[n] = uint16(i)
					n++
				}
			}
			return dst[:n]
		}

		// Selection-vector branchless compaction (safe even when selOut aliases selIn
		// because r is loaded before writing dst[n] with n <= index).
		var dst []uint16
		if cap(selOut) >= len(selIn) {
			dst = selOut[:len(selIn)]
		} else {
			dst = make([]uint16, len(selIn))
		}
		n := 0
		if !hasNulls {
			for _, r := range selIn {
				c := codes[r]
				dst[n] = r
				n += int((m0 >> (c & 63)) & 1)
			}
			return dst[:n]
		}
		for _, r := range selIn {
			c := codes[r]
			notNull := ((^nulls[r>>6]) >> (uint(r) & 63)) & 1
			dst[n] = r
			n += int(((m0 >> (c & 63)) & notNull) & 1)
		}
		return dst[:n]
	}

	if selIn == nil {
		rows := len(codes)
		var dst []uint16
		if cap(selOut) >= rows {
			dst = selOut[:rows]
		} else {
			dst = make([]uint16, rows)
		}
		n := 0
		i := 0
		for ; i+8 <= rows; i += 8 {
			cs := codes[i : i+8 : i+8]
			c0, c1, c2, c3 := cs[0], cs[1], cs[2], cs[3]
			c4, c5, c6, c7 := cs[4], cs[5], cs[6], cs[7]
			mask := uint8(
				((matchBits[(c0>>6)&31] >> (c0 & 63)) & 1) |
					(((matchBits[(c1>>6)&31] >> (c1 & 63)) & 1) << 1) |
					(((matchBits[(c2>>6)&31] >> (c2 & 63)) & 1) << 2) |
					(((matchBits[(c3>>6)&31] >> (c3 & 63)) & 1) << 3) |
					(((matchBits[(c4>>6)&31] >> (c4 & 63)) & 1) << 4) |
					(((matchBits[(c5>>6)&31] >> (c5 & 63)) & 1) << 5) |
					(((matchBits[(c6>>6)&31] >> (c6 & 63)) & 1) << 6) |
					(((matchBits[(c7>>6)&31] >> (c7 & 63)) & 1) << 7),
			)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				n = emitMask8U16(dst, n, uint16(i), mask)
			}
		}
		for ; i < rows; i++ {
			c := codes[i]
			if (matchBits[(c>>6)&31]>>(c&63))&1 != 0 && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
				dst[n] = uint16(i)
				n++
			}
		}
		return dst[:n]
	}
	if !hasNulls {
		for _, r := range selIn {
			c := codes[r]
			if (matchBits[(c>>6)&31]>>(c&63))&1 != 0 {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		c := codes[r]
		if (matchBits[(c>>6)&31]>>(c&63))&1 != 0 && (nulls[r>>6]>>(uint(r)&63))&1 == 0 {
			out = append(out, r)
		}
	}
	return out
}

// FilterBytesEQ evaluates (col[row] == target) for TypeBytes columns.
// Uses dictionary-level predicate evaluation when col.HasDict(), and packed-ref
// length rejection otherwise. NULL rows never match.
func FilterBytesEQ(col *Column, target []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if selIn != nil && len(selIn) == 0 {
		return out
	}
	tLen := uint64(len(target))
	arena := col.Arena

	if col.HasDict() && len(col.DictRefs) <= MaxDictFilterEntries &&
		(len(col.DictRefs) == 1 || selIn == nil || len(col.DictRefs) <= len(selIn)) {
		var matchBits [32]uint64
		matchCount := 0
		var singleCode uint32
		for d, ref := range col.DictRefs {
			if ref&refLenMask != tLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(tLen)], target) {
				matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
				singleCode = uint32(d)
			}
		}
		return FilterDictCodes(col, &matchBits, matchCount, singleCode, selIn, selOut)
	}

	return col.filterRefsEQ(target, selIn, selOut)
}

func (col *Column) filterRefsEQ(target []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	tLen := uint64(len(target))
	arena := col.Arena
	refs := col.Refs[:col.Rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	if selIn == nil {
		if !hasNulls {
			for i, ref := range refs {
				if ref&refLenMask != tLen {
					continue
				}
				off := int(ref >> refOffBits)
				if bytes.Equal(arena[off:off+int(tLen)], target) {
					out = append(out, uint16(i))
				}
			}
			return out
		}
		for i, ref := range refs {
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				continue
			}
			if ref&refLenMask != tLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(tLen)], target) {
				out = append(out, uint16(i))
			}
		}
		return out
	}

	if !hasNulls {
		for _, r := range selIn {
			ref := refs[r]
			if ref&refLenMask != tLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(tLen)], target) {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		ref := refs[r]
		if ref&refLenMask != tLen {
			continue
		}
		off := int(ref >> refOffBits)
		if bytes.Equal(arena[off:off+int(tLen)], target) {
			out = append(out, r)
		}
	}
	return out
}

// FilterBytesPrefix evaluates bytes.HasPrefix(col[row], prefix) for TypeBytes
// columns. Uses dictionary-level evaluation when col.HasDict(). NULL rows never match.
func FilterBytesPrefix(col *Column, prefix []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if selIn != nil && len(selIn) == 0 {
		return out
	}
	pLen := uint64(len(prefix))
	arena := col.Arena

	if col.HasDict() && len(col.DictRefs) <= MaxDictFilterEntries &&
		(len(col.DictRefs) == 1 || selIn == nil || len(col.DictRefs) <= len(selIn)) {
		var matchBits [32]uint64
		matchCount := 0
		var singleCode uint32
		for d, ref := range col.DictRefs {
			if ref&refLenMask < pLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(pLen)], prefix) {
				matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
				singleCode = uint32(d)
			}
		}
		return FilterDictCodes(col, &matchBits, matchCount, singleCode, selIn, selOut)
	}

	return col.filterRefsPrefix(prefix, selIn, selOut)
}

func (col *Column) filterRefsPrefix(prefix []byte, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	pLen := uint64(len(prefix))
	arena := col.Arena
	refs := col.Refs[:col.Rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	if selIn == nil {
		if !hasNulls {
			for i, ref := range refs {
				if ref&refLenMask < pLen {
					continue
				}
				off := int(ref >> refOffBits)
				if bytes.Equal(arena[off:off+int(pLen)], prefix) {
					out = append(out, uint16(i))
				}
			}
			return out
		}
		for i, ref := range refs {
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				continue
			}
			if ref&refLenMask < pLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(pLen)], prefix) {
				out = append(out, uint16(i))
			}
		}
		return out
	}

	if !hasNulls {
		for _, r := range selIn {
			ref := refs[r]
			if ref&refLenMask < pLen {
				continue
			}
			off := int(ref >> refOffBits)
			if bytes.Equal(arena[off:off+int(pLen)], prefix) {
				out = append(out, r)
			}
		}
		return out
	}
	for _, r := range selIn {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		ref := refs[r]
		if ref&refLenMask < pLen {
			continue
		}
		off := int(ref >> refOffBits)
		if bytes.Equal(arena[off:off+int(pLen)], prefix) {
			out = append(out, r)
		}
	}
	return out
}

// FilterIsNull selects all NULL rows using word-at-a-time SIMD/LUT bitset
// extraction when selIn is nil.
func FilterIsNull(col *Column, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 || !col.hasNulls {
		return out
	}
	return col.filterNulls(selIn, selOut, false)
}

// FilterNotNull selects all non-NULL rows using word-at-a-time SIMD/LUT bitset
// extraction when selIn is nil.
func FilterNotNull(col *Column, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if !col.hasNulls {
		if selIn == nil {
			return fillSeqUint16(col.Rows, selOut)
		}
		out = append(out, selIn...)
		return out
	}

	return col.filterNulls(selIn, selOut, true)
}

func (col *Column) filterNulls(selIn, selOut []uint16, invert bool) []uint16 {
	nulls := col.Nulls
	if selIn == nil {
		return filterBitsetDense(nulls, col.Rows, invert, selOut)
	}
	out := selOut[:0]
	for _, r := range selIn {
		isNull := (nulls[r>>6]>>(uint(r)&63))&1 != 0
		if isNull != invert {
			out = append(out, r)
		}
	}
	return out
}

// SumInt64 computes the overflow-checked sum of non-null int64 values (for
// TypeInt64 or TypeDecimal). If overflow is true, sum is unspecified and count
// is the count of non-null rows processed up to detection (or total non-null).
func SumInt64(col *Column, sel []uint16) (sum int64, count int64, overflow bool) {
	if col == nil || col.Rows == 0 {
		return 0, 0, false
	}
	if sel != nil {
		return col.sumInt64SelScalar(sel)
	}
	return col.sumInt64Dense()
}

// MinMaxInt64 computes the minimum and maximum of non-null int64 values (for
// TypeInt64 or TypeDecimal). Returns (0, 0, 0) if no non-null rows exist.
func MinMaxInt64(col *Column, sel []uint16) (minVal, maxVal int64, count int64) {
	if col == nil || col.Rows == 0 {
		return 0, 0, 0
	}
	if sel != nil {
		return col.minMaxInt64SelScalar(sel)
	}
	return col.minMaxInt64Dense()
}

// SumFloat64 computes the sum and non-null count of a TypeFloat64 column.
func SumFloat64(col *Column, sel []uint16) (sum float64, count int64) {
	if col == nil || col.Rows == 0 {
		return 0, 0
	}
	if sel != nil {
		return col.sumFloat64SelScalar(sel)
	}
	return col.sumFloat64Dense()
}

// CountNonNull returns the number of non-null rows in col (restricted to sel if
// sel is non-nil).
func CountNonNull(col *Column, sel []uint16) int64 {
	if col == nil || col.Rows == 0 {
		return 0
	}
	if sel == nil {
		if !col.hasNulls {
			return int64(col.Rows)
		}
		return int64(col.Rows - col.NullCount())
	}
	if !col.hasNulls {
		return int64(len(sel))
	}
	return col.countNonNullSelected(sel)
}

func (col *Column) countNonNullSelected(sel []uint16) int64 {
	nulls := col.Nulls
	var count int64
	for _, r := range sel {
		if (nulls[r>>6]>>(uint(r)&63))&1 == 0 {
			count++
		}
	}
	return count
}

// HashColumn64 mixes per-row hashes of col into hashesOut for vectorized hash
// join and GROUP BY.
//
// If len(hashesOut) < activeRows, hashesOut is grown to activeRows with newly
// added entries zero-initialized before mixing; if len(hashesOut) >= activeRows,
// it is resliced to activeRows and mixed in-place (enabling multi-column
// composite key hashing by calling HashColumn64 sequentially per key column).
func HashColumn64(col *Column, sel []uint16, hashesOut []uint64) []uint64 {
	if col == nil {
		return hashesOut[:0]
	}
	n := col.Rows
	if sel != nil {
		n = len(sel)
	}
	if n == 0 {
		return hashesOut[:0]
	}
	if len(hashesOut) < n {
		oldLen := len(hashesOut)
		if cap(hashesOut) >= n {
			hashesOut = hashesOut[:n]
			clear(hashesOut[oldLen:])
		} else {
			next := make([]uint64, n)
			copy(next, hashesOut)
			hashesOut = next
		}
	} else {
		hashesOut = hashesOut[:n]
	}

	return col.mixHashes(sel, hashesOut)
}

func (col *Column) mixHashes(sel []uint16, hashesOut []uint64) []uint64 {
	n := len(hashesOut)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	switch col.Type {
	case TypeInt64, TypeDecimal:
		if sel == nil && !hasNulls {
			hashInt64DenseSIMD(col.I64[:n], hashesOut)
			return hashesOut
		}
		vals := col.I64
		if sel == nil {
			for i := 0; i < n; i++ {
				if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					hashesOut[i] = mixHash64(hashesOut[i], hashNull)
				} else {
					hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
				}
			}
			return hashesOut
		}
		if !hasNulls {
			for i, r := range sel {
				hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[r]))
			}
			return hashesOut
		}
		for i, r := range sel {
			if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				hashesOut[i] = mixHash64(hashesOut[i], hashNull)
			} else {
				hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[r]))
			}
		}
		return hashesOut

	case TypeFloat64:
		vals := col.F64
		if sel == nil {
			if !hasNulls {
				for i := 0; i < n; i++ {
					hashesOut[i] = mixHash64(hashesOut[i], canonicalFloat64Bits(vals[i]))
				}
				return hashesOut
			}
			for i := 0; i < n; i++ {
				if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					hashesOut[i] = mixHash64(hashesOut[i], hashNull)
				} else {
					hashesOut[i] = mixHash64(hashesOut[i], canonicalFloat64Bits(vals[i]))
				}
			}
			return hashesOut
		}
		for i, r := range sel {
			if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				hashesOut[i] = mixHash64(hashesOut[i], hashNull)
			} else {
				hashesOut[i] = mixHash64(hashesOut[i], canonicalFloat64Bits(vals[r]))
			}
		}
		return hashesOut

	case TypeBool:
		bwords := col.Bools
		if sel == nil {
			for i := 0; i < n; i++ {
				if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					hashesOut[i] = mixHash64(hashesOut[i], hashNull)
				} else {
					v := (bwords[i>>6] >> (uint(i) & 63)) & 1
					hashesOut[i] = mixHash64(hashesOut[i], v+1)
				}
			}
			return hashesOut
		}
		for i, r := range sel {
			if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				hashesOut[i] = mixHash64(hashesOut[i], hashNull)
			} else {
				v := (bwords[r>>6] >> (uint(r) & 63)) & 1
				hashesOut[i] = mixHash64(hashesOut[i], v+1)
			}
		}
		return hashesOut

	case TypeBytes:
		arena := col.Arena
		if col.HasDict() && len(col.DictRefs) <= 512 {
			var dictHashes [512]uint64
			for d, ref := range col.DictRefs {
				off, length := UnpackRef(ref)
				dictHashes[d] = xxhash.Sum64(arena[off : off+length])
			}
			codes := col.DictCodes
			if sel == nil {
				if !hasNulls {
					for i := 0; i < n; i++ {
						hashesOut[i] = mixHash64(hashesOut[i], dictHashes[codes[i]])
					}
					return hashesOut
				}
				for i := 0; i < n; i++ {
					if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
						hashesOut[i] = mixHash64(hashesOut[i], hashNull)
					} else {
						hashesOut[i] = mixHash64(hashesOut[i], dictHashes[codes[i]])
					}
				}
				return hashesOut
			}
			if !hasNulls {
				for i, r := range sel {
					hashesOut[i] = mixHash64(hashesOut[i], dictHashes[codes[r]])
				}
				return hashesOut
			}
			for i, r := range sel {
				if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
					hashesOut[i] = mixHash64(hashesOut[i], hashNull)
				} else {
					hashesOut[i] = mixHash64(hashesOut[i], dictHashes[codes[r]])
				}
			}
			return hashesOut
		}
		refs := col.Refs
		if sel == nil {
			for i := 0; i < n; i++ {
				if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					hashesOut[i] = mixHash64(hashesOut[i], hashNull)
				} else {
					off, length := UnpackRef(refs[i])
					hashesOut[i] = mixHash64(hashesOut[i], xxhash.Sum64(arena[off:off+length]))
				}
			}
			return hashesOut
		}
		for i, r := range sel {
			if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				hashesOut[i] = mixHash64(hashesOut[i], hashNull)
			} else {
				off, length := UnpackRef(refs[r])
				hashesOut[i] = mixHash64(hashesOut[i], xxhash.Sum64(arena[off:off+length]))
			}
		}
		return hashesOut

	case TypeDynamic:
		kinds := col.Kinds
		words := col.Words
		arena := col.Arena
		if sel == nil {
			for i := 0; i < n; i++ {
				hashesOut[i] = hashDynamicRow(hashesOut[i], i, hasNulls, nulls, kinds, words, arena)
			}
			return hashesOut
		}
		for i, r := range sel {
			hashesOut[i] = hashDynamicRow(hashesOut[i], int(r), hasNulls, nulls, kinds, words, arena)
		}
		return hashesOut
	}

	return hashesOut
}

func hashDynamicRow(prev uint64, row int, hasNulls bool, nulls []uint64, kinds []uint8, words []uint64, arena []byte) uint64 {
	if hasNulls && (nulls[row>>6]>>(uint(row)&63))&1 != 0 {
		return mixHash64(prev, hashNull)
	}
	k := DynamicKind(kinds[row])
	if k == DynNull {
		return mixHash64(prev, hashNull)
	}
	h := mixHash64(prev, uint64(k))
	switch k {
	case DynBool, DynInt64:
		return mixHash64(h, words[row])
	case DynFloat64:
		return mixHash64(h, canonicalFloat64Bits(math.Float64frombits(words[row])))
	case DynBytes, DynJSON:
		off, length := UnpackRef(words[row])
		return mixHash64(h, xxhash.Sum64(arena[off:off+length]))
	default:
		return mixHash64(h, words[row])
	}
}
