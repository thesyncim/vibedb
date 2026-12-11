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
		return filterInt64SelScalar(op, col, target, selIn, selOut)
	}
	return filterInt64Dense(op, col, target, selOut)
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
		return filterFloat64SelScalar(op, col, target, selIn, selOut)
	}
	return filterFloat64Dense(op, col, target, selOut)
}

// MaxDictFilterEntries is the maximum dictionary cardinality supported by the
// stack-allocated [32]uint64 dictionary match bitset (32 * 64 = 2048).
const MaxDictFilterEntries = maxDictEntries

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
	codes := col.DictCodes[:col.Rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Fast path: <= 64 dictionary entries fit in a single uint64 register.
	// Uses branchless compaction to avoid branch mispredictions at any selectivity.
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
			if !hasNulls {
				for i, c := range codes {
					dst[n] = uint16(i)
					n += int((m0 >> (c & 63)) & 1)
				}
				return dst[:n]
			}
			fullWords := rows >> 6
			for w := 0; w < fullWords; w++ {
				nw := nulls[w]
				base := w << 6
				cs := codes[base : base+64 : base+64]
				if nw == 0 {
					for k, c := range cs {
						dst[n] = uint16(base + k)
						n += int((m0 >> (c & 63)) & 1)
					}
					continue
				}
				valid := ^nw
				for k, c := range cs {
					dst[n] = uint16(base + k)
					n += int(((m0 >> (c & 63)) & (valid >> uint(k))) & 1)
				}
			}
			if rem := rows & 63; rem != 0 {
				valid := ^nulls[fullWords]
				base := fullWords << 6
				for k := 0; k < rem; k++ {
					c := codes[base+k]
					dst[n] = uint16(base + k)
					n += int(((m0 >> (c & 63)) & (valid >> uint(k))) & 1)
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

	if matchCount == 1 {
		if selIn == nil {
			if !hasNulls {
				for i, c := range codes {
					if c == singleCode {
						out = append(out, uint16(i))
					}
				}
				return out
			}
			for i, c := range codes {
				if c == singleCode && (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
					out = append(out, uint16(i))
				}
			}
			return out
		}
		if !hasNulls {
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

	if selIn == nil {
		if !hasNulls {
			for i, c := range codes {
				if (matchBits[(c>>6)&31]>>(c&63))&1 != 0 {
					out = append(out, uint16(i))
				}
			}
			return out
		}
		for i, c := range codes {
			if (matchBits[(c>>6)&31]>>(c&63))&1 != 0 && (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				out = append(out, uint16(i))
			}
		}
		return out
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

// FilterIsNull selects all NULL rows using word-at-a-time bitset extraction
// when selIn is nil.
func FilterIsNull(col *Column, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 || !col.hasNulls {
		return out
	}
	nulls := col.Nulls
	if selIn == nil {
		fullWords := col.Rows >> 6
		for w := 0; w < fullWords; w++ {
			word := nulls[w]
			base := uint16(w << 6)
			for word != 0 {
				tz := uint16(bits.TrailingZeros64(word))
				out = append(out, base+tz)
				word &= word - 1
			}
		}
		if rem := col.Rows & 63; rem != 0 {
			mask := (uint64(1) << uint(rem)) - 1
			word := nulls[fullWords] & mask
			base := uint16(fullWords << 6)
			for word != 0 {
				tz := uint16(bits.TrailingZeros64(word))
				out = append(out, base+tz)
				word &= word - 1
			}
		}
		return out
	}

	for _, r := range selIn {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			out = append(out, r)
		}
	}
	return out
}

// FilterNotNull selects all non-NULL rows using word-at-a-time bitset
// extraction when selIn is nil.
func FilterNotNull(col *Column, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	if col == nil || col.Rows == 0 {
		return out
	}
	if !col.hasNulls {
		if selIn == nil {
			n := col.Rows
			if cap(out) < n {
				out = make([]uint16, n)
			} else {
				out = out[:n]
			}
			for i := 0; i < n; i++ {
				out[i] = uint16(i)
			}
			return out
		}
		out = append(out, selIn...)
		return out
	}

	nulls := col.Nulls
	if selIn == nil {
		fullWords := col.Rows >> 6
		for w := 0; w < fullWords; w++ {
			valid := ^nulls[w]
			base := uint16(w << 6)
			if valid == ^uint64(0) {
				start := len(out)
				if cap(out) < start+64 {
					next := make([]uint16, start+64, (start+64)*2)
					copy(next, out)
					out = next
				} else {
					out = out[:start+64]
				}
				dst := out[start : start+64]
				for k := uint16(0); k < 64; k++ {
					dst[k] = base + k
				}
				continue
			}
			for valid != 0 {
				tz := uint16(bits.TrailingZeros64(valid))
				out = append(out, base+tz)
				valid &= valid - 1
			}
		}
		if rem := col.Rows & 63; rem != 0 {
			mask := (uint64(1) << uint(rem)) - 1
			valid := (^nulls[fullWords]) & mask
			base := uint16(fullWords << 6)
			for valid != 0 {
				tz := uint16(bits.TrailingZeros64(valid))
				out = append(out, base+tz)
				valid &= valid - 1
			}
		}
		return out
	}

	for _, r := range selIn {
		if (nulls[r>>6]>>(uint(r)&63))&1 == 0 {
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
		return sumInt64SelScalar(col, sel)
	}
	return sumInt64Dense(col)
}

// MinMaxInt64 computes the minimum and maximum of non-null int64 values (for
// TypeInt64 or TypeDecimal). Returns (0, 0, 0) if no non-null rows exist.
func MinMaxInt64(col *Column, sel []uint16) (minVal, maxVal int64, count int64) {
	if col == nil || col.Rows == 0 {
		return 0, 0, 0
	}
	if sel != nil {
		return minMaxInt64SelScalar(col, sel)
	}
	return minMaxInt64Dense(col)
}

// SumFloat64 computes the sum and non-null count of a TypeFloat64 column.
func SumFloat64(col *Column, sel []uint16) (sum float64, count int64) {
	if col == nil || col.Rows == 0 {
		return 0, 0
	}
	if sel != nil {
		return sumFloat64SelScalar(col, sel)
	}
	return sumFloat64Dense(col)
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
		if col.HasDict() && len(col.DictRefs) <= 256 {
			var dictHashes [256]uint64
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
		hashDynRow := func(prev uint64, row int) uint64 {
			if hasNulls && (nulls[row>>6]>>(uint(row)&63))&1 != 0 {
				return mixHash64(prev, hashNull)
			}
			k := DynamicKind(kinds[row])
			h := mixHash64(prev, uint64(k))
			switch k {
			case DynNull:
				return mixHash64(prev, hashNull)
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
		if sel == nil {
			for i := 0; i < n; i++ {
				hashesOut[i] = hashDynRow(hashesOut[i], i)
			}
			return hashesOut
		}
		for i, r := range sel {
			hashesOut[i] = hashDynRow(hashesOut[i], int(r))
		}
		return hashesOut
	}

	return hashesOut
}
