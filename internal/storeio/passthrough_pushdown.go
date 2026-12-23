package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// DecodeStructuralColumnInto copies the already-validated StructuralColumn view
// directly into caller-owned dst with zero heap allocations. Fails with
// ErrRawStreamInvalid if r is not a RawStreamStructural stream.
func (r *RawStreamView) DecodeStructuralColumnInto(dst *StructuralColumn) error {
	if r == nil || dst == nil || r.kind != RawStreamStructural {
		return ErrRawStreamInvalid
	}
	*dst = r.st
	return nil
}

// CountIntRange counts rows with int64 value in [lo, hi] directly over the
// compressed stream (FOR, Delta, DeltaPack, PrefixInt, RankAffine) with zero
// decompression buffers and zero heap allocations. Skips entire FOR or affine
// columns in O(1) when header bounds prove zero or full overlap.
func (r *RawStreamView) CountIntRange(lo, hi int64) (int, error) {
	if r == nil || !r.IsIntStream() {
		return 0, ErrRawStreamInvalid
	}
	if r.rows == 0 || lo > hi {
		return 0, nil
	}
	switch r.kind {
	case RawStreamFOR:
		return r.countFORRange(lo, hi), nil
	case RawStreamPrefixInt:
		switch {
		case r.view.data[0]&2 != 0:
			if len(r.view.data) != 18 {
				return 0, ErrRawStreamInvalid
			}
			base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
			step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
			return countAffineRange(base, step, r.rows, lo, hi), nil
		case r.view.data[0]&4 != 0:
			return countPackedDeltaRange(r.view.data, r.rows, 2, lo, hi)
		default:
			return countVarintDeltaRange(r.view.data, r.rows, 2, lo, hi)
		}
	case RawStreamRankAffine:
		if len(r.view.data) != 18 {
			return 0, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		return countAffineRange(base, step, r.rows, lo, hi), nil
	case RawStreamDelta:
		return countVarintDeltaRange(r.view.data, r.rows, 0, lo, hi)
	case RawStreamDeltaPack:
		return countPackedDeltaRange(r.view.data, r.rows, 0, lo, hi)
	default:
		return 0, ErrRawStreamInvalid
	}
}

// FilterIntRangeInto appends ascending row indices whose int64 value lies in
// [lo, hi] directly into dst[:0], reusing dst capacity (zero allocs warm).
func (r *RawStreamView) FilterIntRangeInto(dst []uint32, lo, hi int64) ([]uint32, error) {
	if r == nil || !r.IsIntStream() {
		return dst[:0], ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 || lo > hi {
		return dst, nil
	}
	switch r.kind {
	case RawStreamFOR:
		return r.filterFORRangeInto(dst, lo, hi), nil
	case RawStreamPrefixInt:
		switch {
		case r.view.data[0]&2 != 0:
			if len(r.view.data) != 18 {
				return dst, ErrRawStreamInvalid
			}
			base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
			step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
			return filterAffineRangeInto(dst, base, step, r.rows, lo, hi), nil
		case r.view.data[0]&4 != 0:
			return filterPackedDeltaRangeInto(dst, r.view.data, r.rows, 2, lo, hi)
		default:
			return filterVarintDeltaRangeInto(dst, r.view.data, r.rows, 2, lo, hi)
		}
	case RawStreamRankAffine:
		if len(r.view.data) != 18 {
			return dst, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		return filterAffineRangeInto(dst, base, step, r.rows, lo, hi), nil
	case RawStreamDelta:
		return filterVarintDeltaRangeInto(dst, r.view.data, r.rows, 0, lo, hi)
	case RawStreamDeltaPack:
		return filterPackedDeltaRangeInto(dst, r.view.data, r.rows, 0, lo, hi)
	default:
		return dst, ErrRawStreamInvalid
	}
}

func (r *RawStreamView) forDeltaBounds(lo, hi int64) (loU, hiU uint64, all, none bool) {
	base := int64(binary.LittleEndian.Uint64(r.view.data))
	if hi < base {
		return 0, 0, false, true
	}
	w := r.view.width
	maxDelta := uint64(0)
	if w > 0 {
		maxDelta = (uint64(1) << w) - 1
	}
	if lo > base {
		loU = uint64(lo) - uint64(base)
		if loU > maxDelta {
			return 0, 0, false, true
		}
	}
	hiU = uint64(hi) - uint64(base)
	if hiU >= maxDelta {
		hiU = maxDelta
		if loU == 0 {
			return 0, hiU, true, false
		}
	}
	if w == 0 {
		return 0, 0, true, false
	}
	return loU, hiU, false, false
}

func (r *RawStreamView) countFORRange(lo, hi int64) int {
	loU, hiU, all, none := r.forDeltaBounds(lo, hi)
	if none {
		return 0
	}
	if all {
		return r.rows
	}
	w := r.view.width
	data := r.view.data[8:]
	switch w {
	case 7:
		if loU == hiU {
			return countCompactPacked7EqualImpl(data, r.rows, loU)
		}
		return countCompactPacked7BetweenImpl(data, r.rows, loU, hiU+1)
	case 8:
		if loU == hiU {
			return countCompactPacked8EqualImpl(data, r.rows, loU)
		}
		return countCompactPacked8BetweenImpl(data, r.rows, loU, hiU+1)
	case 10:
		if loU == hiU {
			return countCompactPacked10EqualImpl(data, r.rows, loU)
		}
		return countCompactPacked10BetweenImpl(data, r.rows, loU, hiU+1)
	case 16:
		if loU == hiU {
			return countCompactPacked16EqualImpl(data, r.rows, loU)
		}
		return countCompactPacked16BetweenImpl(data, r.rows, loU, hiU+1)
	case 32:
		return countStructuralRangeU32Impl(data, r.rows, uint32(loU), uint32(hiU))
	}
	span := hiU - loU
	matched := 0
	var buf [compactStreamRestart]int64
	for start := 0; start < r.rows; start += compactStreamRestart {
		n := min(compactStreamRestart, r.rows-start)
		at := (start / 8) * int(w)
		bn := columnbatch.PackedByteLen(n, int(w))
		columnbatch.UnpackFORInt64(buf[:n], data[at:at+bn], 0, int(w))
		for i := range n {
			if uint64(buf[i])-loU <= span {
				matched++
			}
		}
	}
	return matched
}

func (r *RawStreamView) filterFORRangeInto(dst []uint32, lo, hi int64) []uint32 {
	loU, hiU, all, none := r.forDeltaBounds(lo, hi)
	if none {
		return dst
	}
	if all {
		return appendAllRows(dst, r.rows)
	}
	span := hiU - loU
	w := r.view.width
	data := r.view.data[8:]
	switch w {
	case 8:
		lo8, span8 := byte(loU), byte(span)
		for i := range r.rows {
			if data[i]-lo8 <= span8 {
				dst = append(dst, uint32(i))
			}
		}
		return dst
	case 16:
		lo16, span16 := uint16(loU), uint16(span)
		for i := range r.rows {
			if binary.LittleEndian.Uint16(data[i*2:])-lo16 <= span16 {
				dst = append(dst, uint32(i))
			}
		}
		return dst
	case 32:
		lo32, span32 := uint32(loU), uint32(span)
		for i := range r.rows {
			if binary.LittleEndian.Uint32(data[i*4:])-lo32 <= span32 {
				dst = append(dst, uint32(i))
			}
		}
		return dst
	}
	var buf [compactStreamRestart]int64
	for start := 0; start < r.rows; start += compactStreamRestart {
		n := min(compactStreamRestart, r.rows-start)
		at := (start / 8) * int(w)
		bn := columnbatch.PackedByteLen(n, int(w))
		columnbatch.UnpackFORInt64(buf[:n], data[at:at+bn], 0, int(w))
		for i := range n {
			if uint64(buf[i])-loU <= span {
				dst = append(dst, uint32(start+i))
			}
		}
	}
	return dst
}

func appendAllRows(dst []uint32, rows int) []uint32 {
	if cap(dst) < rows {
		dst = make([]uint32, rows)
	} else {
		dst = dst[:rows]
	}
	for i := range dst {
		dst[i] = uint32(i)
	}
	return dst
}

func mulAddI64Overflow(base, step int64, i int) (int64, bool) {
	if i == 0 {
		return base, false
	}
	neg := step < 0
	absStep := uint64(step)
	if neg {
		absStep = 0 - absStep
	}
	hi, lo := bits.Mul64(absStep, uint64(i))
	if hi != 0 {
		return 0, true
	}
	if neg {
		if lo > uint64(base)-(uint64(1)<<63) {
			return 0, true
		}
		return base - int64(lo), false
	}
	if lo > uint64(math.MaxInt64)-uint64(base) {
		return 0, true
	}
	return base + int64(lo), false
}

// affineRangeBounds returns the exact closed interval [iLo, iHi] of indices
// in [0, rows-1] satisfying lo <= base + step*i <= hi when no int64 overflow
// occurs. overflow=true tells callers to fall back to the wrapping scan.
func affineRangeBounds(base, step int64, rows int, lo, hi int64) (iLo, iHi int, nonEmpty, overflow bool) {
	if rows <= 0 || lo > hi {
		return 0, 0, false, false
	}
	if step == 0 {
		if lo <= base && base <= hi {
			return 0, rows - 1, true, false
		}
		return 0, 0, false, false
	}
	last, ov := mulAddI64Overflow(base, step, rows-1)
	if ov {
		return 0, 0, false, true
	}
	if step > 0 {
		if hi < base || lo > last {
			return 0, 0, false, false
		}
		uStep := uint64(step)
		if lo <= base {
			iLo = 0
		} else {
			diff := uint64(lo) - uint64(base)
			iLo = int((diff-1)/uStep + 1)
		}
		if hi >= last {
			iHi = rows - 1
		} else {
			diff := uint64(hi) - uint64(base)
			iHi = int(diff / uStep)
		}
		return iLo, iHi, iLo <= iHi, false
	}
	// step < 0: sequence strictly decreases from base down to last.
	if hi < last || lo > base {
		return 0, 0, false, false
	}
	absStep := 0 - uint64(step)
	if hi >= base {
		iLo = 0
	} else {
		diff := uint64(base) - uint64(hi)
		iLo = int((diff-1)/absStep + 1)
	}
	if lo <= last {
		iHi = rows - 1
	} else {
		diff := uint64(base) - uint64(lo)
		iHi = int(diff / absStep)
	}
	return iLo, iHi, iLo <= iHi, false
}

func countAffineRange(base, step int64, rows int, lo, hi int64) int {
	iLo, iHi, nonEmpty, ov := affineRangeBounds(base, step, rows, lo, hi)
	if !ov {
		if !nonEmpty {
			return 0
		}
		return iHi - iLo + 1
	}
	span := uint64(hi) - uint64(lo)
	matched := 0
	for i := range rows {
		v := base + step*int64(i)
		if uint64(v)-uint64(lo) <= span {
			matched++
		}
	}
	return matched
}

func filterAffineRangeInto(dst []uint32, base, step int64, rows int, lo, hi int64) []uint32 {
	iLo, iHi, nonEmpty, ov := affineRangeBounds(base, step, rows, lo, hi)
	if !ov {
		if !nonEmpty {
			return dst
		}
		n := iHi - iLo + 1
		if cap(dst) < n {
			dst = make([]uint32, n)
		} else {
			dst = dst[:n]
		}
		for k := range n {
			dst[k] = uint32(iLo + k)
		}
		return dst
	}
	span := uint64(hi) - uint64(lo)
	for i := range rows {
		v := base + step*int64(i)
		if uint64(v)-uint64(lo) <= span {
			dst = append(dst, uint32(i))
		}
	}
	return dst
}

func countVarintDeltaRange(data []byte, count, prefix int, lo, hi int64) (int, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	matched := 0
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok {
			return 0, ErrRawStreamInvalid
		}
		stop := min(compactStreamRestart, count-start)
		for i := range stop {
			if i != 0 {
				u, n, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return 0, ErrRawStreamInvalid
				}
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if uint64(value)-loU <= span {
				matched++
			}
		}
	}
	return matched, nil
}

func filterVarintDeltaRangeInto(dst []uint32, data []byte, count, prefix int, lo, hi int64) ([]uint32, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok {
			return dst[:0], ErrRawStreamInvalid
		}
		stop := min(compactStreamRestart, count-start)
		for i := range stop {
			if i != 0 {
				u, n, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return dst[:0], ErrRawStreamInvalid
				}
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if uint64(value)-loU <= span {
				dst = append(dst, uint32(start+i))
			}
		}
	}
	return dst, nil
}

func countPackedDeltaRange(data []byte, count, prefix int, lo, hi int64) (int, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	var steps [compactStreamRestart]int64
	matched := 0
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok || cursor >= len(data) {
			return 0, ErrRawStreamInvalid
		}
		width := int(data[cursor])
		cursor++
		stop := min(compactStreamRestart, count-start)
		n := columnbatch.PackedByteLen(stop-1, width)
		if width > 64 || n > len(data)-cursor {
			return 0, ErrRawStreamInvalid
		}
		steps[0] = 0
		columnbatch.UnpackFORInt64(steps[1:stop], data[cursor:cursor+n], 0, width)
		for i := range stop {
			step := steps[i]
			value += int64(uint64(step)>>1) ^ -(step & 1)
			if uint64(value)-loU <= span {
				matched++
			}
		}
	}
	return matched, nil
}

func filterPackedDeltaRangeInto(dst []uint32, data []byte, count, prefix int, lo, hi int64) ([]uint32, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	var steps [compactStreamRestart]int64
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok || cursor >= len(data) {
			return dst[:0], ErrRawStreamInvalid
		}
		width := int(data[cursor])
		cursor++
		stop := min(compactStreamRestart, count-start)
		n := columnbatch.PackedByteLen(stop-1, width)
		if width > 64 || n > len(data)-cursor {
			return dst[:0], ErrRawStreamInvalid
		}
		steps[0] = 0
		columnbatch.UnpackFORInt64(steps[1:stop], data[cursor:cursor+n], 0, width)
		for i := range stop {
			step := steps[i]
			value += int64(uint64(step)>>1) ^ -(step & 1)
			if uint64(value)-loU <= span {
				dst = append(dst, uint32(start+i))
			}
		}
	}
	return dst, nil
}

// clampTimestampUnitBoundsSafe converts signed nanosecond bounds into unsigned
// delta bounds relative to c.tsBase without int64 overflow even for
// math.MinInt64 / math.MaxInt64 or negative/pre-1970 query endpoints.
func clampTimestampUnitBoundsSafe(c *StructuralColumn, lo, hi int64, loIncl, hiIncl bool) (uint64, uint64, bool) {
	scale := uint64(c.tsScale)
	if !loIncl {
		if lo == math.MaxInt64 {
			return 0, 0, false
		}
		lo++
	}
	if !hiIncl {
		if hi == math.MinInt64 {
			return 0, 0, false
		}
		hi--
	}
	if lo > hi || hi < c.tsBase {
		return 0, 0, false
	}
	var loU uint64
	if lo > c.tsBase {
		diff := uint64(lo) - uint64(c.tsBase)
		loU = (diff-1)/scale + 1
		if loU > c.tsMaxDelta {
			return 0, 0, false
		}
	}
	hiU := (uint64(hi) - uint64(c.tsBase)) / scale
	if hiU < loU {
		return 0, 0, false
	}
	if hiU > c.tsMaxDelta {
		hiU = c.tsMaxDelta
	}
	return loU, hiU, true
}

// CountTimestampRange counts rows in the specified nanosecond interval directly
// over a compressed StructuralTimestamp stream using SIMD kernels when widths
// match. Handles negative/pre-1970 and extreme int64 bounds without overflow.
func (r *RawStreamView) CountTimestampRange(loNanos, hiNanos int64, loIncl, hiIncl bool) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralTimestamp {
		return 0, ErrRawStreamInvalid
	}
	if r.rows == 0 {
		return 0, nil
	}
	loU, hiU, ok := clampTimestampUnitBoundsSafe(&r.st, loNanos, hiNanos, loIncl, hiIncl)
	if !ok {
		return 0, nil
	}
	if r.st.tsWidth == 0 || (loU == 0 && hiU >= r.st.tsMaxDelta) {
		return r.rows, nil
	}
	switch r.st.tsWidth {
	case 7:
		if loU == hiU {
			return countCompactPacked7EqualImpl(r.st.tsData, r.rows, loU), nil
		}
		return countCompactPacked7BetweenImpl(r.st.tsData, r.rows, loU, hiU+1), nil
	case 8:
		if loU == hiU {
			return countCompactPacked8EqualImpl(r.st.tsData, r.rows, loU), nil
		}
		return countCompactPacked8BetweenImpl(r.st.tsData, r.rows, loU, hiU+1), nil
	case 10:
		if loU == hiU {
			return countCompactPacked10EqualImpl(r.st.tsData, r.rows, loU), nil
		}
		return countCompactPacked10BetweenImpl(r.st.tsData, r.rows, loU, hiU+1), nil
	case 16:
		if loU == hiU {
			return countCompactPacked16EqualImpl(r.st.tsData, r.rows, loU), nil
		}
		return countCompactPacked16BetweenImpl(r.st.tsData, r.rows, loU, hiU+1), nil
	case 32:
		return countStructuralRangeU32Impl(r.st.tsData, r.rows, uint32(loU), uint32(hiU)), nil
	}
	return countPackedRangeScalar(r.st.tsData, r.rows, r.st.tsWidth, loU, hiU), nil
}

// FilterTimestampRangeInto appends ascending row indices whose timestamp falls
// in the specified nanosecond interval directly into dst[:0], without decoding
// or formatting timestamp strings.
func (r *RawStreamView) FilterTimestampRangeInto(dst []uint32, loNanos, hiNanos int64, loIncl, hiIncl bool) ([]uint32, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralTimestamp {
		return dst[:0], ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 {
		return dst, nil
	}
	loU, hiU, ok := clampTimestampUnitBoundsSafe(&r.st, loNanos, hiNanos, loIncl, hiIncl)
	if !ok {
		return dst, nil
	}
	if r.st.tsWidth == 0 || (loU == 0 && hiU >= r.st.tsMaxDelta) {
		return appendAllRows(dst, r.rows), nil
	}
	span := hiU - loU
	data := r.st.tsData
	switch r.st.tsWidth {
	case 8:
		lo8, span8 := byte(loU), byte(span)
		for i := range r.rows {
			if data[i]-lo8 <= span8 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 16:
		lo16, span16 := uint16(loU), uint16(span)
		for i := range r.rows {
			if binary.LittleEndian.Uint16(data[i*2:])-lo16 <= span16 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 32:
		return filterStructuralRangeU32Impl(dst, data, r.rows, uint32(loU), uint32(hiU)), nil
	case 64:
		for i := range r.rows {
			if binary.LittleEndian.Uint64(data[i*8:])-loU <= span {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	w := r.st.tsWidth
	for i := range r.rows {
		if unpackBitsAt(data, i, w)-loU <= span {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

func filterStructuralRangeU32Scalar(dst []uint32, data []byte, rows int, lo, hi uint32) []uint32 {
	span := hi - lo
	for i := range rows {
		if binary.LittleEndian.Uint32(data[i*4:])-lo <= span {
			dst = append(dst, uint32(i))
		}
	}
	return dst
}

// CountDictEq counts rows whose dictionary entry exactly equals needle
// (canonical JSON spelling, e.g. `"us-east-1"`, `42`, `null`). Compares dict
// entries once at the header level and never formats row strings.
func (r *RawStreamView) CountDictEq(needle []byte) (int, error) {
	if r == nil || r.kind != RawStreamDictionary {
		return 0, ErrRawStreamInvalid
	}
	if r.rows == 0 {
		return 0, nil
	}
	target := -1
	for id := range r.view.dictCount {
		entry, ok := r.view.dictionaryEntry(id)
		if !ok {
			return 0, ErrRawStreamInvalid
		}
		if bytes.Equal(entry, needle) {
			target = id
			break
		}
	}
	if target < 0 {
		return 0, nil
	}
	if r.view.dictCount == 1 {
		return r.rows, nil
	}
	w := int(r.view.width)
	want := uint64(target)
	data := r.view.data
	switch w {
	case 7:
		return countCompactPacked7EqualImpl(data, r.rows, want), nil
	case 8:
		return countCompactPacked8EqualImpl(data, r.rows, want), nil
	case 10:
		return countCompactPacked10EqualImpl(data, r.rows, want), nil
	case 16:
		return countCompactPacked16EqualImpl(data, r.rows, want), nil
	}
	matched := 0
	for i := range r.rows {
		if compactReadBits(data, i*w, w) == want {
			matched++
		}
	}
	return matched, nil
}

// FilterDictEqInto appends ascending row indices whose dictionary entry exactly
// equals needle (canonical JSON spelling). Compares dictionary bytes once at
// header level and scans tight packed IDs without touching row strings.
func (r *RawStreamView) FilterDictEqInto(dst []uint32, needle []byte) ([]uint32, error) {
	if r == nil || r.kind != RawStreamDictionary {
		return dst[:0], ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 {
		return dst, nil
	}
	target := -1
	for id := range r.view.dictCount {
		entry, ok := r.view.dictionaryEntry(id)
		if !ok {
			return dst, ErrRawStreamInvalid
		}
		if bytes.Equal(entry, needle) {
			target = id
			break
		}
	}
	if target < 0 {
		return dst, nil
	}
	if r.view.dictCount == 1 {
		return appendAllRows(dst, r.rows), nil
	}
	w := int(r.view.width)
	want := uint64(target)
	data := r.view.data
	switch w {
	case 1:
		wantBit := byte(want)
		for i := range r.rows {
			if (data[i>>3]>>uint(i&7))&1 == wantBit {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 2:
		want2 := byte(want)
		for i := range r.rows {
			if (data[i>>2]>>uint((i&3)*2))&3 == want2 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 4:
		want4 := byte(want)
		for i := range r.rows {
			if (data[i>>1]>>uint((i&1)*4))&0xf == want4 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 8:
		want8 := byte(want)
		for i := range r.rows {
			if data[i] == want8 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case 16:
		want16 := uint16(want)
		for i := range r.rows {
			if binary.LittleEndian.Uint16(data[i*2:]) == want16 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	for i := range r.rows {
		if compactReadBits(data, i*w, w) == want {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

// FilterDictInInto appends ascending row indices whose dictionary entry exactly
// equals any element of needles. Uses caller-owned scratch as a dictionary-ID
// bitset so warm calls perform zero heap allocations.
func (r *RawStreamView) FilterDictInInto(dst []uint32, needles [][]byte, scratch []uint64) ([]uint32, []uint64, error) {
	if r == nil || r.kind != RawStreamDictionary {
		return dst[:0], scratch, ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 || len(needles) == 0 {
		return dst, scratch, nil
	}
	words := (r.view.dictCount + 63) / 64
	if cap(scratch) < words {
		scratch = make([]uint64, words)
	} else {
		scratch = scratch[:words]
		clear(scratch)
	}
	matchedDict := 0
	for id := range r.view.dictCount {
		entry, ok := r.view.dictionaryEntry(id)
		if !ok {
			return dst, scratch, ErrRawStreamInvalid
		}
		for _, nd := range needles {
			if bytes.Equal(entry, nd) {
				scratch[id>>6] |= uint64(1) << uint(id&63)
				matchedDict++
				break
			}
		}
	}
	if matchedDict == 0 {
		return dst, scratch, nil
	}
	if matchedDict == r.view.dictCount {
		return appendAllRows(dst, r.rows), scratch, nil
	}
	w := int(r.view.width)
	data := r.view.data
	switch w {
	case 2:
		for i := range r.rows {
			code := (data[i>>2] >> uint((i&3)*2)) & 3
			if scratch[0]&(uint64(1)<<code) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, scratch, nil
	case 4:
		for i := range r.rows {
			code := (data[i>>1] >> uint((i&1)*4)) & 0xf
			if scratch[0]&(uint64(1)<<code) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, scratch, nil
	case 8:
		for i := range r.rows {
			code := data[i]
			if scratch[code>>6]&(uint64(1)<<uint(code&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, scratch, nil
	}
	for i := range r.rows {
		code := int(compactReadBits(data, i*w, w))
		if code < r.view.dictCount && scratch[code>>6]&(uint64(1)<<uint(code&63)) != 0 {
			dst = append(dst, uint32(i))
		}
	}
	return dst, scratch, nil
}

// CountIPEq counts rows whose binary IP address equals addr[:size] (size 4 for
// IPv4, 16 for IPv6) with zero ASCII formatting.
func (r *RawStreamView) CountIPEq(addr [16]byte, size uint8) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralIP || (size != 4 && size != 16) {
		return 0, ErrRawStreamInvalid
	}
	if r.rows == 0 || r.st.ipSize != size {
		return 0, nil
	}
	data := r.st.ipData
	matched := 0
	if size == 4 {
		want := binary.LittleEndian.Uint32(addr[:4])
		for i := range r.rows {
			if binary.LittleEndian.Uint32(data[i*4:]) == want {
				matched++
			}
		}
		return matched, nil
	}
	wantLo := binary.LittleEndian.Uint64(addr[0:8])
	wantHi := binary.LittleEndian.Uint64(addr[8:16])
	for i := range r.rows {
		off := i * 16
		if binary.LittleEndian.Uint64(data[off:]) == wantLo &&
			binary.LittleEndian.Uint64(data[off+8:]) == wantHi {
			matched++
		}
	}
	return matched, nil
}

// FilterIPEqInto appends ascending row indices whose binary IP address equals
// addr[:size] (size 4 for IPv4, 16 for IPv6) directly into dst[:0], with zero
// ASCII formatting.
func (r *RawStreamView) FilterIPEqInto(dst []uint32, addr [16]byte, size uint8) ([]uint32, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralIP || (size != 4 && size != 16) {
		return dst[:0], ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 || r.st.ipSize != size {
		return dst, nil
	}
	data := r.st.ipData
	if size == 4 {
		want := binary.LittleEndian.Uint32(addr[:4])
		for i := range r.rows {
			if binary.LittleEndian.Uint32(data[i*4:]) == want {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	wantLo := binary.LittleEndian.Uint64(addr[0:8])
	wantHi := binary.LittleEndian.Uint64(addr[8:16])
	for i := range r.rows {
		off := i * 16
		if binary.LittleEndian.Uint64(data[off:]) == wantLo &&
			binary.LittleEndian.Uint64(data[off+8:]) == wantHi {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

// CountUUIDEq counts rows whose raw 16-byte UUID value equals uuid
// (case-insensitive per RFC 4122) with zero ASCII formatting.
func (r *RawStreamView) CountUUIDEq(uuid [16]byte) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralUUID {
		return 0, ErrRawStreamInvalid
	}
	if r.rows == 0 {
		return 0, nil
	}
	data := r.st.uuidData
	wantLo := binary.LittleEndian.Uint64(uuid[0:8])
	wantHi := binary.LittleEndian.Uint64(uuid[8:16])
	matched := 0
	for i := range r.rows {
		off := i * 16
		if binary.LittleEndian.Uint64(data[off:]) == wantLo &&
			binary.LittleEndian.Uint64(data[off+8:]) == wantHi {
			matched++
		}
	}
	return matched, nil
}

// FilterUUIDEqInto appends ascending row indices whose raw 16-byte UUID value
// equals uuid (case-insensitive per RFC 4122) directly into dst[:0], with zero
// ASCII formatting.
func (r *RawStreamView) FilterUUIDEqInto(dst []uint32, uuid [16]byte) ([]uint32, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralUUID {
		return dst[:0], ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 {
		return dst, nil
	}
	data := r.st.uuidData
	wantLo := binary.LittleEndian.Uint64(uuid[0:8])
	wantHi := binary.LittleEndian.Uint64(uuid[8:16])
	for i := range r.rows {
		off := i * 16
		if binary.LittleEndian.Uint64(data[off:]) == wantLo &&
			binary.LittleEndian.Uint64(data[off+8:]) == wantHi {
			dst = append(dst, uint32(i))
		}
	}
	return dst, nil
}

// CountALPDecimalRange counts rows whose exact JSON decimal (StructuralALP)
// lies in [lo, hi] directly over the compressed ALP1 stream with zero ASCII
// formatting, zero scratch slice, and zero heap allocations.
func (r *RawStreamView) CountALPDecimalRange(lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralALP {
		return 0, ErrRawStreamInvalid
	}
	return countALPDecimalRange(&r.st.alp, lo, hi, loIncl, hiIncl)
}

// FilterALPDecimalRangeInto appends ascending row indices whose exact JSON
// decimal (StructuralALP) lies in [lo, hi] directly into dst[:0], reusing dst
// capacity with zero ASCII formatting and zero heap allocations warm.
func (r *RawStreamView) FilterALPDecimalRangeInto(dst []uint32, lo, hi ALPDecimal, loIncl, hiIncl bool) ([]uint32, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralALP {
		return dst[:0], ErrRawStreamInvalid
	}
	return r.st.alp.FilterALPDecimalRangeInto(dst, lo, hi, loIncl, hiIncl)
}

func countALPDecimalRange(v *ALPView, lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	if v == nil || v.mode < ALPModeDecimalRaw {
		return 0, ErrALPWrongMode
	}
	if v.rows == 0 || lo.Scale > alpMaxScale || hi.Scale > alpMaxScale {
		return 0, nil
	}
	if v.mode == ALPModeDecimalRaw {
		matched := 0
		off := 0
		for range v.rows {
			l := int(binary.LittleEndian.Uint16(v.raw[off : off+2]))
			if decimalSpellingInRange(v.raw[off+2:off+2+l], lo, hi, loIncl, hiIncl) {
				matched++
			}
			off += 2 + l
		}
		return matched, nil
	}
	mLo, okLo := alignDecimalBoundLo(lo, v.scale, loIncl, v.minVal, v.maxVal)
	mHi, okHi := alignDecimalBoundHi(hi, v.scale, hiIncl, v.minVal, v.maxVal)
	if !okLo || !okHi || mLo > mHi {
		matched := 0
		excOff := 0
		for i := range v.excCount {
			l := int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
			if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
				matched++
			}
			excOff += l
		}
		return matched, nil
	}
	if mLo == v.minVal && mHi == v.maxVal {
		if v.excCount == 0 {
			return v.rows, nil
		}
		matched := v.rows - v.excCount
		excOff := 0
		for i := range v.excCount {
			l := int(binary.LittleEndian.Uint16(v.excLens[i*2:]))
			if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
				matched++
			}
			excOff += l
		}
		return matched, nil
	}
	span := uint64(mHi) - uint64(mLo)
	loU := uint64(mLo)
	matched := 0
	excAt := 0
	excOff := 0
	nextExc := uint32(math.MaxUint32)
	if v.excCount > 0 {
		nextExc = v.excPosAt(0)
	}
	var buf [64]int64
	if v.mode == ALPModeDecimalFOR {
		w := int(v.width)
		for start := 0; start < v.rows; start += len(buf) {
			n := min(len(buf), v.rows-start)
			at := (start / 8) * w
			bn := columnbatch.PackedByteLen(n, w)
			columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.base, w)
			for i := range n {
				row := uint32(start + i)
				if row == nextExc {
					l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
					if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
						matched++
					}
					excOff += l
					excAt++
					if excAt < v.excCount {
						nextExc = v.excPosAt(excAt)
					} else {
						nextExc = math.MaxUint32
					}
					continue
				}
				if uint64(buf[i])-loU <= span {
					matched++
				}
			}
		}
		return matched, nil
	}
	w := int(v.width)
	val := v.base
	if uint32(0) == nextExc {
		l := int(binary.LittleEndian.Uint16(v.excLens[0:2]))
		if decimalSpellingInRange(v.excData[:l], lo, hi, loIncl, hiIncl) {
			matched++
		}
		excOff += l
		excAt++
		if excAt < v.excCount {
			nextExc = v.excPosAt(excAt)
		} else {
			nextExc = math.MaxUint32
		}
	} else if uint64(val)-loU <= span {
		matched++
	}
	for start := 0; start < v.rows-1; start += len(buf) {
		n := min(len(buf), v.rows-1-start)
		at := (start / 8) * w
		bn := columnbatch.PackedByteLen(n, w)
		columnbatch.UnpackFORInt64(buf[:n], v.packed[at:at+bn], v.dBase, w)
		for i := range n {
			val += buf[i]
			row := uint32(start + i + 1)
			if row == nextExc {
				l := int(binary.LittleEndian.Uint16(v.excLens[excAt*2:]))
				if decimalSpellingInRange(v.excData[excOff:excOff+l], lo, hi, loIncl, hiIncl) {
					matched++
				}
				excOff += l
				excAt++
				if excAt < v.excCount {
					nextExc = v.excPosAt(excAt)
				} else {
					nextExc = math.MaxUint32
				}
				continue
			}
			if uint64(val)-loU <= span {
				matched++
			}
		}
	}
	return matched, nil
}
