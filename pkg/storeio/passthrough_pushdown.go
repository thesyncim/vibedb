package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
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

func (r *RawStreamView) evalIntRange(dst []uint32, lo, hi int64, collect bool) ([]uint32, int, error) {
	if r == nil || !r.IsIntStream() {
		return dst[:0], 0, ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 || lo > hi {
		return dst, 0, nil
	}
	switch r.kind {
	case RawStreamFOR:
		if collect {
			return r.filterFORRangeInto(dst, lo, hi), 0, nil
		}
		return dst, r.countFORRange(lo, hi), nil
	case RawStreamPrefixInt:
		switch {
		case r.view.data[0]&2 != 0:
			if len(r.view.data) != 18 {
				return dst, 0, ErrRawStreamInvalid
			}
			base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
			step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
			return evalAffineRange(dst, base, step, r.rows, lo, hi, collect)
		case r.view.data[0]&4 != 0:
			return evalPackedDeltaRange(dst, r.view.data, r.rows, 2, lo, hi, collect)
		default:
			return evalVarintDeltaRange(dst, r.view.data, r.rows, 2, lo, hi, collect)
		}
	case RawStreamRankAffine:
		if len(r.view.data) != 18 {
			return dst, 0, ErrRawStreamInvalid
		}
		base := int64(binary.LittleEndian.Uint64(r.view.data[2:]))
		step := int64(binary.LittleEndian.Uint64(r.view.data[10:]))
		return evalAffineRange(dst, base, step, r.rows, lo, hi, collect)
	case RawStreamDelta:
		return evalVarintDeltaRange(dst, r.view.data, r.rows, 0, lo, hi, collect)
	case RawStreamDeltaPack:
		return evalPackedDeltaRange(dst, r.view.data, r.rows, 0, lo, hi, collect)
	default:
		return dst, 0, ErrRawStreamInvalid
	}
}

// CountIntRange counts rows with int64 value in [lo, hi] directly over the
// compressed stream (FOR, Delta, DeltaPack, PrefixInt, RankAffine) with zero
// decompression buffers and zero heap allocations. Skips entire FOR or affine
// columns in O(1) when header bounds prove zero or full overlap.
func (r *RawStreamView) CountIntRange(lo, hi int64) (int, error) {
	_, n, err := r.evalIntRange(nil, lo, hi, false)
	return n, err
}

// FilterIntRangeInto appends ascending row indices whose int64 value lies in
// [lo, hi] directly into dst[:0], reusing dst capacity (zero allocs warm).
func (r *RawStreamView) FilterIntRangeInto(dst []uint32, lo, hi int64) ([]uint32, error) {
	out, _, err := r.evalIntRange(dst, lo, hi, true)
	return out, err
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
	if w == 32 {
		return countStructuralRangeU32Impl(r.view.data[8:], r.rows, uint32(loU), uint32(hiU))
	}
	if w == 7 || w == 8 || w == 10 || w == 16 {
		if lo == hi {
			if n, ok := r.view.countIntegerEqual(lo); ok {
				return n
			}
		} else if n, ok := r.view.countIntegerInterval(UnifiedIntegerInterval{
			Lower:          lo,
			Upper:          hi + 1,
			UpperUnbounded: hi == math.MaxInt64,
		}); ok {
			return n
		}
	}
	data := r.view.data[8:]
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

func evalAffineRange(dst []uint32, base, step int64, rows int, lo, hi int64, collect bool) ([]uint32, int, error) {
	iLo, iHi, nonEmpty, ov := affineRangeBounds(base, step, rows, lo, hi)
	if !ov {
		if !nonEmpty {
			return dst, 0, nil
		}
		n := iHi - iLo + 1
		if !collect {
			return dst, n, nil
		}
		if cap(dst) < n {
			dst = make([]uint32, n)
		} else {
			dst = dst[:n]
		}
		for k := range n {
			dst[k] = uint32(iLo + k)
		}
		return dst, n, nil
	}
	span := uint64(hi) - uint64(lo)
	matched := 0
	for i := range rows {
		if uint64(base+step*int64(i))-uint64(lo) <= span {
			if collect {
				dst = append(dst, uint32(i))
			} else {
				matched++
			}
		}
	}
	return dst, matched, nil
}

func evalVarintDeltaRange(dst []uint32, data []byte, count, prefix int, lo, hi int64, collect bool) ([]uint32, int, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	matched := 0
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok {
			return dst[:0], 0, ErrRawStreamInvalid
		}
		stop := min(compactStreamRestart, count-start)
		for i := range stop {
			if i != 0 {
				u, n, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return dst[:0], 0, ErrRawStreamInvalid
				}
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if uint64(value)-loU <= span {
				if collect {
					dst = append(dst, uint32(start+i))
				} else {
					matched++
				}
			}
		}
	}
	return dst, matched, nil
}

func evalPackedDeltaRange(dst []uint32, data []byte, count, prefix int, lo, hi int64, collect bool) ([]uint32, int, error) {
	span := uint64(hi) - uint64(lo)
	loU := uint64(lo)
	var steps [compactStreamRestart]int64
	matched := 0
	for start := 0; start < count; start += compactStreamRestart {
		value, cursor, ok := columnRestart(data, count, start/compactStreamRestart, prefix)
		if !ok || cursor >= len(data) {
			return dst[:0], 0, ErrRawStreamInvalid
		}
		width := int(data[cursor])
		cursor++
		stop := min(compactStreamRestart, count-start)
		n := columnbatch.PackedByteLen(stop-1, width)
		if width > 64 || n > len(data)-cursor {
			return dst[:0], 0, ErrRawStreamInvalid
		}
		steps[0] = 0
		columnbatch.UnpackFORInt64(steps[1:stop], data[cursor:cursor+n], 0, width)
		for i := range stop {
			step := steps[i]
			value += int64(uint64(step)>>1) ^ -(step & 1)
			if uint64(value)-loU <= span {
				if collect {
					dst = append(dst, uint32(start+i))
				} else {
					matched++
				}
			}
		}
	}
	return dst, matched, nil
}

// CountTimestampRange counts rows in the specified nanosecond interval directly
// over a compressed StructuralTimestamp stream using SIMD kernels when widths
// match. Handles negative/pre-1970 and extreme int64 bounds without overflow.
func (r *RawStreamView) CountTimestampRange(loNanos, hiNanos int64, loIncl, hiIncl bool) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralTimestamp {
		return 0, ErrRawStreamInvalid
	}
	return r.st.CountTimestampRange(loNanos, hiNanos, loIncl, hiIncl)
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
	loU, hiU, ok := r.st.clampTimestampUnitBounds(loNanos, hiNanos, loIncl, hiIncl)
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
	for id := range int(r.view.dictCount) {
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
	if w == 7 || w == 8 || w == 10 || w == 16 {
		if matched, ok := r.view.countDictionaryEqual(needle); ok {
			return matched, nil
		}
	}
	want := uint64(target)
	data := r.view.data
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
	for id := range int(r.view.dictCount) {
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
	if w == 8 {
		want8 := byte(want)
		for i, b := range data[:r.rows] {
			if b == want8 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	}
	if w == 16 {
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
	if cap(scratch) < int(words) {
		scratch = make([]uint64, words)
	} else {
		scratch = scratch[:words]
		clear(scratch)
	}
	matchedDict := 0
	for id := range int(r.view.dictCount) {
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
	if matchedDict == int(r.view.dictCount) {
		return appendAllRows(dst, r.rows), scratch, nil
	}
	w := int(r.view.width)
	data := r.view.data
	if w == 8 {
		for i, code := range data[:r.rows] {
			if scratch[code>>6]&(uint64(1)<<uint(code&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, scratch, nil
	}
	for i := range r.rows {
		code := int(compactReadBits(data, i*w, w))
		if code < int(r.view.dictCount) && scratch[code>>6]&(uint64(1)<<uint(code&63)) != 0 {
			dst = append(dst, uint32(i))
		}
	}
	return dst, scratch, nil
}

func (r *RawStreamView) evalIPEq(dst []uint32, addr [16]byte, size uint8, collect bool) ([]uint32, int, error) {
	if r == nil || r.kind != RawStreamStructural || (size != 4 && size != 16) {
		return dst[:0], 0, ErrRawStreamInvalid
	}
	if r.st.kind == StructuralTemplate {
		return r.evalTemplateIPEq(dst, addr, size, collect)
	}
	if r.st.kind != StructuralIP {
		return dst[:0], 0, ErrRawStreamInvalid
	}
	dst = dst[:0]
	if r.rows == 0 || r.st.ipSize != size {
		return dst, 0, nil
	}
	data := r.st.ipData
	matched := 0
	if size == 4 {
		want := binary.LittleEndian.Uint32(addr[:4])
		for i := range r.rows {
			if binary.LittleEndian.Uint32(data[i*4:]) == want {
				if collect {
					dst = append(dst, uint32(i))
				} else {
					matched++
				}
			}
		}
		return dst, matched, nil
	}
	return evalEq16(dst, data, r.rows, addr, collect)
}

func evalEq16(dst []uint32, data []byte, rows int, want [16]byte, collect bool) ([]uint32, int, error) {
	wantLo := binary.LittleEndian.Uint64(want[0:8])
	wantHi := binary.LittleEndian.Uint64(want[8:16])
	matched := 0
	for i := range rows {
		off := i * 16
		if binary.LittleEndian.Uint64(data[off:]) == wantLo &&
			binary.LittleEndian.Uint64(data[off+8:]) == wantHi {
			if collect {
				dst = append(dst, uint32(i))
			} else {
				matched++
			}
		}
	}
	return dst, matched, nil
}

// CountIPEq counts rows whose binary IP address equals addr[:size] (size 4 for
// IPv4, 16 for IPv6) with zero ASCII formatting.
func (r *RawStreamView) CountIPEq(addr [16]byte, size uint8) (int, error) {
	_, n, err := r.evalIPEq(nil, addr, size, false)
	return n, err
}

// FilterIPEqInto appends ascending row indices whose binary IP address equals
// addr[:size] (size 4 for IPv4, 16 for IPv6) directly into dst[:0], with zero
// ASCII formatting.
func (r *RawStreamView) FilterIPEqInto(dst []uint32, addr [16]byte, size uint8) ([]uint32, error) {
	out, _, err := r.evalIPEq(dst, addr, size, true)
	return out, err
}

// CountUUIDEq counts rows whose raw 16-byte UUID value equals uuid
// (case-insensitive per RFC 4122, rejecting mixed case within one UUID for
// StructuralTemplate streams) with zero ASCII formatting on StructuralUUID.
func (r *RawStreamView) CountUUIDEq(uuid [16]byte) (int, error) {
	if r == nil || r.kind != RawStreamStructural {
		return 0, ErrRawStreamInvalid
	}
	if r.st.kind == StructuralTemplate {
		_, n, err := r.evalTemplateUUIDEq(nil, uuid, false)
		return n, err
	}
	if r.st.kind != StructuralUUID {
		return 0, ErrRawStreamInvalid
	}
	_, n, err := evalEq16(nil, r.st.uuidData, r.rows, uuid, false)
	return n, err
}

// FilterUUIDEqInto appends ascending row indices whose raw 16-byte UUID value
// equals uuid (case-insensitive per RFC 4122, rejecting mixed case within one
// UUID for StructuralTemplate streams) directly into dst[:0], with zero ASCII
// formatting on StructuralUUID.
func (r *RawStreamView) FilterUUIDEqInto(dst []uint32, uuid [16]byte) ([]uint32, error) {
	if r == nil || r.kind != RawStreamStructural {
		return dst[:0], ErrRawStreamInvalid
	}
	if r.st.kind == StructuralTemplate {
		out, _, err := r.evalTemplateUUIDEq(dst, uuid, true)
		return out, err
	}
	if r.st.kind != StructuralUUID {
		return dst[:0], ErrRawStreamInvalid
	}
	out, _, err := evalEq16(dst[:0], r.st.uuidData, r.rows, uuid, true)
	return out, err
}

// CountALPDecimalRange counts rows whose exact JSON decimal (StructuralALP)
// lies in [lo, hi] directly over the compressed ALP1 stream with zero ASCII
// formatting, zero scratch slice, and zero heap allocations.
func (r *RawStreamView) CountALPDecimalRange(lo, hi ALPDecimal, loIncl, hiIncl bool) (int, error) {
	if r == nil || r.kind != RawStreamStructural || r.st.kind != StructuralALP {
		return 0, ErrRawStreamInvalid
	}
	return r.st.alp.countDecimalRange(lo, hi, loIncl, hiIncl)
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

var filterStructuralRangeU32Impl = filterStructuralRangeU32Scalar
