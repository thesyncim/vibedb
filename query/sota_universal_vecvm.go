package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// UniversalVecVM implements a zero-unsafe, 100% pointer-free (noscan)
// vectorized bytecode engine over 1,024-row batches with 3-valued SQL NULL
// bitmasks, Umbra-style German Strings (inline 4-byte prefix + inline payload
// up to 12 bytes), SWAR ASCII string kernels, branchless proleptic Gregorian
// temporal ops, and an 8-way SWAR composite multi-key hash GROUP BY supporting
// COUNT, SUM, MIN, MAX, AVG, and exact COUNT(DISTINCT).
//
// All warm evaluations and aggregations execute with 0 B/op, 0 allocs/op.
const (
	UVecBatchRows = 1024
	UVecNullWords = UVecBatchRows / 64 // 16 uint64 words = 128 bytes
	UVecShortMax  = 12                 // prefix[4] + inline offset[8]

	uvecGroupWidth = 8
	uvecCtrlEmpty  = uint64(0x8080808080808080)
	uvecSWAROnes   = uint64(0x0101010101010101)
	uvecSWARLows   = uint64(0x7f7f7f7f7f7f7f7f)
	uvecMaxLoadNum = 3
	uvecMaxLoadDen = 4

	uvecHashSeed = uint64(0xa0761d6478bd642f)
	uvecHashK1   = uint64(0xe7037ed1a0b428db)
	uvecHashK2   = uint64(0x8ebc6af09c88c6e3)
	uvecHashK3   = uint64(0x589965cc75374cc3)
)

// ErrUVecInvalidProgram reports an invalid bytecode instruction or register index.
var ErrUVecInvalidProgram = errors.New("query: invalid universal vecvm program")

// ============================================================================
// 1. Umbra-style German String (VecStringView — 16 bytes, 0 pointers)
// ============================================================================

// VecStringView is a pointer-free, 16-byte Umbra-style German String.
//   - Len <= 12: bytes [0:min(Len,4)] live in Prefix; bytes [4:Len] live
//     inline in Offset (little-endian). Comparisons, hashing, and equality
//     never touch any backing arena.
//   - Len > 12: bytes [0:4] live in Prefix; Offset addresses the full string
//     at arena[Offset : Offset+uint64(Len)]. Prefix mismatches resolve without
//     touching the arena.
type VecStringView struct {
	Len    uint32
	Prefix [4]byte
	Offset uint64
}

// MakeVecStringView packs s into a VecStringView, appending to *arena only
// when len(s) > 12. Zero allocations when *arena has spare capacity.
func MakeVecStringView(s string, arena *[]byte) VecStringView {
	n := len(s)
	var v VecStringView
	v.Len = uint32(n)
	if n == 0 {
		return v
	}
	if n >= 4 {
		v.Prefix[0] = s[0]
		v.Prefix[1] = s[1]
		v.Prefix[2] = s[2]
		v.Prefix[3] = s[3]
	} else {
		copy(v.Prefix[:], s)
	}
	if n <= UVecShortMax {
		var tail [8]byte
		if n > 4 {
			copy(tail[:], s[4:])
		}
		v.Offset = binary.LittleEndian.Uint64(tail[:])
		return v
	}
	off := uint64(len(*arena))
	*arena = append(*arena, s...)
	v.Offset = off
	return v
}

// MakeVecStringViewBytes packs b into a VecStringView, appending to *arena only
// when len(b) > 12.
func MakeVecStringViewBytes(b []byte, arena *[]byte) VecStringView {
	n := len(b)
	var v VecStringView
	v.Len = uint32(n)
	if n == 0 {
		return v
	}
	if n >= 4 {
		v.Prefix[0] = b[0]
		v.Prefix[1] = b[1]
		v.Prefix[2] = b[2]
		v.Prefix[3] = b[3]
	} else {
		copy(v.Prefix[:], b)
	}
	if n <= UVecShortMax {
		var tail [8]byte
		if n > 4 {
			copy(tail[:], b[4:])
		}
		v.Offset = binary.LittleEndian.Uint64(tail[:])
		return v
	}
	off := uint64(len(*arena))
	*arena = append(*arena, b...)
	v.Offset = off
	return v
}

// Bytes returns a zero-alloc view of v using inlineBuf for short strings
// (Len <= 12) or slicing arena directly for long strings (Len > 12).
func (v VecStringView) Bytes(arena []byte, inlineBuf *[UVecShortMax]byte) []byte {
	n := int(v.Len)
	if n == 0 {
		return nil
	}
	if n <= UVecShortMax {
		copy(inlineBuf[0:4], v.Prefix[:])
		if n > 4 {
			binary.LittleEndian.PutUint64(inlineBuf[4:12], v.Offset)
		}
		return inlineBuf[:n]
	}
	end := v.Offset + uint64(n)
	if end > uint64(len(arena)) {
		return nil
	}
	return arena[v.Offset:end]
}

// Equal reports exact byte equality, resolving length, 4-byte prefix, and
// short strings (<=12B) without touching either arena.
func (v VecStringView) Equal(o VecStringView, arenaV, arenaO []byte) bool {
	if v.Len != o.Len || v.Prefix != o.Prefix {
		return false
	}
	if v.Len <= UVecShortMax {
		return v.Offset == o.Offset
	}
	n := uint64(v.Len)
	return bytes.Equal(arenaV[v.Offset:v.Offset+n], arenaO[o.Offset:o.Offset+n])
}

// Compare performs lexicographical byte comparison, resolving 4-byte prefix
// mismatches with one uint32 big-endian compare without touching either arena.
func (v VecStringView) Compare(o VecStringView, arenaV, arenaO []byte) int {
	pa := binary.BigEndian.Uint32(v.Prefix[:])
	pb := binary.BigEndian.Uint32(o.Prefix[:])
	if pa < pb {
		return -1
	}
	if pa > pb {
		return 1
	}
	if v.Len <= UVecShortMax && o.Len <= UVecShortMax && v.Offset == o.Offset {
		if v.Len < o.Len {
			return -1
		}
		if v.Len > o.Len {
			return 1
		}
		return 0
	}
	var bufA, bufB [UVecShortMax]byte
	ba := v.Bytes(arenaV, &bufA)
	bb := o.Bytes(arenaO, &bufB)
	if len(ba) > 4 && len(bb) > 4 {
		return bytes.Compare(ba[4:], bb[4:])
	}
	if v.Len < o.Len {
		return -1
	}
	if v.Len > o.Len {
		return 1
	}
	return 0
}

// StartsWith reports whether v starts with lit, rejecting 4-byte prefix
// mismatches without touching arena.
func (v VecStringView) StartsWith(lit VecStringView, litBytes, arena []byte) bool {
	if lit.Len == 0 {
		return true
	}
	if v.Len < lit.Len {
		return false
	}
	if lit.Len >= 4 {
		if v.Prefix != lit.Prefix {
			return false
		}
		if lit.Len == 4 {
			return true
		}
	} else {
		for i := range int(lit.Len) {
			if v.Prefix[i] != lit.Prefix[i] {
				return false
			}
		}
		return true
	}
	var buf [UVecShortMax]byte
	s := v.Bytes(arena, &buf)
	return bytes.HasPrefix(s[4:], litBytes[4:])
}

// Hash computes a fast deterministic 64-bit hash. Strings <= 12 bytes hash
// strictly from registers without touching arena.
func (v VecStringView) Hash(arena []byte, seed uint64) uint64 {
	if v.Len <= UVecShortMax {
		a := uint64(v.Len) | (uint64(binary.LittleEndian.Uint32(v.Prefix[:])) << 32)
		return uvecMix64(a^seed, v.Offset^uvecHashK1)
	}
	var buf [UVecShortMax]byte
	return uvecHashBytes(v.Bytes(arena, &buf), seed)
}

func uvecMix64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

func uvecHashBytes(b []byte, seed uint64) uint64 {
	n := len(b)
	h := seed ^ uint64(n)*uvecHashK1
	i := 0
	for n-i >= 16 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[i+8:])
		h = uvecMix64(a^uvecHashK2, c^h)
		i += 16
	}
	if n-i >= 8 {
		a := binary.LittleEndian.Uint64(b[i:])
		c := binary.LittleEndian.Uint64(b[n-8:])
		h = uvecMix64(a^uvecHashK3, c^h)
	} else if n-i >= 4 {
		a := uint64(binary.LittleEndian.Uint32(b[i:]))
		c := uint64(binary.LittleEndian.Uint32(b[n-4:]))
		h = uvecMix64(a^uvecHashK3, c^h)
	} else if i < n {
		var tail uint64
		for k := i; k < n; k++ {
			tail = (tail << 8) | uint64(b[k])
		}
		h = uvecMix64(tail^uvecHashK2, h)
	}
	return uvecMix64(h, h^uvecHashK1)
}

// ============================================================================
// 2. SWAR ASCII String Kernels (pure Go, zero unsafe, exact UTF-8 passthrough)
// ============================================================================

// uvecLowerASCIIInto lowercases ASCII 'A'..'Z' in src into dst using 8-byte
// borrow-free SWAR while passing every non-ASCII/UTF-8 byte (>= 0x80) verbatim.
func uvecLowerASCIIInto(src, dst []byte) []byte {
	n := len(src)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	i := 0
	const (
		hiMask = uint64(0x8080808080808080)
		loMask = uint64(0x7f7f7f7f7f7f7f7f)
		// Byte b in ['A'(0x41)..'Z'(0x5a)]:
		//   isASCII = ^b & 0x80
		//   geA = (b & 0x7f) + (0x80 - 0x41) has bit 7 set iff b >= 'A'
		//   gtZ = (b & 0x7f) + (0x80 - 0x5b) has bit 7 set iff b > 'Z'
		//   isUpper = isASCII & geA & ^gtZ
		addA = uint64(0x3f3f3f3f3f3f3f3f) // 0x80 - 0x41
		addZ = uint64(0x2525252525252525) // 0x80 - 0x5b
	)
	for i+8 <= n {
		w := binary.LittleEndian.Uint64(src[i:])
		low := w & loMask
		geA := (low + addA) & hiMask
		gtZ := (low + addZ) & hiMask
		isUpper := (^w & hiMask) & geA & ^gtZ
		// Shift bit 7 -> bit 5 (0x20) to convert 'A'..'Z' to 'a'..'z'.
		binary.LittleEndian.PutUint64(dst[i:], w|(isUpper>>2))
		i += 8
	}
	for ; i < n; i++ {
		c := src[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}
	return dst
}

// uvecIndexSWAR finds the first occurrence of needle in haystack using an 8-byte
// SWAR broadcast scan on needle[0]. Zero unsafe, zero allocations.
func uvecIndexSWAR(haystack, needle []byte) int {
	nl := len(needle)
	if nl == 0 {
		return 0
	}
	hl := len(haystack)
	if nl > hl {
		return -1
	}
	if nl == 1 {
		return uvecIndexByteSWAR(haystack, needle[0])
	}
	first := needle[0]
	limit := hl - nl
	i := 0
	rep := uvecSWAROnes * uint64(first)
	for i <= limit {
		if i+8 <= limit+1 {
			w := binary.LittleEndian.Uint64(haystack[i:]) ^ rep
			m := ^(((w & uvecSWARLows) + uvecSWARLows) | w) & uvecCtrlEmpty
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				pos := i + lane
				if pos <= limit && bytes.Equal(haystack[pos:pos+nl], needle) {
					return pos
				}
			}
			i += 8
			continue
		}
		if haystack[i] == first && bytes.Equal(haystack[i:i+nl], needle) {
			return i
		}
		i++
	}
	return -1
}

func uvecIndexByteSWAR(b []byte, c byte) int {
	n := len(b)
	i := 0
	rep := uvecSWAROnes * uint64(c)
	for i+8 <= n {
		w := binary.LittleEndian.Uint64(b[i:]) ^ rep
		m := ^(((w & uvecSWARLows) + uvecSWARLows) | w) & uvecCtrlEmpty
		if m != 0 {
			return i + (bits.TrailingZeros64(m) >> 3)
		}
		i += 8
	}
	for ; i < n; i++ {
		if b[i] == c {
			return i
		}
	}
	return -1
}

type uvecLikeMode uint8

const (
	uvecLikeExact uvecLikeMode = iota
	uvecLikePrefix
	uvecLikeSuffix
	uvecLikeContains
	uvecLikeAny
	uvecLikeGeneral
)

type uvecCompiledLike struct {
	mode uvecLikeMode
	lit  []byte
	view VecStringView
	pat  []byte
}

func uvecCompileLike(pattern string) uvecCompiledLike {
	pb := []byte(pattern)
	if len(pb) == 0 {
		return uvecCompiledLike{mode: uvecLikeExact}
	}
	hasWild := false
	for i := range pb {
		if pb[i] == '%' || pb[i] == '_' {
			hasWild = true
			break
		}
	}
	if !hasWild {
		var tmp []byte
		view := MakeVecStringViewBytes(pb, &tmp)
		return uvecCompiledLike{mode: uvecLikeExact, lit: pb, view: view, pat: pb}
	}
	if len(pb) == 1 && pb[0] == '%' {
		return uvecCompiledLike{mode: uvecLikeAny, pat: pb}
	}
	// Check prefix 'foo%'
	if pb[len(pb)-1] == '%' && !uvecHasWildcard(pb[:len(pb)-1]) {
		lit := pb[:len(pb)-1]
		var tmp []byte
		view := MakeVecStringViewBytes(lit, &tmp)
		return uvecCompiledLike{mode: uvecLikePrefix, lit: lit, view: view, pat: pb}
	}
	// Check suffix '%foo'
	if pb[0] == '%' && !uvecHasWildcard(pb[1:]) {
		return uvecCompiledLike{mode: uvecLikeSuffix, lit: pb[1:], pat: pb}
	}
	// Check contains '%foo%'
	if len(pb) >= 2 && pb[0] == '%' && pb[len(pb)-1] == '%' && !uvecHasWildcard(pb[1:len(pb)-1]) {
		return uvecCompiledLike{mode: uvecLikeContains, lit: pb[1 : len(pb)-1], pat: pb}
	}
	return uvecCompiledLike{mode: uvecLikeGeneral, pat: pb}
}

func uvecHasWildcard(b []byte) bool {
	for _, c := range b {
		if c == '%' || c == '_' {
			return true
		}
	}
	return false
}

func (c *uvecCompiledLike) match(v VecStringView, arena []byte, buf *[UVecShortMax]byte) bool {
	switch c.mode {
	case uvecLikeAny:
		return true
	case uvecLikePrefix:
		return v.StartsWith(c.view, c.lit, arena)
	case uvecLikeExact:
		if v.Len != c.view.Len || v.Prefix != c.view.Prefix {
			return false
		}
		if v.Len <= UVecShortMax {
			return v.Offset == c.view.Offset
		}
		return bytes.Equal(v.Bytes(arena, buf), c.lit)
	case uvecLikeSuffix:
		if int(v.Len) < len(c.lit) {
			return false
		}
		return bytes.HasSuffix(v.Bytes(arena, buf), c.lit)
	case uvecLikeContains:
		if int(v.Len) < len(c.lit) {
			return false
		}
		return uvecIndexSWAR(v.Bytes(arena, buf), c.lit) >= 0
	default:
		return uvecMatchLikeGeneral(v.Bytes(arena, buf), c.pat)
	}
}

// uvecMatchLikeGeneral implements O(n+m) average SQL LIKE ('%', '_') matching
// with zero allocations and full UTF-8 rune awareness for '_'.
func uvecMatchLikeGeneral(s, pat []byte) bool {
	si, pi := 0, 0
	starP, starS := -1, -1
	for si < len(s) {
		if pi < len(pat) {
			switch pat[pi] {
			case '%':
				starP = pi
				starS = si
				pi++
				continue
			case '_':
				pi++
				si += uvecUTF8CharLen(s[si])
				continue
			default:
				if pat[pi] == s[si] {
					pi++
					si++
					continue
				}
			}
		}
		if starP >= 0 {
			pi = starP + 1
			starS++
			si = starS
			continue
		}
		return false
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}

func uvecUTF8CharLen(lead byte) int {
	if lead < 0x80 {
		return 1
	}
	if lead&0xe0 == 0xc0 {
		return 2
	}
	if lead&0xf0 == 0xe0 {
		return 3
	}
	if lead&0xf8 == 0xf0 {
		return 4
	}
	return 1
}

// ============================================================================
// 3. Branchless Calendar Math (Howard Hinnant proleptic Gregorian, 0 allocs)
// ============================================================================

// UVecTimeUnit selects the truncation/extraction unit for DATE_TRUNC and EXTRACT.
type UVecTimeUnit uint8

const (
	UVecUnitYear UVecTimeUnit = iota + 1
	UVecUnitQuarter
	UVecUnitMonth
	UVecUnitWeek
	UVecUnitDay
	UVecUnitHour
	UVecUnitMinute
	UVecUnitSecond
	UVecUnitDOW
	UVecUnitDOY
	UVecUnitEpoch
)

const uvecMicrosPerDay int64 = 86_400 * 1_000_000
const uvecMicrosPerHour int64 = 3_600 * 1_000_000
const uvecMicrosPerMinute int64 = 60 * 1_000_000
const uvecMicrosPerSecond int64 = 1_000_000

// uvecFloorDiv divides a by positive b rounding toward -infinity.
func uvecFloorDiv(a, b int64) int64 {
	q := a / b
	if a < 0 && a%b != 0 {
		q--
	}
	return q
}

func uvecCivilFromDays(z int64) (y, m, d int64) {
	z += 719468
	era := z
	if z < 0 {
		era -= 146096
	}
	era /= 146097
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = doy - (153*mp+2)/5 + 1
	if mp < 10 {
		m = mp + 3
	} else {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

func uvecDaysFromCivil(y, m, d int64) int64 {
	if m <= 2 {
		y--
	}
	era := y
	if y < 0 {
		era -= 399
	}
	era /= 400
	yoe := y - era*400
	mp := m
	if m > 2 {
		mp -= 3
	} else {
		mp += 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// uvecDateTruncDay truncates a date (days since 1970-01-01) to unit.
func uvecDateTruncDay(days int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitYear:
		y, _, _ := uvecCivilFromDays(days)
		return uvecDaysFromCivil(y, 1, 1)
	case UVecUnitQuarter:
		y, m, _ := uvecCivilFromDays(days)
		qm := ((m-1)/3)*3 + 1
		return uvecDaysFromCivil(y, qm, 1)
	case UVecUnitMonth:
		y, m, _ := uvecCivilFromDays(days)
		return uvecDaysFromCivil(y, m, 1)
	case UVecUnitWeek:
		// ISO week starts Monday; 1970-01-01 (day 0) was Thursday (offset 3).
		dowMon := ((days+3)%7 + 7) % 7
		return days - dowMon
	default:
		return days
	}
}

// uvecDateTruncMicros truncates a UTC unix microsecond timestamp to unit.
func uvecDateTruncMicros(us int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitMinute:
		return uvecFloorDiv(us, uvecMicrosPerMinute) * uvecMicrosPerMinute
	case UVecUnitHour:
		return uvecFloorDiv(us, uvecMicrosPerHour) * uvecMicrosPerHour
	case UVecUnitDay:
		return uvecFloorDiv(us, uvecMicrosPerDay) * uvecMicrosPerDay
	case UVecUnitWeek, UVecUnitMonth, UVecUnitQuarter, UVecUnitYear:
		d := uvecFloorDiv(us, uvecMicrosPerDay)
		return uvecDateTruncDay(d, unit) * uvecMicrosPerDay
	case UVecUnitSecond:
		return uvecFloorDiv(us, uvecMicrosPerSecond) * uvecMicrosPerSecond
	default:
		return us
	}
}

func uvecExtractFromDays(days int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitYear:
		y, _, _ := uvecCivilFromDays(days)
		return y
	case UVecUnitQuarter:
		_, m, _ := uvecCivilFromDays(days)
		return (m-1)/3 + 1
	case UVecUnitMonth:
		_, m, _ := uvecCivilFromDays(days)
		return m
	case UVecUnitDay:
		_, _, d := uvecCivilFromDays(days)
		return d
	case UVecUnitDOW:
		// PostgreSQL: 0 = Sunday .. 6 = Saturday; 1970-01-01 was Thursday (4).
		return ((days+4)%7 + 7) % 7
	case UVecUnitDOY:
		y, _, _ := uvecCivilFromDays(days)
		return days - uvecDaysFromCivil(y, 1, 1) + 1
	case UVecUnitEpoch:
		return days * 86_400
	default:
		return 0
	}
}

func uvecExtractFromMicros(us int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitYear, UVecUnitQuarter, UVecUnitMonth, UVecUnitDay, UVecUnitDOW, UVecUnitDOY:
		return uvecExtractFromDays(uvecFloorDiv(us, uvecMicrosPerDay), unit)
	case UVecUnitHour:
		rem := us - uvecFloorDiv(us, uvecMicrosPerDay)*uvecMicrosPerDay
		return rem / uvecMicrosPerHour
	case UVecUnitMinute:
		rem := us - uvecFloorDiv(us, uvecMicrosPerHour)*uvecMicrosPerHour
		return rem / uvecMicrosPerMinute
	case UVecUnitSecond:
		rem := us - uvecFloorDiv(us, uvecMicrosPerMinute)*uvecMicrosPerMinute
		return rem / uvecMicrosPerSecond
	case UVecUnitEpoch:
		return uvecFloorDiv(us, uvecMicrosPerSecond)
	default:
		return 0
	}
}

// ============================================================================
// 4. Vectorized Bytecode VM (1,024-row batches + 3-valued SQL NULL bitmasks)
// ============================================================================

// UVecType identifies the physical column type of a UVecReg.
type UVecType uint8

const (
	UVecTypeInt64 UVecType = iota + 1
	UVecTypeFloat64
	UVecTypeString
	UVecTypeDate      // days since 1970-01-01 stored in I64
	UVecTypeTimestamp // UTC unix microseconds stored in I64
	UVecTypeBool      // 0 or 1 stored in I64
)

// UVecNullMask is a 128-byte pointer-free NULL bitmap (1 bit = row is NULL/UNKNOWN).
type UVecNullMask [UVecNullWords]uint64

func (m *UVecNullMask) SetNull(row int)     { m[row>>6] |= uint64(1) << uint(row&63) }
func (m *UVecNullMask) SetValid(row int)    { m[row>>6] &^= uint64(1) << uint(row&63) }
func (m *UVecNullMask) IsNull(row int) bool { return (m[row>>6]>>(uint(row)&63))&1 != 0 }
func (m *UVecNullMask) ClearAll()           { *m = UVecNullMask{} }
func (m *UVecNullMask) SetAll() {
	for i := range m {
		m[i] = ^uint64(0)
	}
}

// UVecReg is a single 1,024-row vectorized column register (100% noscan).
type UVecReg struct {
	Kind UVecType
	I64  [UVecBatchRows]int64
	F64  [UVecBatchRows]float64
	Str  [UVecBatchRows]VecStringView
	Null UVecNullMask
}

// UVecOp identifies one bytecode instruction inside a UVecProgram.
type UVecOp uint8

const (
	UVecOpLoadCol UVecOp = iota + 1
	UVecOpConstInt
	UVecOpConstFloat
	UVecOpConstString
	UVecOpConstNull

	UVecOpAdd
	UVecOpSub
	UVecOpMul
	UVecOpDiv
	UVecOpMod

	UVecOpEq
	UVecOpNE
	UVecOpLT
	UVecOpLE
	UVecOpGT
	UVecOpGE

	UVecOpAnd
	UVecOpOr
	UVecOpNot
	UVecOpIsNull
	UVecOpIsNotNull

	UVecOpCaseWhen
	UVecOpCoalesce
	UVecOpInInt64
	UVecOpInString

	UVecOpLike
	UVecOpStartsWith
	UVecOpLowerASCII
	UVecOpSubstr

	UVecOpDateTrunc
	UVecOpExtract
)

// UVecInstr is one bytecode instruction operating on 1,024-row registers.
type UVecInstr struct {
	Op       UVecOp
	Kind     UVecType
	Unit     UVecTimeUnit
	Dst      int
	A        int // input column index (LoadCol) or source register A
	B        int // source register B (or substr start offset when C used)
	C        int // condition register (CaseWhen) or substr len / literal index
	ImmI64   int64
	ImmF64   float64
	ImmLitID int // index into UVecProgram.StrLits / LikePats / InIntSets / InStrSets
	HasNull  bool
}

// UVecInIntSet stores a compact pre-built IN integer set (with exact SQL NULL tracking).
type UVecInIntSet struct {
	Values  []int64
	HasNull bool
}

// UVecInStrSet stores a compact pre-built IN GermanString set (with exact SQL NULL tracking).
type UVecInStrSet struct {
	Values  []VecStringView
	Arena   []byte
	HasNull bool
}

// UVecProgram holds an immutable compiled sequence of vectorized instructions.
type UVecProgram struct {
	NumRegs   int
	Instrs    []UVecInstr
	StrLits   []VecStringView
	LitArena  []byte
	LikePats  []uvecCompiledLike
	InIntSets []UVecInIntSet
	InStrSets []UVecInStrSet
}

// AddStrLit appends a string literal into p and returns its ID.
func (p *UVecProgram) AddStrLit(s string) int {
	id := len(p.StrLits)
	p.StrLits = append(p.StrLits, MakeVecStringView(s, &p.LitArena))
	return id
}

// AddLike compiles a SQL LIKE pattern into p and returns its ID.
func (p *UVecProgram) AddLike(pattern string) int {
	id := len(p.LikePats)
	p.LikePats = append(p.LikePats, uvecCompileLike(pattern))
	return id
}

// AddInInt64 registers an IN (int64...) literal set (with optional NULL member).
func (p *UVecProgram) AddInInt64(vals []int64, hasNull bool) int {
	cp := make([]int64, len(vals))
	copy(cp, vals)
	id := len(p.InIntSets)
	p.InIntSets = append(p.InIntSets, UVecInIntSet{Values: cp, HasNull: hasNull})
	return id
}

// AddInString registers an IN (string...) literal set (with optional NULL member).
func (p *UVecProgram) AddInString(vals []string, hasNull bool) int {
	var set UVecInStrSet
	set.HasNull = hasNull
	set.Values = make([]VecStringView, len(vals))
	for i, s := range vals {
		set.Values[i] = MakeVecStringView(s, &set.Arena)
	}
	id := len(p.InStrSets)
	p.InStrSets = append(p.InStrSets, set)
	return id
}

// UVecBatch supplies up to 1,024 input rows to UniversalVecVM.
type UVecBatch struct {
	Rows     int
	Cols     []UVecReg
	StrArena []byte // arena backing VecStringView entries in input Cols
}

// UniversalVecVM holds reusable register and output-string-arena storage so
// warm EvalBatch calls execute with 0 B/op, 0 allocs/op.
type UniversalVecVM struct {
	Regs     []UVecReg
	OutArena []byte // reusable arena for strings created by LOWER / SUBSTR
	tmpLower []byte
}

func (vm *UniversalVecVM) ensureRegs(n int) {
	if cap(vm.Regs) < n {
		vm.Regs = make([]UVecReg, n)
	} else {
		vm.Regs = vm.Regs[:n]
	}
}

// EvalBatch executes prog over batch (up to 1,024 rows) with exact 3-valued
// SQL NULL semantics and zero heap allocations warm.
func (vm *UniversalVecVM) EvalBatch(prog *UVecProgram, batch *UVecBatch) error {
	if prog == nil || batch == nil || prog.NumRegs <= 0 {
		return ErrUVecInvalidProgram
	}
	n := batch.Rows
	if n < 0 || n > UVecBatchRows {
		return ErrUVecInvalidProgram
	}
	vm.ensureRegs(prog.NumRegs)
	vm.OutArena = vm.OutArena[:0]
	inArena := batch.StrArena
	// Tracks which registers hold strings backed by vm.OutArena vs batch.StrArena.
	// Using a simple per-register bitset (up to 64 regs stack-only).
	var outBacked uint64

	regArena := func(r int) []byte {
		if r < 64 && (outBacked&(uint64(1)<<uint(r))) != 0 {
			return vm.OutArena
		}
		return inArena
	}
	setOutBacked := func(r int, v bool) {
		if r < 64 {
			if v {
				outBacked |= uint64(1) << uint(r)
			} else {
				outBacked &^= uint64(1) << uint(r)
			}
		}
	}

	words := (n + 63) >> 6
	for idx := range prog.Instrs {
		ins := &prog.Instrs[idx]
		if ins.Dst < 0 || ins.Dst >= len(vm.Regs) {
			return ErrUVecInvalidProgram
		}
		dst := &vm.Regs[ins.Dst]

		switch ins.Op {
		case UVecOpLoadCol:
			if ins.A < 0 || ins.A >= len(batch.Cols) {
				return ErrUVecInvalidProgram
			}
			src := &batch.Cols[ins.A]
			dst.Kind = src.Kind
			dst.Null = src.Null
			setOutBacked(ins.Dst, false)
			switch src.Kind {
			case UVecTypeFloat64:
				copy(dst.F64[:n], src.F64[:n])
			case UVecTypeString:
				copy(dst.Str[:n], src.Str[:n])
			default:
				copy(dst.I64[:n], src.I64[:n])
			}

		case UVecOpConstInt:
			dst.Kind = ins.Kind
			if dst.Kind == 0 {
				dst.Kind = UVecTypeInt64
			}
			dst.Null.ClearAll()
			v := ins.ImmI64
			for i := range n {
				dst.I64[i] = v
			}

		case UVecOpConstFloat:
			dst.Kind = UVecTypeFloat64
			dst.Null.ClearAll()
			v := ins.ImmF64
			for i := range n {
				dst.F64[i] = v
			}

		case UVecOpConstString:
			dst.Kind = UVecTypeString
			dst.Null.ClearAll()
			lit := prog.StrLits[ins.ImmLitID]
			if lit.Len > UVecShortMax {
				var buf [UVecShortMax]byte
				copied := MakeVecStringViewBytes(lit.Bytes(prog.LitArena, &buf), &vm.OutArena)
				lit = copied
				setOutBacked(ins.Dst, true)
			} else {
				setOutBacked(ins.Dst, false)
			}
			for i := range n {
				dst.Str[i] = lit
			}

		case UVecOpConstNull:
			dst.Kind = ins.Kind
			dst.Null.SetAll()

		case UVecOpAdd, UVecOpSub, UVecOpMul, UVecOpDiv, UVecOpMod:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = a.Kind
			for w := range words {
				dst.Null[w] = a.Null[w] | b.Null[w]
			}
			if a.Kind == UVecTypeFloat64 {
				for i := range n {
					if dst.Null.IsNull(i) {
						continue
					}
					switch ins.Op {
					case UVecOpAdd:
						dst.F64[i] = a.F64[i] + b.F64[i]
					case UVecOpSub:
						dst.F64[i] = a.F64[i] - b.F64[i]
					case UVecOpMul:
						dst.F64[i] = a.F64[i] * b.F64[i]
					case UVecOpDiv:
						if b.F64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.F64[i] = a.F64[i] / b.F64[i]
						}
					case UVecOpMod:
						if b.F64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.F64[i] = math.Mod(a.F64[i], b.F64[i])
						}
					}
				}
			} else {
				for i := range n {
					if dst.Null.IsNull(i) {
						continue
					}
					switch ins.Op {
					case UVecOpAdd:
						dst.I64[i] = a.I64[i] + b.I64[i]
					case UVecOpSub:
						dst.I64[i] = a.I64[i] - b.I64[i]
					case UVecOpMul:
						dst.I64[i] = a.I64[i] * b.I64[i]
					case UVecOpDiv:
						if b.I64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.I64[i] = a.I64[i] / b.I64[i]
						}
					case UVecOpMod:
						if b.I64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.I64[i] = a.I64[i] % b.I64[i]
						}
					}
				}
			}

		case UVecOpEq, UVecOpNE, UVecOpLT, UVecOpLE, UVecOpGT, UVecOpGE:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = UVecTypeBool
			for w := range words {
				dst.Null[w] = a.Null[w] | b.Null[w]
			}
			switch a.Kind {
			case UVecTypeFloat64:
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					av, bv := a.F64[i], b.F64[i]
					var ok bool
					switch ins.Op {
					case UVecOpEq:
						ok = av == bv
					case UVecOpNE:
						ok = av != bv
					case UVecOpLT:
						ok = av < bv
					case UVecOpLE:
						ok = av <= bv
					case UVecOpGT:
						ok = av > bv
					case UVecOpGE:
						ok = av >= bv
					}
					if ok {
						dst.I64[i] = 1
					} else {
						dst.I64[i] = 0
					}
				}
			case UVecTypeString:
				arA, arB := regArena(ins.A), regArena(ins.B)
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					var ok bool
					switch ins.Op {
					case UVecOpEq:
						ok = a.Str[i].Equal(b.Str[i], arA, arB)
					case UVecOpNE:
						ok = !a.Str[i].Equal(b.Str[i], arA, arB)
					case UVecOpLT:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) < 0
					case UVecOpLE:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) <= 0
					case UVecOpGT:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) > 0
					case UVecOpGE:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) >= 0
					}
					if ok {
						dst.I64[i] = 1
					} else {
						dst.I64[i] = 0
					}
				}
			default:
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					av, bv := a.I64[i], b.I64[i]
					var ok bool
					switch ins.Op {
					case UVecOpEq:
						ok = av == bv
					case UVecOpNE:
						ok = av != bv
					case UVecOpLT:
						ok = av < bv
					case UVecOpLE:
						ok = av <= bv
					case UVecOpGT:
						ok = av > bv
					case UVecOpGE:
						ok = av >= bv
					}
					if ok {
						dst.I64[i] = 1
					} else {
						dst.I64[i] = 0
					}
				}
			}

		case UVecOpAnd:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = UVecTypeBool
			for i := range n {
				aNull := a.Null.IsNull(i)
				bNull := b.Null.IsNull(i)
				aTrue := !aNull && a.I64[i] != 0
				bTrue := !bNull && b.I64[i] != 0
				aFalse := !aNull && a.I64[i] == 0
				bFalse := !bNull && b.I64[i] == 0
				if aFalse || bFalse {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				} else if aTrue && bTrue {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				}
			}

		case UVecOpOr:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = UVecTypeBool
			for i := range n {
				aNull := a.Null.IsNull(i)
				bNull := b.Null.IsNull(i)
				aTrue := !aNull && a.I64[i] != 0
				bTrue := !bNull && b.I64[i] != 0
				aFalse := !aNull && a.I64[i] == 0
				bFalse := !bNull && b.I64[i] == 0
				if aTrue || bTrue {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else if aFalse && bFalse {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				}
			}

		case UVecOpNot:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
				} else if a.I64[i] == 0 {
					dst.I64[i] = 1
				} else {
					dst.I64[i] = 0
				}
			}

		case UVecOpIsNull:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null.ClearAll()
			for i := range n {
				if a.Null.IsNull(i) {
					dst.I64[i] = 1
				} else {
					dst.I64[i] = 0
				}
			}

		case UVecOpIsNotNull:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null.ClearAll()
			for i := range n {
				if !a.Null.IsNull(i) {
					dst.I64[i] = 1
				} else {
					dst.I64[i] = 0
				}
			}

		case UVecOpCaseWhen:
			cond, thenR, elseR := &vm.Regs[ins.C], &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = thenR.Kind
			arT, arE := regArena(ins.A), regArena(ins.B)
			tInOut := ins.A < 64 && outBacked&(uint64(1)<<uint(ins.A)) != 0
			eInOut := ins.B < 64 && outBacked&(uint64(1)<<uint(ins.B)) != 0
			strFromOut := (thenR.Kind == UVecTypeString) && (tInOut || eInOut)
			setOutBacked(ins.Dst, strFromOut)
			for i := range n {
				takeThen := !cond.Null.IsNull(i) && cond.I64[i] != 0
				src := elseR
				srcAr := arE
				srcInOut := eInOut
				if takeThen {
					src = thenR
					srcAr = arT
					srcInOut = tInOut
				}
				if src.Null.IsNull(i) {
					dst.Null.SetNull(i)
					continue
				}
				dst.Null.SetValid(i)
				switch dst.Kind {
				case UVecTypeFloat64:
					dst.F64[i] = src.F64[i]
				case UVecTypeString:
					sv := src.Str[i]
					if strFromOut && !srcInOut && sv.Len > UVecShortMax {
						var buf [UVecShortMax]byte
						sv = MakeVecStringViewBytes(sv.Bytes(srcAr, &buf), &vm.OutArena)
					}
					dst.Str[i] = sv
				default:
					dst.I64[i] = src.I64[i]
				}
			}

		case UVecOpCoalesce:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = a.Kind
			arA, arB := regArena(ins.A), regArena(ins.B)
			aInOut := ins.A < 64 && outBacked&(uint64(1)<<uint(ins.A)) != 0
			bInOut := ins.B < 64 && outBacked&(uint64(1)<<uint(ins.B)) != 0
			strFromOut := (a.Kind == UVecTypeString) && (aInOut || bInOut)
			setOutBacked(ins.Dst, strFromOut)
			for i := range n {
				src := a
				srcAr := arA
				srcInOut := aInOut
				if a.Null.IsNull(i) {
					src = b
					srcAr = arB
					srcInOut = bInOut
				}
				if src.Null.IsNull(i) {
					dst.Null.SetNull(i)
					continue
				}
				dst.Null.SetValid(i)
				switch dst.Kind {
				case UVecTypeFloat64:
					dst.F64[i] = src.F64[i]
				case UVecTypeString:
					sv := src.Str[i]
					if strFromOut && !srcInOut && sv.Len > UVecShortMax {
						var buf [UVecShortMax]byte
						sv = MakeVecStringViewBytes(sv.Bytes(srcAr, &buf), &vm.OutArena)
					}
					dst.Str[i] = sv
				default:
					dst.I64[i] = src.I64[i]
				}
			}

		case UVecOpInInt64:
			a := &vm.Regs[ins.A]
			set := &prog.InIntSets[ins.ImmLitID]
			dst.Kind = UVecTypeBool
			for i := range n {
				if a.Null.IsNull(i) {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
					continue
				}
				av := a.I64[i]
				found := false
				for _, v := range set.Values {
					if v == av {
						found = true
						break
					}
				}
				if found {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else if set.HasNull {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				}
			}

		case UVecOpInString:
			a := &vm.Regs[ins.A]
			set := &prog.InStrSets[ins.ImmLitID]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			for i := range n {
				if a.Null.IsNull(i) {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
					continue
				}
				av := a.Str[i]
				found := false
				for _, sv := range set.Values {
					if av.Equal(sv, arA, set.Arena) {
						found = true
						break
					}
				}
				if found {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else if set.HasNull {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				}
			}

		case UVecOpLike:
			a := &vm.Regs[ins.A]
			pat := &prog.LikePats[ins.ImmLitID]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			var buf [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
					continue
				}
				if pat.match(a.Str[i], arA, &buf) {
					dst.I64[i] = 1
				} else {
					dst.I64[i] = 0
				}
			}

		case UVecOpStartsWith:
			a := &vm.Regs[ins.A]
			lit := prog.StrLits[ins.ImmLitID]
			var litBuf [UVecShortMax]byte
			litBytes := lit.Bytes(prog.LitArena, &litBuf)
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
					continue
				}
				if a.Str[i].StartsWith(lit, litBytes, arA) {
					dst.I64[i] = 1
				} else {
					dst.I64[i] = 0
				}
			}

		case UVecOpLowerASCII:
			a := &vm.Regs[ins.A]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeString
			dst.Null = a.Null
			setOutBacked(ins.Dst, true)
			var buf [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.Str[i] = VecStringView{}
					continue
				}
				srcB := a.Str[i].Bytes(arA, &buf)
				if len(srcB) == 0 {
					dst.Str[i] = VecStringView{}
					continue
				}
				vm.tmpLower = uvecLowerASCIIInto(srcB, vm.tmpLower)
				dst.Str[i] = MakeVecStringViewBytes(vm.tmpLower, &vm.OutArena)
			}

		case UVecOpSubstr:
			// SQL 1-based SUBSTR(a, B=start, C=length; C<=0 means to end when ImmI64==0).
			a := &vm.Regs[ins.A]
			arA := regArena(ins.A)
			start1 := ins.B
			length := ins.C
			hasLen := ins.ImmI64 != 0
			dst.Kind = UVecTypeString
			dst.Null = a.Null
			setOutBacked(ins.Dst, true)
			var buf [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.Str[i] = VecStringView{}
					continue
				}
				srcB := a.Str[i].Bytes(arA, &buf)
				if hasLen && length <= 0 {
					dst.Str[i] = VecStringView{}
					continue
				}
				sIdx := start1 - 1
				if sIdx < 0 {
					if hasLen {
						lengthAdj := length + sIdx
						if lengthAdj <= 0 {
							dst.Str[i] = VecStringView{}
							continue
						}
						if lengthAdj > len(srcB) {
							lengthAdj = len(srcB)
						}
						dst.Str[i] = MakeVecStringViewBytes(srcB[:lengthAdj], &vm.OutArena)
						continue
					}
					sIdx = 0
				}
				if sIdx >= len(srcB) {
					dst.Str[i] = VecStringView{}
					continue
				}
				end := len(srcB)
				if hasLen && sIdx+length < end {
					end = sIdx + length
				}
				dst.Str[i] = MakeVecStringViewBytes(srcB[sIdx:end], &vm.OutArena)
			}

		case UVecOpDateTrunc:
			a := &vm.Regs[ins.A]
			dst.Kind = a.Kind
			dst.Null = a.Null
			if a.Kind == UVecTypeDate {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecDateTruncDay(a.I64[i], ins.Unit)
					}
				}
			} else {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecDateTruncMicros(a.I64[i], ins.Unit)
					}
				}
			}

		case UVecOpExtract:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeInt64
			dst.Null = a.Null
			if a.Kind == UVecTypeDate {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecExtractFromDays(a.I64[i], ins.Unit)
					}
				}
			} else {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecExtractFromMicros(a.I64[i], ins.Unit)
					}
				}
			}

		default:
			return ErrUVecInvalidProgram
		}
	}
	return nil
}

// FilterInto appends all row indices in [0, rows) where condReg is strictly TRUE
// (non-NULL and I64[i] != 0) into dst[:0]. Zero allocations.
func (vm *UniversalVecVM) FilterInto(dst []uint16, condReg, rows int) []uint16 {
	dst = dst[:0]
	if condReg < 0 || condReg >= len(vm.Regs) {
		return dst
	}
	r := &vm.Regs[condReg]
	for i := range rows {
		if !r.Null.IsNull(i) && r.I64[i] != 0 {
			dst = append(dst, uint16(i))
		}
	}
	return dst
}

// ============================================================================
// 5. Universal Composite Multi-Key Hash GROUP BY (8-way SWAR, 0 unsafe, noscan)
// ============================================================================

// UVecAggState holds exact per-group aggregates for COUNT, SUM, MIN, MAX, AVG,
// and exact COUNT(DISTINCT). 100% pointer-free (noscan).
type UVecAggState struct {
	Count         uint64
	ValCount      uint64
	DistinctCount uint64
	SumInt        int64
	MinInt        int64
	MaxInt        int64
	SumF64        float64
	MinF64        float64
	MaxF64        float64
}

// Avg returns the exact arithmetic mean for the group (0 when ValCount == 0).
func (a UVecAggState) Avg() float64 {
	if a.ValCount == 0 {
		return 0
	}
	return a.SumF64 / float64(a.ValCount)
}

// uvecDistinctTable tracks unique (groupID, valKeyBytes) entries in a flat
// 100% noscan 8-way SWAR hash table for exact COUNT(DISTINCT).
type uvecDistinctTable struct {
	ctrls     []uint64
	slots     []uint32 // 1-based entry index
	groupMask uint64
	count     int
	limit     int

	entGroup []uint32
	entOff   []uint32
	entLen   []uint32
	entHash  []uint64
	arena    []byte
}

func (d *uvecDistinctTable) reset(est int) {
	if est < 16 {
		est = 16
	}
	groups := uvecNextGroupCount(est)
	totalSlots := groups * uvecGroupWidth
	if cap(d.ctrls) < groups {
		d.ctrls = make([]uint64, groups)
	} else {
		d.ctrls = d.ctrls[:groups]
	}
	for i := range d.ctrls {
		d.ctrls[i] = uvecCtrlEmpty
	}
	if cap(d.slots) < totalSlots {
		d.slots = make([]uint32, totalSlots)
	} else {
		d.slots = d.slots[:totalSlots]
		clear(d.slots)
	}
	d.groupMask = uint64(groups - 1)
	d.count = 0
	d.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen
	d.entGroup = d.entGroup[:0]
	d.entOff = d.entOff[:0]
	d.entLen = d.entLen[:0]
	d.entHash = d.entHash[:0]
	d.arena = d.arena[:0]
}

func (d *uvecDistinctTable) grow() {
	newGroups := len(d.ctrls) * 2
	if newGroups < 1 {
		newGroups = 1
	}
	totalSlots := newGroups * uvecGroupWidth
	d.ctrls = make([]uint64, newGroups)
	for i := range d.ctrls {
		d.ctrls[i] = uvecCtrlEmpty
	}
	d.slots = make([]uint32, totalSlots)
	d.groupMask = uint64(newGroups - 1)
	d.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen

	for i := range d.count {
		h := d.entHash[i]
		tag := uint8((h >> 32) & 0x7f)
		g := h & d.groupMask
		for {
			cw := d.ctrls[g]
			if emp := cw & uvecCtrlEmpty; emp != 0 {
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				d.ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				d.slots[int(g*uvecGroupWidth)+lane] = uint32(i + 1)
				break
			}
			g = (g + 1) & d.groupMask
		}
	}
}

func (d *uvecDistinctTable) add(groupID uint32, valBytes []byte) bool {
	h := uvecHashBytes(valBytes, uvecHashSeed^uint64(groupID)*uvecHashK2)
	tag := uint8((h >> 32) & 0x7f)
	g := h & d.groupMask
	for {
		cw := d.ctrls[g]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			eid := d.slots[int(g*uvecGroupWidth)+lane] - 1
			if d.entGroup[eid] == groupID &&
				d.entHash[eid] == h &&
				int(d.entLen[eid]) == len(valBytes) &&
				bytes.Equal(d.arena[d.entOff[eid]:d.entOff[eid]+d.entLen[eid]], valBytes) {
				return false
			}
		}
		if emp := cw & uvecCtrlEmpty; emp != 0 {
			if d.count >= d.limit {
				d.grow()
				g = h & d.groupMask
				continue
			}
			lane := bits.TrailingZeros64(emp) >> 3
			shift := uint(lane * 8)
			d.ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			off := uint32(len(d.arena))
			d.arena = append(d.arena, valBytes...)
			d.entGroup = append(d.entGroup, groupID)
			d.entOff = append(d.entOff, off)
			d.entLen = append(d.entLen, uint32(len(valBytes)))
			d.entHash = append(d.entHash, h)
			d.count++
			d.slots[int(g*uvecGroupWidth)+lane] = uint32(d.count)
			return true
		}
		g = (g + 1) & d.groupMask
	}
}

func uvecMatchTag8(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (uvecSWAROnes * uint64(tag))
	return ^(((x & uvecSWARLows) + uvecSWARLows) | x) & uvecCtrlEmpty
}

func uvecNextGroupCount(distinctEst int) int {
	if distinctEst < 1 {
		distinctEst = 1
	}
	needSlots := (uint64(distinctEst)*uvecMaxLoadDen + uvecMaxLoadNum - 1) / uvecMaxLoadNum
	needGroups := (needSlots + uvecGroupWidth - 1) / uvecGroupWidth
	groups := 1
	for uint64(groups) < needGroups {
		groups <<= 1
	}
	return groups
}

func uvecCanonicalFloat64Bits(f float64) uint64 {
	if math.IsNaN(f) {
		return 0x7ff8000000000001
	}
	if f == 0 {
		return 0 // normalize -0.0 and +0.0 identically for GROUP BY
	}
	return math.Float64bits(f)
}

// UniversalGroupBy is a 100% pointer-free (noscan) 8-way SWAR composite
// multi-key hash aggregation table supporting arbitrary combinations of
// int64, float64, GermanString, date, timestamp, and nullable keys.
type UniversalGroupBy struct {
	ctrls     []uint64
	slots     []uint32 // 1-based group index
	groupMask uint64
	limit     int

	// Dense per-group metadata (100% noscan).
	KeyOff   []uint32
	KeyLen   []uint32
	KeyHash  []uint64
	KeyArena []byte
	Aggs     []UVecAggState

	trackDistinct bool
	distinct      uvecDistinctTable

	keyScratch [256]byte
	keyBuf     []byte
	valScratch [16]byte
	strBuf     [UVecShortMax]byte
}

// NewUniversalGroupBy constructs a reusable composite GROUP BY table sized for
// capHint distinct groups.
func NewUniversalGroupBy(capHint int, trackDistinct bool) *UniversalGroupBy {
	g := &UniversalGroupBy{
		trackDistinct: trackDistinct,
	}
	g.Reset(capHint)
	return g
}

// Len returns the number of distinct composite groups.
func (g *UniversalGroupBy) Len() int { return len(g.Aggs) }

// Reset clears all groups while retaining all flat slabs for 0 B/0 warm reuse.
func (g *UniversalGroupBy) Reset(capHint int) {
	if capHint < 16 {
		capHint = 16
	}
	if len(g.ctrls) == 0 || capHint > g.limit {
		groups := uvecNextGroupCount(capHint)
		totalSlots := groups * uvecGroupWidth
		if cap(g.ctrls) < groups {
			g.ctrls = make([]uint64, groups)
		} else {
			g.ctrls = g.ctrls[:groups]
		}
		if cap(g.slots) < totalSlots {
			g.slots = make([]uint32, totalSlots)
		} else {
			g.slots = g.slots[:totalSlots]
		}
		g.groupMask = uint64(groups - 1)
		g.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen
	}
	for i := range g.ctrls {
		g.ctrls[i] = uvecCtrlEmpty
	}
	clear(g.slots)
	g.KeyOff = g.KeyOff[:0]
	g.KeyLen = g.KeyLen[:0]
	g.KeyHash = g.KeyHash[:0]
	g.KeyArena = g.KeyArena[:0]
	g.Aggs = g.Aggs[:0]
	if g.trackDistinct {
		g.distinct.reset(capHint)
	}
}

func (g *UniversalGroupBy) grow() {
	newGroups := len(g.ctrls) * 2
	if newGroups < 1 {
		newGroups = 1
	}
	totalSlots := newGroups * uvecGroupWidth
	g.ctrls = make([]uint64, newGroups)
	for i := range g.ctrls {
		g.ctrls[i] = uvecCtrlEmpty
	}
	g.slots = make([]uint32, totalSlots)
	g.groupMask = uint64(newGroups - 1)
	g.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen

	for i := range len(g.Aggs) {
		h := g.KeyHash[i]
		tag := uint8((h >> 32) & 0x7f)
		grp := h & g.groupMask
		for {
			cw := g.ctrls[grp]
			if emp := cw & uvecCtrlEmpty; emp != 0 {
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				g.ctrls[grp] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				g.slots[int(grp*uvecGroupWidth)+lane] = uint32(i + 1)
				break
			}
			grp = (grp + 1) & g.groupMask
		}
	}
}

// encodeRowKey writes canonical composite key bytes into g.keyBuf (NULL=0x00,
// non-NULL=0x01 + canonical payload) so NULL==NULL, -0.0==+0.0, and NaN==NaN.
func (g *UniversalGroupBy) encodeRowKey(keyCols []UVecReg, row int, strArena []byte) []byte {
	dst := g.keyScratch[:0]
	if len(g.keyBuf) > 0 {
		dst = g.keyBuf[:0]
	}
	for i := range keyCols {
		c := &keyCols[i]
		if c.Null.IsNull(row) {
			dst = append(dst, 0x00)
			continue
		}
		dst = append(dst, 0x01)
		switch c.Kind {
		case UVecTypeFloat64:
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], uvecCanonicalFloat64Bits(c.F64[row]))
			dst = append(dst, tmp[:]...)
		case UVecTypeString:
			sb := c.Str[row].Bytes(strArena, &g.strBuf)
			var ltmp [4]byte
			binary.LittleEndian.PutUint32(ltmp[:], uint32(len(sb)))
			dst = append(dst, ltmp[:]...)
			dst = append(dst, sb...)
		default:
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], uint64(c.I64[row]))
			dst = append(dst, tmp[:]...)
		}
	}
	if len(dst) > len(g.keyScratch) {
		g.keyBuf = dst
	}
	return dst
}

// findOrInsertGroup locates or inserts the composite key encoded in keyBytes.
func (g *UniversalGroupBy) findOrInsertGroup(keyBytes []byte) uint32 {
	h := uvecHashBytes(keyBytes, uvecHashSeed)
	tag := uint8((h >> 32) & 0x7f)
	grp := h & g.groupMask
	for {
		cw := g.ctrls[grp]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			gid := g.slots[int(grp*uvecGroupWidth)+lane] - 1
			if g.KeyHash[gid] == h &&
				int(g.KeyLen[gid]) == len(keyBytes) &&
				bytes.Equal(g.KeyArena[g.KeyOff[gid]:g.KeyOff[gid]+g.KeyLen[gid]], keyBytes) {
				return gid
			}
		}
		if emp := cw & uvecCtrlEmpty; emp != 0 {
			if len(g.Aggs) >= g.limit {
				g.grow()
				grp = h & g.groupMask
				continue
			}
			lane := bits.TrailingZeros64(emp) >> 3
			shift := uint(lane * 8)
			g.ctrls[grp] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			off := uint32(len(g.KeyArena))
			g.KeyArena = append(g.KeyArena, keyBytes...)
			g.KeyOff = append(g.KeyOff, off)
			g.KeyLen = append(g.KeyLen, uint32(len(keyBytes)))
			g.KeyHash = append(g.KeyHash, h)
			g.Aggs = append(g.Aggs, UVecAggState{})
			gid := uint32(len(g.Aggs) - 1)
			g.slots[int(grp*uvecGroupWidth)+lane] = gid + 1
			return gid
		}
		grp = (grp + 1) & g.groupMask
	}
}

// AddBatch aggregates up to 1,024 rows across arbitrary composite keyCols,
// optional valCol (nil for COUNT(*)), and optional selection vector sel.
// Warm calls execute with 0 B/op, 0 allocs/op.
func (g *UniversalGroupBy) AddBatch(
	keyCols []UVecReg,
	valCol *UVecReg,
	rows int,
	sel []uint16,
	strArena []byte,
) {
	applyRow := func(r int) {
		kb := g.encodeRowKey(keyCols, r, strArena)
		gid := g.findOrInsertGroup(kb)
		ag := &g.Aggs[gid]
		ag.Count++
		if valCol == nil || valCol.Null.IsNull(r) {
			return
		}
		switch valCol.Kind {
		case UVecTypeFloat64:
			fv := valCol.F64[r]
			if ag.ValCount == 0 {
				ag.SumF64 = fv
				ag.MinF64 = fv
				ag.MaxF64 = fv
			} else {
				ag.SumF64 += fv
				if fv < ag.MinF64 {
					ag.MinF64 = fv
				}
				if fv > ag.MaxF64 {
					ag.MaxF64 = fv
				}
			}
			ag.ValCount++
			if g.trackDistinct {
				binary.LittleEndian.PutUint64(g.valScratch[:8], uvecCanonicalFloat64Bits(fv))
				if g.distinct.add(gid, g.valScratch[:8]) {
					ag.DistinctCount++
				}
			}
		case UVecTypeString:
			sb := valCol.Str[r].Bytes(strArena, &g.strBuf)
			ag.ValCount++
			if g.trackDistinct && g.distinct.add(gid, sb) {
				ag.DistinctCount++
			}
		default:
			iv := valCol.I64[r]
			fv := float64(iv)
			if ag.ValCount == 0 {
				ag.SumInt = iv
				ag.MinInt = iv
				ag.MaxInt = iv
				ag.SumF64 = fv
				ag.MinF64 = fv
				ag.MaxF64 = fv
			} else {
				ag.SumInt += iv
				if iv < ag.MinInt {
					ag.MinInt = iv
				}
				if iv > ag.MaxInt {
					ag.MaxInt = iv
				}
				ag.SumF64 += fv
				if fv < ag.MinF64 {
					ag.MinF64 = fv
				}
				if fv > ag.MaxF64 {
					ag.MaxF64 = fv
				}
			}
			ag.ValCount++
			if g.trackDistinct {
				binary.LittleEndian.PutUint64(g.valScratch[:8], uint64(iv))
				if g.distinct.add(gid, g.valScratch[:8]) {
					ag.DistinctCount++
				}
			}
		}
	}

	if sel != nil {
		for _, r := range sel {
			applyRow(int(r))
		}
		return
	}
	for r := range rows {
		applyRow(r)
	}
}

// Lookup returns the aggregate state for the composite key encoded by keyCols[row].
func (g *UniversalGroupBy) Lookup(keyCols []UVecReg, row int, strArena []byte) (UVecAggState, bool) {
	kb := g.encodeRowKey(keyCols, row, strArena)
	h := uvecHashBytes(kb, uvecHashSeed)
	tag := uint8((h >> 32) & 0x7f)
	grp := h & g.groupMask
	for {
		cw := g.ctrls[grp]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			gid := g.slots[int(grp*uvecGroupWidth)+lane] - 1
			if g.KeyHash[gid] == h &&
				int(g.KeyLen[gid]) == len(kb) &&
				bytes.Equal(g.KeyArena[g.KeyOff[gid]:g.KeyOff[gid]+g.KeyLen[gid]], kb) {
				return g.Aggs[gid], true
			}
		}
		if cw&uvecCtrlEmpty != 0 {
			return UVecAggState{}, false
		}
		grp = (grp + 1) & g.groupMask
	}
}
