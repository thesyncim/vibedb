package query

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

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

func makeVecStringView[S ~string | ~[]byte](s S, arena *[]byte) VecStringView {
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

// MakeVecStringView packs s into a VecStringView, appending to *arena only
// when len(s) > 12. Zero allocations when *arena has spare capacity.
func MakeVecStringView(s string, arena *[]byte) VecStringView {
	return makeVecStringView(s, arena)
}

// MakeVecStringViewBytes packs b into a VecStringView, appending to *arena only
// when len(b) > 12.
func MakeVecStringViewBytes(b []byte, arena *[]byte) VecStringView {
	return makeVecStringView(b, arena)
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
	return bytes.HasPrefix(v.Bytes(arena, &buf)[4:], litBytes[4:])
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

// uvecLowerASCIIFixed lowercases ASCII 'A'..'Z' from src into dst (len(dst) == len(src))
// using 8-byte borrow-free SWAR while passing non-ASCII bytes verbatim.
func uvecLowerASCIIFixed(src, dst []byte) {
	n := len(src)
	const (
		addA = uint64(0x3f3f3f3f3f3f3f3f) // 0x80 - 'A'
		addZ = uint64(0x2525252525252525) // 0x80 - ('Z'+1)
	)
	i := 0
	for i+8 <= n {
		w := binary.LittleEndian.Uint64(src[i:])
		low := w & uvecSWARLows
		geA := (low + addA) & uvecCtrlEmpty
		gtZ := (low + addZ) & uvecCtrlEmpty
		isUpper := (^w & uvecCtrlEmpty) & geA & ^gtZ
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
}

// uvecLowerASCIIInto lowercases ASCII 'A'..'Z' in src into dst using 8-byte
// borrow-free SWAR while passing every non-ASCII/UTF-8 byte (>= 0x80) verbatim.
func uvecLowerASCIIInto(src, dst []byte) []byte {
	n := len(src)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	uvecLowerASCIIFixed(src, dst)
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
		if m := ^(((w & uvecSWARLows) + uvecSWARLows) | w) & uvecCtrlEmpty; m != 0 {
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
	if !uvecHasWildcard(pb) {
		var tmp []byte
		return uvecCompiledLike{mode: uvecLikeExact, lit: pb, view: MakeVecStringViewBytes(pb, &tmp), pat: pb}
	}
	if len(pb) == 1 && pb[0] == '%' {
		return uvecCompiledLike{mode: uvecLikeAny, pat: pb}
	}
	if pb[len(pb)-1] == '%' && !uvecHasWildcard(pb[:len(pb)-1]) {
		lit := pb[:len(pb)-1]
		var tmp []byte
		return uvecCompiledLike{mode: uvecLikePrefix, lit: lit, view: MakeVecStringViewBytes(lit, &tmp), pat: pb}
	}
	if pb[0] == '%' && !uvecHasWildcard(pb[1:]) {
		return uvecCompiledLike{mode: uvecLikeSuffix, lit: pb[1:], pat: pb}
	}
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
		return int(v.Len) >= len(c.lit) && bytes.HasSuffix(v.Bytes(arena, buf), c.lit)
	case uvecLikeContains:
		return int(v.Len) >= len(c.lit) && uvecIndexSWAR(v.Bytes(arena, buf), c.lit) >= 0
	default:
		return uvecMatchLikeGeneral(v.Bytes(arena, buf), c.pat)
	}
}

// uvecMatchLikeGeneral implements O(n+m) average SQL LIKE ('%', '_') matching
// with zero allocations and UTF-8 rune awareness for '_'.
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

const (
	uvecMicrosPerDay    int64 = 86_400 * 1_000_000
	uvecMicrosPerHour   int64 = 3_600 * 1_000_000
	uvecMicrosPerMinute int64 = 60 * 1_000_000
	uvecMicrosPerSecond int64 = 1_000_000
)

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

func uvecDateTruncDay(days int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitYear:
		y, _, _ := uvecCivilFromDays(days)
		return uvecDaysFromCivil(y, 1, 1)
	case UVecUnitQuarter:
		y, m, _ := uvecCivilFromDays(days)
		return uvecDaysFromCivil(y, ((m-1)/3)*3+1, 1)
	case UVecUnitMonth:
		y, m, _ := uvecCivilFromDays(days)
		return uvecDaysFromCivil(y, m, 1)
	case UVecUnitWeek:
		dowMon := ((days+3)%7 + 7) % 7
		return days - dowMon
	default:
		return days
	}
}

func uvecDateTruncMicros(us int64, unit UVecTimeUnit) int64 {
	switch unit {
	case UVecUnitMinute:
		return uvecFloorDiv(us, uvecMicrosPerMinute) * uvecMicrosPerMinute
	case UVecUnitHour:
		return uvecFloorDiv(us, uvecMicrosPerHour) * uvecMicrosPerHour
	case UVecUnitDay:
		return uvecFloorDiv(us, uvecMicrosPerDay) * uvecMicrosPerDay
	case UVecUnitWeek, UVecUnitMonth, UVecUnitQuarter, UVecUnitYear:
		return uvecDateTruncDay(uvecFloorDiv(us, uvecMicrosPerDay), unit) * uvecMicrosPerDay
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
		return (us - uvecFloorDiv(us, uvecMicrosPerDay)*uvecMicrosPerDay) / uvecMicrosPerHour
	case UVecUnitMinute:
		return (us - uvecFloorDiv(us, uvecMicrosPerHour)*uvecMicrosPerHour) / uvecMicrosPerMinute
	case UVecUnitSecond:
		return (us - uvecFloorDiv(us, uvecMicrosPerMinute)*uvecMicrosPerMinute) / uvecMicrosPerSecond
	case UVecUnitEpoch:
		return uvecFloorDiv(us, uvecMicrosPerSecond)
	default:
		return 0
	}
}
