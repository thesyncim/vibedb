package storeio

import (
	"encoding/binary"
	"math/bits"
)

// LeafZoneSize is the fixed wire size of one encoded column zone map:
//
//	[0..8)   Min   (int64 for LeafZoneInt; big-endian 8-byte prefix for LeafZoneBytes)
//	[8..16)  Max   (int64 for LeafZoneInt; big-endian 8-byte prefix for LeafZoneBytes)
//	[16..24) Bloom (64-bit 2-hash Bloom filter over non-null values)
//
// At 24 bytes per leaf column, overhead is 0.19 B/row at 128 rows/leaf and
// 0.006 B/row at 4,096 rows/leaf.
const LeafZoneSize = 24

// LeafZoneKind identifies the domain stored in a LeafZone.
type LeafZoneKind uint8

const (
	LeafZoneNone LeafZoneKind = iota
	LeafZoneInt
	LeafZoneBytes
)

// LeafZone flag bits stored in the caller's leaf header byte.
const (
	LeafZoneFlagPresent  uint8 = 1 << 0
	LeafZoneFlagHasNull  uint8 = 1 << 1
	LeafZoneFlagAllNull  uint8 = 1 << 2
	LeafZoneFlagConstant uint8 = 1 << 3
	LeafZoneFlagHasBloom uint8 = 1 << 4
)

// LeafZone is an immutable decoded column summary for one compact leaf.
type LeafZone struct {
	Kind  LeafZoneKind
	Flags uint8
	Min   int64  // valid for LeafZoneInt when !AllNull
	Max   int64  // valid for LeafZoneInt when !AllNull
	Min8  uint64 // big-endian 8-byte prefix for LeafZoneBytes when !AllNull
	Max8  uint64 // big-endian 8-byte prefix for LeafZoneBytes when !AllNull
	Bloom uint64 // 64-bit Bloom filter when LeafZoneFlagHasBloom is set
}

// LeafZoneBuilder accumulates exact min/max and a 64-bit Bloom filter for one
// column during leaf encoding with zero allocations.
type LeafZoneBuilder struct {
	kind     LeafZoneKind
	flags    uint8
	hasValue bool
	distinct uint16 // saturated count of Bloom insertions
	minInt   int64
	maxInt   int64
	min8     uint64
	max8     uint64
	bloom    uint64
}

// Reset prepares the builder for a new leaf column of kind k.
func (b *LeafZoneBuilder) Reset(k LeafZoneKind) {
	*b = LeafZoneBuilder{kind: k}
}

// AddNull records a null/missing value.
func (b *LeafZoneBuilder) AddNull() {
	b.flags |= LeafZoneFlagHasNull
}

// AddInt records a non-null int64 value (including timestamps stored as int64).
func (b *LeafZoneBuilder) AddInt(v int64) {
	if !b.hasValue {
		b.hasValue = true
		b.minInt = v
		b.maxInt = v
	} else {
		if v < b.minInt {
			b.minInt = v
		}
		if v > b.maxInt {
			b.maxInt = v
		}
	}
	h := zoneHashUint64(uint64(v))
	bit := zoneBloomMask(h)
	if b.bloom&bit != bit {
		b.bloom |= bit
		if b.distinct < 65535 {
			b.distinct++
		}
	}
}

// AddBytes records a non-null byte slice (UTF-8 string, UUID, IP, or dict value).
func (b *LeafZoneBuilder) AddBytes(v []byte) {
	p := zoneBytesPrefix8(v)
	if !b.hasValue {
		b.hasValue = true
		b.min8 = p
		b.max8 = p
	} else {
		if p < b.min8 {
			b.min8 = p
		}
		if p > b.max8 {
			b.max8 = p
		}
	}
	h := zoneHashBytes(v)
	bit := zoneBloomMask(h)
	if b.bloom&bit != bit {
		b.bloom |= bit
		if b.distinct < 65535 {
			b.distinct++
		}
	}
}

// Flags returns the compact metadata flag byte for the accumulated leaf.
func (b *LeafZoneBuilder) Flags() uint8 {
	flags := b.flags | LeafZoneFlagPresent
	if !b.hasValue {
		if flags&LeafZoneFlagHasNull != 0 {
			return flags | LeafZoneFlagAllNull
		}
		return flags | LeafZoneFlagAllNull
	}
	switch b.kind {
	case LeafZoneInt:
		if b.minInt == b.maxInt {
			flags |= LeafZoneFlagConstant
		}
	case LeafZoneBytes:
		// Bytes with equal 8-byte prefixes may still differ after byte 8,
		// so only emit HasBloom when the filter is not saturated.
	}
	if b.bloom != 0 && b.bloom != ^uint64(0) {
		flags |= LeafZoneFlagHasBloom
	}
	return flags
}

// EncodeInto appends the fixed 24-byte zone map to dst and returns the new
// slice plus its flag byte. Allocates nothing when cap(dst)-len(dst) >= 24.
func (b *LeafZoneBuilder) EncodeInto(dst []byte) ([]byte, uint8) {
	flags := b.Flags()
	var buf [LeafZoneSize]byte
	switch b.kind {
	case LeafZoneInt:
		binary.LittleEndian.PutUint64(buf[0:8], uint64(b.minInt))
		binary.LittleEndian.PutUint64(buf[8:16], uint64(b.maxInt))
	case LeafZoneBytes:
		binary.LittleEndian.PutUint64(buf[0:8], b.min8)
		binary.LittleEndian.PutUint64(buf[8:16], b.max8)
	}
	binary.LittleEndian.PutUint64(buf[16:24], b.bloom)
	return append(dst, buf[:]...), flags
}

// DecodeLeafZone decodes a 24-byte zone map. It fails closed on unknown kind,
// truncated input, or inconsistent flags.
func DecodeLeafZone(src []byte, kind LeafZoneKind, flags uint8) (LeafZone, bool) {
	if len(src) < LeafZoneSize {
		return LeafZone{}, false
	}
	if kind != LeafZoneInt && kind != LeafZoneBytes {
		return LeafZone{}, false
	}
	if flags&LeafZoneFlagPresent == 0 {
		return LeafZone{}, false
	}
	z := LeafZone{
		Kind:  kind,
		Flags: flags,
		Bloom: binary.LittleEndian.Uint64(src[16:24]),
	}
	lo := binary.LittleEndian.Uint64(src[0:8])
	hi := binary.LittleEndian.Uint64(src[8:16])
	if flags&LeafZoneFlagAllNull != 0 {
		return z, true
	}
	if kind == LeafZoneInt {
		z.Min = int64(lo)
		z.Max = int64(hi)
		if z.Min > z.Max {
			return LeafZone{}, false
		}
		if flags&LeafZoneFlagConstant != 0 && z.Min != z.Max {
			return LeafZone{}, false
		}
	} else {
		z.Min8 = lo
		z.Max8 = hi
		if z.Min8 > z.Max8 {
			return LeafZone{}, false
		}
	}
	return z, true
}

// MayMatchIsNull reports whether the leaf may contain any null/missing row.
func (z LeafZone) MayMatchIsNull() bool {
	return z.Flags&(LeafZoneFlagHasNull|LeafZoneFlagAllNull) != 0
}

// MayMatchNotNull reports whether the leaf may contain any non-null row.
func (z LeafZone) MayMatchNotNull() bool {
	return z.Flags&LeafZoneFlagAllNull == 0
}

// MayMatchIntEq reports whether the leaf may contain v. Zero false negatives.
func (z LeafZone) MayMatchIntEq(v int64) bool {
	if z.Kind != LeafZoneInt || z.Flags&LeafZoneFlagAllNull != 0 {
		return false
	}
	if v < z.Min || v > z.Max {
		return false
	}
	if z.Flags&LeafZoneFlagConstant != 0 {
		return true
	}
	if z.Flags&LeafZoneFlagHasBloom != 0 {
		mask := zoneBloomMask(zoneHashUint64(uint64(v)))
		return z.Bloom&mask == mask
	}
	return true
}

// MayMatchIntRange reports whether [Min, Max] intersects the specified range.
// Zero false negatives.
func (z LeafZone) MayMatchIntRange(lo, hi int64, loIncl, hiIncl bool) bool {
	if z.Kind != LeafZoneInt || z.Flags&LeafZoneFlagAllNull != 0 {
		return false
	}
	if loIncl {
		if z.Max < lo {
			return false
		}
	} else {
		if z.Max <= lo {
			return false
		}
	}
	if hiIncl {
		if z.Min > hi {
			return false
		}
	} else {
		if z.Min >= hi {
			return false
		}
	}
	return true
}

// MayMatchIntOrder reports whether any value in [Min, Max] may satisfy op target.
func (z LeafZone) MayMatchIntOrder(op UnifiedIntegerOrder, target int64) bool {
	if z.Kind != LeafZoneInt || z.Flags&LeafZoneFlagAllNull != 0 {
		return false
	}
	switch op {
	case UnifiedIntegerLess:
		return z.Min < target
	case UnifiedIntegerLessEqual:
		return z.Min <= target
	case UnifiedIntegerGreater:
		return z.Max > target
	case UnifiedIntegerGreaterEqual:
		return z.Max >= target
	default:
		return true
	}
}

// MayMatchBytesEq reports whether the leaf may contain v. Zero false negatives.
func (z LeafZone) MayMatchBytesEq(v []byte) bool {
	if z.Kind != LeafZoneBytes || z.Flags&LeafZoneFlagAllNull != 0 {
		return false
	}
	p := zoneBytesPrefix8(v)
	if p < z.Min8 || p > z.Max8 {
		return false
	}
	if z.Flags&LeafZoneFlagHasBloom != 0 {
		mask := zoneBloomMask(zoneHashBytes(v))
		return z.Bloom&mask == mask
	}
	return true
}

// MayMatchBytesRange reports whether any value in [Min8, Max8] may overlap
// [lo, hi] using conservative 8-byte unsigned prefix bounds. Zero false negatives.
func (z LeafZone) MayMatchBytesRange(lo, hi []byte) bool {
	if z.Kind != LeafZoneBytes || z.Flags&LeafZoneFlagAllNull != 0 {
		return false
	}
	if len(lo) > 0 && z.Max8 < zoneBytesPrefix8(lo) {
		return false
	}
	if len(hi) > 0 && z.Min8 > zoneBytesPrefix8(hi) {
		return false
	}
	return true
}

// FilterLeafZonesIntRange appends the indices of all leaves whose [mins[i], maxs[i]]
// overlaps the closed interval [lo, hi]. Caller owns out (zero allocs warm).
func FilterLeafZonesIntRange(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	n := min(len(mins), len(maxs))
	if n == 0 || lo > hi {
		return out[:0]
	}
	return filterLeafZonesIntRangeImpl(mins[:n], maxs[:n], lo, hi, out[:0])
}

// FilterLeafZonesIntEq appends the indices of all leaves where
// mins[i] <= target <= maxs[i] and blooms[i] matches target's 2-bit mask.
// Caller owns out (zero allocs warm).
func FilterLeafZonesIntEq(mins, maxs []int64, blooms []uint64, target int64, out []uint32) []uint32 {
	n := min(len(mins), len(maxs), len(blooms))
	if n == 0 {
		return out[:0]
	}
	mask := zoneBloomMask(zoneHashUint64(uint64(target)))
	return filterLeafZonesIntEqImpl(mins[:n], maxs[:n], blooms[:n], target, mask, out[:0])
}

func filterLeafZonesIntRangeScalar(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	for i := range mins {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	return out
}

func filterLeafZonesIntEqScalar(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	for i := range mins {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

// zoneBytesPrefix8 packs up to the first 8 bytes of v into a big-endian uint64,
// zero-padded on the right, so unsigned comparison preserves lexicographic order.
func zoneBytesPrefix8(v []byte) uint64 {
	if len(v) >= 8 {
		return binary.BigEndian.Uint64(v[:8])
	}
	var buf [8]byte
	copy(buf[:], v)
	return binary.BigEndian.Uint64(buf[:])
}

// zoneHashUint64 is a fast invertible 64-bit mixer (splitmix64).
func zoneHashUint64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// zoneHashBytes computes a fast zero-alloc 64-bit FNV-1a-mixed hash.
func zoneHashBytes(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return zoneHashUint64(h)
}

// zoneBloomMask selects 2 independent bits in a 64-bit word (1 per 32-bit half).
func zoneBloomMask(h uint64) uint64 {
	b0 := uint64(1) << (h & 31)
	b1 := uint64(1) << (32 + ((h >> 32) & 31))
	return b0 | b1
}

// Ensure bits import is kept clean if used by future helpers.
var _ = bits.OnesCount64
