package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"slices"
)

// VZM2 implements 2D/3D space-filling curve clustering (Morton Z-Order and
// Hilbert curves) paired with a compact, pointer-free (noscan) SoA per-leaf
// multi-dimensional min/max + 64-bit Bloom zone-map pruner.
//
// Wire layout ("VZM2", 24-byte header + CRC32C over payload):
//
//	[0..4)   magic "VZM2"
//	[4]      version (1)
//	[5]      dims (2 or 3)
//	[6]      curve (VZM2CurveMorton or VZM2CurveHilbert)
//	[7]      flags (0)
//	[8..12)  numLeaves (uint32 LE)
//	[12..16) reserved (0)
//	[16..20) payloadLen (uint32 LE)
//	[20..24) crc32c (Castagnoli LE over payload)
//
// Payload (little-endian, dimension-major SoA for linear streaming):
//
//	mins[dims * numLeaves]     int64
//	maxs[dims * numLeaves]     int64
//	blooms[dims * numLeaves]   uint64
//	rowCounts[numLeaves]       uint32
//	flags[dims * numLeaves]    uint8
//
// Per-leaf overhead is 54 bytes (2D) or 79 bytes (3D): 0.42–0.62 B/row at
// 128 rows/leaf and 0.013–0.019 B/row at 4,096 rows/leaf, with zero secondary
// index storage overhead.
const (
	vzm2Magic0  = 'V'
	vzm2Magic1  = 'Z'
	vzm2Magic2  = 'M'
	vzm2Magic3  = '2'
	vzm2Version = 1
	vzm2HdrLen  = 24

	// VZM2MaxDims is the maximum dimensionality supported by VZM2.
	VZM2MaxDims = 3
	// VZM2Bits3D is the per-axis precision of 3D Morton/Hilbert curves (3*21 = 63 bits).
	VZM2Bits3D = 21
	// VZM2MaxCoord3D is the maximum valid coordinate per axis for 3D curves (2^21 - 1).
	VZM2MaxCoord3D = (1 << VZM2Bits3D) - 1
)

// VZM2Curve identifies the space-filling curve ordering used to cluster leaves.
type VZM2Curve uint8

const (
	VZM2CurveMorton VZM2Curve = iota
	VZM2CurveHilbert
)

// VZM2 leaf-dimension flag bits.
const (
	VZM2FlagHasNull  uint8 = 1 << 0
	VZM2FlagAllNull  uint8 = 1 << 1
	VZM2FlagHasBloom uint8 = 1 << 2
)

// ErrVZM2Corrupt reports a truncated, invalid, or corrupt VZM2 buffer.
var ErrVZM2Corrupt = errors.New("storeio: corrupt VZM2 zone map")

var vzm2CRCTable = crc32c.Table

// MortonEncode2D interleaves x and y (full 32-bit coordinates) into a
// strictly monotonic 64-bit Z-order code: even bits hold x, odd bits hold y.
func MortonEncode2D(x, y uint32) uint64 {
	return mortonSplit2(x) | (mortonSplit2(y) << 1)
}

// MortonDecode2D is the exact inverse of MortonEncode2D.
func MortonDecode2D(code uint64) (x, y uint32) {
	return mortonCompact2(code), mortonCompact2(code >> 1)
}

func mortonSplit2(v uint32) uint64 {
	x := uint64(v)
	x = (x | (x << 16)) & 0x0000ffff0000ffff
	x = (x | (x << 8)) & 0x00ff00ff00ff00ff
	x = (x | (x << 4)) & 0x0f0f0f0f0f0f0f0f
	x = (x | (x << 2)) & 0x3333333333333333
	x = (x | (x << 1)) & 0x5555555555555555
	return x
}

func mortonCompact2(x uint64) uint32 {
	x &= 0x5555555555555555
	x = (x | (x >> 1)) & 0x3333333333333333
	x = (x | (x >> 2)) & 0x0f0f0f0f0f0f0f0f
	x = (x | (x >> 4)) & 0x00ff00ff00ff00ff
	x = (x | (x >> 8)) & 0x0000ffff0000ffff
	x = (x | (x >> 16)) & 0x00000000ffffffff
	return uint32(x)
}

// MortonEncode3D interleaves the low 21 bits of x, y, z into a 63-bit Z-order
// code: bits 3k hold x[k], 3k+1 hold y[k], 3k+2 hold z[k].
func MortonEncode3D(x, y, z uint32) uint64 {
	return mortonSplit3(x) | (mortonSplit3(y) << 1) | (mortonSplit3(z) << 2)
}

// MortonDecode3D is the exact inverse of MortonEncode3D over 21-bit axes.
func MortonDecode3D(code uint64) (x, y, z uint32) {
	return mortonCompact3(code), mortonCompact3(code >> 1), mortonCompact3(code >> 2)
}

func mortonSplit3(v uint32) uint64 {
	x := uint64(v & VZM2MaxCoord3D)
	x = (x | (x << 32)) & 0x1f00000000ffff
	x = (x | (x << 16)) & 0x1f0000ff0000ff
	x = (x | (x << 8)) & 0x100f00f00f00f00f
	x = (x | (x << 4)) & 0x10c30c30c30c30c3
	x = (x | (x << 2)) & 0x1249249249249249
	return x
}

func mortonCompact3(x uint64) uint32 {
	x &= 0x1249249249249249
	x = (x | (x >> 2)) & 0x10c30c30c30c30c3
	x = (x | (x >> 4)) & 0x100f00f00f00f00f
	x = (x | (x >> 8)) & 0x1f0000ff0000ff
	x = (x | (x >> 16)) & 0x1f00000000ffff
	x = (x | (x >> 32)) & VZM2MaxCoord3D
	return uint32(x)
}

// HilbertEncode2D maps a full 32-bit coordinate pair (x, y) to its bijective
// 64-bit Hilbert curve index (order 32).
func HilbertEncode2D(x, y uint32) uint64 {
	var d uint64
	for bit := 31; bit >= 0; bit-- {
		rx := (x >> uint(bit)) & 1
		ry := (y >> uint(bit)) & 1
		d = (d << 2) | uint64((3*rx)^ry)
		if ry == 0 {
			if rx == 1 {
				mask := uint32((uint64(1) << uint(bit)) - 1)
				x = mask ^ (x & mask)
				y = mask ^ (y & mask)
			}
			x, y = y, x
		}
	}
	return d
}

// HilbertDecode2D is the exact inverse of HilbertEncode2D.
func HilbertDecode2D(d uint64) (x, y uint32) {
	for bit := range 32 {
		s := uint32(1) << uint(bit)
		t := uint32(d & 3)
		d >>= 2
		rx := 1 & (t >> 1)
		ry := 1 & (t ^ rx)
		if ry == 0 {
			if rx == 1 {
				x = (s - 1) - x
				y = (s - 1) - y
			}
			x, y = y, x
		}
		x += s * rx
		y += s * ry
	}
	return x, y
}

// HilbertEncode3D maps 21-bit coordinates (x, y, z) to a bijective 63-bit
// 3D Hilbert curve index using Skilling's iterative Gray-code transform.
func HilbertEncode3D(x, y, z uint32) uint64 {
	coords := [3]uint32{x & VZM2MaxCoord3D, y & VZM2MaxCoord3D, z & VZM2MaxCoord3D}
	// Inverse undo (top-down).
	for q := uint32(1) << (VZM2Bits3D - 1); q > 1; q >>= 1 {
		p := q - 1
		for i := range 3 {
			if coords[i]&q != 0 {
				coords[0] ^= p
			} else {
				t := (coords[0] ^ coords[i]) & p
				coords[0] ^= t
				coords[i] ^= t
			}
		}
	}
	// Gray encode.
	coords[1] ^= coords[0]
	coords[2] ^= coords[1]
	var t uint32
	for q := uint32(1) << (VZM2Bits3D - 1); q > 1; q >>= 1 {
		if coords[2]&q != 0 {
			t ^= q - 1
		}
	}
	coords[0] ^= t
	coords[1] ^= t
	coords[2] ^= t
	// Pack transposed bits MSB-first into a 63-bit index.
	var d uint64
	for bit := VZM2Bits3D - 1; bit >= 0; bit-- {
		shift := uint(bit)
		d = (d << 3) | uint64(((coords[0]>>shift)&1)<<2|((coords[1]>>shift)&1)<<1|((coords[2]>>shift)&1))
	}
	return d
}

// HilbertDecode3D is the exact inverse of HilbertEncode3D over 21-bit axes.
func HilbertDecode3D(d uint64) (x, y, z uint32) {
	var coords [3]uint32
	for bit := range VZM2Bits3D {
		shift := uint(bit)
		coords[2] |= uint32(d&1) << shift
		coords[1] |= uint32((d>>1)&1) << shift
		coords[0] |= uint32((d>>2)&1) << shift
		d >>= 3
	}
	// Gray decode.
	t := coords[2] >> 1
	coords[2] ^= coords[1]
	coords[1] ^= coords[0]
	coords[0] ^= t
	// Undo excess work (bottom-up).
	const n = uint32(1) << VZM2Bits3D
	for q := uint32(2); q != n; q <<= 1 {
		p := q - 1
		for i := 2; i >= 0; i-- {
			if coords[i]&q != 0 {
				coords[0] ^= p
			} else {
				tt := (coords[0] ^ coords[i]) & p
				coords[0] ^= tt
				coords[i] ^= tt
			}
		}
	}
	return coords[0], coords[1], coords[2]
}

// VZM2Encode2D encodes (x, y) using the selected curve.
func VZM2Encode2D(curve VZM2Curve, x, y uint32) uint64 {
	if curve == VZM2CurveHilbert {
		return HilbertEncode2D(x, y)
	}
	return MortonEncode2D(x, y)
}

// VZM2Encode3D encodes 21-bit (x, y, z) using the selected curve.
func VZM2Encode3D(curve VZM2Curve, x, y, z uint32) uint64 {
	if curve == VZM2CurveHilbert {
		return HilbertEncode3D(x, y, z)
	}
	return MortonEncode3D(x, y, z)
}

// VZM2BigEndianKey encodes a curve code as an 8-byte order-preserving key.
func VZM2BigEndianKey(code uint64) [8]byte {
	var out [8]byte
	binary.BigEndian.PutUint64(out[:], code)
	return out
}

// VZM2Int64ToCoord maps v in [lo, hi] monotonically onto [0, maxCoord] with
// overflow-safe uint64 arithmetic and saturating clamping.
func VZM2Int64ToCoord(v, lo, hi int64, maxCoord uint32) uint32 {
	if v <= lo || hi <= lo {
		return 0
	}
	if v >= hi {
		return maxCoord
	}
	span := uint64(hi) - uint64(lo)
	off := uint64(v) - uint64(lo)
	if span <= uint64(maxCoord) {
		return uint32(off)
	}
	// Divide via float64 when span > maxCoord to avoid uint64 multiplication overflow.
	scaled := uint64((float64(off) / float64(span)) * float64(maxCoord))
	if scaled > uint64(maxCoord) {
		return maxCoord
	}
	return uint32(scaled)
}

// VZM2Float64ToCoord maps v in [lo, hi] monotonically onto [0, maxCoord].
func VZM2Float64ToCoord(v, lo, hi float64, maxCoord uint32) uint32 {
	if math.IsNaN(v) || v <= lo || hi <= lo {
		return 0
	}
	if v >= hi {
		return maxCoord
	}
	scaled := uint64(((v - lo) / (hi - lo)) * float64(maxCoord))
	if scaled > uint64(maxCoord) {
		return maxCoord
	}
	return uint32(scaled)
}

// VZM2MortonBoxBounds2D returns the exact tight [minCode, maxCode] bounds for
// an axis-aligned rectangle [x0..x1] x [y0..y1].
func VZM2MortonBoxBounds2D(x0, y0, x1, y1 uint32) (minCode, maxCode uint64) {
	if x0 > x1 {
		x0, x1 = x1, x0
	}
	if y0 > y1 {
		y0, y1 = y1, y0
	}
	return MortonEncode2D(x0, y0), MortonEncode2D(x1, y1)
}

// VZM2BloomHash computes the 64-bit 2-hash Bloom mask for an int64 value,
// matching LeafZone's 2-bit-per-value filter design.
func VZM2BloomHash(v int64) uint64 {
	x := uint64(v)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return (uint64(1) << (x & 63)) | (uint64(1) << ((x >> 16) & 63))
}

// VZM2BoxQuery describes an axis-aligned 2D or 3D range predicate.
// Active[d] selects whether dimension d is constrained; unconstrained
// dimensions are ignored during leaf pruning.
type VZM2BoxQuery struct {
	Min    [VZM2MaxDims]int64
	Max    [VZM2MaxDims]int64
	Active [VZM2MaxDims]bool
}

// VZM2Table is an immutable, 100% pointer-free (noscan) SoA multi-dimensional
// per-leaf zone map.
type VZM2Table struct {
	dims      int
	curve     VZM2Curve
	numLeaves int
	mins      []int64
	maxs      []int64
	blooms    []uint64
	rowCounts []uint32
	flags     []uint8
}

// VZM2Builder constructs a VZM2Table leaf-by-leaf with zero allocations once
// capacity is warmed.
type VZM2Builder struct {
	dims      int
	curve     VZM2Curve
	numLeaves int
	mins      []int64
	maxs      []int64
	blooms    []uint64
	rowCounts []uint32
	flags     []uint8
	hasVal    [VZM2MaxDims]bool
	distinct  [VZM2MaxDims]uint16
	curMin    [VZM2MaxDims]int64
	curMax    [VZM2MaxDims]int64
	curBloom  [VZM2MaxDims]uint64
	curFlags  [VZM2MaxDims]uint8
	curRows   uint32
}

// NewVZM2Builder returns a builder for dims (2 or 3) and curve.
func NewVZM2Builder(dims int, curve VZM2Curve, capLeaves int) (*VZM2Builder, error) {
	if (dims != 2 && dims != 3) || (curve != VZM2CurveMorton && curve != VZM2CurveHilbert) {
		return nil, ErrVZM2Corrupt
	}
	if capLeaves < 0 {
		capLeaves = 0
	}
	return &VZM2Builder{
		dims:      dims,
		curve:     curve,
		mins:      make([]int64, 0, capLeaves*dims),
		maxs:      make([]int64, 0, capLeaves*dims),
		blooms:    make([]uint64, 0, capLeaves*dims),
		rowCounts: make([]uint32, 0, capLeaves),
		flags:     make([]uint8, 0, capLeaves*dims),
	}, nil
}

// BeginLeaf starts accumulating row summaries for the next leaf.
func (b *VZM2Builder) BeginLeaf() {
	b.hasVal = [VZM2MaxDims]bool{}
	b.distinct = [VZM2MaxDims]uint16{}
	b.curMin = [VZM2MaxDims]int64{}
	b.curMax = [VZM2MaxDims]int64{}
	b.curBloom = [VZM2MaxDims]uint64{}
	b.curFlags = [VZM2MaxDims]uint8{}
	b.curRows = 0
}

// AddRow records one non-null row's coordinates into the current leaf.
func (b *VZM2Builder) AddRow(coords ...int64) {
	b.curRows++
	dims := min(b.dims, len(coords))
	for d := range dims {
		v := coords[d]
		if !b.hasVal[d] {
			b.hasVal[d] = true
			b.curMin[d] = v
			b.curMax[d] = v
		} else {
			if v < b.curMin[d] {
				b.curMin[d] = v
			}
			if v > b.curMax[d] {
				b.curMax[d] = v
			}
		}
		if b.distinct[d] <= 32 {
			mask := VZM2BloomHash(v)
			if b.curBloom[d]&mask != mask {
				b.distinct[d]++
				b.curBloom[d] |= mask
			}
		}
	}
}

// AddNull marks dimension d as containing a NULL in the current leaf.
func (b *VZM2Builder) AddNull(d int) {
	if d >= 0 && d < b.dims {
		b.curFlags[d] |= VZM2FlagHasNull
	}
}

// EndLeaf finalizes the current leaf and appends it to the builder.
func (b *VZM2Builder) EndLeaf() {
	idx := b.numLeaves
	b.numLeaves++
	if idx == 0 {
		b.mins = b.mins[:0]
		b.maxs = b.maxs[:0]
		b.blooms = b.blooms[:0]
		b.flags = b.flags[:0]
		b.rowCounts = b.rowCounts[:0]
	}
	b.rowCounts = append(b.rowCounts, b.curRows)
	// Store interleaved during build, transposed into dimension-major SoA in Build().
	for d := range b.dims {
		fl := b.curFlags[d]
		if !b.hasVal[d] {
			fl |= VZM2FlagAllNull
		} else if b.distinct[d] > 0 && b.distinct[d] <= 32 {
			fl |= VZM2FlagHasBloom
		}
		b.mins = append(b.mins, b.curMin[d])
		b.maxs = append(b.maxs, b.curMax[d])
		b.blooms = append(b.blooms, b.curBloom[d])
		b.flags = append(b.flags, fl)
	}
}

// Build materializes an immutable dimension-major SoA VZM2Table.
func (b *VZM2Builder) Build() *VZM2Table {
	n := b.numLeaves
	dims := b.dims
	total := dims * n
	mins := make([]int64, total)
	maxs := make([]int64, total)
	blooms := make([]uint64, total)
	flags := make([]uint8, total)
	rowCounts := slices.Clone(b.rowCounts)
	for leaf := range n {
		srcBase := leaf * dims
		for d := range dims {
			dst := d*n + leaf
			mins[dst] = b.mins[srcBase+d]
			maxs[dst] = b.maxs[srcBase+d]
			blooms[dst] = b.blooms[srcBase+d]
			flags[dst] = b.flags[srcBase+d]
		}
	}
	return &VZM2Table{
		dims:      dims,
		curve:     b.curve,
		numLeaves: n,
		mins:      mins,
		maxs:      maxs,
		blooms:    blooms,
		rowCounts: rowCounts,
		flags:     flags,
	}
}

// Dims returns the number of indexed dimensions (2 or 3).
func (t *VZM2Table) Dims() int { return t.dims }

// Curve returns the space-filling curve identifier.
func (t *VZM2Table) Curve() VZM2Curve { return t.curve }

// NumLeaves returns the number of summarized leaves.
func (t *VZM2Table) NumLeaves() int { return t.numLeaves }

// Bytes returns the exact serialized wire size in bytes.
func (t *VZM2Table) Bytes() int {
	return vzm2HdrLen + t.payloadLen()
}

func (t *VZM2Table) payloadLen() int {
	dn := t.dims * t.numLeaves
	return dn*8 + dn*8 + dn*8 + t.numLeaves*4 + dn
}

// leafMatches reports whether leaf may contain a row satisfying q.
// Strictly conservative: never returns false for a leaf with a matching row.
func (t *VZM2Table) leafMatches(leaf int, q VZM2BoxQuery) bool {
	n := t.numLeaves
	for d := range t.dims {
		if !q.Active[d] {
			continue
		}
		off := d*n + leaf
		fl := t.flags[off]
		if fl&VZM2FlagAllNull != 0 {
			return false
		}
		qMin, qMax := q.Min[d], q.Max[d]
		if qMax < t.mins[off] || qMin > t.maxs[off] {
			return false
		}
		if qMin == qMax && fl&VZM2FlagHasBloom != 0 {
			mask := VZM2BloomHash(qMin)
			if t.blooms[off]&mask != mask {
				return false
			}
		}
	}
	return true
}

// PruneBoxInto appends every leaf index whose multi-dimensional zone map
// overlaps q into dst. Zero heap allocations warm.
func (t *VZM2Table) PruneBoxInto(dst []uint32, q VZM2BoxQuery) []uint32 {
	dst = dst[:0]
	n := t.numLeaves
	if n == 0 {
		return dst
	}
	for d := range t.dims {
		if q.Active[d] && q.Min[d] > q.Max[d] {
			return dst
		}
	}
	for leaf := range n {
		if t.leafMatches(leaf, q) {
			dst = append(dst, uint32(leaf))
		}
	}
	return dst
}

// PruneBoxBitsetInto writes matching leaf bits into dst (1 bit per leaf) and
// returns the count of surviving leaves. Zero heap allocations warm.
func (t *VZM2Table) PruneBoxBitsetInto(dst []uint64, q VZM2BoxQuery) (int, []uint64) {
	n := t.numLeaves
	words := (n + 63) / 64
	if cap(dst) < words {
		dst = make([]uint64, words)
	} else {
		dst = dst[:words]
		clear(dst)
	}
	if n == 0 {
		return 0, dst
	}
	for d := range t.dims {
		if q.Active[d] && q.Min[d] > q.Max[d] {
			return 0, dst
		}
	}
	matched := 0
	for leaf := range n {
		if t.leafMatches(leaf, q) {
			dst[leaf>>6] |= uint64(1) << (leaf & 63)
			matched++
		}
	}
	return matched, dst
}

// PruneBoxCount returns (matched, total) leaves without touching any output
// slice. Zero heap allocations warm.
func (t *VZM2Table) PruneBoxCount(q VZM2BoxQuery) (matched, total int) {
	n := t.numLeaves
	if n == 0 {
		return 0, 0
	}
	for d := range t.dims {
		if q.Active[d] && q.Min[d] > q.Max[d] {
			return 0, n
		}
	}
	for leaf := range n {
		if t.leafMatches(leaf, q) {
			matched++
		}
	}
	return matched, n
}

// MarshalAppend encodes t into a fail-closed, CRC32C-checked VZM2 wire buffer.
func (t *VZM2Table) MarshalAppend(dst []byte) []byte {
	plen := t.payloadLen()
	start := len(dst)
	dst = slices.Grow(dst, vzm2HdrLen+plen)[:start+vzm2HdrLen+plen]
	hdr := dst[start : start+vzm2HdrLen]
	hdr[0] = vzm2Magic0
	hdr[1] = vzm2Magic1
	hdr[2] = vzm2Magic2
	hdr[3] = vzm2Magic3
	hdr[4] = vzm2Version
	hdr[5] = uint8(t.dims)
	hdr[6] = uint8(t.curve)
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(t.numLeaves))
	binary.LittleEndian.PutUint32(hdr[12:16], 0)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(plen))
	pos := start + vzm2HdrLen
	for _, v := range t.mins {
		binary.LittleEndian.PutUint64(dst[pos:], uint64(v))
		pos += 8
	}
	for _, v := range t.maxs {
		binary.LittleEndian.PutUint64(dst[pos:], uint64(v))
		pos += 8
	}
	for _, v := range t.blooms {
		binary.LittleEndian.PutUint64(dst[pos:], v)
		pos += 8
	}
	for _, v := range t.rowCounts {
		binary.LittleEndian.PutUint32(dst[pos:], v)
		pos += 4
	}
	pos += copy(dst[pos:], t.flags)
	binary.LittleEndian.PutUint32(hdr[20:24], crc32.Checksum(dst[start+vzm2HdrLen:pos], vzm2CRCTable))
	return dst
}

// UnmarshalVZM2 strictly validates and decodes a VZM2 binary buffer.
func UnmarshalVZM2(src []byte) (*VZM2Table, error) {
	if len(src) < vzm2HdrLen ||
		src[0] != vzm2Magic0 || src[1] != vzm2Magic1 || src[2] != vzm2Magic2 || src[3] != vzm2Magic3 ||
		src[4] != vzm2Version || src[7] != 0 || binary.LittleEndian.Uint32(src[12:16]) != 0 {
		return nil, ErrVZM2Corrupt
	}
	dims := int(src[5])
	curve := VZM2Curve(src[6])
	if (dims != 2 && dims != 3) || (curve != VZM2CurveMorton && curve != VZM2CurveHilbert) {
		return nil, ErrVZM2Corrupt
	}
	numLeaves := uint64(binary.LittleEndian.Uint32(src[8:12]))
	plen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	wantCRC := binary.LittleEndian.Uint32(src[20:24])
	dn := uint64(dims) * numLeaves
	wantLen := dn*8 + dn*8 + dn*8 + numLeaves*4 + dn
	if plen != wantLen || uint64(len(src)-vzm2HdrLen) != plen || numLeaves > math.MaxInt32 {
		return nil, ErrVZM2Corrupt
	}
	payload := src[vzm2HdrLen:]
	if crc32.Checksum(payload, vzm2CRCTable) != wantCRC {
		return nil, ErrVZM2Corrupt
	}
	n := int(numLeaves)
	total := int(dn)
	mins := make([]int64, total)
	maxs := make([]int64, total)
	blooms := make([]uint64, total)
	rowCounts := make([]uint32, n)
	flags := make([]uint8, total)
	pos := 0
	for i := range total {
		mins[i] = int64(binary.LittleEndian.Uint64(payload[pos:]))
		pos += 8
	}
	for i := range total {
		maxs[i] = int64(binary.LittleEndian.Uint64(payload[pos:]))
		pos += 8
	}
	for i := range total {
		blooms[i] = binary.LittleEndian.Uint64(payload[pos:])
		pos += 8
	}
	for i := range n {
		rowCounts[i] = binary.LittleEndian.Uint32(payload[pos:])
		pos += 4
	}
	copy(flags, payload[pos:pos+total])
	return &VZM2Table{
		dims:      dims,
		curve:     curve,
		numLeaves: n,
		mins:      mins,
		maxs:      maxs,
		blooms:    blooms,
		rowCounts: rowCounts,
		flags:     flags,
	}, nil
}
