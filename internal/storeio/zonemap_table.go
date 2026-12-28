package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	vzmMagic        = "VZM1"
	vzmVersion      = uint8(1)
	vzmHeaderLen    = 16 // magic(4) + ver(1) + reserved(1) + cols(2) + leaves(4) + namesLen(4)
	vzmMaxCols      = 1024
	vzmMaxLeaves    = 1 << 24 // 16M leaves safety bound
	vzmMaxNameBytes = 64 << 10

	vzmNullHas byte = 1 << 0
	vzmNullAll byte = 1 << 1
)

var (
	// ErrLeafZoneCorrupt is returned when a VZM1 extent zonemap directory fails
	// validation (magic, version, CRC32C, bounds, flags, or trailing bytes).
	ErrLeafZoneCorrupt = errors.New("storeio: corrupt VZM1 zonemap table")

	vzmCastagnoli = crc32c.Table
)

type vzmIntCol struct {
	mins   []int64
	maxs   []int64
	blooms []uint64
	nulls  []byte // 2 bits/leaf (4 leaves/byte)
}

type vzmBytesCol struct {
	min8s  []uint64
	max8s  []uint64
	blooms []uint64
	nulls  []byte // 2 bits/leaf (4 leaves/byte)
}

// LeafZoneTable is a persistent, column-major, pointer-free (noscan per-leaf)
// extent zonemap directory holding 24.25 B/leaf/column summaries across
// multiple columns so queries skip non-matching leaves before reading disk pages.
// Concurrent read-only pruning is safe when each goroutine uses its own
// LeafZonePruner.
type LeafZoneTable struct {
	leaves      int
	capLeaves   int
	colNames    []byte
	colNameEnds []uint32
	colKinds    []LeafZoneKind
	colSlot     []uint32 // index into intCols or byteCols
	intCols     []vzmIntCol
	byteCols    []vzmBytesCol
}

// LeafZoneColSpec describes one column when constructing a LeafZoneTable.
type LeafZoneColSpec struct {
	Name string
	Kind LeafZoneKind
}

// NewLeafZoneTable creates an empty LeafZoneTable with the given schema and
// initial leaf capacity.
func NewLeafZoneTable(cols []LeafZoneColSpec, leafCap int) (*LeafZoneTable, error) {
	t := new(LeafZoneTable)
	if err := t.Init(cols, leafCap); err != nil {
		return nil, err
	}
	return t, nil
}

// Init resets t to the given column schema and reserves space for leafCap leaves.
func (t *LeafZoneTable) Init(cols []LeafZoneColSpec, leafCap int) error {
	if len(cols) > vzmMaxCols || leafCap < 0 || leafCap > vzmMaxLeaves {
		return ErrLeafZoneCorrupt
	}
	nameBytes := 0
	for _, c := range cols {
		if (c.Kind != LeafZoneInt && c.Kind != LeafZoneBytes) || len(c.Name) > math.MaxUint16 {
			return ErrLeafZoneCorrupt
		}
		nameBytes += len(c.Name)
	}
	if nameBytes > vzmMaxNameBytes {
		return ErrLeafZoneCorrupt
	}
	t.leaves = 0
	t.capLeaves = leafCap
	t.colNames = growSlice(t.colNames[:0], nameBytes)[:0]
	t.colNameEnds = growSlice(t.colNameEnds[:0], len(cols))[:0]
	t.colKinds = growSlice(t.colKinds[:0], len(cols))[:0]
	t.colSlot = growSlice(t.colSlot[:0], len(cols))[:0]
	intCnt, byteCnt := 0, 0
	for _, c := range cols {
		if c.Kind == LeafZoneInt {
			intCnt++
		} else {
			byteCnt++
		}
	}
	t.intCols = growSlice(t.intCols[:0], intCnt)[:intCnt]
	t.byteCols = growSlice(t.byteCols[:0], byteCnt)[:byteCnt]
	nullBytes := vzmNullBytes(leafCap)
	ic, bc := 0, 0
	for _, c := range cols {
		t.colNames = append(t.colNames, c.Name...)
		t.colNameEnds = append(t.colNameEnds, uint32(len(t.colNames)))
		t.colKinds = append(t.colKinds, c.Kind)
		if c.Kind == LeafZoneInt {
			col := &t.intCols[ic]
			col.mins = growSlice(col.mins[:0], leafCap)[:0]
			col.maxs = growSlice(col.maxs[:0], leafCap)[:0]
			col.blooms = growSlice(col.blooms[:0], leafCap)[:0]
			col.nulls = growSlice(col.nulls[:0], nullBytes)[:0]
			t.colSlot = append(t.colSlot, uint32(ic))
			ic++
		} else {
			col := &t.byteCols[bc]
			col.min8s = growSlice(col.min8s[:0], leafCap)[:0]
			col.max8s = growSlice(col.max8s[:0], leafCap)[:0]
			col.blooms = growSlice(col.blooms[:0], leafCap)[:0]
			col.nulls = growSlice(col.nulls[:0], nullBytes)[:0]
			t.colSlot = append(t.colSlot, uint32(bc))
			bc++
		}
	}
	return nil
}

func growSlice[T any](s []T, need int) []T {
	if cap(s) >= need {
		return s
	}
	return make([]T, need)
}

func vzmNullBytes(leaves int) int {
	return (leaves + 3) >> 2
}

// NumCols returns the number of columns tracked by t.
func (t *LeafZoneTable) NumCols() int { return len(t.colKinds) }

// NumLeaves returns the number of leaves tracked by t.
func (t *LeafZoneTable) NumLeaves() int { return t.leaves }

// ColName returns the name of column col.
func (t *LeafZoneTable) ColName(col int) string {
	var start uint32
	if col > 0 {
		start = t.colNameEnds[col-1]
	}
	return string(t.colNames[start:t.colNameEnds[col]])
}

// ColKind returns the kind of column col.
func (t *LeafZoneTable) ColKind(col int) LeafZoneKind { return t.colKinds[col] }

// LookupCol returns the index of the named column, or -1 if absent. Zero allocs.
func (t *LeafZoneTable) LookupCol(name string) int {
	var start uint32
	for i, end := range t.colNameEnds {
		if int(end-start) == len(name) && string(t.colNames[start:end]) == name {
			return i
		}
		start = end
	}
	return -1
}

// Reset sets the logical leaf count to 0 while retaining all backing slabs.
func (t *LeafZoneTable) Reset() {
	t.leaves = 0
	for i := range t.intCols {
		c := &t.intCols[i]
		c.mins = c.mins[:0]
		c.maxs = c.maxs[:0]
		c.blooms = c.blooms[:0]
		c.nulls = c.nulls[:0]
	}
	for i := range t.byteCols {
		c := &t.byteCols[i]
		c.min8s = c.min8s[:0]
		c.max8s = c.max8s[:0]
		c.blooms = c.blooms[:0]
		c.nulls = c.nulls[:0]
	}
}

func (t *LeafZoneTable) resetEmpty() {
	t.leaves = 0
	t.colNames = t.colNames[:0]
	t.colNameEnds = t.colNameEnds[:0]
	t.colKinds = t.colKinds[:0]
	t.colSlot = t.colSlot[:0]
	t.intCols = t.intCols[:0]
	t.byteCols = t.byteCols[:0]
}

// AppendLeaf appends one all-null placeholder leaf across all columns and
// returns its index. Allocates nothing while capacity remains.
func (t *LeafZoneTable) AppendLeaf() int {
	idx := t.leaves
	t.leaves++
	nb := vzmNullBytes(t.leaves)
	for i := range t.intCols {
		c := &t.intCols[i]
		// Inverted sentinel bounds ensure SIMD range/eq/in skip all-null leaves
		// without a per-leaf branch.
		c.mins = append(c.mins, math.MaxInt64)
		c.maxs = append(c.maxs, math.MinInt64)
		c.blooms = append(c.blooms, 0)
		if len(c.nulls) < nb {
			c.nulls = append(c.nulls, 0)
		}
		vzmSetNullFlag(c.nulls, idx, vzmNullHas|vzmNullAll)
	}
	for i := range t.byteCols {
		c := &t.byteCols[i]
		c.min8s = append(c.min8s, math.MaxUint64)
		c.max8s = append(c.max8s, 0)
		c.blooms = append(c.blooms, 0)
		if len(c.nulls) < nb {
			c.nulls = append(c.nulls, 0)
		}
		vzmSetNullFlag(c.nulls, idx, vzmNullHas|vzmNullAll)
	}
	if t.leaves > t.capLeaves {
		t.capLeaves = t.leaves
	}
	return idx
}

// SplitLeaf appends a new sibling leaf initialized with conservative copies of
// leaf's summaries (zero false negatives until exact child zones are written).
func (t *LeafZoneTable) SplitLeaf(leaf int) int {
	if leaf < 0 || leaf >= t.leaves {
		return -1
	}
	dst := t.AppendLeaf()
	for i := range t.intCols {
		c := &t.intCols[i]
		c.mins[dst] = c.mins[leaf]
		c.maxs[dst] = c.maxs[leaf]
		c.blooms[dst] = c.blooms[leaf]
		vzmSetNullFlag(c.nulls, dst, vzmGetNullFlag(c.nulls, leaf))
	}
	for i := range t.byteCols {
		c := &t.byteCols[i]
		c.min8s[dst] = c.min8s[leaf]
		c.max8s[dst] = c.max8s[leaf]
		c.blooms[dst] = c.blooms[leaf]
		vzmSetNullFlag(c.nulls, dst, vzmGetNullFlag(c.nulls, leaf))
	}
	return dst
}

// RemoveLeaf swap-removes leaf with the last leaf in O(1) time. It returns the
// previous index of the leaf moved into slot leaf (or -1 if leaf was invalid or
// already the last leaf).
func (t *LeafZoneTable) RemoveLeaf(leaf int) int {
	if leaf < 0 || leaf >= t.leaves {
		return -1
	}
	last := t.leaves - 1
	t.leaves = last
	nb := vzmNullBytes(last)
	for i := range t.intCols {
		c := &t.intCols[i]
		if leaf != last {
			c.mins[leaf] = c.mins[last]
			c.maxs[leaf] = c.maxs[last]
			c.blooms[leaf] = c.blooms[last]
			vzmSetNullFlag(c.nulls, leaf, vzmGetNullFlag(c.nulls, last))
		}
		c.mins = c.mins[:last]
		c.maxs = c.maxs[:last]
		c.blooms = c.blooms[:last]
		if len(c.nulls) > nb {
			c.nulls = c.nulls[:nb]
		} else if last&3 != 0 {
			c.nulls[last>>2] &^= 0xff << (uint(last&3) * 2)
		}
	}
	for i := range t.byteCols {
		c := &t.byteCols[i]
		if leaf != last {
			c.min8s[leaf] = c.min8s[last]
			c.max8s[leaf] = c.max8s[last]
			c.blooms[leaf] = c.blooms[last]
			vzmSetNullFlag(c.nulls, leaf, vzmGetNullFlag(c.nulls, last))
		}
		c.min8s = c.min8s[:last]
		c.max8s = c.max8s[:last]
		c.blooms = c.blooms[:last]
		if len(c.nulls) > nb {
			c.nulls = c.nulls[:nb]
		} else if last&3 != 0 {
			c.nulls[last>>2] &^= 0xff << (uint(last&3) * 2)
		}
	}
	if leaf == last {
		return -1
	}
	return last
}

// SetLeafInt writes an int64 LeafZone summary for (col, leaf) with zero allocs.
func (t *LeafZoneTable) SetLeafInt(col, leaf int, z LeafZone) {
	if z.Flags&LeafZoneFlagAllNull != 0 {
		t.SetLeafIntRaw(col, leaf, math.MaxInt64, math.MinInt64, 0, true, true)
		return
	}
	bloom := z.Bloom
	if z.Flags&LeafZoneFlagHasBloom == 0 {
		// Fail safe: without a built Bloom, accept all values in [min, max].
		bloom = ^uint64(0)
	}
	t.SetLeafIntRaw(col, leaf, z.Min, z.Max, bloom, z.Flags&LeafZoneFlagHasNull != 0, false)
}

// SetLeafIntRaw writes raw int64 zone bounds, Bloom mask, and null flags.
func (t *LeafZoneTable) SetLeafIntRaw(col, leaf int, minV, maxV int64, bloom uint64, hasNull, allNull bool) {
	c := &t.intCols[t.colSlot[col]]
	if allNull {
		c.mins[leaf] = math.MaxInt64
		c.maxs[leaf] = math.MinInt64
		c.blooms[leaf] = 0
		vzmSetNullFlag(c.nulls, leaf, vzmNullHas|vzmNullAll)
		return
	}
	c.mins[leaf] = minV
	c.maxs[leaf] = maxV
	c.blooms[leaf] = bloom
	var nf byte
	if hasNull {
		nf = vzmNullHas
	}
	vzmSetNullFlag(c.nulls, leaf, nf)
}

// SetLeafBytes writes a bytes LeafZone summary for (col, leaf) with zero allocs.
func (t *LeafZoneTable) SetLeafBytes(col, leaf int, z LeafZone) {
	if z.Flags&LeafZoneFlagAllNull != 0 {
		t.SetLeafBytesRaw(col, leaf, math.MaxUint64, 0, 0, true, true)
		return
	}
	bloom := z.Bloom
	if z.Flags&LeafZoneFlagHasBloom == 0 {
		bloom = ^uint64(0)
	}
	t.SetLeafBytesRaw(col, leaf, z.Min8, z.Max8, bloom, z.Flags&LeafZoneFlagHasNull != 0, false)
}

// SetLeafBytesRaw writes raw 8-byte prefix bounds, Bloom mask, and null flags.
func (t *LeafZoneTable) SetLeafBytesRaw(col, leaf int, min8, max8 uint64, bloom uint64, hasNull, allNull bool) {
	c := &t.byteCols[t.colSlot[col]]
	if allNull {
		c.min8s[leaf] = math.MaxUint64
		c.max8s[leaf] = 0
		c.blooms[leaf] = 0
		vzmSetNullFlag(c.nulls, leaf, vzmNullHas|vzmNullAll)
		return
	}
	c.min8s[leaf] = min8
	c.max8s[leaf] = max8
	c.blooms[leaf] = bloom
	var nf byte
	if hasNull {
		nf = vzmNullHas
	}
	vzmSetNullFlag(c.nulls, leaf, nf)
}

func vzmSetNullFlag(nulls []byte, leaf int, flag byte) {
	shift := uint(leaf&3) * 2
	mask := byte(0x03) << shift
	nulls[leaf>>2] = (nulls[leaf>>2] &^ mask) | ((flag & 0x03) << shift)
}

func vzmGetNullFlag(nulls []byte, leaf int) byte {
	return (nulls[leaf>>2] >> (uint(leaf&3) * 2)) & 0x03
}

// VZM1EncodedSize returns the exact encoded byte length of t in VZM1 format.
func (t *LeafZoneTable) VZM1EncodedSize() int {
	nullBytes := vzmNullBytes(t.leaves)
	perCol := nullBytes + t.leaves*LeafZoneSize
	return vzmHeaderLen + len(t.colKinds)*3 + len(t.colNames) + len(t.colKinds)*perCol + 4
}

// AppendVZM1Into encodes t into the self-describing, CRC32C-protected VZM1
// binary format and appends it to dst. Zero allocations when dst has capacity.
func (t *LeafZoneTable) AppendVZM1Into(dst []byte) ([]byte, error) {
	if len(t.colKinds) > vzmMaxCols || t.leaves > vzmMaxLeaves || len(t.colNames) > vzmMaxNameBytes {
		return dst, ErrLeafZoneCorrupt
	}
	start := len(dst)
	need := t.VZM1EncodedSize()
	if cap(dst)-start < need {
		nd := make([]byte, start, start+need)
		copy(nd, dst)
		dst = nd
	}
	dst = append(dst, vzmMagic...)
	dst = append(dst, vzmVersion, 0)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(t.colKinds)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(t.leaves))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(t.colNames)))

	nb := vzmNullBytes(t.leaves)
	var nameStart uint32
	for i, kind := range t.colKinds {
		nameEnd := t.colNameEnds[i]
		name := t.colNames[nameStart:nameEnd]
		nameStart = nameEnd
		dst = append(dst, byte(kind))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(name)))
		dst = append(dst, name...)
		if kind == LeafZoneInt {
			c := &t.intCols[t.colSlot[i]]
			dst = append(dst, c.nulls[:nb]...)
			for _, v := range c.mins[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
			}
			for _, v := range c.maxs[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
			}
			for _, v := range c.blooms[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, v)
			}
		} else {
			c := &t.byteCols[t.colSlot[i]]
			dst = append(dst, c.nulls[:nb]...)
			for _, v := range c.min8s[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, v)
			}
			for _, v := range c.max8s[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, v)
			}
			for _, v := range c.blooms[:t.leaves] {
				dst = binary.LittleEndian.AppendUint64(dst, v)
			}
		}
	}
	sum := crc32.Checksum(dst[start:], vzmCastagnoli)
	dst = binary.LittleEndian.AppendUint32(dst, sum)
	return dst, nil
}

// DecodeVZM1Into strictly validates src (magic, version, reserved byte, CRC32C,
// counts, per-column bounds, trailing null-flag bits, and zero trailing bytes)
// and decodes into reusable dst with zero allocations warm. Fails closed and
// resets dst on any error.
func DecodeVZM1Into(src []byte, dst *LeafZoneTable) error {
	if dst == nil {
		return ErrLeafZoneCorrupt
	}
	fail := func() error {
		dst.resetEmpty()
		return ErrLeafZoneCorrupt
	}
	if len(src) < vzmHeaderLen+4 {
		return fail()
	}
	body := src[:len(src)-4]
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-4:])
	if crc32.Checksum(body, vzmCastagnoli) != wantCRC {
		return fail()
	}
	if string(body[0:4]) != vzmMagic || body[4] != vzmVersion || body[5] != 0 {
		return fail()
	}
	numCols := int(binary.LittleEndian.Uint16(body[6:8]))
	numLeaves := int(binary.LittleEndian.Uint32(body[8:12]))
	namesLen := int(binary.LittleEndian.Uint32(body[12:16]))
	if numCols > vzmMaxCols || numLeaves > vzmMaxLeaves || namesLen > vzmMaxNameBytes {
		return fail()
	}
	nullBytes := vzmNullBytes(numLeaves)
	vecBytes := numLeaves * 8
	// First pass: validate framing and count int vs bytes columns without mutating dst.
	p := vzmHeaderLen
	seenNames := 0
	intCnt, byteCnt := 0, 0
	for range numCols {
		if p+3 > len(body) {
			return fail()
		}
		kind := LeafZoneKind(body[p])
		nameLen := int(binary.LittleEndian.Uint16(body[p+1 : p+3]))
		p += 3
		if kind == LeafZoneInt {
			intCnt++
		} else if kind == LeafZoneBytes {
			byteCnt++
		} else {
			return fail()
		}
		seenNames += nameLen
		colDataBytes := nullBytes + vecBytes*3
		if nameLen > len(body)-p || colDataBytes > len(body)-(p+nameLen) {
			return fail()
		}
		p += nameLen + colDataBytes
	}
	if seenNames != namesLen || p != len(body) {
		return fail()
	}

	// Second pass: populate reusable dst slabs and validate leaf invariants.
	dst.leaves = numLeaves
	dst.capLeaves = max(dst.capLeaves, numLeaves)
	dst.colNames = growSlice(dst.colNames[:0], namesLen)[:0]
	dst.colNameEnds = growSlice(dst.colNameEnds[:0], numCols)[:0]
	dst.colKinds = growSlice(dst.colKinds[:0], numCols)[:0]
	dst.colSlot = growSlice(dst.colSlot[:0], numCols)[:0]
	dst.intCols = growSlice(dst.intCols[:0], intCnt)[:intCnt]
	dst.byteCols = growSlice(dst.byteCols[:0], byteCnt)[:byteCnt]

	p = vzmHeaderLen
	ic, bc := 0, 0
	trailingMask := byte(0)
	if rem := numLeaves & 3; rem != 0 {
		trailingMask = byte(0xff) << (uint(rem) * 2)
	}
	for range numCols {
		kind := LeafZoneKind(body[p])
		nameLen := int(binary.LittleEndian.Uint16(body[p+1 : p+3]))
		p += 3
		dst.colNames = append(dst.colNames, body[p:p+nameLen]...)
		dst.colNameEnds = append(dst.colNameEnds, uint32(len(dst.colNames)))
		dst.colKinds = append(dst.colKinds, kind)
		p += nameLen

		nullSrc := body[p : p+nullBytes]
		p += nullBytes
		if trailingMask != 0 && nullSrc[nullBytes-1]&trailingMask != 0 {
			return fail()
		}
		if kind == LeafZoneInt {
			c := &dst.intCols[ic]
			c.nulls = growSlice(c.nulls[:0], nullBytes)[:nullBytes]
			copy(c.nulls, nullSrc)
			c.mins = growSlice(c.mins[:0], numLeaves)[:numLeaves]
			c.maxs = growSlice(c.maxs[:0], numLeaves)[:numLeaves]
			c.blooms = growSlice(c.blooms[:0], numLeaves)[:numLeaves]
			for r := range numLeaves {
				c.mins[r] = int64(binary.LittleEndian.Uint64(body[p+r*8:]))
			}
			p += vecBytes
			for r := range numLeaves {
				c.maxs[r] = int64(binary.LittleEndian.Uint64(body[p+r*8:]))
			}
			p += vecBytes
			for r := range numLeaves {
				c.blooms[r] = binary.LittleEndian.Uint64(body[p+r*8:])
			}
			p += vecBytes
			for r := range numLeaves {
				if vzmGetNullFlag(c.nulls, r)&vzmNullAll == 0 && c.mins[r] > c.maxs[r] {
					return fail()
				}
			}
			dst.colSlot = append(dst.colSlot, uint32(ic))
			ic++
		} else {
			c := &dst.byteCols[bc]
			c.nulls = growSlice(c.nulls[:0], nullBytes)[:nullBytes]
			copy(c.nulls, nullSrc)
			c.min8s = growSlice(c.min8s[:0], numLeaves)[:numLeaves]
			c.max8s = growSlice(c.max8s[:0], numLeaves)[:numLeaves]
			c.blooms = growSlice(c.blooms[:0], numLeaves)[:numLeaves]
			for r := range numLeaves {
				c.min8s[r] = binary.LittleEndian.Uint64(body[p+r*8:])
			}
			p += vecBytes
			for r := range numLeaves {
				c.max8s[r] = binary.LittleEndian.Uint64(body[p+r*8:])
			}
			p += vecBytes
			for r := range numLeaves {
				c.blooms[r] = binary.LittleEndian.Uint64(body[p+r*8:])
			}
			p += vecBytes
			for r := range numLeaves {
				if vzmGetNullFlag(c.nulls, r)&vzmNullAll == 0 && c.min8s[r] > c.max8s[r] {
					return fail()
				}
			}
			dst.colSlot = append(dst.colSlot, uint32(bc))
			bc++
		}
	}
	return nil
}
