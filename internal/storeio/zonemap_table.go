package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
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

// --- Compound multi-column SIMD leaf pruner ---

// LeafZoneOp identifies a predicate node in a LeafZoneExpr tree.
type LeafZoneOp uint8

const (
	LeafZoneOpAnd LeafZoneOp = iota + 1
	LeafZoneOpOr
	LeafZoneOpIntEq
	LeafZoneOpIntRange
	LeafZoneOpIntLt
	LeafZoneOpIntLe
	LeafZoneOpIntGt
	LeafZoneOpIntGe
	LeafZoneOpIntIn
	LeafZoneOpBytesEq
	LeafZoneOpBytesRange
	LeafZoneOpBytesIn
	LeafZoneOpIsNull
	LeafZoneOpNotNull
)

// LeafZoneExpr represents a single leaf predicate or compound AND/OR tree.
// Zero-alloc when callers keep slices/children in reusable storage.
type LeafZoneExpr struct {
	Op       LeafZoneOp
	Col      int
	Lo       int64
	Hi       int64
	LoIncl   bool
	HiIncl   bool
	IntVals  []int64
	ByteVal  []byte
	ByteLo   []byte
	ByteHi   []byte
	ByteVals [][]byte
	Children []LeafZoneExpr
}

// Helper constructors for concise predicate building.
func ZoneAnd(children ...LeafZoneExpr) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpAnd, Children: children}
}
func ZoneOr(children ...LeafZoneExpr) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpOr, Children: children}
}
func ZoneIntEq(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntEq, Col: col, Lo: v, Hi: v, LoIncl: true, HiIncl: true}
}
func ZoneIntBetween(col int, lo, hi int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntRange, Col: col, Lo: lo, Hi: hi, LoIncl: true, HiIncl: true}
}
func ZoneIntRange(col int, lo, hi int64, loIncl, hiIncl bool) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntRange, Col: col, Lo: lo, Hi: hi, LoIncl: loIncl, HiIncl: hiIncl}
}
func ZoneIntLt(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntLt, Col: col, Hi: v}
}
func ZoneIntLe(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntLe, Col: col, Hi: v}
}
func ZoneIntGt(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntGt, Col: col, Lo: v}
}
func ZoneIntGe(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntGe, Col: col, Lo: v}
}
func ZoneIntIn(col int, vals []int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntIn, Col: col, IntVals: vals}
}
func ZoneBytesEq(col int, v []byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesEq, Col: col, ByteVal: v}
}
func ZoneBytesRange(col int, lo, hi []byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesRange, Col: col, ByteLo: lo, ByteHi: hi}
}
func ZoneBytesIn(col int, vals [][]byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesIn, Col: col, ByteVals: vals}
}
func ZoneIsNull(col int) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIsNull, Col: col}
}
func ZoneNotNull(col int) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpNotNull, Col: col}
}

// LeafZonePruner holds reusable scratch buffers for zero-alloc compound OR/IN
// leaf pruning across concurrent readers.
type LeafZonePruner struct {
	intMasks  []uint64
	bytePfx   []uint64
	byteMasks []uint64
	orScratch []uint32
	orNext    []uint32
	orSeen    []uint64
	candTmp   []uint32
	allLeaves int
}

// PruneLeavesInto evaluates expr against t and writes surviving candidate leaf
// IDs (sorted ascending, deduplicated) into dst[:n]. Safe with a fresh local
// LeafZonePruner or reuse via Pruner.PruneLeavesInto for 0 allocs/op on OR/IN.
func (t *LeafZoneTable) PruneLeavesInto(dst []uint32, expr LeafZoneExpr) []uint32 {
	var p LeafZonePruner
	return p.PruneLeavesInto(t, dst, expr)
}

// PruneLeavesInto evaluates expr against t using p's reusable buffers and
// returns surviving candidate leaf IDs (sorted ascending, deduplicated).
// Zero allocations warm for all operators including AND, OR, IN, BETWEEN, IS NULL.
func (p *LeafZonePruner) PruneLeavesInto(t *LeafZoneTable, dst []uint32, expr LeafZoneExpr) []uint32 {
	if t == nil || t.leaves == 0 {
		return dst[:0]
	}
	return p.evalAll(t, dst[:0], expr)
}

func (p *LeafZonePruner) evalAll(t *LeafZoneTable, dst []uint32, expr LeafZoneExpr) []uint32 {
	switch expr.Op {
	case LeafZoneOpAnd:
		if len(expr.Children) == 0 {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		dst = p.evalAll(t, dst[:0], expr.Children[0])
		for i := 1; i < len(expr.Children) && len(dst) > 0; i++ {
			dst = p.filterCands(t, dst, expr.Children[i])
		}
		return dst
	case LeafZoneOpOr:
		if len(expr.Children) == 0 {
			return dst[:0]
		}
		if len(expr.Children) == 1 {
			return p.evalAll(t, dst[:0], expr.Children[0])
		}
		words := (t.leaves + 63) >> 6
		p.orSeen = growSlice(p.orSeen[:0], words)[:words]
		clear(p.orSeen)
		for i := range expr.Children {
			cands := p.evalAll(t, p.orScratch[:0], expr.Children[i])
			p.orScratch = cands
			for _, id := range cands {
				p.orSeen[id>>6] |= uint64(1) << (id & 63)
			}
		}
		dst = dst[:0]
		for wi, w := range p.orSeen {
			for w != 0 {
				bit := w & -w
				id := wi*64 + bitsCountTrailingZeros64(w)
				if id < t.leaves {
					dst = append(dst, uint32(id))
				}
				w ^= bit
			}
		}
		return dst
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		return vzmFilterIntEqImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], expr.Lo, mask, dst[:0])
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], lo, hi, dst[:0])
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if expr.Hi == math.MinInt64 {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], math.MinInt64, expr.Hi-1, dst[:0])
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], math.MinInt64, expr.Hi, dst[:0])
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if expr.Lo == math.MaxInt64 {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], expr.Lo+1, math.MaxInt64, dst[:0])
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], expr.Lo, math.MaxInt64, dst[:0])
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if len(expr.IntVals) == 0 {
			return dst[:0]
		}
		if len(expr.IntVals) == 1 {
			mask := zoneBloomMask(zoneHashUint64(uint64(expr.IntVals[0])))
			return vzmFilterIntEqImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], expr.IntVals[0], mask, dst[:0])
		}
		envMin, envMax, masks := p.prepareIntIn(expr.IntVals)
		return vzmFilterIntInImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], envMin, envMax, expr.IntVals, masks, dst[:0])
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		return vzmFilterBytesEqImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], pfx, mask, dst[:0])
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		if lo8 > hi8 {
			return dst[:0]
		}
		return vzmFilterBytesRangeImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], lo8, hi8, dst[:0])
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if len(expr.ByteVals) == 0 {
			return dst[:0]
		}
		if len(expr.ByteVals) == 1 {
			pfx := zoneBytesPrefix8(expr.ByteVals[0])
			mask := zoneBloomMask(zoneHashBytes(expr.ByteVals[0]))
			return vzmFilterBytesEqImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], pfx, mask, dst[:0])
		}
		envMin, envMax, pfxs, masks := p.prepareBytesIn(expr.ByteVals)
		return vzmFilterBytesInImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], envMin, envMax, pfxs, masks, dst[:0])
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIsNullImpl(nulls, t.leaves, dst[:0])
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterNotNullImpl(nulls, t.leaves, dst[:0])
	default:
		// Unknown op fails safe (no false negatives).
		return appendAllLeaves(dst[:0], t.leaves)
	}
}

func (p *LeafZonePruner) filterCands(t *LeafZoneTable, cands []uint32, expr LeafZoneExpr) []uint32 {
	if len(cands) == 0 {
		return cands
	}
	switch expr.Op {
	case LeafZoneOpAnd:
		for _, ch := range expr.Children {
			cands = p.filterCands(t, cands, ch)
			if len(cands) == 0 {
				break
			}
		}
		return cands
	case LeafZoneOpOr:
		if len(expr.Children) == 0 {
			return cands[:0]
		}
		if len(expr.Children) == 1 {
			return p.filterCands(t, cands, expr.Children[0])
		}
		// Evaluate OR only over surviving candidates!
		write := 0
		for _, id := range cands {
			matched := false
			for i := range expr.Children {
				if p.leafMayMatch(t, id, expr.Children[i]) {
					matched = true
					break
				}
			}
			if matched {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		write := 0
		for _, id := range cands {
			if c.mins[id] <= expr.Lo && c.maxs[id] >= expr.Lo && c.blooms[id]&mask == mask {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return cands[:0]
		}
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= lo && c.mins[id] <= hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if expr.Hi == math.MinInt64 {
			return cands[:0]
		}
		hi := expr.Hi - 1
		write := 0
		for _, id := range cands {
			if c.mins[id] <= hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if c.mins[id] <= expr.Hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if expr.Lo == math.MaxInt64 {
			return cands[:0]
		}
		lo := expr.Lo + 1
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= lo {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= expr.Lo {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if len(expr.IntVals) == 0 {
			return cands[:0]
		}
		envMin, envMax, masks := p.prepareIntIn(expr.IntVals)
		write := 0
		for _, id := range cands {
			mn, mx, bl := c.mins[id], c.maxs[id], c.blooms[id]
			if mx < envMin || mn > envMax {
				continue
			}
			for j, v := range expr.IntVals {
				if v >= mn && v <= mx && bl&masks[j] == masks[j] {
					cands[write] = id
					write++
					break
				}
			}
		}
		return cands[:write]
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		write := 0
		for _, id := range cands {
			if c.min8s[id] <= pfx && c.max8s[id] >= pfx && c.blooms[id]&mask == mask {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		if lo8 > hi8 {
			return cands[:0]
		}
		write := 0
		for _, id := range cands {
			if c.max8s[id] >= lo8 && c.min8s[id] <= hi8 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		if len(expr.ByteVals) == 0 {
			return cands[:0]
		}
		envMin, envMax, pfxs, masks := p.prepareBytesIn(expr.ByteVals)
		write := 0
		for _, id := range cands {
			mn, mx, bl := c.min8s[id], c.max8s[id], c.blooms[id]
			if mx < envMin || mn > envMax {
				continue
			}
			for j, pfx := range pfxs {
				if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
					cands[write] = id
					write++
					break
				}
			}
		}
		return cands[:write]
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if vzmGetNullFlag(nulls, int(id))&(vzmNullHas|vzmNullAll) != 0 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if vzmGetNullFlag(nulls, int(id))&vzmNullAll == 0 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	default:
		return cands
	}
}

func (p *LeafZonePruner) leafMayMatch(t *LeafZoneTable, id uint32, expr LeafZoneExpr) bool {
	switch expr.Op {
	case LeafZoneOpAnd:
		for i := range expr.Children {
			if !p.leafMayMatch(t, id, expr.Children[i]) {
				return false
			}
		}
		return true
	case LeafZoneOpOr:
		for i := range expr.Children {
			if p.leafMayMatch(t, id, expr.Children[i]) {
				return true
			}
		}
		return false
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		return c.mins[id] <= expr.Lo && c.maxs[id] >= expr.Lo && c.blooms[id]&mask == mask
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return false
		}
		return c.maxs[id] >= lo && c.mins[id] <= hi
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return expr.Hi != math.MinInt64 && c.mins[id] < expr.Hi
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return c.mins[id] <= expr.Hi
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return expr.Lo != math.MaxInt64 && c.maxs[id] > expr.Lo
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return c.maxs[id] >= expr.Lo
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		mn, mx, bl := c.mins[id], c.maxs[id], c.blooms[id]
		for _, v := range expr.IntVals {
			if v >= mn && v <= mx {
				m := zoneBloomMask(zoneHashUint64(uint64(v)))
				if bl&m == m {
					return true
				}
			}
		}
		return false
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		return c.min8s[id] <= pfx && c.max8s[id] >= pfx && c.blooms[id]&mask == mask
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		return lo8 <= hi8 && c.max8s[id] >= lo8 && c.min8s[id] <= hi8
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		mn, mx, bl := c.min8s[id], c.max8s[id], c.blooms[id]
		for _, v := range expr.ByteVals {
			pfx := zoneBytesPrefix8(v)
			if pfx >= mn && pfx <= mx {
				m := zoneBloomMask(zoneHashBytes(v))
				if bl&m == m {
					return true
				}
			}
		}
		return false
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return true
		}
		return vzmGetNullFlag(nulls, int(id))&(vzmNullHas|vzmNullAll) != 0
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return true
		}
		return vzmGetNullFlag(nulls, int(id))&vzmNullAll == 0
	default:
		return true
	}
}

func (p *LeafZonePruner) prepareIntIn(vals []int64) (envMin, envMax int64, masks []uint64) {
	p.intMasks = growSlice(p.intMasks[:0], len(vals))[:len(vals)]
	masks = p.intMasks
	envMin, envMax = vals[0], vals[0]
	for i, v := range vals {
		if v < envMin {
			envMin = v
		}
		if v > envMax {
			envMax = v
		}
		masks[i] = zoneBloomMask(zoneHashUint64(uint64(v)))
	}
	return envMin, envMax, masks
}

func (p *LeafZonePruner) prepareBytesIn(vals [][]byte) (envMin, envMax uint64, pfxs, masks []uint64) {
	p.bytePfx = growSlice(p.bytePfx[:0], len(vals))[:len(vals)]
	p.byteMasks = growSlice(p.byteMasks[:0], len(vals))[:len(vals)]
	pfxs, masks = p.bytePfx, p.byteMasks
	for i, v := range vals {
		pfx := zoneBytesPrefix8(v)
		pfxs[i] = pfx
		masks[i] = zoneBloomMask(zoneHashBytes(v))
		if i == 0 {
			envMin, envMax = pfx, pfx
		} else {
			if pfx < envMin {
				envMin = pfx
			}
			if pfx > envMax {
				envMax = pfx
			}
		}
	}
	return envMin, envMax, pfxs, masks
}

func (t *LeafZoneTable) intCol(col int) (*vzmIntCol, bool) {
	if col < 0 || col >= len(t.colKinds) || t.colKinds[col] != LeafZoneInt {
		return nil, false
	}
	return &t.intCols[t.colSlot[col]], true
}

func (t *LeafZoneTable) byteCol(col int) (*vzmBytesCol, bool) {
	if col < 0 || col >= len(t.colKinds) || t.colKinds[col] != LeafZoneBytes {
		return nil, false
	}
	return &t.byteCols[t.colSlot[col]], true
}

func (t *LeafZoneTable) colNulls(col int) ([]byte, bool) {
	if col < 0 || col >= len(t.colKinds) {
		return nil, false
	}
	if t.colKinds[col] == LeafZoneInt {
		return t.intCols[t.colSlot[col]].nulls[:vzmNullBytes(t.leaves)], true
	}
	return t.byteCols[t.colSlot[col]].nulls[:vzmNullBytes(t.leaves)], true
}

func normalizeClosedIntRange(lo, hi int64, loIncl, hiIncl bool) (int64, int64, bool) {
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
	if lo > hi {
		return 0, 0, false
	}
	return lo, hi, true
}

func appendAllLeaves(dst []uint32, n int) []uint32 {
	dst = growSlice(dst[:0], n)[:n]
	for i := range n {
		dst[i] = uint32(i)
	}
	return dst
}

// --- Scalar filter implementations (also referenced by tests & SIMD tails) ---

func vzmFilterIntRangeScalar(mins, maxs []int64, lo, hi int64, out []uint32) []uint32 {
	for i := range mins {
		if maxs[i] >= lo && mins[i] <= hi {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterIntEqScalar(mins, maxs []int64, blooms []uint64, target int64, mask uint64, out []uint32) []uint32 {
	for i := range mins {
		if mins[i] <= target && maxs[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterIntInScalar(mins, maxs []int64, blooms []uint64, envMin, envMax int64, vals []int64, masks []uint64, out []uint32) []uint32 {
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	for i := range mins {
		mn, mx, bl := mins[i], maxs[i], blooms[i]
		if mx < envMin || mn > envMax || bl&unionMask == 0 {
			continue
		}
		for j, v := range vals {
			if v >= mn && v <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(i))
				break
			}
		}
	}
	return out
}

func vzmFilterBytesEqScalar(min8s, max8s, blooms []uint64, target, mask uint64, out []uint32) []uint32 {
	for i := range min8s {
		if min8s[i] <= target && max8s[i] >= target && blooms[i]&mask == mask {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesRangeScalar(min8s, max8s []uint64, lo8, hi8 uint64, out []uint32) []uint32 {
	for i := range min8s {
		if max8s[i] >= lo8 && min8s[i] <= hi8 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterBytesInScalar(min8s, max8s, blooms []uint64, envMin, envMax uint64, pfxs, masks []uint64, out []uint32) []uint32 {
	var unionMask uint64
	for _, m := range masks {
		unionMask |= m
	}
	for i := range min8s {
		mn, mx, bl := min8s[i], max8s[i], blooms[i]
		if mx < envMin || mn > envMax || bl&unionMask == 0 {
			continue
		}
		for j, pfx := range pfxs {
			if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
				out = append(out, uint32(i))
				break
			}
		}
	}
	return out
}

func vzmFilterIsNullScalar(nulls []byte, leaves int, out []uint32) []uint32 {
	i := 0
	for i+32 <= leaves {
		w := binary.LittleEndian.Uint64(nulls[i>>2:])
		if w == 0 {
			i += 32
			continue
		}
		for k := range 32 {
			if (w>>(uint(k)*2))&0x03 != 0 {
				out = append(out, uint32(i+k))
			}
		}
		i += 32
	}
	for ; i < leaves; i++ {
		if vzmGetNullFlag(nulls, i) != 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func vzmFilterNotNullScalar(nulls []byte, leaves int, out []uint32) []uint32 {
	const allNullWord = uint64(0xaaaaaaaaaaaaaaaa)
	i := 0
	for i+32 <= leaves {
		w := binary.LittleEndian.Uint64(nulls[i>>2:])
		if w&allNullWord == allNullWord {
			i += 32
			continue
		}
		if w&allNullWord == 0 {
			for k := range 32 {
				out = append(out, uint32(i+k))
			}
			i += 32
			continue
		}
		for k := range 32 {
			if (w>>(uint(k)*2))&uint64(vzmNullAll) == 0 {
				out = append(out, uint32(i+k))
			}
		}
		i += 32
	}
	for ; i < leaves; i++ {
		if vzmGetNullFlag(nulls, i)&vzmNullAll == 0 {
			out = append(out, uint32(i))
		}
	}
	return out
}

func bitsCountTrailingZeros64(x uint64) int {
	// Branchless De Bruijn CTZ avoided: use math/bits via helper import alias?
	// Inline directly with small loop? No, just import math/bits cleanly.
	return bitsTrailingZeros64(x)
}
