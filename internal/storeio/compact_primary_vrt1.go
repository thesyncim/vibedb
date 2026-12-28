package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

const (
	vrt1StripeMagic       = "VRS1"
	vrt1StripeVersion     = 1
	vrt1StripeHeaderBytes = 12
	vrt1StripeCRCBytes    = 4
	vrt1TupleMagic        = "VRT1"
	vrt1TupleVersion      = 1
	vrt1TupleHeaderBytes  = 8

	// MaxVRT1StripeColumns caps columns per VRS1 stripe.
	MaxVRT1StripeColumns = 1024
	// MaxVRT1StripeRows caps rows per VRS1 stripe.
	MaxVRT1StripeRows = 1 << 20
	// maxVRT1DictEntries caps the inline low-cardinality text dictionary.
	maxVRT1DictEntries = 256
)

var (
	vrt1StripeCRCTable = crc32c.Table

	// ErrCompactVRT1Corrupt reports malformed, truncated, CRC-invalid, or non-canonical VRS1/VRT1 bytes.
	ErrCompactVRT1Corrupt = errors.New("vibedb: corrupt VRS1 compact typed stripe")
	// ErrCompactVRT1Schema reports an invalid or mismatched VRS1 schema.
	ErrCompactVRT1Schema = errors.New("vibedb: invalid VRS1 typed stripe schema")
	// ErrCompactVRT1Type reports a column type mismatch on encode or projection.
	ErrCompactVRT1Type = errors.New("vibedb: VRS1 column type mismatch")
)

// VRT1ColumnKind names a fixed-schema VRT1/VRS1 column type.
type VRT1ColumnKind uint8

const (
	VRT1ColInvalid VRT1ColumnKind = iota
	VRT1ColInt64
	VRT1ColFloat64
	VRT1ColBool
	VRT1ColText
	VRT1ColTimestamp // int64 Unix nanoseconds
	VRT1ColUUID      // 16 raw bytes
)

// VRT1ColumnSpec describes one column in a VRS1 schema.
type VRT1ColumnSpec struct {
	Name string
	Kind VRT1ColumnKind
}

type vrt1ColLayout struct {
	kind   VRT1ColumnKind
	offset uint32
	size   uint32
}

// VRT1Schema is the immutable compiled schema shared by VRT1 tuples and VRS1 stripes.
type VRT1Schema struct {
	cols        []vrt1ColLayout
	bitmapBytes int
	fixedStart  int
	fixedBytes  int
	varCount    int
	varOffStart int
	varDataOff  int
}

func vrt1FixedWidth(kind VRT1ColumnKind) (uint32, bool) {
	switch kind {
	case VRT1ColInt64, VRT1ColFloat64, VRT1ColTimestamp:
		return 8, true
	case VRT1ColBool:
		return 1, true
	case VRT1ColUUID:
		return 16, true
	case VRT1ColText:
		return 0, true
	default:
		return 0, false
	}
}

// CompileVRT1Schema compiles column layout metadata once per schema.
func CompileVRT1Schema(specs []VRT1ColumnSpec) (*VRT1Schema, error) {
	if len(specs) == 0 || len(specs) > MaxVRT1StripeColumns {
		return nil, fmt.Errorf("%w: column count %d out of [1,%d]", ErrCompactVRT1Schema, len(specs), MaxVRT1StripeColumns)
	}
	cols := make([]vrt1ColLayout, len(specs))
	var fixedBytes uint32
	varCount := 0
	for i, s := range specs {
		w, ok := vrt1FixedWidth(s.Kind)
		if !ok {
			return nil, fmt.Errorf("%w: column %d invalid kind %d", ErrCompactVRT1Schema, i, s.Kind)
		}
		if s.Kind == VRT1ColText {
			cols[i] = vrt1ColLayout{kind: s.Kind, offset: uint32(varCount)}
			varCount++
			continue
		}
		cols[i] = vrt1ColLayout{kind: s.Kind, offset: fixedBytes, size: w}
		fixedBytes += w
	}
	bitmapBytes := (len(specs) + 7) / 8
	fixedStart := vrt1TupleHeaderBytes + bitmapBytes
	varOffStart := fixedStart + int(fixedBytes)
	varDataOff := varOffStart + varCount*4
	return &VRT1Schema{
		cols:        cols,
		bitmapBytes: bitmapBytes,
		fixedStart:  fixedStart,
		fixedBytes:  int(fixedBytes),
		varCount:    varCount,
		varOffStart: varOffStart,
		varDataOff:  varDataOff,
	}, nil
}

// ColumnCount returns the column count in s.
func (s *VRT1Schema) ColumnCount() int {
	if s == nil {
		return 0
	}
	return len(s.cols)
}

// ColumnKind returns the kind of column col.
func (s *VRT1Schema) ColumnKind(col int) (VRT1ColumnKind, error) {
	if s == nil || col < 0 || col >= len(s.cols) {
		return VRT1ColInvalid, ErrCompactVRT1Schema
	}
	return s.cols[col].kind, nil
}

// VRT1ColumnCodec identifies the encoding selected for one VRS1 column block.
type VRT1ColumnCodec uint8

const (
	vrt1CodecConst      VRT1ColumnCodec = 0
	vrt1CodecFOR        VRT1ColumnCodec = 1
	vrt1CodecDeltaFOR   VRT1ColumnCodec = 2
	vrt1CodecBoolPack   VRT1ColumnCodec = 3
	vrt1CodecUUIDRaw    VRT1ColumnCodec = 4
	vrt1CodecALP        VRT1ColumnCodec = 5
	vrt1CodecStructural VRT1ColumnCodec = 6
	vrt1CodecTextDict   VRT1ColumnCodec = 7
)

// VRT1ColumnInput supplies one column's dense typed slice plus optional NULL
// bitmap ((rows+7)/8 bytes, bit i == 1 means row i is NULL).
type VRT1ColumnInput struct {
	Kind   VRT1ColumnKind
	Nulls  []byte
	Ints   []int64
	Floats []float64
	Bools  []bool
	Texts  [][]byte
	UUIDs  [][16]byte
}

// VRT1StripeScratch owns reusable buffers so warm encode, decode, and column
// projection perform zero heap allocations.
type VRT1StripeScratch struct {
	ints       []int64
	floats     []float64
	texts      [][]byte
	packed     []byte
	dictBuf    []byte
	dictOffs   []uint32
	dictEnds   []uint32
	dictCodes  []byte
	dictSlots  [512]uint16
	altBuf     []byte
	alp        ALPScratch
	alpView    ALPView
	structural StructuralScratch
	structCol  StructuralColumn
	colDir     []uint32
}

// ClearBorrowed drops borrowed views into index and input buffers while
// keeping owned scratch slices for zero-allocation reuse.
func (s *VRT1StripeScratch) ClearBorrowed() {
	clear(s.texts[:cap(s.texts)])
	s.texts = s.texts[:0]
	s.alpView = ALPView{}
	s.structCol = StructuralColumn{}
	clear(s.structural.fsst.sample[:cap(s.structural.fsst.sample)])
	s.structural.fsst.sample = s.structural.fsst.sample[:0]
	s.structural.fsst.hintBody = nil
}

// RetainedBytes reports the approximate capacity held by owned scratch slices
// so callers can enforce pool retention budgets.
func (s *VRT1StripeScratch) RetainedBytes() int {
	return 8*(cap(s.ints)+cap(s.floats)) +
		24*cap(s.texts) +
		cap(s.packed) + cap(s.dictBuf) + cap(s.dictCodes) + cap(s.altBuf) +
		4*(cap(s.dictOffs)+cap(s.dictEnds)+cap(s.colDir)) +
		8*(cap(s.alp.encoded)+cap(s.alp.deltas)+cap(s.alp.excBits)+cap(s.alp.decWork)) +
		4*cap(s.alp.excPos) + 2*cap(s.alp.excLens) +
		cap(s.alp.excBytes) + cap(s.alp.packed) + cap(s.alp.bestBuf) +
		cap(s.structural.rawBuf) + cap(s.structural.candBuf) +
		8*cap(s.structural.tsValues) +
		cap(s.structural.uuidRaws) + cap(s.structural.uuidBits) + cap(s.structural.ipRaws) +
		8*cap(s.structural.decodeEnds) +
		24*cap(s.structural.fsst.sample) + cap(s.structural.fsst.compBuf) + 8*cap(s.structural.fsst.compLens) +
		8*(cap(s.structural.alp.encoded)+cap(s.structural.alp.deltas)+cap(s.structural.alp.excBits)+cap(s.structural.alp.decWork)) +
		4*cap(s.structural.alp.excPos) + 2*cap(s.structural.alp.excLens) +
		cap(s.structural.alp.excBytes) + cap(s.structural.alp.packed) + cap(s.structural.alp.bestBuf)
}

// CompactVRT1Stripe is a validated, zero-copy reader over a VRS1 stripe.
type CompactVRT1Stripe struct {
	src      []byte
	schema   *VRT1Schema
	rowCount int
	dirOff   int
}

func vrt1BitmapBytes(rows int) int {
	return (rows + 7) / 8
}

func vrt1UnusedBitmapBitsZero(bitmap []byte, rows int) bool {
	if rem := rows & 7; rem != 0 && len(bitmap) > 0 {
		return (bitmap[len(bitmap)-1] >> rem) == 0
	}
	return true
}

func vrt1PackedBytes(count int, width uint8) int {
	if width == 0 || count == 0 {
		return 0
	}
	return int((uint64(count)*uint64(width) + 7) / 8)
}

func vrt1UnpackBitAt(packed []byte, idx int, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	if width == 64 {
		return binary.LittleEndian.Uint64(packed[idx*8:])
	}
	bitPos := uint64(idx) * uint64(width)
	byteIdx := bitPos >> 3
	shift := uint(bitPos & 7)
	if width <= 56 && byteIdx+8 <= uint64(len(packed)) {
		return (binary.LittleEndian.Uint64(packed[byteIdx:]) >> shift) & ((uint64(1) << width) - 1)
	}
	var v uint64
	var outShift uint8
	rem := width
	for rem > 0 {
		avail := uint8(8 - shift)
		take := min(rem, avail)
		mask := uint64((1 << take) - 1)
		v |= (uint64(packed[byteIdx]>>shift) & mask) << outShift
		outShift += take
		rem -= take
		byteIdx++
		shift = 0
	}
	return v
}

func vrt1GrowBytes(dst []byte, extra int) []byte {
	need := len(dst) + extra
	return slices.Grow(dst, extra)[:need]
}

// encodeVRT1IntColumn picks the smallest of {Const, FOR, DeltaFOR}.
// When hasNulls is true, NULL positions are replaced with minVal/prev so they
// never widen the bit-width; readers mask NULLs using the bitmap.
func encodeVRT1IntColumn(dst []byte, vals []int64, nulls []byte, hasNulls bool, scratch *VRT1StripeScratch) []byte {
	n := len(vals)
	if n == 0 {
		return append(dst, byte(vrt1CodecConst<<1))
	}
	firstSet := false
	var minV, maxV int64
	for i, v := range vals {
		if hasNulls && (nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
			continue
		}
		if !firstSet {
			minV, maxV = v, v
			firstSet = true
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
	}
	flag := byte(0)
	if hasNulls {
		flag = 1
	}
	if !firstSet || minV == maxV {
		dst = append(dst, flag|byte(vrt1CodecConst<<1))
		if hasNulls {
			dst = append(dst, nulls[:vrt1BitmapBytes(n)]...)
		}
		return binary.LittleEndian.AppendUint64(dst, uint64(minV))
	}

	forRange := uint64(maxV) - uint64(minV)
	forWidth := uint8(bits.Len64(forRange))
	forSize := 8 + 1 + vrt1PackedBytes(n, forWidth)

	// Measure first-order delta-FOR using unsigned wrap-around deltas.
	var firstVal int64
	firstNonNull := -1
	var minD, maxD int64
	prev := int64(0)
	haveDelta := false
	for i, v := range vals {
		if hasNulls && (nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
			continue
		}
		if firstNonNull < 0 {
			firstNonNull = i
			firstVal = v
			prev = v
			continue
		}
		d := v - prev
		prev = v
		if !haveDelta {
			minD, maxD = d, d
			haveDelta = true
		} else {
			if d < minD {
				minD = d
			}
			if d > maxD {
				maxD = d
			}
		}
	}
	deltaCount := n - 1 - firstNonNull
	deltaRange := uint64(maxD) - uint64(minD)
	deltaWidth := uint8(bits.Len64(deltaRange))
	deltaSize := 8 + 8 + 1 + vrt1PackedBytes(deltaCount, deltaWidth)

	// Choose strictly smallest encoding.
	if haveDelta && deltaSize < forSize {
		dst = append(dst, flag|byte(vrt1CodecDeltaFOR<<1))
		if hasNulls {
			dst = append(dst, nulls[:vrt1BitmapBytes(n)]...)
		}
		dst = binary.LittleEndian.AppendUint64(dst, uint64(firstVal))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(minD))
		dst = append(dst, deltaWidth)
		if deltaWidth == 0 {
			return dst
		}
		if cap(scratch.ints) < deltaCount {
			scratch.ints = make([]int64, deltaCount)
		} else {
			scratch.ints = scratch.ints[:deltaCount]
		}
		prev = firstVal
		out := 0
		for i := firstNonNull + 1; i < n; i++ {
			if hasNulls && (nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
				scratch.ints[out] = 0
				out++
				continue
			}
			d := vals[i] - prev
			prev = vals[i]
			scratch.ints[out] = int64(uint64(d) - uint64(minD))
			out++
		}
		return vrt1PackInt64s(dst, scratch.ints[:out], deltaWidth)
	}

	dst = append(dst, flag|byte(vrt1CodecFOR<<1))
	if hasNulls {
		dst = append(dst, nulls[:vrt1BitmapBytes(n)]...)
	}
	dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
	dst = append(dst, forWidth)
	if cap(scratch.ints) < n {
		scratch.ints = make([]int64, n)
	} else {
		scratch.ints = scratch.ints[:n]
	}
	for i, v := range vals {
		if hasNulls && (nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
			scratch.ints[i] = 0
			continue
		}
		scratch.ints[i] = int64(uint64(v) - uint64(minV))
	}
	return vrt1PackInt64s(dst, scratch.ints[:n], forWidth)
}

func vrt1PackInt64s(dst []byte, vals []int64, width uint8) []byte {
	need := vrt1PackedBytes(len(vals), width)
	start := len(dst)
	dst = vrt1GrowBytes(dst, need)
	out := dst[start : start+need]
	clear(out)
	if width == 0 || len(vals) == 0 {
		return dst
	}
	if width == 64 {
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[i*8:], uint64(v))
		}
		return dst
	}
	mask := (uint64(1) << width) - 1
	var acc uint64
	var accBits uint8
	byteIdx := 0
	for _, sv := range vals {
		v := uint64(sv) & mask
		acc |= v << accBits
		tot := accBits + width
		if tot >= 64 {
			binary.LittleEndian.PutUint64(out[byteIdx:], acc)
			byteIdx += 8
			consumed := uint8(64) - accBits
			acc = v >> consumed
			accBits = width - consumed
			continue
		}
		accBits = tot
	}
	for accBits > 0 {
		out[byteIdx] = byte(acc)
		acc >>= 8
		byteIdx++
		if accBits >= 8 {
			accBits -= 8
		} else {
			accBits = 0
		}
	}
	return dst
}

// tryEncodeVRT1TextDict attempts a <=256-entry inline dictionary.
// Format: dictCount (uint16 LE) + ends[dictCount] (uint32 LE) + dictData + codes[n] (1 B/row).
func tryEncodeVRT1TextDict(dst []byte, texts [][]byte, nulls []byte, hasNulls bool, scratch *VRT1StripeScratch) ([]byte, bool) {
	n := len(texts)
	if n < 8 {
		return dst, false
	}
	clear(scratch.dictSlots[:])
	scratch.dictBuf = scratch.dictBuf[:0]
	scratch.dictOffs = scratch.dictOffs[:0]
	scratch.dictEnds = scratch.dictEnds[:0]
	if cap(scratch.dictCodes) < n {
		scratch.dictCodes = make([]byte, n)
	} else {
		scratch.dictCodes = scratch.dictCodes[:n]
	}
	const slotMask = uint64(len(scratch.dictSlots) - 1)
	maxDict := min(maxVRT1DictEntries, max(1, n/2))
	for i, s := range texts {
		if hasNulls && (nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
			scratch.dictCodes[i] = 0
			continue
		}
		h := inplaceKeyHash(s) & slotMask
		found := -1
		for {
			slot := scratch.dictSlots[h]
			if slot == 0 {
				break
			}
			idx := int(slot - 1)
			if bytes.Equal(scratch.dictBuf[scratch.dictOffs[idx]:scratch.dictEnds[idx]], s) {
				found = idx
				break
			}
			h = (h + 1) & slotMask
		}
		if found < 0 {
			if len(scratch.dictOffs) >= maxDict {
				return dst, false
			}
			found = len(scratch.dictOffs)
			off := uint32(len(scratch.dictBuf))
			scratch.dictBuf = append(scratch.dictBuf, s...)
			scratch.dictOffs = append(scratch.dictOffs, off)
			scratch.dictEnds = append(scratch.dictEnds, uint32(len(scratch.dictBuf)))
			scratch.dictSlots[h] = uint16(found + 1)
		}
		scratch.dictCodes[i] = byte(found)
	}
	if len(scratch.dictOffs) == 0 {
		return dst, false
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(scratch.dictOffs)))
	for _, end := range scratch.dictEnds {
		dst = binary.LittleEndian.AppendUint32(dst, end)
	}
	dst = append(dst, scratch.dictBuf...)
	dst = append(dst, scratch.dictCodes[:n]...)
	return dst, true
}

func encodeVRT1TextColumn(dst []byte, texts [][]byte, nulls []byte, hasNulls bool, scratch *VRT1StripeScratch) []byte {
	n := len(texts)
	flag := byte(0)
	if hasNulls {
		flag = 1
	}
	// Replace NULL slots with empty slices for encoder hygiene without mutating caller slice.
	encodeRows := texts
	if hasNulls {
		if cap(scratch.texts) < n {
			scratch.texts = make([][]byte, n)
		} else {
			scratch.texts = scratch.texts[:n]
		}
		for i, s := range texts {
			if (nulls[i>>3] & (1 << (uint(i) & 7))) != 0 {
				scratch.texts[i] = nil
			} else {
				scratch.texts[i] = s
			}
		}
		encodeRows = scratch.texts[:n]
	}

	scratch.altBuf, _ = EncodeStructuralStringsInto(scratch.altBuf[:0], encodeRows, &scratch.structural)
	scratch.packed = scratch.packed[:0]
	var dictOK bool
	scratch.packed, dictOK = tryEncodeVRT1TextDict(scratch.packed, encodeRows, nulls, hasNulls, scratch)
	dictBytes := scratch.packed

	if dictOK && len(dictBytes) < len(scratch.altBuf) {
		dst = append(dst, flag|byte(vrt1CodecTextDict<<1))
		if hasNulls {
			dst = append(dst, nulls[:vrt1BitmapBytes(n)]...)
		}
		return append(dst, dictBytes...)
	}
	dst = append(dst, flag|byte(vrt1CodecStructural<<1))
	if hasNulls {
		dst = append(dst, nulls[:vrt1BitmapBytes(n)]...)
	}
	return append(dst, scratch.altBuf...)
}

func vrt1AnyNull(nulls []byte, rows int) bool {
	if len(nulls) == 0 || rows == 0 {
		return false
	}
	nb := vrt1BitmapBytes(rows)
	for i := range nb {
		if nulls[i] != 0 {
			return true
		}
	}
	return false
}

// EncodeCompactVRT1StripeInto encodes column vectors directly into a canonical,
// CRC32C-verified VRS1 stripe with zero JSON formatting. Warm calls perform zero
// heap allocations.
func EncodeCompactVRT1StripeInto(
	dst []byte,
	schema *VRT1Schema,
	rows int,
	cols []VRT1ColumnInput,
	scratch *VRT1StripeScratch,
) ([]byte, error) {
	if schema == nil || len(cols) != len(schema.cols) {
		return nil, ErrCompactVRT1Schema
	}
	if rows < 0 || rows > MaxVRT1StripeRows {
		return nil, fmt.Errorf("%w: row count %d out of [0,%d]", ErrCompactVRT1Corrupt, rows, MaxVRT1StripeRows)
	}
	if scratch == nil {
		scratch = &VRT1StripeScratch{}
	}
	freshDst := dst == nil
	for i, c := range schema.cols {
		in := cols[i]
		if in.Kind != c.kind {
			return nil, fmt.Errorf("%w: col %d got %d want %d", ErrCompactVRT1Type, i, in.Kind, c.kind)
		}
		if len(in.Nulls) != 0 {
			nb := vrt1BitmapBytes(rows)
			if len(in.Nulls) < nb {
				return nil, fmt.Errorf("%w: col %d short NULL bitmap", ErrCompactVRT1Corrupt, i)
			}
			if !vrt1UnusedBitmapBitsZero(in.Nulls[:nb], rows) {
				return nil, fmt.Errorf("%w: col %d non-zero unused NULL bitmap bits", ErrCompactVRT1Corrupt, i)
			}
		}
		switch c.kind {
		case VRT1ColInt64, VRT1ColTimestamp:
			if len(in.Ints) != rows {
				return nil, fmt.Errorf("%w: col %d int len %d != %d", ErrCompactVRT1Corrupt, i, len(in.Ints), rows)
			}
		case VRT1ColFloat64:
			if len(in.Floats) != rows {
				return nil, fmt.Errorf("%w: col %d float len %d != %d", ErrCompactVRT1Corrupt, i, len(in.Floats), rows)
			}
		case VRT1ColBool:
			if len(in.Bools) != rows {
				return nil, fmt.Errorf("%w: col %d bool len %d != %d", ErrCompactVRT1Corrupt, i, len(in.Bools), rows)
			}
		case VRT1ColText:
			if len(in.Texts) != rows {
				return nil, fmt.Errorf("%w: col %d text len %d != %d", ErrCompactVRT1Corrupt, i, len(in.Texts), rows)
			}
		case VRT1ColUUID:
			if len(in.UUIDs) != rows {
				return nil, fmt.Errorf("%w: col %d uuid len %d != %d", ErrCompactVRT1Corrupt, i, len(in.UUIDs), rows)
			}
		}
	}

	dirLen := len(schema.cols) * 8
	start := len(dst)
	dst = vrt1GrowBytes(dst, vrt1StripeHeaderBytes+dirLen)
	hdr := dst[start : start+vrt1StripeHeaderBytes]
	hdr[0] = vrt1StripeMagic[0]
	hdr[1] = vrt1StripeMagic[1]
	hdr[2] = vrt1StripeMagic[2]
	hdr[3] = vrt1StripeMagic[3]
	hdr[4] = vrt1StripeVersion
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(schema.cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))

	dirNeed := len(schema.cols) * 2
	if cap(scratch.colDir) < dirNeed {
		scratch.colDir = make([]uint32, dirNeed)
	} else {
		scratch.colDir = scratch.colDir[:dirNeed]
	}

	for i, c := range schema.cols {
		in := cols[i]
		hasNulls := vrt1AnyNull(in.Nulls, rows)
		flag := byte(0)
		if hasNulls {
			flag = 1
		}
		blockStart := len(dst) - start
		switch c.kind {
		case VRT1ColInt64, VRT1ColTimestamp:
			dst = encodeVRT1IntColumn(dst, in.Ints, in.Nulls, hasNulls, scratch)
		case VRT1ColFloat64:
			dst = append(dst, flag|byte(vrt1CodecALP<<1))
			if hasNulls {
				dst = append(dst, in.Nulls[:vrt1BitmapBytes(rows)]...)
			}
			floats := in.Floats
			if hasNulls {
				if cap(scratch.floats) < rows {
					scratch.floats = make([]float64, rows)
				} else {
					scratch.floats = scratch.floats[:rows]
				}
				for r, v := range in.Floats {
					if (in.Nulls[r>>3] & (1 << (uint(r) & 7))) != 0 {
						scratch.floats[r] = 0
					} else {
						scratch.floats[r] = v
					}
				}
				floats = scratch.floats[:rows]
			}
			dst, _ = EncodeALPFloat64Into(dst, floats, false, &scratch.alp)
		case VRT1ColBool:
			dst = append(dst, flag|byte(vrt1CodecBoolPack<<1))
			if hasNulls {
				dst = append(dst, in.Nulls[:vrt1BitmapBytes(rows)]...)
			}
			nb := vrt1BitmapBytes(rows)
			off := len(dst)
			dst = vrt1GrowBytes(dst, nb)
			packed := dst[off : off+nb]
			clear(packed)
			for r, b := range in.Bools {
				if b && !(hasNulls && (in.Nulls[r>>3]&(1<<(uint(r)&7))) != 0) {
					packed[r>>3] |= 1 << (uint(r) & 7)
				}
			}
		case VRT1ColUUID:
			allSame := true
			var first [16]byte
			have := false
			for r, u := range in.UUIDs {
				if hasNulls && (in.Nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
					continue
				}
				if !have {
					first = u
					have = true
				} else if u != first {
					allSame = false
					break
				}
			}
			if allSame {
				dst = append(dst, flag|byte(vrt1CodecConst<<1))
				if hasNulls {
					dst = append(dst, in.Nulls[:vrt1BitmapBytes(rows)]...)
				}
				dst = append(dst, first[:]...)
			} else {
				dst = append(dst, flag|byte(vrt1CodecUUIDRaw<<1))
				if hasNulls {
					dst = append(dst, in.Nulls[:vrt1BitmapBytes(rows)]...)
				}
				off := len(dst)
				dst = vrt1GrowBytes(dst, rows*16)
				raw := dst[off : off+rows*16]
				for r, u := range in.UUIDs {
					if hasNulls && (in.Nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
						clear(raw[r*16 : r*16+16])
						continue
					}
					copy(raw[r*16:r*16+16], u[:])
				}
			}
		case VRT1ColText:
			dst = encodeVRT1TextColumn(dst, in.Texts, in.Nulls, hasNulls, scratch)
		}
		blockEnd := len(dst) - start
		if uint64(blockEnd) > math.MaxUint32 {
			return nil, fmt.Errorf("%w: stripe exceeds 4 GiB", ErrCompactVRT1Corrupt)
		}
		scratch.colDir[i*2] = uint32(blockStart)
		scratch.colDir[i*2+1] = uint32(blockEnd - blockStart)
	}

	dirSlice := dst[start+vrt1StripeHeaderBytes : start+vrt1StripeHeaderBytes+dirLen]
	for i := range schema.cols {
		binary.LittleEndian.PutUint32(dirSlice[i*8:], scratch.colDir[i*2])
		binary.LittleEndian.PutUint32(dirSlice[i*8+4:], scratch.colDir[i*2+1])
	}
	crc := crc32.Checksum(dst[start:], vrt1StripeCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	if freshDst && cap(dst) > len(dst)+len(dst)/8 {
		trimmed := make([]byte, len(dst))
		copy(trimmed, dst)
		return trimmed, nil
	}
	return dst, nil
}

// OpenCompactVRT1Stripe validates the VRS1 header, CRC32C, schema match, and
// contiguous column directory bounds with zero heap allocations.
func OpenCompactVRT1Stripe(src []byte, schema *VRT1Schema) (CompactVRT1Stripe, error) {
	if schema == nil {
		return CompactVRT1Stripe{}, ErrCompactVRT1Schema
	}
	if len(src) < vrt1StripeHeaderBytes+vrt1StripeCRCBytes {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: truncated header", ErrCompactVRT1Corrupt)
	}
	if src[0] != vrt1StripeMagic[0] || src[1] != vrt1StripeMagic[1] ||
		src[2] != vrt1StripeMagic[2] || src[3] != vrt1StripeMagic[3] {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: bad magic", ErrCompactVRT1Corrupt)
	}
	if src[4] != vrt1StripeVersion {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: unsupported version %d", ErrCompactVRT1Corrupt, src[4])
	}
	if src[5] != 0 {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: non-zero flags %#x", ErrCompactVRT1Corrupt, src[5])
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	if colCount != len(schema.cols) {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: column count %d != %d", ErrCompactVRT1Corrupt, colCount, len(schema.cols))
	}
	rowCount := binary.LittleEndian.Uint32(src[8:12])
	if rowCount > MaxVRT1StripeRows {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: row count %d exceeds cap", ErrCompactVRT1Corrupt, rowCount)
	}
	bodyEnd := len(src) - vrt1StripeCRCBytes
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	if gotCRC := crc32.Checksum(src[:bodyEnd], vrt1StripeCRCTable); gotCRC != wantCRC {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: CRC32C mismatch", ErrCompactVRT1Corrupt)
	}
	dirEnd := vrt1StripeHeaderBytes + colCount*8
	if dirEnd > bodyEnd {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: truncated column directory", ErrCompactVRT1Corrupt)
	}
	expectedOff := uint32(dirEnd)
	for i := range colCount {
		off := binary.LittleEndian.Uint32(src[vrt1StripeHeaderBytes+i*8:])
		ln := binary.LittleEndian.Uint32(src[vrt1StripeHeaderBytes+i*8+4:])
		if off != expectedOff || ln == 0 || uint64(off)+uint64(ln) > uint64(bodyEnd) {
			return CompactVRT1Stripe{}, fmt.Errorf("%w: invalid directory entry for col %d", ErrCompactVRT1Corrupt, i)
		}
		expectedOff = off + ln
	}
	if int(expectedOff) != bodyEnd {
		return CompactVRT1Stripe{}, fmt.Errorf("%w: trailing bytes before CRC", ErrCompactVRT1Corrupt)
	}
	return CompactVRT1Stripe{
		src:      src,
		schema:   schema,
		rowCount: int(rowCount),
		dirOff:   vrt1StripeHeaderBytes,
	}, nil
}

// RowCount returns the number of rows in the stripe.
func (s CompactVRT1Stripe) RowCount() int { return s.rowCount }

func (s CompactVRT1Stripe) columnBlock(col int) (codec VRT1ColumnCodec, nulls, body []byte, err error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return 0, nil, nil, ErrCompactVRT1Schema
	}
	off := binary.LittleEndian.Uint32(s.src[s.dirOff+col*8:])
	ln := binary.LittleEndian.Uint32(s.src[s.dirOff+col*8+4:])
	blk := s.src[off : off+ln]
	if len(blk) < 1 {
		return 0, nil, nil, ErrCompactVRT1Corrupt
	}
	tag := blk[0]
	if (tag & 0xf0) != 0 {
		return 0, nil, nil, fmt.Errorf("%w: non-zero block reserved bits", ErrCompactVRT1Corrupt)
	}
	hasNulls := (tag & 1) != 0
	codec = VRT1ColumnCodec((tag >> 1) & 7)
	pos := 1
	if hasNulls {
		nb := vrt1BitmapBytes(s.rowCount)
		if len(blk)-pos < nb {
			return 0, nil, nil, fmt.Errorf("%w: truncated column NULL bitmap", ErrCompactVRT1Corrupt)
		}
		nulls = blk[pos : pos+nb]
		if !vrt1UnusedBitmapBitsZero(nulls, s.rowCount) {
			return 0, nil, nil, fmt.Errorf("%w: non-zero unused NULL bitmap bits", ErrCompactVRT1Corrupt)
		}
		pos += nb
	}
	return codec, nulls, blk[pos:], nil
}

func (s CompactVRT1Stripe) checkNullAt(nulls []byte, row int) bool {
	return len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
}

// ReadRowInt64 projects a single int64/timestamp value without decoding the column.
func (s CompactVRT1Stripe) ReadRowInt64(col, row int) (int64, bool, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return 0, false, ErrCompactVRT1Schema
	}
	kind := s.schema.cols[col].kind
	if kind != VRT1ColInt64 && kind != VRT1ColTimestamp {
		return 0, false, ErrCompactVRT1Type
	}
	if row < 0 || row >= s.rowCount {
		return 0, false, fmt.Errorf("%w: row %d out of range", ErrCompactVRT1Corrupt, row)
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return 0, false, err
	}
	if s.checkNullAt(nulls, row) {
		return 0, true, nil
	}
	switch codec {
	case vrt1CodecConst:
		if len(body) != 8 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		return int64(binary.LittleEndian.Uint64(body)), false, nil
	case vrt1CodecFOR:
		if len(body) < 9 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		minV := binary.LittleEndian.Uint64(body[0:8])
		width := body[8]
		if width > 64 || len(body)-9 != vrt1PackedBytes(s.rowCount, width) {
			return 0, false, ErrCompactVRT1Corrupt
		}
		return int64(minV + vrt1UnpackBitAt(body[9:], row, width)), false, nil
	case vrt1CodecDeltaFOR:
		if len(body) < 17 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		firstV := int64(binary.LittleEndian.Uint64(body[0:8]))
		minD := int64(binary.LittleEndian.Uint64(body[8:16]))
		width := body[16]
		if width > 64 {
			return 0, false, ErrCompactVRT1Corrupt
		}
		firstNonNull := 0
		for firstNonNull < s.rowCount && s.checkNullAt(nulls, firstNonNull) {
			firstNonNull++
		}
		if firstNonNull >= s.rowCount {
			return 0, false, ErrCompactVRT1Corrupt
		}
		deltaCount := s.rowCount - 1 - firstNonNull
		if len(body)-17 != vrt1PackedBytes(deltaCount, width) {
			return 0, false, ErrCompactVRT1Corrupt
		}
		cur := uint64(firstV)
		if row == firstNonNull {
			return firstV, false, nil
		}
		packed := body[17:]
		for i := firstNonNull + 1; i <= row; i++ {
			if s.checkNullAt(nulls, i) {
				continue
			}
			delta := vrt1UnpackBitAt(packed, i-(firstNonNull+1), width)
			cur += uint64(minD) + delta
		}
		return int64(cur), false, nil
	default:
		return 0, false, ErrCompactVRT1Corrupt
	}
}

func vrt1OpenTextDict(body []byte, rows int) (dictCount, endsOff, dataOff, codesOff int, ok bool) {
	if len(body) < 2 {
		return 0, 0, 0, 0, false
	}
	dictCount = int(binary.LittleEndian.Uint16(body[0:2]))
	if dictCount == 0 || dictCount > maxVRT1DictEntries {
		return 0, 0, 0, 0, false
	}
	endsOff = 2
	dataOff = endsOff + dictCount*4
	codesOff = len(body) - rows
	if dataOff > codesOff || codesOff < 0 {
		return 0, 0, 0, 0, false
	}
	return dictCount, endsOff, dataOff, codesOff, true
}

// ReadRowText projects a single text value into dst.
func (s CompactVRT1Stripe) ReadRowText(dst []byte, col, row int, scratch *VRT1StripeScratch) ([]byte, bool, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return dst, false, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColText {
		return dst, false, ErrCompactVRT1Type
	}
	if row < 0 || row >= s.rowCount {
		return dst, false, fmt.Errorf("%w: row %d out of range", ErrCompactVRT1Corrupt, row)
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return dst, false, err
	}
	if s.checkNullAt(nulls, row) {
		return dst, true, nil
	}
	switch codec {
	case vrt1CodecTextDict:
		dictCount, endsOff, dataOff, codesOff, ok := vrt1OpenTextDict(body, s.rowCount)
		if !ok {
			return dst, false, ErrCompactVRT1Corrupt
		}
		code := int(body[codesOff+row])
		if code >= dictCount {
			return dst, false, ErrCompactVRT1Corrupt
		}
		var start uint32
		if code > 0 {
			start = binary.LittleEndian.Uint32(body[endsOff+(code-1)*4:])
		}
		end := binary.LittleEndian.Uint32(body[endsOff+code*4:])
		dataLen := uint32(codesOff - dataOff)
		if end < start || end > dataLen {
			return dst, false, ErrCompactVRT1Corrupt
		}
		return append(dst, body[dataOff+int(start):dataOff+int(end)]...), false, nil
	case vrt1CodecStructural:
		if scratch == nil {
			scratch = &VRT1StripeScratch{}
		}
		if err := DecodeStructuralColumnInto(&scratch.structCol, body); err != nil {
			return dst, false, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		out, err := scratch.structCol.DecodeRow(dst, row)
		if err != nil {
			return dst, false, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		return out, false, nil
	default:
		return dst, false, ErrCompactVRT1Corrupt
	}
}

// ProjectInt64ColumnInto decodes one int64/timestamp column with zero heap allocs warm.
func (s CompactVRT1Stripe) ProjectInt64ColumnInto(dst []int64, nullsDst []byte, col int) ([]int64, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	kind := s.schema.cols[col].kind
	if kind != VRT1ColInt64 && kind != VRT1ColTimestamp {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, n)
	switch codec {
	case vrt1CodecConst:
		if n == 0 {
			if len(body) != 0 {
				return nil, nil, ErrCompactVRT1Corrupt
			}
			return dst, nullsDst, nil
		}
		if len(body) != 8 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		val := int64(binary.LittleEndian.Uint64(body))
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
			} else {
				dst[i] = val
			}
		}
		return dst, nullsDst, nil
	case vrt1CodecFOR:
		if len(body) < 9 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		minV := binary.LittleEndian.Uint64(body[0:8])
		width := body[8]
		if width > 64 || len(body)-9 != vrt1PackedBytes(n, width) {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		packed := body[9:]
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
				continue
			}
			dst[i] = int64(minV + vrt1UnpackBitAt(packed, i, width))
		}
		return dst, nullsDst, nil
	case vrt1CodecDeltaFOR:
		if len(body) < 17 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		firstV := int64(binary.LittleEndian.Uint64(body[0:8]))
		minD := int64(binary.LittleEndian.Uint64(body[8:16]))
		width := body[16]
		if width > 64 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		firstNonNull := 0
		for firstNonNull < n && s.checkNullAt(nulls, firstNonNull) {
			dst[firstNonNull] = 0
			firstNonNull++
		}
		if firstNonNull >= n {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		deltaCount := n - 1 - firstNonNull
		if len(body)-17 != vrt1PackedBytes(deltaCount, width) {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		packed := body[17:]
		cur := uint64(firstV)
		dst[firstNonNull] = firstV
		for i := firstNonNull + 1; i < n; i++ {
			if s.checkNullAt(nulls, i) {
				dst[i] = 0
				continue
			}
			cur += uint64(minD) + vrt1UnpackBitAt(packed, i-(firstNonNull+1), width)
			dst[i] = int64(cur)
		}
		return dst, nullsDst, nil
	default:
		return nil, nil, ErrCompactVRT1Corrupt
	}
}

// ProjectFloat64ColumnInto decodes one float64 column via ALP with zero allocs warm.
func (s CompactVRT1Stripe) ProjectFloat64ColumnInto(dst []float64, nullsDst []byte, col int, scratch *VRT1StripeScratch) ([]float64, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColFloat64 {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	if codec != vrt1CodecALP {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	if scratch == nil {
		scratch = &VRT1StripeScratch{}
	}
	rest, err := OpenALP(body, &scratch.alpView)
	if err != nil || len(rest) != 0 {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	dst, err = scratch.alpView.DecodeALPFloat64Into(dst[:0], &scratch.alp)
	if err != nil || len(dst) != s.rowCount {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, s.rowCount)
	return dst, nullsDst, nil
}

// ProjectBoolColumnInto decodes one packed bool column with zero allocs warm.
func (s CompactVRT1Stripe) ProjectBoolColumnInto(dst []bool, nullsDst []byte, col int) ([]bool, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColBool {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if codec != vrt1CodecBoolPack || len(body) != vrt1BitmapBytes(n) || !vrt1UnusedBitmapBitsZero(body, n) {
		return nil, nil, ErrCompactVRT1Corrupt
	}
	if cap(dst) < n {
		dst = make([]bool, n)
	} else {
		dst = dst[:n]
	}
	for i := range n {
		if s.checkNullAt(nulls, i) {
			dst[i] = false
		} else {
			dst[i] = (body[i>>3] & (1 << (uint(i) & 7))) != 0
		}
	}
	return dst, copyNullBitmapInto(nullsDst, nulls, n), nil
}

// ProjectUUIDColumnInto decodes one UUID column with zero allocs warm.
func (s CompactVRT1Stripe) ProjectUUIDColumnInto(dst [][16]byte, nullsDst []byte, col int) ([][16]byte, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColUUID {
		return nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, err
	}
	n := s.rowCount
	if cap(dst) < n {
		dst = make([][16]byte, n)
	} else {
		dst = dst[:n]
	}
	switch codec {
	case vrt1CodecConst:
		if len(body) != 16 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		if n > 0 {
			var u [16]byte
			copy(u[:], body)
			for i := range n {
				if s.checkNullAt(nulls, i) {
					dst[i] = [16]byte{}
				} else {
					dst[i] = u
				}
			}
		}
	case vrt1CodecUUIDRaw:
		if len(body) != n*16 {
			return nil, nil, ErrCompactVRT1Corrupt
		}
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dst[i] = [16]byte{}
			} else {
				copy(dst[i][:], body[i*16:i*16+16])
			}
		}
	default:
		return nil, nil, ErrCompactVRT1Corrupt
	}
	return dst, copyNullBitmapInto(nullsDst, nulls, n), nil
}

// ProjectTextColumnInto decodes one text column with zero heap allocs warm.
func (s CompactVRT1Stripe) ProjectTextColumnInto(dstBytes []byte, dstSpans [][]byte, nullsDst []byte, col int, scratch *VRT1StripeScratch) ([]byte, [][]byte, []byte, error) {
	if s.schema == nil || col < 0 || col >= len(s.schema.cols) {
		return nil, nil, nil, ErrCompactVRT1Schema
	}
	if s.schema.cols[col].kind != VRT1ColText {
		return nil, nil, nil, ErrCompactVRT1Type
	}
	codec, nulls, body, err := s.columnBlock(col)
	if err != nil {
		return nil, nil, nil, err
	}
	n := s.rowCount
	if cap(dstSpans) < n {
		dstSpans = make([][]byte, n)
	} else {
		dstSpans = dstSpans[:n]
	}
	nullsDst = copyNullBitmapInto(nullsDst, nulls, n)
	switch codec {
	case vrt1CodecTextDict:
		dictCount, endsOff, dataOff, codesOff, ok := vrt1OpenTextDict(body, n)
		if !ok {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		data := body[dataOff:codesOff]
		codes := body[codesOff:]
		var prev uint32
		for d := range dictCount {
			end := binary.LittleEndian.Uint32(body[endsOff+d*4:])
			if end < prev || end > uint32(len(data)) {
				return nil, nil, nil, ErrCompactVRT1Corrupt
			}
			prev = end
		}
		if int(prev) != len(data) {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		for i := range n {
			if s.checkNullAt(nulls, i) {
				dstSpans[i] = nil
				continue
			}
			code := int(codes[i])
			if code >= dictCount {
				return nil, nil, nil, ErrCompactVRT1Corrupt
			}
			var st uint32
			if code > 0 {
				st = binary.LittleEndian.Uint32(body[endsOff+(code-1)*4:])
			}
			en := binary.LittleEndian.Uint32(body[endsOff+code*4:])
			dstSpans[i] = data[st:en]
		}
		return dstBytes, dstSpans, nullsDst, nil
	case vrt1CodecStructural:
		if scratch == nil {
			scratch = &VRT1StripeScratch{}
		}
		if err := DecodeStructuralColumnInto(&scratch.structCol, body); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		if scratch.structCol.Len() != n {
			return nil, nil, nil, ErrCompactVRT1Corrupt
		}
		dstBytes, dstSpans, err = scratch.structCol.DecodeAllInto(dstBytes[:0], dstSpans[:0], &scratch.structural)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %v", ErrCompactVRT1Corrupt, err)
		}
		if len(nulls) != 0 {
			for i := range n {
				if s.checkNullAt(nulls, i) {
					dstSpans[i] = nil
				}
			}
		}
		return dstBytes, dstSpans, nullsDst, nil
	default:
		return nil, nil, nil, ErrCompactVRT1Corrupt
	}
}

func copyNullBitmapInto(dst, src []byte, rows int) []byte {
	if len(src) == 0 {
		return dst[:0]
	}
	nb := vrt1BitmapBytes(rows)
	if cap(dst) < nb {
		dst = make([]byte, nb)
	} else {
		dst = dst[:nb]
	}
	copy(dst, src[:nb])
	return dst
}
