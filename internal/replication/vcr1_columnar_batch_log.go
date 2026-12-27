package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// VCR1 (Vectorized Columnar Raft Batch v1) transposes batches of typed row
// mutations (INSERT / UPDATE / DELETE) into self-describing, CRC32C-protected
// columnar streams:
//   - Bitpacked 2-bit op-kind stream
//   - Delta+FOR / FOR / RLE / Const / Raw uint64 streams for PKs, LSNs, and int64 columns
//   - Const / RLE / Dictionary / Raw length-prefixed streams for string columns
//   - Per-column packed null masks (omitted when a column has no NULLs)
//   - Castagnoli CRC32C integrity trailer over header + all sections
//
// Frame layout (all integers little-endian):
//
//	header (56 bytes):
//	  [0..3]   magic     = "VCR1"
//	  [4]      version   = 1
//	  [5]      flags     = 0 (reserved)
//	  [6..7]   colCount  uint16
//	  [8..11]  rowCount  uint32
//	  [12..15] opOff     uint32
//	  [16..19] pkOff     uint32
//	  [20..23] lsnOff    uint32
//	  [24..27] schemaOff uint32
//	  [28..31] nullOff   uint32
//	  [32..35] dataOff   uint32
//	  [36..39] totalLen  uint32 (including header and 4-byte CRC trailer)
//	  [40..55] reserved  (16 zero bytes)
//
//	sections (strictly contiguous, non-overlapping, in exact order):
//	  1. op      [opOff .. pkOff)       2 bits/row LSB-first (0=INS, 1=UPD, 2=DEL; 3 invalid)
//	  2. pk      [pkOff .. lsnOff)      encoded uint64 stream
//	  3. lsn     [lsnOff .. schemaOff)  encoded uint64 stream
//	  4. schema  [schemaOff .. nullOff) colCount * 16B entries
//	  5. nulls   [nullOff .. dataOff)   concatenated null masks (only for columns with nulls)
//	  6. data    [dataOff .. totalLen-4) concatenated per-column encoded payloads
//	  7. trailer [totalLen-4 .. totalLen) Castagnoli CRC32C over [0 .. totalLen-4)
//
// Zero unsafe. EncodeInto and DecodeViewInto perform 0 B/op, 0 allocs/op warm
// when caller reuses dst and scratch.
const (
	vcrMagic0 = 'V'
	vcrMagic1 = 'C'
	vcrMagic2 = 'R'
	vcrMagic3 = '1'

	vcrVersion      uint8  = 1
	vcrHeaderLen           = 56
	vcrDirEntryLen         = 16
	vcrTrailerLen          = 4
	vcrMaxRows      uint32 = MaxMutations
	vcrMaxCols      uint16 = 1024
	vcrMaxFrameLen  uint32 = MaxCommandBytes
	vcrMaxStrLen    uint32 = MaxMutationValueBytes
	vcrMaxDictCount        = 4096
	vcrDictHashSize        = 8192 // power of 2, <= 50% load at vcrMaxDictCount

	vcrColFlagHasNull uint8 = 1 << 0
	vcrColFlagAllNull uint8 = 1 << 1

	// Integer / uint64 stream encodings (stored in leading mode byte).
	vcrIntEncConst    uint8 = 0
	vcrIntEncDeltaFOR uint8 = 1
	vcrIntEncFOR      uint8 = 2
	vcrIntEncRLE      uint8 = 3
	vcrIntEncRaw      uint8 = 4

	// String stream encodings (stored in column dir encMode byte).
	vcrStrEncEmpty uint8 = 0 // 0 rows or all nulls (0 bytes payload)
	vcrStrEncConst uint8 = 1
	vcrStrEncRLE   uint8 = 2
	vcrStrEncDict  uint8 = 3
	vcrStrEncRaw   uint8 = 4
)

var (
	vcrCRCTable = crc32c.Table

	// ErrVCR1Corrupt reports a malformed, truncated, CRC-mismatched, or
	// offset-invalid VCR1 frame.
	ErrVCR1Corrupt = errors.New("replication: corrupt VCR1 batch frame")
	// ErrVCR1Limit reports an oversized row, column, string, or frame count.
	ErrVCR1Limit = errors.New("replication: VCR1 batch exceeds limit")
	// ErrVCR1Invalid reports an invalid input batch schema, op kind, or length mismatch.
	ErrVCR1Invalid = errors.New("replication: invalid VCR1 batch input")
)

// VCROp identifies one row mutation kind in a VCR1 batch frame.
type VCROp uint8

const (
	VCROpInsert VCROp = 0
	VCROpUpdate VCROp = 1
	VCROpDelete VCROp = 2
)

// VCRColKind identifies a typed column in a VCR1 batch frame.
type VCRColKind uint8

const (
	VCRColInt64  VCRColKind = 0
	VCRColString VCRColKind = 1
)

// VCRColumnSchema describes one column's logical type.
type VCRColumnSchema struct {
	Kind VCRColKind
}

// VCRCell holds one typed column value for row-oriented conversion helpers.
type VCRCell struct {
	Int  int64
	Str  []byte
	Null bool
}

// VCRRow represents one row mutation for row-oriented conversion helpers and tests.
type VCRRow struct {
	Op    VCROp
	PK    uint64
	LSN   uint64
	Cells []VCRCell
}

// VCRColumnView holds one decoded or input columnar stream.
// On DecodeVCR1ViewInto, Strs elements borrow directly from the input frame
// slice (zero-copy, zero unsafe) and NullMask borrows directly from the frame.
type VCRColumnView struct {
	Kind     VCRColKind
	HasNulls bool
	NullMask []byte   // 1 bit per row LSB-first (1 = NULL); len = ceil(Rows/8) when HasNulls
	Ints     []int64  // len = Rows for VCRColInt64
	Strs     [][]byte // len = Rows for VCRColString
}

// IsNull reports whether row is NULL in this column.
func (c *VCRColumnView) IsNull(row int) bool {
	if !c.HasNulls || len(c.NullMask) == 0 {
		return false
	}
	return (c.NullMask[row>>3]>>(uint(row)&7))&1 != 0
}

// SetNull sets the NULL bit for row inside c.NullMask.
func (c *VCRColumnView) SetNull(row int, isNull bool) {
	mask := byte(1) << (uint(row) & 7)
	if isNull {
		c.NullMask[row>>3] |= mask
	} else {
		c.NullMask[row>>3] &^= mask
	}
}

// VCRBatchView holds a reusable columnar batch for both encoding and decoding.
type VCRBatchView struct {
	Rows    uint32
	Cols    uint16
	Ops     []VCROp
	PKs     []uint64
	LSNs    []uint64
	Schema  []VCRColumnSchema
	Columns []VCRColumnView
}

// Reset resizes reusable column containers for rows x schema with 0 allocs warm.
func (b *VCRBatchView) Reset(rows int, schema []VCRColumnSchema) {
	cols := len(schema)
	b.Rows = uint32(rows)
	b.Cols = uint16(cols)
	b.Ops = slices.Grow(b.Ops[:0], rows)[:rows]
	b.PKs = slices.Grow(b.PKs[:0], rows)[:rows]
	b.LSNs = slices.Grow(b.LSNs[:0], rows)[:rows]
	b.Schema = slices.Grow(b.Schema[:0], cols)[:cols]
	copy(b.Schema, schema)
	b.Columns = slices.Grow(b.Columns[:0], cols)[:cols]
	maskLen := (rows + 7) >> 3
	for c := range cols {
		cv := &b.Columns[c]
		cv.Kind = schema[c].Kind
		cv.HasNulls = false
		if cv.Kind == VCRColInt64 {
			cv.Ints = slices.Grow(cv.Ints[:0], rows)[:rows]
			cv.Strs = cv.Strs[:0]
		} else {
			cv.Strs = slices.Grow(cv.Strs[:0], rows)[:rows]
			cv.Ints = cv.Ints[:0]
		}
		cv.NullMask = slices.Grow(cv.NullMask[:0], maskLen)[:maskLen]
		clear(cv.NullMask)
	}
}

// VCRRowsToBatch transposes row-oriented mutations into a reusable columnar VCRBatchView.
func VCRRowsToBatch(dst *VCRBatchView, schema []VCRColumnSchema, rows []VCRRow) error {
	if dst == nil {
		return ErrVCR1Invalid
	}
	if uint64(len(rows)) > uint64(vcrMaxRows) || uint64(len(schema)) > uint64(vcrMaxCols) {
		return ErrVCR1Limit
	}
	dst.Reset(len(rows), schema)
	for r := range rows {
		row := &rows[r]
		if row.Op > VCROpDelete || len(row.Cells) != len(schema) {
			return ErrVCR1Invalid
		}
		dst.Ops[r] = row.Op
		dst.PKs[r] = row.PK
		dst.LSNs[r] = row.LSN
		for c := range schema {
			cv := &dst.Columns[c]
			cell := &row.Cells[c]
			if cell.Null {
				cv.HasNulls = true
				cv.SetNull(r, true)
				if cv.Kind == VCRColInt64 {
					cv.Ints[r] = 0
				} else {
					cv.Strs[r] = nil
				}
			} else if cv.Kind == VCRColInt64 {
				cv.Ints[r] = cell.Int
			} else {
				cv.Strs[r] = cell.Str
			}
		}
	}
	return nil
}

type vcrDictSlot struct {
	hash  uint64
	entry int32 // index into dictSpans
	used  uint8
	_     [3]byte
}

type vcrSpan struct {
	off uint32
	len uint32
}

// VCRScratch holds reusable caller-owned scratch buffers so EncodeVCR1Into and
// DecodeVCR1ViewInto perform 0 B/op, 0 allocs/op warm.
type VCRScratch struct {
	u64Buf    []uint64
	packBuf   []uint64
	dictSlots [vcrDictHashSize]vcrDictSlot
	dictUsed  []uint16 // indices of occupied slots for O(unique) reset!
	dictSpans []vcrSpan
	codes     []uint32
	nullOffs  []uint32
	colFlags  []uint8
	colModes  []uint8
	dataOffs  []uint32
	dataLens  []uint32
}

// EncodeVCR1Into encodes batch as a VCR1 columnar delta-encoded frame appended
// to dst[:0], reusing scratch buffers so warm encodes perform 0 B/op, 0 allocs/op.
func EncodeVCR1Into(dst []byte, batch *VCRBatchView, scratch *VCRScratch) ([]byte, error) {
	if batch == nil {
		return dst[:0], ErrVCR1Invalid
	}
	if scratch == nil {
		var local VCRScratch
		scratch = &local
	}
	n := int(batch.Rows)
	ncols := int(batch.Cols)
	if uint64(batch.Rows) > uint64(vcrMaxRows) || uint64(batch.Cols) > uint64(vcrMaxCols) {
		return dst[:0], ErrVCR1Limit
	}
	if len(batch.Ops) != n || len(batch.PKs) != n || len(batch.LSNs) != n ||
		len(batch.Schema) != ncols || len(batch.Columns) != ncols {
		return dst[:0], ErrVCR1Invalid
	}
	for r := range n {
		if batch.Ops[r] > VCROpDelete {
			return dst[:0], fmt.Errorf("%w: invalid op %d at row %d", ErrVCR1Invalid, batch.Ops[r], r)
		}
	}
	maskBytes := (n + 7) >> 3
	for c := range ncols {
		cv := &batch.Columns[c]
		if cv.Kind != batch.Schema[c].Kind {
			return dst[:0], ErrVCR1Invalid
		}
		if cv.Kind != VCRColInt64 && cv.Kind != VCRColString {
			return dst[:0], ErrVCR1Invalid
		}
		if cv.Kind == VCRColInt64 && len(cv.Ints) != n {
			return dst[:0], ErrVCR1Invalid
		}
		if cv.Kind == VCRColString && len(cv.Strs) != n {
			return dst[:0], ErrVCR1Invalid
		}
		if cv.HasNulls && len(cv.NullMask) < maskBytes {
			return dst[:0], ErrVCR1Invalid
		}
	}

	out := dst[:0]
	// Reserve header.
	out = growZeroBytes(out, vcrHeaderLen)

	// 1. Op section: 2 bits/row LSB-first.
	opOff := uint32(len(out))
	opBytes := (n*2 + 7) >> 3
	if opBytes > 0 {
		start := len(out)
		out = growZeroBytes(out, opBytes)
		buf := out[start:]
		for r := range n {
			bitPos := r * 2
			buf[bitPos>>3] |= byte(batch.Ops[r]) << (uint(bitPos) & 7)
		}
	}

	// 2. PK section: uint64 Delta+FOR / FOR / RLE / Const / Raw.
	pkOff := uint32(len(out))
	out = encodeUint64Stream(out, batch.PKs, false, scratch)

	// 3. LSN section: uint64 Delta+FOR / FOR / RLE / Const / Raw.
	lsnOff := uint32(len(out))
	out = encodeUint64Stream(out, batch.LSNs, false, scratch)

	// 4. Schema + directory placeholder (backpatched after null & data sections).
	schemaOff := uint32(len(out))
	dirLen := ncols * vcrDirEntryLen
	if dirLen > 0 {
		out = growZeroBytes(out, dirLen)
	}

	// Prepare per-column metadata scratch.
	scratch.colFlags = slices.Grow(scratch.colFlags[:0], ncols)[:ncols]
	scratch.colModes = slices.Grow(scratch.colModes[:0], ncols)[:ncols]
	scratch.nullOffs = slices.Grow(scratch.nullOffs[:0], ncols)[:ncols]
	scratch.dataOffs = slices.Grow(scratch.dataOffs[:0], ncols)[:ncols]
	scratch.dataLens = slices.Grow(scratch.dataLens[:0], ncols)[:ncols]

	// 5. Null section: emit packed null masks only for columns that actually have NULLs.
	nullOff := uint32(len(out))
	for c := range ncols {
		cv := &batch.Columns[c]
		hasNull, allNull := scanColumnNulls(cv, n)
		var fl uint8
		if hasNull {
			fl |= vcrColFlagHasNull
		}
		if allNull {
			fl |= vcrColFlagAllNull
		}
		scratch.colFlags[c] = fl
		scratch.nullOffs[c] = uint32(len(out)) - nullOff
		if hasNull && maskBytes > 0 {
			start := len(out)
			out = growZeroBytes(out, maskBytes)
			copy(out[start:], cv.NullMask[:maskBytes])
			// Ensure unused tail bits are strictly 0.
			if rem := uint(n) & 7; rem != 0 {
				out[len(out)-1] &= (1 << rem) - 1
			}
		}
	}

	// 6. Data section: per-column encoded payloads.
	dataOff := uint32(len(out))
	for c := range ncols {
		cv := &batch.Columns[c]
		relOff := uint32(len(out)) - dataOff
		scratch.dataOffs[c] = relOff
		if n == 0 || scratch.colFlags[c]&vcrColFlagAllNull != 0 {
			scratch.colModes[c] = vcrStrEncEmpty
			scratch.dataLens[c] = 0
			continue
		}
		startLen := len(out)
		if cv.Kind == VCRColInt64 {
			vals := fillInt64NullsForEncode(scratch, cv, n)
			out = encodeUint64Stream(out, vals, true, scratch)
			scratch.colModes[c] = out[startLen] // mode byte encoded at start of int stream
		} else {
			var mode uint8
			var err error
			out, mode, err = encodeStringStream(out, cv, n, scratch)
			if err != nil {
				return dst[:0], err
			}
			scratch.colModes[c] = mode
		}
		if uint64(len(out)+vcrTrailerLen) > uint64(vcrMaxFrameLen) {
			return dst[:0], ErrVCR1Limit
		}
		scratch.dataLens[c] = uint32(len(out) - startLen)
	}

	totalLen := uint64(len(out)) + uint64(vcrTrailerLen)
	if totalLen > uint64(vcrMaxFrameLen) {
		return dst[:0], ErrVCR1Limit
	}

	// Backpatch schema + directory entries.
	dir := out[schemaOff : schemaOff+uint32(dirLen)]
	for c := range ncols {
		e := dir[c*vcrDirEntryLen:]
		e[0] = uint8(batch.Schema[c].Kind)
		e[1] = scratch.colModes[c]
		e[2] = scratch.colFlags[c]
		e[3] = 0
		binary.LittleEndian.PutUint32(e[4:8], scratch.nullOffs[c])
		binary.LittleEndian.PutUint32(e[8:12], scratch.dataOffs[c])
		binary.LittleEndian.PutUint32(e[12:16], scratch.dataLens[c])
	}

	// Backpatch header.
	out[0] = vcrMagic0
	out[1] = vcrMagic1
	out[2] = vcrMagic2
	out[3] = vcrMagic3
	out[4] = vcrVersion
	out[5] = 0
	binary.LittleEndian.PutUint16(out[6:8], uint16(ncols))
	binary.LittleEndian.PutUint32(out[8:12], uint32(n))
	binary.LittleEndian.PutUint32(out[12:16], opOff)
	binary.LittleEndian.PutUint32(out[16:20], pkOff)
	binary.LittleEndian.PutUint32(out[20:24], lsnOff)
	binary.LittleEndian.PutUint32(out[24:28], schemaOff)
	binary.LittleEndian.PutUint32(out[28:32], nullOff)
	binary.LittleEndian.PutUint32(out[32:36], dataOff)
	binary.LittleEndian.PutUint32(out[36:40], uint32(totalLen))
	// Reserved [40..56) already zeroed.

	// 7. Castagnoli CRC32C trailer over header + all sections.
	crc := crc32.Checksum(out, vcrCRCTable)
	out = binary.LittleEndian.AppendUint32(out, crc)
	return out, nil
}

// DecodeVCR1ViewInto validates header, bounds, offsets, and Castagnoli CRC32C,
// then decodes frame into reusable dst. On any error, dst.Rows is set to 0
// (fail-closed). String slices and null masks borrow directly from frame with
// zero unsafe and 0 B/op, 0 allocs/op warm.
func DecodeVCR1ViewInto(dst *VCRBatchView, frame []byte, scratch *VCRScratch) error {
	if dst == nil {
		return ErrVCR1Invalid
	}
	fail := func(err error) error {
		dst.Rows = 0
		return err
	}
	if scratch == nil {
		var local VCRScratch
		scratch = &local
	}
	if len(frame) < vcrHeaderLen+vcrTrailerLen || uint64(len(frame)) > uint64(vcrMaxFrameLen) {
		return fail(ErrVCR1Corrupt)
	}
	if frame[0] != vcrMagic0 || frame[1] != vcrMagic1 || frame[2] != vcrMagic2 || frame[3] != vcrMagic3 {
		return fail(ErrVCR1Corrupt)
	}
	if frame[4] != vcrVersion || frame[5] != 0 {
		return fail(ErrVCR1Corrupt)
	}
	// Reserved bytes must be zero.
	for i := 40; i < 56; i++ {
		if frame[i] != 0 {
			return fail(ErrVCR1Corrupt)
		}
	}
	ncols := binary.LittleEndian.Uint16(frame[6:8])
	nrows := binary.LittleEndian.Uint32(frame[8:12])
	if ncols > vcrMaxCols || nrows > vcrMaxRows {
		return fail(ErrVCR1Limit)
	}
	opOff := binary.LittleEndian.Uint32(frame[12:16])
	pkOff := binary.LittleEndian.Uint32(frame[16:20])
	lsnOff := binary.LittleEndian.Uint32(frame[20:24])
	schemaOff := binary.LittleEndian.Uint32(frame[24:28])
	nullOff := binary.LittleEndian.Uint32(frame[28:32])
	dataOff := binary.LittleEndian.Uint32(frame[32:36])
	totalLen := binary.LittleEndian.Uint32(frame[36:40])

	if uint64(totalLen) != uint64(len(frame)) {
		return fail(ErrVCR1Corrupt)
	}
	payloadEnd := totalLen - vcrTrailerLen

	// Strict monotonic non-overlapping section offsets.
	if opOff != vcrHeaderLen || pkOff < opOff || lsnOff < pkOff ||
		schemaOff < lsnOff || nullOff < schemaOff || dataOff < nullOff || dataOff > payloadEnd {
		return fail(ErrVCR1Corrupt)
	}
	wantOpBytes := uint64((uint64(nrows)*2 + 7) >> 3)
	if uint64(pkOff-opOff) != wantOpBytes {
		return fail(ErrVCR1Corrupt)
	}
	wantDirBytes := uint64(ncols) * uint64(vcrDirEntryLen)
	if uint64(nullOff-schemaOff) != wantDirBytes {
		return fail(ErrVCR1Corrupt)
	}

	// Verify Castagnoli CRC32C integrity trailer before trusting any payload bytes.
	wantCRC := binary.LittleEndian.Uint32(frame[payloadEnd:])
	if gotCRC := crc32.Checksum(frame[:payloadEnd], vcrCRCTable); gotCRC != wantCRC {
		return fail(ErrVCR1Corrupt)
	}

	n := int(nrows)
	nc := int(ncols)
	// Prepare reusable dst slices without resetting null masks (we borrow them).
	dst.Rows = nrows
	dst.Cols = ncols
	dst.Ops = slices.Grow(dst.Ops[:0], n)[:n]
	dst.PKs = slices.Grow(dst.PKs[:0], n)[:n]
	dst.LSNs = slices.Grow(dst.LSNs[:0], n)[:n]
	dst.Schema = slices.Grow(dst.Schema[:0], nc)[:nc]
	dst.Columns = slices.Grow(dst.Columns[:0], nc)[:nc]

	// 1. Decode bitpacked op-kind stream (reject unused bits and code 3).
	opSec := frame[opOff:pkOff]
	if rem := (uint(n) * 2) & 7; rem != 0 && len(opSec) > 0 {
		if opSec[len(opSec)-1]>>rem != 0 {
			return fail(ErrVCR1Corrupt)
		}
	}
	for r := range n {
		bitPos := r * 2
		code := (opSec[bitPos>>3] >> (uint(bitPos) & 7)) & 3
		if code > uint8(VCROpDelete) {
			return fail(ErrVCR1Corrupt)
		}
		dst.Ops[r] = VCROp(code)
	}

	// 2. Decode PK & LSN uint64 streams.
	if err := decodeUint64Stream(dst.PKs, frame[pkOff:lsnOff], false, scratch); err != nil {
		return fail(err)
	}
	if err := decodeUint64Stream(dst.LSNs, frame[lsnOff:schemaOff], false, scratch); err != nil {
		return fail(err)
	}

	// 3. Validate & decode column directory, null masks, and data payloads.
	nullSec := frame[nullOff:dataOff]
	dataSec := frame[dataOff:payloadEnd]
	dirSec := frame[schemaOff:nullOff]
	maskBytes := uint32((n + 7) >> 3)
	var expectNullOff, expectDataOff uint32

	for c := range nc {
		e := dirSec[c*vcrDirEntryLen:]
		kind := VCRColKind(e[0])
		encMode := e[1]
		flags := e[2]
		if e[3] != 0 || (kind != VCRColInt64 && kind != VCRColString) || flags&^(vcrColFlagHasNull|vcrColFlagAllNull) != 0 {
			return fail(ErrVCR1Corrupt)
		}
		cNullOff := binary.LittleEndian.Uint32(e[4:8])
		cDataOff := binary.LittleEndian.Uint32(e[8:12])
		cDataLen := binary.LittleEndian.Uint32(e[12:16])

		if cNullOff != expectNullOff || cDataOff != expectDataOff {
			return fail(ErrVCR1Corrupt)
		}
		if uint64(cDataOff)+uint64(cDataLen) > uint64(len(dataSec)) {
			return fail(ErrVCR1Corrupt)
		}
		dst.Schema[c] = VCRColumnSchema{Kind: kind}
		cv := &dst.Columns[c]
		cv.Kind = kind
		hasNull := flags&vcrColFlagHasNull != 0
		allNull := flags&vcrColFlagAllNull != 0
		if allNull && n > 0 && !hasNull {
			return fail(ErrVCR1Corrupt)
		}
		cv.HasNulls = hasNull
		if hasNull {
			if uint64(cNullOff)+uint64(maskBytes) > uint64(len(nullSec)) {
				return fail(ErrVCR1Corrupt)
			}
			mask := nullSec[cNullOff : cNullOff+maskBytes : cNullOff+maskBytes]
			if rem := uint(n) & 7; rem != 0 && maskBytes > 0 {
				if mask[maskBytes-1]>>rem != 0 {
					return fail(ErrVCR1Corrupt)
				}
			}
			cv.NullMask = mask
			expectNullOff += maskBytes
		} else {
			cv.NullMask = nil
		}
		expectDataOff += cDataLen

		payload := dataSec[cDataOff : cDataOff+cDataLen]
		if kind == VCRColInt64 {
			cv.Ints = slices.Grow(cv.Ints[:0], n)[:n]
			cv.Strs = cv.Strs[:0]
			if n == 0 || allNull {
				if cDataLen != 0 {
					return fail(ErrVCR1Corrupt)
				}
				clear(cv.Ints)
				continue
			}
			if cDataLen == 0 || payload[0] != encMode {
				return fail(ErrVCR1Corrupt)
			}
			scratch.u64Buf = slices.Grow(scratch.u64Buf[:0], n)[:n]
			if err := decodeUint64Stream(scratch.u64Buf, payload, true, scratch); err != nil {
				return fail(err)
			}
			if hasNull {
				for r := range n {
					if cv.IsNull(r) {
						cv.Ints[r] = 0
					} else {
						cv.Ints[r] = int64(scratch.u64Buf[r])
					}
				}
			} else {
				for r := range n {
					cv.Ints[r] = int64(scratch.u64Buf[r])
				}
			}
		} else {
			cv.Strs = slices.Grow(cv.Strs[:0], n)[:n]
			cv.Ints = cv.Ints[:0]
			if n == 0 || allNull {
				if cDataLen != 0 || encMode != vcrStrEncEmpty {
					return fail(ErrVCR1Corrupt)
				}
				clear(cv.Strs)
				continue
			}
			if err := decodeStringStream(cv, payload, encMode, n, scratch); err != nil {
				return fail(err)
			}
		}
	}

	// Reject any trailing unreferenced gap bytes in Null or Data sections.
	if uint64(expectNullOff) != uint64(len(nullSec)) || uint64(expectDataOff) != uint64(len(dataSec)) {
		return fail(ErrVCR1Corrupt)
	}
	return nil
}

func scanColumnNulls(cv *VCRColumnView, n int) (hasNull, allNull bool) {
	if !cv.HasNulls || n == 0 {
		return false, n == 0
	}
	allNull = true
	for r := range n {
		if cv.IsNull(r) {
			hasNull = true
		} else {
			allNull = false
		}
	}
	return hasNull, allNull
}

func fillInt64NullsForEncode(scratch *VCRScratch, cv *VCRColumnView, n int) []uint64 {
	buf := slices.Grow(scratch.u64Buf[:0], n)[:n]
	var prev uint64
	if !cv.HasNulls {
		for r := range n {
			buf[r] = uint64(cv.Ints[r])
		}
	} else {
		for r := range n {
			if cv.IsNull(r) {
				buf[r] = prev
			} else {
				prev = uint64(cv.Ints[r])
				buf[r] = prev
			}
		}
	}
	scratch.u64Buf = buf
	return buf
}

func growZeroBytes(b []byte, n int) []byte {
	if n <= 0 {
		return b
	}
	oldLen := len(b)
	b = slices.Grow(b, n)[:oldLen+n]
	clear(b[oldLen:])
	return b
}
