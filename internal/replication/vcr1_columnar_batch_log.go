package replication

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

type vcrIntRun struct {
	val uint64
	cnt uint32
}

type vcrStrRun struct {
	row int32 // representative row index holding the run's bytes
	cnt uint32
}

// VCRScratch holds reusable caller-owned scratch buffers so EncodeVCR1Into and
// DecodeVCR1ViewInto perform 0 B/op, 0 allocs/op warm.
type VCRScratch struct {
	u64Buf    []uint64
	deltaBuf  []uint64
	packBuf   []uint64
	intRuns   []vcrIntRun
	strRuns   []vcrStrRun
	dictSlots [vcrDictHashSize]vcrDictSlot
	dictUsed  []uint16 // indices of occupied slots for O(unique) reset!
	dictSpans []vcrSpan
	dictBytes []byte
	codes     []uint32
	dirBuf    []byte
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

// encodeUint64Stream chooses the smallest encoding among Const, Delta+FOR,
// direct FOR, RLE, and Raw in O(n) with 0 heap allocations warm.
func encodeUint64Stream(dst []byte, vals []uint64, signedHint bool, scratch *VCRScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	// Fast check: all equal -> Const (9 bytes total!).
	first := vals[0]
	allSame := true
	uMin, uMax := first, first
	sMin, sMax := int64(first), int64(first)
	runs := 1
	prev := first

	var minDelta, maxDelta int64
	if n > 1 {
		d0 := int64(vals[1] - first)
		minDelta, maxDelta = d0, d0
	}
	for i := 1; i < n; i++ {
		v := vals[i]
		if v != prev {
			allSame = false
			runs++
		}
		if v < uMin {
			uMin = v
		}
		if v > uMax {
			uMax = v
		}
		sv := int64(v)
		if sv < sMin {
			sMin = sv
		}
		if sv > sMax {
			sMax = sv
		}
		d := int64(v - prev)
		if d < minDelta {
			minDelta = d
		}
		if d > maxDelta {
			maxDelta = d
		}
		prev = v
	}

	if allSame {
		dst = append(dst, vcrIntEncConst)
		return binary.LittleEndian.AppendUint64(dst, first)
	}

	rawSize := 1 + n*8

	// Compute FOR range (use signed min when signedHint helps negative spans).
	forBase := uMin
	forRange := uMax - uMin
	if signedHint {
		sRange := uint64(sMax) - uint64(sMin)
		if sRange < forRange {
			forBase = uint64(sMin)
			forRange = sRange
		}
	}
	forWidth := bitWidth64(forRange)
	forSize := 1 + 8 + 1 + packedBytes(n, forWidth)

	// Compute Delta+FOR range (wrapping int64 delta handles MinInt64..MaxInt64 losslessly).
	deltaBase := uint64(minDelta)
	deltaRange := uint64(maxDelta) - uint64(minDelta)
	deltaWidth := bitWidth64(deltaRange)
	deltaSize := 1 + 8 + 8 + 1 + packedBytes(n-1, deltaWidth)

	// Compute RLE size: mode(1) + runCount(4) + runs * (val(8) + len(4)).
	rleSize := 1 + 4 + runs*12

	// Select smallest candidate.
	bestMode := vcrIntEncRaw
	bestSize := rawSize
	if deltaSize < bestSize {
		bestMode = vcrIntEncDeltaFOR
		bestSize = deltaSize
	}
	if forSize < bestSize {
		bestMode = vcrIntEncFOR
		bestSize = forSize
	}
	if rleSize < bestSize {
		bestMode = vcrIntEncRLE
	}

	switch bestMode {
	case vcrIntEncDeltaFOR:
		dst = append(dst, vcrIntEncDeltaFOR)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, deltaBase)
		dst = append(dst, uint8(deltaWidth))
		if deltaWidth == 0 {
			return dst
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		for i := 1; i < n; i++ {
			pack[i-1] = (vals[i] - vals[i-1]) - deltaBase
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, deltaWidth)

	case vcrIntEncFOR:
		dst = append(dst, vcrIntEncFOR)
		dst = binary.LittleEndian.AppendUint64(dst, forBase)
		dst = append(dst, uint8(forWidth))
		if forWidth == 0 {
			return dst
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		for i := range n {
			pack[i] = vals[i] - forBase
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, forWidth)

	case vcrIntEncRLE:
		dst = append(dst, vcrIntEncRLE)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		cur := vals[0]
		cnt := uint32(1)
		for i := 1; i < n; i++ {
			if vals[i] == cur {
				cnt++
				continue
			}
			dst = binary.LittleEndian.AppendUint64(dst, cur)
			dst = binary.LittleEndian.AppendUint32(dst, cnt)
			cur = vals[i]
			cnt = 1
		}
		dst = binary.LittleEndian.AppendUint64(dst, cur)
		return binary.LittleEndian.AppendUint32(dst, cnt)

	default:
		dst = append(dst, vcrIntEncRaw)
		start := len(dst)
		dst = growZeroBytes(dst, n*8)
		buf := dst[start:]
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
		return dst
	}
}

func decodeUint64Stream(dst []uint64, src []byte, _ bool, scratch *VCRScratch) error {
	n := len(dst)
	if n == 0 {
		if len(src) != 0 {
			return ErrVCR1Corrupt
		}
		return nil
	}
	if len(src) < 1 {
		return ErrVCR1Corrupt
	}
	mode := src[0]
	body := src[1:]
	switch mode {
	case vcrIntEncConst:
		if len(body) != 8 {
			return ErrVCR1Corrupt
		}
		val := binary.LittleEndian.Uint64(body)
		for i := range n {
			dst[i] = val
		}
		return nil

	case vcrIntEncDeltaFOR:
		if len(body) < 17 {
			return ErrVCR1Corrupt
		}
		first := binary.LittleEndian.Uint64(body[0:8])
		base := binary.LittleEndian.Uint64(body[8:16])
		width := int(body[16])
		if width > 64 {
			return ErrVCR1Corrupt
		}
		packed := body[17:]
		dst[0] = first
		if width == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			cur := first
			for i := 1; i < n; i++ {
				cur += base
				dst[i] = cur
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		if err := unpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		cur := first
		for i := 1; i < n; i++ {
			cur += base + pack[i-1]
			dst[i] = cur
		}
		return nil

	case vcrIntEncFOR:
		if len(body) < 9 {
			return ErrVCR1Corrupt
		}
		base := binary.LittleEndian.Uint64(body[0:8])
		width := int(body[8])
		if width > 64 {
			return ErrVCR1Corrupt
		}
		packed := body[9:]
		if width == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			for i := range n {
				dst[i] = base
			}
			return nil
		}
		if err := unpackBitpacked(dst, packed, width); err != nil {
			return err
		}
		for i := range n {
			dst[i] += base
		}
		return nil

	case vcrIntEncRLE:
		if len(body) < 4 {
			return ErrVCR1Corrupt
		}
		runCount := binary.LittleEndian.Uint32(body[0:4])
		if uint64(runCount) > uint64(n) || uint64(len(body)-4) != uint64(runCount)*12 {
			return ErrVCR1Corrupt
		}
		pos := 4
		out := 0
		for range runCount {
			val := binary.LittleEndian.Uint64(body[pos : pos+8])
			cnt := binary.LittleEndian.Uint32(body[pos+8 : pos+12])
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) {
				return ErrVCR1Corrupt
			}
			end := out + int(cnt)
			for i := out; i < end; i++ {
				dst[i] = val
			}
			out = end
			pos += 12
		}
		if out != n {
			return ErrVCR1Corrupt
		}
		return nil

	case vcrIntEncRaw:
		if uint64(len(body)) != uint64(n)*8 {
			return ErrVCR1Corrupt
		}
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(body[i*8:])
		}
		return nil

	default:
		return ErrVCR1Corrupt
	}
}

func encodeStringStream(dst []byte, cv *VCRColumnView, n int, scratch *VCRScratch) ([]byte, uint8, error) {
	// Reset only occupied dictionary slots in O(unique).
	for _, slotIdx := range scratch.dictUsed {
		scratch.dictSlots[slotIdx].used = 0
	}
	scratch.dictUsed = scratch.dictUsed[:0]
	scratch.dictSpans = scratch.dictSpans[:0]
	scratch.codes = slices.Grow(scratch.codes[:0], n)[:n]

	var firstStr []byte
	haveFirst := false
	allSame := true
	var prevStr []byte
	runs := 0
	rlePayloadBytes := 0
	rawBytes := 0
	dictOK := true
	dictPayloadBytes := 0

	for r := range n {
		var s []byte
		if cv.HasNulls && cv.IsNull(r) {
			if haveFirst {
				s = prevStr
			}
		} else {
			s = cv.Strs[r]
			if uint64(len(s)) > uint64(vcrMaxStrLen) {
				return dst, 0, ErrVCR1Limit
			}
		}
		rawBytes += len(s)
		if !haveFirst {
			firstStr = s
			prevStr = s
			haveFirst = true
			runs = 1
			rlePayloadBytes = 8 + len(s)
		} else {
			if !bytes.Equal(s, firstStr) {
				allSame = false
			}
			if !bytes.Equal(s, prevStr) {
				runs++
				rlePayloadBytes += 8 + len(s)
				prevStr = s
			}
		}
		if dictOK {
			code, ok := dictLookupInsert(scratch, cv, r, s)
			if !ok {
				dictOK = false
			} else {
				scratch.codes[r] = code
				if int(code) == len(scratch.dictSpans)-1 {
					dictPayloadBytes += len(s)
				}
			}
		}
	}

	if allSame {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(firstStr)))
		return append(dst, firstStr...), vcrStrEncConst, nil
	}

	// Raw size: offsets[(n+1)*4] + rawBytes.
	rawSize := (n+1)*4 + rawBytes
	// RLE size: runCount(4) + sum(runLen(4)+strLen(4)+len(s)).
	rleSize := 4 + rlePayloadBytes
	// Dict size: dictCount(4) + offsets[(dictCount+1)*4] + dictBytes + codeWidth(1) + packedCodes.
	dictCount := len(scratch.dictSpans)
	codeWidth := 0
	dictSize := math.MaxInt
	if dictOK && dictCount > 0 {
		codeWidth = bitWidth64(uint64(dictCount - 1))
		dictSize = 4 + (dictCount+1)*4 + dictPayloadBytes + 1 + packedBytes(n, codeWidth)
	}

	bestMode := vcrStrEncRaw
	bestSize := rawSize
	if dictSize < bestSize {
		bestMode = vcrStrEncDict
		bestSize = dictSize
	}
	if rleSize < bestSize {
		bestMode = vcrStrEncRLE
	}

	switch bestMode {
	case vcrStrEncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		var cur []byte
		haveCur := false
		cnt := uint32(0)
		for r := range n {
			var s []byte
			if cv.HasNulls && cv.IsNull(r) {
				s = cur
			} else {
				s = cv.Strs[r]
			}
			if !haveCur {
				cur = s
				haveCur = true
				cnt = 1
				continue
			}
			if bytes.Equal(s, cur) {
				cnt++
				continue
			}
			dst = binary.LittleEndian.AppendUint32(dst, cnt)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
			dst = append(dst, cur...)
			cur = s
			cnt = 1
		}
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
		return append(dst, cur...), vcrStrEncRLE, nil

	case vcrStrEncDict:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(dictCount))
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for _, sp := range scratch.dictSpans {
			off += sp.len
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, sp := range scratch.dictSpans {
			if cv.HasNulls && cv.IsNull(int(sp.off)) {
				// Representative row for initial NULL before first non-null is empty string.
				continue
			}
			dst = append(dst, cv.Strs[sp.off]...)
		}
		dst = append(dst, uint8(codeWidth))
		if codeWidth == 0 {
			return dst, vcrStrEncDict, nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		for r := range n {
			pack[r] = uint64(scratch.codes[r])
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, codeWidth), vcrStrEncDict, nil

	default:
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for r := range n {
			var s []byte
			if !cv.HasNulls || !cv.IsNull(r) {
				s = cv.Strs[r]
			}
			off += uint32(len(s))
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				continue
			}
			dst = append(dst, cv.Strs[r]...)
		}
		return dst, vcrStrEncRaw, nil
	}
}

func dictLookupInsert(scratch *VCRScratch, cv *VCRColumnView, row int, s []byte) (uint32, bool) {
	h := vcrFNV1a(s)
	mask := uint64(vcrDictHashSize - 1)
	pos := h & mask
	for {
		slot := &scratch.dictSlots[pos]
		if slot.used == 0 {
			if len(scratch.dictSpans) >= vcrMaxDictCount {
				return 0, false
			}
			idx := int32(len(scratch.dictSpans))
			scratch.dictSpans = append(scratch.dictSpans, vcrSpan{off: uint32(row), len: uint32(len(s))})
			slot.hash = h
			slot.entry = idx
			slot.used = 1
			scratch.dictUsed = append(scratch.dictUsed, uint16(pos))
			return uint32(idx), true
		}
		if slot.hash == h {
			sp := scratch.dictSpans[slot.entry]
			var existing []byte
			if !cv.HasNulls || !cv.IsNull(int(sp.off)) {
				existing = cv.Strs[sp.off]
			}
			if bytes.Equal(existing, s) {
				return uint32(slot.entry), true
			}
		}
		pos = (pos + 1) & mask
	}
}

func decodeStringStream(cv *VCRColumnView, src []byte, encMode uint8, n int, scratch *VCRScratch) error {
	switch encMode {
	case vcrStrEncConst:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		ln := binary.LittleEndian.Uint32(src[0:4])
		if uint64(ln) > uint64(vcrMaxStrLen) || uint64(4)+uint64(ln) != uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		val := src[4 : 4+ln : 4+ln]
		if cv.HasNulls {
			for r := range n {
				if cv.IsNull(r) {
					cv.Strs[r] = nil
				} else {
					cv.Strs[r] = val
				}
			}
		} else {
			for r := range n {
				cv.Strs[r] = val
			}
		}
		return nil

	case vcrStrEncRLE:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) {
			return ErrVCR1Corrupt
		}
		pos := 4
		out := 0
		for range runs {
			if uint64(pos)+8 > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			ln := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) ||
				uint64(ln) > uint64(vcrMaxStrLen) || uint64(pos)+uint64(ln) > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			val := src[pos : pos+int(ln) : pos+int(ln)]
			pos += int(ln)
			end := out + int(cnt)
			if cv.HasNulls {
				for r := out; r < end; r++ {
					if cv.IsNull(r) {
						cv.Strs[r] = nil
					} else {
						cv.Strs[r] = val
					}
				}
			} else {
				for r := out; r < end; r++ {
					cv.Strs[r] = val
				}
			}
			out = end
		}
		if out != n || pos != len(src) {
			return ErrVCR1Corrupt
		}
		return nil

	case vcrStrEncDict:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		dictCount := binary.LittleEndian.Uint32(src[0:4])
		if dictCount == 0 || dictCount > vcrMaxDictCount {
			return ErrVCR1Corrupt
		}
		offBytes := uint64(dictCount+1) * 4
		if uint64(4)+offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[4 : 4+int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrVCR1Corrupt
		}
		totalDictBytes := binary.LittleEndian.Uint32(offSec[dictCount*4 : dictCount*4+4])
		dictStart := uint64(4) + offBytes
		if dictStart+uint64(totalDictBytes)+1 > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		dictData := src[dictStart : dictStart+uint64(totalDictBytes)]
		// Validate monotonic offsets and capture spans into scratch.
		scratch.dictSpans = slices.Grow(scratch.dictSpans[:0], int(dictCount))[:int(dictCount)]
		prevOff := uint32(0)
		for i := range int(dictCount) {
			endOff := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if endOff < prevOff || endOff > totalDictBytes || uint64(endOff-prevOff) > uint64(vcrMaxStrLen) {
				return ErrVCR1Corrupt
			}
			scratch.dictSpans[i] = vcrSpan{off: prevOff, len: endOff - prevOff}
			prevOff = endOff
		}
		widthPos := int(dictStart + uint64(totalDictBytes))
		codeWidth := int(src[widthPos])
		wantWidth := bitWidth64(uint64(dictCount - 1))
		if codeWidth != wantWidth {
			return ErrVCR1Corrupt
		}
		packed := src[widthPos+1:]
		if codeWidth == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[0]
			val := dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
			for r := range n {
				if cv.HasNulls && cv.IsNull(r) {
					cv.Strs[r] = nil
				} else {
					cv.Strs[r] = val
				}
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := unpackBitpacked(pack, packed, codeWidth); err != nil {
			return err
		}
		scratch.packBuf = pack
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
				continue
			}
			code := pack[r]
			if code >= uint64(dictCount) {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[code]
			cv.Strs[r] = dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
		}
		return nil

	case vcrStrEncRaw:
		offBytes := uint64(n+1) * 4
		if offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[0:int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrVCR1Corrupt
		}
		rawBytes := src[int(offBytes):]
		rawLen := uint32(len(rawBytes))
		prevOff := uint32(0)
		for r := range n {
			endOff := binary.LittleEndian.Uint32(offSec[(r+1)*4 : (r+2)*4])
			if endOff < prevOff || endOff > rawLen || uint64(endOff-prevOff) > uint64(vcrMaxStrLen) {
				return ErrVCR1Corrupt
			}
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
			} else {
				cv.Strs[r] = rawBytes[prevOff:endOff:endOff]
			}
			prevOff = endOff
		}
		if prevOff != rawLen {
			return ErrVCR1Corrupt
		}
		return nil

	default:
		return ErrVCR1Corrupt
	}
}

func vcrFNV1a(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func bitWidth64(maxVal uint64) int {
	return bits.Len64(maxVal)
}

func packedBytes(n, width int) int {
	if n <= 0 || width <= 0 {
		return 0
	}
	return int((uint64(n)*uint64(width) + 7) >> 3)
}

// appendBitpacked writes n values using width bits each (LSB-first) with fast
// byte-aligned loops for 8/16/32/64-bit widths. Zero unsafe.
func appendBitpacked(dst []byte, vals []uint64, width int) []byte {
	n := len(vals)
	if n == 0 || width == 0 {
		return dst
	}
	totalBytes := packedBytes(n, width)
	start := len(dst)
	dst = growZeroBytes(dst, totalBytes)
	buf := dst[start:]
	switch width {
	case 8:
		for i := range n {
			buf[i] = byte(vals[i])
		}
	case 16:
		for i := range n {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(vals[i]))
		}
	case 32:
		for i := range n {
			binary.LittleEndian.PutUint32(buf[i*4:], uint32(vals[i]))
		}
	case 64:
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			v := vals[i] & mask
			rem := 64 - accBits
			acc |= v << uint(accBits)
			if width > rem {
				binary.LittleEndian.PutUint64(buf[pos:], acc)
				pos += 8
				acc = v >> uint(rem)
				accBits = width - rem
			} else {
				accBits += width
				for accBits >= 8 {
					buf[pos] = byte(acc)
					pos++
					acc >>= 8
					accBits -= 8
				}
			}
		}
		for accBits > 0 {
			buf[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	return dst
}

// unpackBitpacked reads n values packed at width bits each (LSB-first) and
// rejects truncated buffers, extra bytes, or non-zero unused tail bits.
func unpackBitpacked(dst []uint64, src []byte, width int) error {
	n := len(dst)
	if width <= 0 || width > 64 {
		return ErrVCR1Corrupt
	}
	wantBytes := uint64(packedBytes(n, width))
	if uint64(len(src)) != wantBytes {
		return ErrVCR1Corrupt
	}
	if n == 0 {
		return nil
	}
	switch width {
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			if accBits < width {
				for accBits <= 56 && pos < len(src) {
					acc |= uint64(src[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
			if accBits < width {
				// Boundary split across 9th byte (only possible when width > 56).
				val := acc
				have := accBits
				acc = 0
				accBits = 0
				for have < width {
					if pos >= len(src) {
						return ErrVCR1Corrupt
					}
					b := uint64(src[pos])
					pos++
					need := width - have
					if need >= 8 {
						val |= b << uint(have)
						have += 8
					} else {
						val |= (b & ((1 << uint(need)) - 1)) << uint(have)
						acc = b >> uint(need)
						accBits = 8 - need
						have = width
					}
				}
				dst[i] = val
				continue
			}
			dst[i] = acc & mask
			acc >>= uint(width)
			accBits -= width
		}
		if pos != len(src) || acc != 0 {
			return ErrVCR1Corrupt
		}
	}
	return nil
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
