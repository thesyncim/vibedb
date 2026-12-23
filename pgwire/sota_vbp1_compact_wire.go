package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/bits"
	"slices"
)

// VBP1 (VibeDB Binary Pipeline v1) is a negotiated compact binary batch wire
// protocol used alongside standard PostgreSQL v3 framing. It eliminates the
// per-query BindComplete/DataRow/CommandComplete/ReadyForQuery overhead on both
// requests and responses via:
//   - one 16-byte batch header (+ optional 4-byte Castagnoli CRC32C trailer)
//   - AllOK / All1Row / All0Row flag bits (0 B status/row-count overhead)
//   - columnar transposition across N pipelined queries with FOR, min-step
//     Delta+FOR, Constant, RLE, Dictionary+bitpack, and raw fallbacks
//   - zero unsafe, zero allocations warm, fail-closed bounds & CRC validation.

const (
	vbp1Version      = uint8(1)
	vbp1HeaderBytes  = 16
	vbp1TrailerBytes = 4

	vbp1FlagCRC32C  uint8 = 1 << 0
	vbp1FlagAllOK   uint8 = 1 << 1
	vbp1FlagAll1Row uint8 = 1 << 2
	vbp1FlagAll0Row uint8 = 1 << 3
	vbp1FlagIsResp  uint8 = 1 << 4
	vbp1KnownFlags        = vbp1FlagCRC32C | vbp1FlagAllOK | vbp1FlagAll1Row | vbp1FlagAll0Row | vbp1FlagIsResp

	vbp1EncConst  uint8 = 0x00
	vbp1EncFOR    uint8 = 0x01
	vbp1EncDelta  uint8 = 0x02
	vbp1EncRaw64  uint8 = 0x03
	vbp1EncBConst uint8 = 0x10
	vbp1EncBDict  uint8 = 0x11
	vbp1EncBRLE   uint8 = 0x12
	vbp1EncBRaw   uint8 = 0x13

	vbp1MaxDictEntries = 256
	vbp1DictTableSize  = 512 // power of two >= 2 * vbp1MaxDictEntries
	vbp1MaxCols        = 256
	vbp1MaxQueries     = 65536
	vbp1MaxTotalValues = 1 << 20
	vbp1MaxErrorBytes  = 4096
)

// VBP1Flags exposes the public VBP1 header flag bits.
const (
	VBP1FlagCRC32C  = vbp1FlagCRC32C
	VBP1FlagAllOK   = vbp1FlagAllOK
	VBP1FlagAll1Row = vbp1FlagAll1Row
	VBP1FlagAll0Row = vbp1FlagAll0Row
	VBP1FlagIsResp  = vbp1FlagIsResp
)

// VBP1ColKind identifies the logical type of a columnar VBP1 column.
type VBP1ColKind uint8

const (
	VBP1ColInt64  VBP1ColKind = 1
	VBP1ColUint64 VBP1ColKind = 2
	VBP1ColBytes  VBP1ColKind = 3
)

var (
	vbp1Magic    = [4]byte{'V', 'B', 'P', '1'}
	vbp1CRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrVBP1Corrupt reports malformed framing, bad CRC32C, invalid encoding
	// mode, non-zero null-bitmap tail bits, or trailing garbage.
	ErrVBP1Corrupt = errors.New("pgwire: corrupt VBP1 frame")
	// ErrVBP1Limit reports a frame or input exceeding VBP1 safety bounds.
	ErrVBP1Limit = errors.New("pgwire: VBP1 frame exceeds safety limit")
)

// VBP1Column describes one transposed column of values for encoding or decoding.
// When Nulls is non-nil, it is an LSB-first bitmap of length >= (totalRows+7)/8
// where bit (i&7) of Nulls[i>>3] marks value i as SQL NULL. For VBP1ColInt64,
// Int64 holds the values; for VBP1ColUint64, Uint64 holds the values; for
// VBP1ColBytes, Bytes holds slices (nil is treated as empty unless Nulls marks
// it NULL).
type VBP1Column struct {
	Kind   VBP1ColKind
	Nulls  []byte
	Int64  []int64
	Uint64 []uint64
	Bytes  [][]byte
}

// VBP1Error describes one sparse per-query error in a VBP1 response.
type VBP1Error struct {
	QueryIndex uint32
	Code       string
	Message    string
}

// VBP1Request is a compact columnar request batch of QueryCount pipelined calls.
type VBP1Request struct {
	StmtID     uint32
	QueryCount uint32
	Flags      uint8
	Columns    []VBP1Column
}

// VBP1Response is a compact columnar response batch of QueryCount results.
// When Errors is empty, VBP1FlagAllOK is set automatically (0 B status cost).
// When every non-error query has 1 row (or 0 rows), VBP1FlagAll1Row (or
// VBP1FlagAll0Row) is set automatically (0 B row-count cost).
type VBP1Response struct {
	StmtID     uint32
	QueryCount uint32
	Flags      uint8
	// RowCounts holds one row count per non-error query. When nil, the encoder
	// infers 1 row per ok query if TotalRows == okCount, or 0 rows otherwise.
	RowCounts []uint64
	TotalRows uint64
	Errors    []VBP1Error
	Columns   []VBP1Column
}

// VBP1Scratch owns reusable caller-allocated arenas for zero-allocation VBP1
// encoding, decoding, and batch execution. Not safe for concurrent use.
type VBP1Scratch struct {
	nonNullU64  []uint64
	deltasU64   []uint64
	dictIdx     []int32
	dictCodes   []uint64
	dictTable   [vbp1DictTableSize]int32
	dictHash    [vbp1DictTableSize]uint64
	dictEntries [][]byte
	rleLens     []uint32
	rleVals     [][]byte

	cols      []VBP1Column
	rowCounts []uint64
	errs      []VBP1Error
	nullBuf   []byte
	u64Pool   []uint64
	i64Pool   []int64
	bytePool  [][]byte

	// Cached decoded views returned by DecodeVBP1*ViewInto.
	reqView  VBP1Request
	respView VBP1Response
}

// Reset clears pointer references in scratch while preserving backing capacity.
func (s *VBP1Scratch) Reset() {
	if s == nil {
		return
	}
	clear(s.dictEntries)
	s.dictEntries = s.dictEntries[:0]
	clear(s.rleVals)
	s.rleVals = s.rleVals[:0]
	clear(s.bytePool)
	s.bytePool = s.bytePool[:0]
	clear(s.cols)
	s.cols = s.cols[:0]
	clear(s.errs)
	s.errs = s.errs[:0]
	s.nonNullU64 = s.nonNullU64[:0]
	s.deltasU64 = s.deltasU64[:0]
	s.dictIdx = s.dictIdx[:0]
	s.dictCodes = s.dictCodes[:0]
	s.rleLens = s.rleLens[:0]
	s.rowCounts = s.rowCounts[:0]
	s.nullBuf = s.nullBuf[:0]
	s.u64Pool = s.u64Pool[:0]
	s.i64Pool = s.i64Pool[:0]
	s.reqView = VBP1Request{}
	s.respView = VBP1Response{}
}

// VBP1BatchExecutor runs a decoded VBP1 request under one Begin/End snapshot
// or lock acquisition and populates resp for compact columnar response encoding.
type VBP1BatchExecutor interface {
	Begin() error
	End()
	Execute(req *VBP1Request, resp *VBP1Response, scratch *VBP1Scratch) error
}

// EncodeVBP1RequestInto encodes req into dst in VBP1 columnar binary format.
// Zero heap allocations warm when dst and scratch are sized.
func EncodeVBP1RequestInto(dst []byte, req *VBP1Request, scratch *VBP1Scratch) ([]byte, error) {
	if req == nil || len(req.Columns) > vbp1MaxCols || req.QueryCount > vbp1MaxQueries {
		return dst, ErrVBP1Limit
	}
	if scratch == nil {
		scratch = new(VBP1Scratch)
	}
	flags := (req.Flags & vbp1FlagCRC32C)
	totalRows := int(req.QueryCount)
	if totalRows > vbp1MaxTotalValues {
		return dst, ErrVBP1Limit
	}
	if len(req.Columns) > 0 && totalRows > vbp1MaxTotalValues/len(req.Columns) {
		return dst, ErrVBP1Limit
	}

	start := len(dst)
	dst = appendVBP1Header(dst, flags, uint16(len(req.Columns)), req.StmtID, req.QueryCount)
	for i := range req.Columns {
		var err error
		dst, err = encodeVBP1Column(dst, &req.Columns[i], totalRows, scratch)
		if err != nil {
			return dst[:start], err
		}
	}
	if flags&vbp1FlagCRC32C != 0 {
		sum := crc32.Checksum(dst[start:], vbp1CRCTable)
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}
	return dst, nil
}

// DecodeVBP1RequestViewInto validates and decodes a VBP1 request frame into
// scratch-owned slices (byte slices borrow src directly). Zero heap allocs warm.
func DecodeVBP1RequestViewInto(src []byte, scratch *VBP1Scratch) (*VBP1Request, error) {
	if scratch == nil {
		scratch = new(VBP1Scratch)
	}
	flags, colCount, stmtID, queryCount, body, err := openVBP1Frame(src, false)
	if err != nil {
		return nil, err
	}
	totalRows := int(queryCount)
	if colCount > 0 && totalRows > vbp1MaxTotalValues/colCount {
		return nil, ErrVBP1Limit
	}
	scratch.cols = ensureCapCols(scratch.cols, colCount)
	scratch.nullBuf = scratch.nullBuf[:0]
	scratch.u64Pool = scratch.u64Pool[:0]
	scratch.i64Pool = scratch.i64Pool[:0]
	scratch.bytePool = scratch.bytePool[:0]
	scratch.dictEntries = scratch.dictEntries[:0]

	pos := 0
	for c := range colCount {
		var col VBP1Column
		pos, err = decodeVBP1Column(body, pos, totalRows, &col, scratch)
		if err != nil {
			return nil, err
		}
		scratch.cols[c] = col
	}
	if pos != len(body) {
		return nil, ErrVBP1Corrupt
	}
	scratch.reqView = VBP1Request{
		StmtID:     stmtID,
		QueryCount: queryCount,
		Flags:      flags,
		Columns:    scratch.cols[:colCount],
	}
	return &scratch.reqView, nil
}

// EncodeVBP1ResponseInto encodes resp into dst in VBP1 columnar binary format,
// automatically setting AllOK, All1Row, and All0Row flags when applicable.
// Zero heap allocations warm when dst and scratch are sized.
func EncodeVBP1ResponseInto(dst []byte, resp *VBP1Response, scratch *VBP1Scratch) ([]byte, error) {
	if resp == nil || len(resp.Columns) > vbp1MaxCols || resp.QueryCount > vbp1MaxQueries {
		return dst, ErrVBP1Limit
	}
	if len(resp.Errors) > int(resp.QueryCount) {
		return dst, ErrVBP1Corrupt
	}
	if scratch == nil {
		scratch = new(VBP1Scratch)
	}

	flags := vbp1FlagIsResp | (resp.Flags & vbp1FlagCRC32C)
	allOK := len(resp.Errors) == 0
	if allOK {
		flags |= vbp1FlagAllOK
	}
	okCount := int(resp.QueryCount) - len(resp.Errors)

	var totalRows uint64
	all1 := okCount > 0
	all0 := true
	if resp.RowCounts != nil {
		if len(resp.RowCounts) != okCount {
			return dst, ErrVBP1Corrupt
		}
		for _, rc := range resp.RowCounts {
			if rc != 1 {
				all1 = false
			}
			if rc != 0 {
				all0 = false
			}
			if totalRows > vbp1MaxTotalValues || rc > uint64(vbp1MaxTotalValues)-totalRows {
				return dst, ErrVBP1Limit
			}
			totalRows += rc
		}
	} else {
		totalRows = resp.TotalRows
		if totalRows > vbp1MaxTotalValues {
			return dst, ErrVBP1Limit
		}
		if okCount == 0 {
			all1 = false
			all0 = totalRows == 0
		} else if totalRows == 0 {
			all1 = false
			all0 = true
		} else if totalRows == uint64(okCount) {
			all1 = true
			all0 = false
		} else {
			return dst, ErrVBP1Corrupt
		}
	}
	if all0 {
		flags |= vbp1FlagAll0Row
	} else if all1 {
		flags |= vbp1FlagAll1Row
	}
	if len(resp.Columns) > 0 && totalRows > 0 && int(totalRows) > vbp1MaxTotalValues/len(resp.Columns) {
		return dst, ErrVBP1Limit
	}
	if totalRows == 0 && len(resp.Columns) > 0 {
		// Still encode column headers (with 0 values) so schema matches ColCount.
	}

	start := len(dst)
	dst = appendVBP1Header(dst, flags, uint16(len(resp.Columns)), resp.StmtID, resp.QueryCount)

	if !allOK {
		dst = binary.AppendUvarint(dst, uint64(len(resp.Errors)))
		var prevNext uint32
		for i, e := range resp.Errors {
			if e.QueryIndex >= resp.QueryCount || (i > 0 && e.QueryIndex < prevNext) {
				return dst[:start], ErrVBP1Corrupt
			}
			if len(e.Code) > vbp1MaxErrorBytes || len(e.Message) > vbp1MaxErrorBytes {
				return dst[:start], ErrVBP1Limit
			}
			delta := e.QueryIndex - prevNext
			prevNext = e.QueryIndex + 1
			dst = binary.AppendUvarint(dst, uint64(delta))
			dst = binary.AppendUvarint(dst, uint64(len(e.Code)))
			dst = append(dst, e.Code...)
			dst = binary.AppendUvarint(dst, uint64(len(e.Message)))
			dst = append(dst, e.Message...)
		}
	}

	if !all0 && !all1 {
		dst = encodeVBP1U64Values(dst, resp.RowCounts, scratch)
	}

	for i := range resp.Columns {
		var err error
		dst, err = encodeVBP1Column(dst, &resp.Columns[i], int(totalRows), scratch)
		if err != nil {
			return dst[:start], err
		}
	}
	if flags&vbp1FlagCRC32C != 0 {
		sum := crc32.Checksum(dst[start:], vbp1CRCTable)
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}
	return dst, nil
}

// DecodeVBP1ResponseViewInto validates and decodes a VBP1 response frame into
// scratch-owned slices (byte slices borrow src directly). Zero heap allocs warm.
func DecodeVBP1ResponseViewInto(src []byte, scratch *VBP1Scratch) (*VBP1Response, error) {
	if scratch == nil {
		scratch = new(VBP1Scratch)
	}
	flags, colCount, stmtID, queryCount, body, err := openVBP1Frame(src, true)
	if err != nil {
		return nil, err
	}
	if (flags&vbp1FlagAll0Row != 0) && (flags&vbp1FlagAll1Row != 0) {
		return nil, ErrVBP1Corrupt
	}
	scratch.cols = ensureCapCols(scratch.cols, colCount)
	scratch.nullBuf = scratch.nullBuf[:0]
	scratch.u64Pool = scratch.u64Pool[:0]
	scratch.i64Pool = scratch.i64Pool[:0]
	scratch.bytePool = scratch.bytePool[:0]
	scratch.dictEntries = scratch.dictEntries[:0]
	scratch.errs = scratch.errs[:0]
	scratch.rowCounts = scratch.rowCounts[:0]

	pos := 0
	if flags&vbp1FlagAllOK == 0 {
		ec, n := binary.Uvarint(body[pos:])
		if n <= 0 || ec == 0 || ec > uint64(queryCount) {
			return nil, ErrVBP1Corrupt
		}
		pos += n
		if cap(scratch.errs) < int(ec) {
			scratch.errs = make([]VBP1Error, int(ec))
		} else {
			scratch.errs = scratch.errs[:int(ec)]
		}
		var prevNext uint64
		for i := range int(ec) {
			delta, dn := binary.Uvarint(body[pos:])
			if dn <= 0 {
				return nil, ErrVBP1Corrupt
			}
			pos += dn
			idx := prevNext + delta
			if idx >= uint64(queryCount) {
				return nil, ErrVBP1Corrupt
			}
			prevNext = idx + 1
			codeLen, cn := binary.Uvarint(body[pos:])
			if cn <= 0 || codeLen > vbp1MaxErrorBytes || codeLen > uint64(len(body)-pos-cn) {
				return nil, ErrVBP1Corrupt
			}
			pos += cn
			code := string(body[pos : pos+int(codeLen)])
			pos += int(codeLen)
			msgLen, mn := binary.Uvarint(body[pos:])
			if mn <= 0 || msgLen > vbp1MaxErrorBytes || msgLen > uint64(len(body)-pos-mn) {
				return nil, ErrVBP1Corrupt
			}
			pos += mn
			msg := string(body[pos : pos+int(msgLen)])
			pos += int(msgLen)
			scratch.errs[i] = VBP1Error{QueryIndex: uint32(idx), Code: code, Message: msg}
		}
	}

	okCount := int(queryCount) - len(scratch.errs)
	var totalRows uint64
	var rowCounts []uint64
	switch {
	case flags&vbp1FlagAll0Row != 0:
		totalRows = 0
	case flags&vbp1FlagAll1Row != 0:
		totalRows = uint64(okCount)
	default:
		var rcs []uint64
		rcs, pos, err = decodeVBP1U64Values(body, pos, okCount, scratch)
		if err != nil {
			return nil, err
		}
		rowCounts = rcs
		for _, rc := range rcs {
			if rc > uint64(vbp1MaxTotalValues)-totalRows {
				return nil, ErrVBP1Limit
			}
			totalRows += rc
		}
	}
	if colCount > 0 && totalRows > 0 && int(totalRows) > vbp1MaxTotalValues/colCount {
		return nil, ErrVBP1Limit
	}

	for c := range colCount {
		var col VBP1Column
		pos, err = decodeVBP1Column(body, pos, int(totalRows), &col, scratch)
		if err != nil {
			return nil, err
		}
		scratch.cols[c] = col
	}
	if pos != len(body) {
		return nil, ErrVBP1Corrupt
	}
	scratch.respView = VBP1Response{
		StmtID:     stmtID,
		QueryCount: queryCount,
		Flags:      flags,
		RowCounts:  rowCounts,
		TotalRows:  totalRows,
		Errors:     scratch.errs,
		Columns:    scratch.cols[:colCount],
	}
	return &scratch.respView, nil
}

// ExecuteVBP1BatchInto decodes a VBP1 request frame, runs exec under a single
// Begin/End snapshot or lock acquisition, and encodes the columnar VBP1
// response into dst for emission in one TCP write syscall.
func ExecuteVBP1BatchInto(
	dst []byte,
	reqFrame []byte,
	exec VBP1BatchExecutor,
	reqScratch *VBP1Scratch,
	respScratch *VBP1Scratch,
) ([]byte, error) {
	if exec == nil {
		return dst, ErrVBP1Corrupt
	}
	if reqScratch == nil {
		reqScratch = new(VBP1Scratch)
	}
	if respScratch == nil {
		respScratch = new(VBP1Scratch)
	}
	req, err := DecodeVBP1RequestViewInto(reqFrame, reqScratch)
	if err != nil {
		return dst, err
	}
	resp := &respScratch.respView
	*resp = VBP1Response{
		StmtID:     req.StmtID,
		QueryCount: req.QueryCount,
		Flags:      vbp1FlagIsResp | (req.Flags & vbp1FlagCRC32C),
	}
	if req.QueryCount > 0 {
		if err := exec.Begin(); err != nil {
			return dst, err
		}
		defer exec.End()
		if err := exec.Execute(req, resp, respScratch); err != nil {
			return dst, err
		}
	}
	return EncodeVBP1ResponseInto(dst, resp, respScratch)
}

// WriteVBP1Frame writes an encoded VBP1 frame in a single Writer.Write call.
func WriteVBP1Frame(w io.Writer, frame []byte) error {
	if len(frame) == 0 {
		return nil
	}
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

func appendVBP1Header(dst []byte, flags uint8, colCount uint16, stmtID, queryCount uint32) []byte {
	start := len(dst)
	dst = slices.Grow(dst, vbp1HeaderBytes)[:start+vbp1HeaderBytes]
	dst[start+0] = vbp1Magic[0]
	dst[start+1] = vbp1Magic[1]
	dst[start+2] = vbp1Magic[2]
	dst[start+3] = vbp1Magic[3]
	dst[start+4] = vbp1Version
	dst[start+5] = flags
	binary.LittleEndian.PutUint16(dst[start+6:start+8], colCount)
	binary.LittleEndian.PutUint32(dst[start+8:start+12], stmtID)
	binary.LittleEndian.PutUint32(dst[start+12:start+16], queryCount)
	return dst
}

func openVBP1Frame(src []byte, expectResp bool) (flags uint8, colCount int, stmtID, queryCount uint32, body []byte, err error) {
	if len(src) < vbp1HeaderBytes {
		return 0, 0, 0, 0, nil, ErrVBP1Corrupt
	}
	if src[0] != vbp1Magic[0] || src[1] != vbp1Magic[1] || src[2] != vbp1Magic[2] || src[3] != vbp1Magic[3] {
		return 0, 0, 0, 0, nil, ErrVBP1Corrupt
	}
	if src[4] != vbp1Version {
		return 0, 0, 0, 0, nil, ErrVBP1Corrupt
	}
	flags = src[5]
	if flags&^vbp1KnownFlags != 0 {
		return 0, 0, 0, 0, nil, ErrVBP1Corrupt
	}
	if expectResp != (flags&vbp1FlagIsResp != 0) {
		return 0, 0, 0, 0, nil, ErrVBP1Corrupt
	}
	colCount = int(binary.LittleEndian.Uint16(src[6:8]))
	stmtID = binary.LittleEndian.Uint32(src[8:12])
	queryCount = binary.LittleEndian.Uint32(src[12:16])
	if colCount > vbp1MaxCols || queryCount > vbp1MaxQueries {
		return 0, 0, 0, 0, nil, ErrVBP1Limit
	}
	end := len(src)
	if flags&vbp1FlagCRC32C != 0 {
		if end < vbp1HeaderBytes+vbp1TrailerBytes {
			return 0, 0, 0, 0, nil, ErrVBP1Corrupt
		}
		end -= vbp1TrailerBytes
		want := binary.LittleEndian.Uint32(src[end:])
		if crc32.Checksum(src[:end], vbp1CRCTable) != want {
			return 0, 0, 0, 0, nil, ErrVBP1Corrupt
		}
	}
	return flags, colCount, stmtID, queryCount, src[vbp1HeaderBytes:end], nil
}

func ensureCapCols(dst []VBP1Column, n int) []VBP1Column {
	if cap(dst) < n {
		return make([]VBP1Column, n)
	}
	return dst[:n]
}

func vbp1NullBitmapBytes(n int) int { return (n + 7) >> 3 }

func vbp1ValidateNullBitmap(bm []byte, total int) (nullCount int, err error) {
	need := vbp1NullBitmapBytes(total)
	if len(bm) < need {
		return 0, ErrVBP1Corrupt
	}
	if tail := uint(total & 7); tail != 0 && need > 0 && bm[need-1]>>tail != 0 {
		return 0, ErrVBP1Corrupt
	}
	for i := range need {
		nullCount += bits.OnesCount8(bm[i])
	}
	return nullCount, nil
}

func encodeVBP1Column(dst []byte, col *VBP1Column, total int, sc *VBP1Scratch) ([]byte, error) {
	if col.Kind != VBP1ColInt64 && col.Kind != VBP1ColUint64 && col.Kind != VBP1ColBytes {
		return dst, ErrVBP1Corrupt
	}
	dst = append(dst, uint8(col.Kind))
	hasNulls := len(col.Nulls) > 0 && total > 0
	var nullCount int
	if hasNulls {
		need := vbp1NullBitmapBytes(total)
		if len(col.Nulls) < need {
			return dst, ErrVBP1Corrupt
		}
		nc := 0
		for i := range need {
			b := col.Nulls[i]
			if i == need-1 {
				if tail := uint(total & 7); tail != 0 {
					b &= byte((1 << tail) - 1)
				}
			}
			nc += bits.OnesCount8(b)
		}
		if nc == 0 {
			hasNulls = false
		} else {
			nullCount = nc
		}
	}
	if hasNulls {
		dst = append(dst, 1)
		need := vbp1NullBitmapBytes(total)
		start := len(dst)
		dst = append(dst, col.Nulls[:need]...)
		if tail := uint(total & 7); tail != 0 {
			dst[start+need-1] &= byte((1 << tail) - 1)
		}
	} else {
		dst = append(dst, 0)
	}

	nonNull := total - nullCount
	switch col.Kind {
	case VBP1ColInt64:
		if len(col.Int64) < total {
			return dst, ErrVBP1Corrupt
		}
		vals := sc.nonNullU64[:0]
		if !hasNulls {
			if cap(vals) < total {
				vals = make([]uint64, total)
			} else {
				vals = vals[:total]
			}
			for i := range total {
				vals[i] = uint64(col.Int64[i])
			}
		} else {
			if cap(vals) < nonNull {
				vals = make([]uint64, 0, nonNull)
			}
			for i := range total {
				if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
					vals = append(vals, uint64(col.Int64[i]))
				}
			}
		}
		sc.nonNullU64 = vals
		return encodeVBP1U64Values(dst, vals, sc), nil

	case VBP1ColUint64:
		if len(col.Uint64) < total {
			return dst, ErrVBP1Corrupt
		}
		if !hasNulls {
			return encodeVBP1U64Values(dst, col.Uint64[:total], sc), nil
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Uint64[i])
			}
		}
		sc.nonNullU64 = vals
		return encodeVBP1U64Values(dst, vals, sc), nil

	case VBP1ColBytes:
		if len(col.Bytes) < total {
			return dst, ErrVBP1Corrupt
		}
		if !hasNulls {
			return encodeVBP1BytesValues(dst, col.Bytes[:total], sc), nil
		}
		vals := sc.rleVals[:0]
		if cap(vals) < nonNull {
			vals = make([][]byte, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Bytes[i])
			}
		}
		sc.rleVals = vals
		return encodeVBP1BytesValues(dst, vals, sc), nil
	}
	return dst, ErrVBP1Corrupt
}

func vbp1PackedBytes(count int, bw uint8) (int, bool) {
	if count < 0 || bw > 64 {
		return 0, false
	}
	if count == 0 || bw == 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(count), uint64(bw))
	if hi != 0 || lo > uint64(int(^uint(0)>>1)-7) {
		return 0, false
	}
	return int((lo + 7) >> 3), true
}

func vbp1PackU64(dst []byte, vals []uint64, bw uint8) []byte {
	n := len(vals)
	if n == 0 || bw == 0 {
		return dst
	}
	need, _ := vbp1PackedBytes(n, bw)
	start := len(dst)
	dst = slices.Grow(dst, need)[:start+need]
	out := dst[start : start+need]
	switch bw {
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
		return dst
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
		return dst
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(v))
		}
		return dst
	case 64:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[i*8:], v)
		}
		return dst
	}
	var acc uint64
	var accBits uint8
	pos := 0
	for _, v := range vals {
		acc |= v << accBits
		total := accBits + bw
		for total >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			total -= 8
		}
		if accBits+bw >= 64 {
			rem := accBits + bw - 64
			if rem > 0 {
				acc = v >> (bw - rem)
			} else {
				acc = 0
			}
			accBits = rem
			continue
		}
		accBits = total
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func vbp1UnpackU64(dst []uint64, src []byte, bw uint8) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		clear(dst)
		return
	}
	switch bw {
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
		return
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
		return
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	for i := range n {
		bytePos := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		if bytePos+8 <= srcLen {
			v = binary.LittleEndian.Uint64(src[bytePos:]) >> shift
		} else {
			for k := 0; k < 8 && bytePos+k < srcLen; k++ {
				v |= uint64(src[bytePos+k]) << (uint(k) * 8)
			}
			v >>= shift
		}
		if shift+uint(bw) > 64 {
			v |= uint64(src[bytePos+8]) << (64 - shift)
		}
		dst[i] = v & mask
		bitPos += uint64(bw)
	}
}

func uvarintSize(u uint64) int {
	return (bits.Len64(u|1) + 6) / 7
}

func encodeVBP1U64Values(dst []byte, vals []uint64, sc *VBP1Scratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	if n == 1 {
		dst = append(dst, vbp1EncConst)
		return binary.AppendUvarint(dst, first)
	}

	minVal, maxVal := first, first
	allSame := true
	minStep := int64(vals[1] - first)
	maxStep := minStep
	prev := first
	for i := 1; i < n; i++ {
		v := vals[i]
		if v != first {
			allSame = false
		}
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		step := int64(v - prev)
		if step < minStep {
			minStep = step
		}
		if step > maxStep {
			maxStep = step
		}
		prev = v
	}
	if allSame {
		dst = append(dst, vbp1EncConst)
		return binary.AppendUvarint(dst, first)
	}

	forBW := uint8(bits.Len64(maxVal - minVal))
	forBytes, _ := vbp1PackedBytes(n, forBW)
	forSize := 1 + uvarintSize(minVal) + 1 + forBytes

	// Signed modular delta-FOR: handles negative steps, unsorted data, and
	// MinInt64/MaxInt64 wraparound with zero overflow.
	deltaRange := uint64(maxStep) - uint64(minStep)
	deltaBW := uint8(bits.Len64(deltaRange))
	deltaPacked, _ := vbp1PackedBytes(n-1, deltaBW)
	deltaSize := 1 + 8 + 8 + 1 + deltaPacked

	rawSize := 1 + n*8

	if deltaSize < forSize && deltaSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n-1 {
			deltas = make([]uint64, n-1)
		} else {
			deltas = deltas[:n-1]
		}
		p := first
		baseStep := uint64(minStep)
		for i := range n - 1 {
			cur := vals[i+1]
			step := cur - p
			deltas[i] = step - baseStep
			p = cur
		}
		sc.deltasU64 = deltas
		dst = append(dst, vbp1EncDelta)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, baseStep)
		dst = append(dst, deltaBW)
		return vbp1PackU64(dst, deltas, deltaBW)
	}

	if forSize <= rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		for i, v := range vals {
			deltas[i] = v - minVal
		}
		sc.deltasU64 = deltas
		dst = append(dst, vbp1EncFOR)
		dst = binary.AppendUvarint(dst, minVal)
		dst = append(dst, forBW)
		return vbp1PackU64(dst, deltas, forBW)
	}

	dst = append(dst, vbp1EncRaw64)
	start := len(dst)
	dst = slices.Grow(dst, n*8)[:start+n*8]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(dst[start+i*8:], v)
	}
	return dst
}

func decodeVBP1U64Values(body []byte, pos, n int, sc *VBP1Scratch) ([]uint64, int, error) {
	if n == 0 {
		return nil, pos, nil
	}
	if pos >= len(body) {
		return nil, pos, ErrVBP1Corrupt
	}
	mode := body[pos]
	pos++
	start := len(sc.u64Pool)
	sc.u64Pool = slices.Grow(sc.u64Pool, n)[:start+n]
	out := sc.u64Pool[start : start+n]

	switch mode {
	case vbp1EncConst:
		v, vn := binary.Uvarint(body[pos:])
		if vn <= 0 {
			return nil, pos, ErrVBP1Corrupt
		}
		pos += vn
		for i := range n {
			out[i] = v
		}
		return out, pos, nil

	case vbp1EncFOR:
		base, bn := binary.Uvarint(body[pos:])
		if bn <= 0 || pos+bn >= len(body) {
			return nil, pos, ErrVBP1Corrupt
		}
		pos += bn
		bw := body[pos]
		pos++
		need, ok := vbp1PackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return nil, pos, ErrVBP1Corrupt
		}
		vbp1UnpackU64(out, body[pos:pos+need], bw)
		pos += need
		for i := range n {
			out[i] += base
		}
		return out, pos, nil

	case vbp1EncDelta:
		if len(body)-pos < 17 {
			return nil, pos, ErrVBP1Corrupt
		}
		first := binary.LittleEndian.Uint64(body[pos : pos+8])
		baseStep := binary.LittleEndian.Uint64(body[pos+8 : pos+16])
		bw := body[pos+16]
		pos += 17
		need, ok := vbp1PackedBytes(n-1, bw)
		if !ok || need > len(body)-pos {
			return nil, pos, ErrVBP1Corrupt
		}
		out[0] = first
		if n > 1 {
			vbp1UnpackU64(out[1:], body[pos:pos+need], bw)
			pos += need
			cur := first
			for i := 1; i < n; i++ {
				cur += baseStep + out[i]
				out[i] = cur
			}
		}
		return out, pos, nil

	case vbp1EncRaw64:
		need := n * 8
		if need > len(body)-pos {
			return nil, pos, ErrVBP1Corrupt
		}
		for i := range n {
			out[i] = binary.LittleEndian.Uint64(body[pos+i*8:])
		}
		pos += need
		return out, pos, nil

	default:
		return nil, pos, ErrVBP1Corrupt
	}
}

func vbp1HashBytes(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func encodeVBP1BytesValues(dst []byte, vals [][]byte, sc *VBP1Scratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	if n == 1 {
		dst = append(dst, vbp1EncBConst)
		dst = binary.AppendUvarint(dst, uint64(len(first)))
		return append(dst, first...)
	}

	allSame := true
	runs := 1
	rawSize := 1
	rleSize := 1
	prev := first
	for i := range n {
		v := vals[i]
		rawSize += uvarintSize(uint64(len(v))) + len(v)
		if i > 0 {
			if !bytes.Equal(v, first) {
				allSame = false
			}
			if !bytes.Equal(v, prev) {
				runs++
				rleSize += uvarintSize(uint64(len(v))) + len(v)
				prev = v
			}
		} else {
			rleSize += uvarintSize(uint64(len(v))) + len(v)
		}
	}
	if allSame {
		dst = append(dst, vbp1EncBConst)
		dst = binary.AppendUvarint(dst, uint64(len(first)))
		return append(dst, first...)
	}
	rleSize += uvarintSize(uint64(runs)) + runs // conservative run-length overhead

	// Try zero-alloc open-addressed dictionary (up to 256 distinct entries).
	dictOK := false
	dictSize := rawSize
	dictCount := 0
	codeBW := uint8(0)
	if n >= 4 {
		for i := range sc.dictTable {
			sc.dictTable[i] = -1
		}
		entries := sc.dictEntries[:0]
		codes := sc.dictCodes[:0]
		if cap(codes) < n {
			codes = make([]uint64, n)
		} else {
			codes = codes[:n]
		}
		dictBytes := 0
		ok := true
		const mask = vbp1DictTableSize - 1
		for i, v := range vals {
			h := vbp1HashBytes(v)
			slot := int(h & mask)
			found := -1
			for {
				idx := sc.dictTable[slot]
				if idx < 0 {
					break
				}
				if sc.dictHash[slot] == h && bytes.Equal(entries[idx], v) {
					found = int(idx)
					break
				}
				slot = (slot + 1) & mask
			}
			if found < 0 {
				if len(entries) >= vbp1MaxDictEntries {
					ok = false
					break
				}
				found = len(entries)
				entries = append(entries, v)
				sc.dictTable[slot] = int32(found)
				sc.dictHash[slot] = h
				dictBytes += uvarintSize(uint64(len(v))) + len(v)
			}
			codes[i] = uint64(found)
		}
		sc.dictEntries = entries
		sc.dictCodes = codes
		if ok && len(entries) >= 2 {
			dictCount = len(entries)
			codeBW = uint8(bits.Len(uint(dictCount - 1)))
			packed, _ := vbp1PackedBytes(n, codeBW)
			est := 1 + uvarintSize(uint64(dictCount)) + dictBytes + 1 + packed
			if est < dictSize {
				dictOK = true
				dictSize = est
			}
		}
	}

	if dictOK && dictSize <= rleSize && dictSize < rawSize {
		dst = append(dst, vbp1EncBDict)
		dst = binary.AppendUvarint(dst, uint64(dictCount))
		for _, e := range sc.dictEntries[:dictCount] {
			dst = binary.AppendUvarint(dst, uint64(len(e)))
			dst = append(dst, e...)
		}
		dst = append(dst, codeBW)
		return vbp1PackU64(dst, sc.dictCodes[:n], codeBW)
	}

	if rleSize < rawSize {
		dst = append(dst, vbp1EncBRLE)
		dst = binary.AppendUvarint(dst, uint64(runs))
		cur := vals[0]
		runLen := uint64(1)
		for i := 1; i < n; i++ {
			if bytes.Equal(vals[i], cur) {
				runLen++
				continue
			}
			dst = binary.AppendUvarint(dst, runLen-1)
			dst = binary.AppendUvarint(dst, uint64(len(cur)))
			dst = append(dst, cur...)
			cur = vals[i]
			runLen = 1
		}
		dst = binary.AppendUvarint(dst, runLen-1)
		dst = binary.AppendUvarint(dst, uint64(len(cur)))
		return append(dst, cur...)
	}

	dst = append(dst, vbp1EncBRaw)
	for _, v := range vals {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	return dst
}

func decodeVBP1BytesValues(body []byte, pos, n int, sc *VBP1Scratch) ([][]byte, int, error) {
	if n == 0 {
		return nil, pos, nil
	}
	if pos >= len(body) {
		return nil, pos, ErrVBP1Corrupt
	}
	mode := body[pos]
	pos++
	start := len(sc.bytePool)
	sc.bytePool = slices.Grow(sc.bytePool, n)[:start+n]
	out := sc.bytePool[start : start+n]

	switch mode {
	case vbp1EncBConst:
		sz, sn := binary.Uvarint(body[pos:])
		if sn <= 0 || sz > uint64(len(body)-pos-sn) {
			return nil, pos, ErrVBP1Corrupt
		}
		pos += sn
		val := body[pos : pos+int(sz)]
		pos += int(sz)
		for i := range n {
			out[i] = val
		}
		return out, pos, nil

	case vbp1EncBDict:
		dc, dn := binary.Uvarint(body[pos:])
		if dn <= 0 || dc == 0 || dc > vbp1MaxDictEntries {
			return nil, pos, ErrVBP1Corrupt
		}
		pos += dn
		dStart := len(sc.dictEntries)
		sc.dictEntries = slices.Grow(sc.dictEntries, int(dc))[:dStart+int(dc)]
		dict := sc.dictEntries[dStart : dStart+int(dc)]
		for i := range int(dc) {
			sz, sn := binary.Uvarint(body[pos:])
			if sn <= 0 || sz > uint64(len(body)-pos-sn) {
				return nil, pos, ErrVBP1Corrupt
			}
			pos += sn
			dict[i] = body[pos : pos+int(sz)]
			pos += int(sz)
		}
		if pos >= len(body) {
			return nil, pos, ErrVBP1Corrupt
		}
		bw := body[pos]
		pos++
		need, ok := vbp1PackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return nil, pos, ErrVBP1Corrupt
		}
		codes := sc.dictCodes[:0]
		if cap(codes) < n {
			codes = make([]uint64, n)
		} else {
			codes = codes[:n]
		}
		vbp1UnpackU64(codes, body[pos:pos+need], bw)
		sc.dictCodes = codes
		pos += need
		for i, c := range codes {
			if c >= dc {
				return nil, pos, ErrVBP1Corrupt
			}
			out[i] = dict[c]
		}
		return out, pos, nil

	case vbp1EncBRLE:
		runs, rn := binary.Uvarint(body[pos:])
		if rn <= 0 || runs == 0 || runs > uint64(n) {
			return nil, pos, ErrVBP1Corrupt
		}
		pos += rn
		at := 0
		for range int(runs) {
			rlm1, rln := binary.Uvarint(body[pos:])
			if rln <= 0 || rlm1 >= uint64(n-at) {
				return nil, pos, ErrVBP1Corrupt
			}
			pos += rln
			sz, sn := binary.Uvarint(body[pos:])
			if sn <= 0 || sz > uint64(len(body)-pos-sn) {
				return nil, pos, ErrVBP1Corrupt
			}
			pos += sn
			val := body[pos : pos+int(sz)]
			pos += int(sz)
			end := at + int(rlm1) + 1
			for i := at; i < end; i++ {
				out[i] = val
			}
			at = end
		}
		if at != n {
			return nil, pos, ErrVBP1Corrupt
		}
		return out, pos, nil

	case vbp1EncBRaw:
		for i := range n {
			sz, sn := binary.Uvarint(body[pos:])
			if sn <= 0 || sz > uint64(len(body)-pos-sn) {
				return nil, pos, ErrVBP1Corrupt
			}
			pos += sn
			out[i] = body[pos : pos+int(sz)]
			pos += int(sz)
		}
		return out, pos, nil

	default:
		return nil, pos, ErrVBP1Corrupt
	}
}

func decodeVBP1Column(body []byte, pos, total int, col *VBP1Column, sc *VBP1Scratch) (int, error) {
	if len(body)-pos < 2 {
		return pos, ErrVBP1Corrupt
	}
	kind := VBP1ColKind(body[pos])
	nullFlag := body[pos+1]
	pos += 2
	if nullFlag > 1 {
		return pos, ErrVBP1Corrupt
	}

	var nulls []byte
	nullCount := 0
	if nullFlag == 1 {
		need := vbp1NullBitmapBytes(total)
		if need > len(body)-pos {
			return pos, ErrVBP1Corrupt
		}
		bm := body[pos : pos+need]
		var err error
		nullCount, err = vbp1ValidateNullBitmap(bm, total)
		if err != nil {
			return pos, err
		}
		nulls = bm
		pos += need
	}
	nonNull := total - nullCount

	col.Kind = kind
	col.Nulls = nulls
	switch kind {
	case VBP1ColInt64:
		vals, next, err := decodeVBP1U64Values(body, pos, nonNull, sc)
		if err != nil {
			return pos, err
		}
		pos = next
		start := len(sc.i64Pool)
		sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
		out := sc.i64Pool[start : start+total]
		if nulls == nil {
			for i := range total {
				out[i] = int64(vals[i])
			}
		} else {
			k := 0
			for i := range total {
				if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
					out[i] = 0
					continue
				}
				out[i] = int64(vals[k])
				k++
			}
		}
		col.Int64 = out
		return pos, nil

	case VBP1ColUint64:
		vals, next, err := decodeVBP1U64Values(body, pos, nonNull, sc)
		if err != nil {
			return pos, err
		}
		pos = next
		if nulls == nil {
			if vals == nil {
				col.Uint64 = nil
			} else {
				col.Uint64 = vals
			}
			return pos, nil
		}
		start := len(sc.u64Pool)
		sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
		out := sc.u64Pool[start : start+total]
		k := 0
		for i := range total {
			if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
				out[i] = 0
				continue
			}
			out[i] = vals[k]
			k++
		}
		col.Uint64 = out
		return pos, nil

	case VBP1ColBytes:
		vals, next, err := decodeVBP1BytesValues(body, pos, nonNull, sc)
		if err != nil {
			return pos, err
		}
		pos = next
		if nulls == nil {
			col.Bytes = vals
			return pos, nil
		}
		start := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, total)[:start+total]
		out := sc.bytePool[start : start+total]
		k := 0
		for i := range total {
			if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
				out[i] = nil
				continue
			}
			out[i] = vals[k]
			k++
		}
		col.Bytes = out
		return pos, nil

	default:
		return pos, ErrVBP1Corrupt
	}
}
