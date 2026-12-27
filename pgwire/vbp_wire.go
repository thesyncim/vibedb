package pgwire

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// VBP (VibeDB Binary Pipeline) is the single unified compact binary batch wire
// protocol used alongside standard PostgreSQL v3 framing. It replaces the
// per-query BindComplete/DataRow/CommandComplete/ReadyForQuery overhead with:
//   - one 12-byte base header ("VBPW", version, flags, colCount, 16-bit epoch,
//     queryCount), optional 4-byte stmtID (when VBPFlagHasStmtID is set), and
//     optional 4-byte Castagnoli CRC32C trailer
//   - AllOK / All1Row / All0Row flag bits (0 B status/row-count overhead)
//   - stateless mode (VBPFlagStateless, sess == nil): columnar FOR, min-step
//     Delta+FOR, Constant, RLE, Dictionary+bitpack, and raw fallbacks
//   - stateful mode (sess != nil): zero-RTT lockstep 1024-slot / 128 KiB FIFO
//     dictionary ring and per-column temporal anchors verified by a rolling
//     16-bit session epoch digest, committed atomically after full validation
//   - zero unsafe, zero heap allocations warm, fail-closed bounds checks.

const (
	vbpVersion      = uint8(1)
	vbpBaseHdrBytes = 12
	vbpStmtIDBytes  = 4
	vbpTrailerBytes = 4

	vbpInitEpoch uint16 = 0xA55A

	vbpRingCap         = 1024 // power of two
	vbpHashCap         = 2048 // power of two >= 2 * vbpRingCap
	vbpArenaCap        = 128 * 1024
	vbpAnchorSlotBytes = 256
	vbpMaxDictVal      = 4096
	vbpMaxDictEntries  = 256
	vbpDictTableSize   = 512 // power of two >= 2 * vbpMaxDictEntries
	vbpMaxPalette      = 256
	vbpMaxCols         = 256
	vbpMaxQueries      = 65535
	vbpMaxTotalValues  = 1 << 20
	vbpMaxErrorBytes   = 4096

	// Integer column encodings (stateless & stateful share tags).
	vbpEncIntSameAnchor      uint8 = 0x00
	vbpEncIntAnchorConstStep uint8 = 0x01
	vbpEncIntAnchorFOR       uint8 = 0x02
	vbpEncIntConst           uint8 = 0x03
	vbpEncIntFOR             uint8 = 0x04
	vbpEncIntDelta           uint8 = 0x05
	vbpEncIntRaw64           uint8 = 0x06

	// Bytes column encodings.
	vbpEncBytesSameAnchor  uint8 = 0x10
	vbpEncBytesRingConst   uint8 = 0x11
	vbpEncBytesRingPalette uint8 = 0x12
	vbpEncBytesRingMix     uint8 = 0x13
	vbpEncBytesConst       uint8 = 0x14
	vbpEncBytesDict        uint8 = 0x15
	vbpEncBytesRLE         uint8 = 0x16
	vbpEncBytesRaw         uint8 = 0x17
)

// VBP frame header flags.
const (
	VBPFlagCRC32C    uint8 = 1 << 0
	VBPFlagAllOK     uint8 = 1 << 1
	VBPFlagAll1Row   uint8 = 1 << 2
	VBPFlagAll0Row   uint8 = 1 << 3
	VBPFlagIsResp    uint8 = 1 << 4
	VBPFlagStateless uint8 = 1 << 5
	VBPFlagReset     uint8 = 1 << 6
	VBPFlagHasStmtID uint8 = 1 << 7
)

// VBPColKind identifies the logical type of a columnar VBP column.
type VBPColKind uint8

const (
	VBPColInt64  VBPColKind = 1
	VBPColUint64 VBPColKind = 2
	VBPColBytes  VBPColKind = 3
)

var (
	vbpMagic    = [4]byte{'V', 'B', 'P', 'W'}
	vbpCRCTable = crc32c.Table

	// ErrVBPCorrupt reports malformed framing, bad CRC32C, invalid encoding
	// tag, bad ring slot ID, non-zero bitmap tail bits, or trailing garbage.
	ErrVBPCorrupt = errors.New("pgwire: corrupt VBP frame")
	// ErrVBPDesync reports a stateful session epoch or mode mismatch.
	ErrVBPDesync = errors.New("pgwire: VBP session state desync")
	// ErrVBPLimit reports a frame or input exceeding VBP safety bounds.
	ErrVBPLimit = errors.New("pgwire: VBP frame exceeds safety limit")
)

// VBPColumn describes one transposed column of values for encoding or decoding.
type VBPColumn struct {
	Kind   VBPColKind
	Nulls  []byte
	Int64  []int64
	Uint64 []uint64
	Bytes  [][]byte
}

// VBPError describes one sparse per-query error in a VBP response.
type VBPError struct {
	QueryIndex uint32
	Code       string
	Message    string
}

// VBPRequest is a compact columnar request batch of QueryCount pipelined calls.
type VBPRequest struct {
	StmtID     uint32
	QueryCount uint32
	Flags      uint8
	Columns    []VBPColumn
}

// VBPResponse is a compact columnar response batch of QueryCount results.
type VBPResponse struct {
	StmtID     uint32
	QueryCount uint32
	Flags      uint8
	RowCounts  []uint64
	TotalRows  uint64
	Errors     []VBPError
	Columns    []VBPColumn
}

// VBPBatchExecutor runs a decoded VBP request under one Begin/End snapshot or
// lock acquisition and populates resp for compact columnar response encoding.
type VBPBatchExecutor interface {
	Begin() error
	End()
	Execute(req *VBPRequest, resp *VBPResponse, scratch *VBPScratch) error
}

// EncodeVBPRequestInto encodes req into dst. Passing sess == nil selects
// stateless mode automatically (setting VBPFlagStateless); non-nil sess uses
// lockstep ring dictionary + temporal anchors. Zero heap allocs warm.
func EncodeVBPRequestInto(dst []byte, req *VBPRequest, sess *VBPSession, sc *VBPScratch) ([]byte, error) {
	if req == nil || len(req.Columns) > vbpMaxCols || req.QueryCount > vbpMaxQueries {
		return dst, ErrVBPLimit
	}
	if sc == nil {
		sc = new(VBPScratch)
	}
	totalRows := int(req.QueryCount)
	if len(req.Columns) > 0 && totalRows > vbpMaxTotalValues/len(req.Columns) {
		return dst, ErrVBPLimit
	}
	flags := req.Flags & (VBPFlagCRC32C | VBPFlagReset)
	start := len(dst)
	dst = appendVBPHeader(dst, flags, len(req.Columns), req.QueryCount, req.StmtID, sess)
	return appendVBPColumns(dst, start, flags, req.Columns, totalRows, sess, sc)
}

// DecodeVBPRequestViewInto validates and decodes a VBP request frame into
// scratch-owned slices. Stateless frames require no session (sess may be nil);
// stateful frames require non-nil sess matching the header epoch.
func DecodeVBPRequestViewInto(src []byte, sess *VBPSession, sc *VBPScratch) (*VBPRequest, error) {
	if sc == nil {
		sc = new(VBPScratch)
	}
	frame, err := openVBPFrame(src, false, sess, sc)
	if err != nil {
		return nil, err
	}
	if err := frame.decodeColumns(0, int(frame.queryCount), sc); err != nil {
		return nil, err
	}
	sc.reqView = VBPRequest{
		StmtID:     frame.stmtID,
		QueryCount: frame.queryCount,
		Flags:      frame.flags,
		Columns:    sc.cols,
	}
	return &sc.reqView, nil
}

// EncodeVBPResponseInto encodes resp into dst, automatically setting AllOK,
// All1Row, All0Row, HasStmtID, and Stateless (when sess == nil). Zero allocs warm.
func EncodeVBPResponseInto(dst []byte, resp *VBPResponse, sess *VBPSession, sc *VBPScratch) ([]byte, error) {
	if resp == nil || len(resp.Columns) > vbpMaxCols || resp.QueryCount > vbpMaxQueries {
		return dst, ErrVBPLimit
	}
	if len(resp.Errors) > int(resp.QueryCount) {
		return dst, ErrVBPCorrupt
	}
	if sc == nil {
		sc = new(VBPScratch)
	}
	flags := VBPFlagIsResp | (resp.Flags & (VBPFlagCRC32C | VBPFlagReset))
	allOK := len(resp.Errors) == 0
	if allOK {
		flags |= VBPFlagAllOK
	}
	okCount := int(resp.QueryCount) - len(resp.Errors)

	var totalRows uint64
	all1 := okCount > 0
	all0 := true
	if resp.RowCounts != nil {
		if len(resp.RowCounts) != okCount {
			return dst, ErrVBPCorrupt
		}
		for _, rc := range resp.RowCounts {
			if rc != 1 {
				all1 = false
			}
			if rc != 0 {
				all0 = false
			}
			if totalRows > vbpMaxTotalValues || rc > uint64(vbpMaxTotalValues)-totalRows {
				return dst, ErrVBPLimit
			}
			totalRows += rc
		}
	} else {
		totalRows = resp.TotalRows
		if totalRows > vbpMaxTotalValues {
			return dst, ErrVBPLimit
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
			return dst, ErrVBPCorrupt
		}
	}
	if all0 {
		flags |= VBPFlagAll0Row
	} else if all1 {
		flags |= VBPFlagAll1Row
	}
	if len(resp.Columns) > 0 && totalRows > 0 && int(totalRows) > vbpMaxTotalValues/len(resp.Columns) {
		return dst, ErrVBPLimit
	}

	start := len(dst)
	dst = appendVBPHeader(dst, flags, len(resp.Columns), resp.QueryCount, resp.StmtID, sess)
	if !allOK {
		dst = binary.AppendUvarint(dst, uint64(len(resp.Errors)))
		var prevNext uint32
		for i, e := range resp.Errors {
			if e.QueryIndex >= resp.QueryCount || (i > 0 && e.QueryIndex < prevNext) {
				return dst[:start], ErrVBPCorrupt
			}
			if len(e.Code) > vbpMaxErrorBytes || len(e.Message) > vbpMaxErrorBytes {
				return dst[:start], ErrVBPLimit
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
		dst = encodeVBPStatelessU64(dst, resp.RowCounts, sc)
	}
	return appendVBPColumns(dst, start, flags, resp.Columns, int(totalRows), sess, sc)
}

func appendVBPColumns(dst []byte, start int, flags uint8, cols []VBPColumn, totalRows int, sess *VBPSession, sc *VBPScratch) ([]byte, error) {
	for i := range cols {
		var err error
		dst, err = encodeVBPColumn(dst, sess, i, &cols[i], totalRows, sc)
		if err != nil {
			return dst[:start], err
		}
	}
	if flags&VBPFlagCRC32C != 0 {
		dst = binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:], vbpCRCTable))
	}
	return dst, nil
}

// DecodeVBPResponseViewInto validates and decodes a VBP response frame into
// scratch-owned slices. Stateful ring and anchor updates commit atomically
// only after full frame validation, CRC32C check, and epoch check succeed.
func DecodeVBPResponseViewInto(src []byte, sess *VBPSession, sc *VBPScratch) (*VBPResponse, error) {
	if sc == nil {
		sc = new(VBPScratch)
	}
	frame, err := openVBPFrame(src, true, sess, sc)
	if err != nil {
		return nil, err
	}
	body := frame.body
	pos := 0
	if frame.flags&VBPFlagAllOK == 0 {
		ec, n := binary.Uvarint(body[pos:])
		if n <= 0 || ec == 0 || ec > uint64(frame.queryCount) {
			return nil, ErrVBPCorrupt
		}
		pos += n
		if cap(sc.errs) < int(ec) {
			sc.errs = make([]VBPError, int(ec))
		} else {
			sc.errs = sc.errs[:int(ec)]
		}
		var prevNext uint64
		for i := range int(ec) {
			delta, dn := binary.Uvarint(body[pos:])
			if dn <= 0 {
				return nil, ErrVBPCorrupt
			}
			pos += dn
			idx := prevNext + delta
			if idx >= uint64(frame.queryCount) {
				return nil, ErrVBPCorrupt
			}
			prevNext = idx + 1
			codeLen, cn := binary.Uvarint(body[pos:])
			if cn <= 0 || codeLen > vbpMaxErrorBytes || codeLen > uint64(len(body)-pos-cn) {
				return nil, ErrVBPCorrupt
			}
			pos += cn
			code := string(body[pos : pos+int(codeLen)])
			pos += int(codeLen)
			msgLen, mn := binary.Uvarint(body[pos:])
			if mn <= 0 || msgLen > vbpMaxErrorBytes || msgLen > uint64(len(body)-pos-mn) {
				return nil, ErrVBPCorrupt
			}
			pos += mn
			msg := string(body[pos : pos+int(msgLen)])
			pos += int(msgLen)
			sc.errs[i] = VBPError{QueryIndex: uint32(idx), Code: code, Message: msg}
		}
	}

	okCount := int(frame.queryCount) - len(sc.errs)
	var totalRows uint64
	var rowCounts []uint64
	switch {
	case frame.flags&VBPFlagAll0Row != 0:
		totalRows = 0
	case frame.flags&VBPFlagAll1Row != 0:
		totalRows = uint64(okCount)
	default:
		rowCounts, pos, err = decodeVBPStatelessU64(body, pos, okCount, sc)
		if err != nil {
			return nil, err
		}
		for _, rc := range rowCounts {
			if rc > uint64(vbpMaxTotalValues)-totalRows {
				return nil, ErrVBPLimit
			}
			totalRows += rc
		}
	}
	if frame.colCount > 0 && int(totalRows) > vbpMaxTotalValues/frame.colCount {
		return nil, ErrVBPLimit
	}
	if err := frame.decodeColumns(pos, int(totalRows), sc); err != nil {
		return nil, err
	}
	sc.respView = VBPResponse{
		StmtID:     frame.stmtID,
		QueryCount: frame.queryCount,
		Flags:      frame.flags,
		RowCounts:  rowCounts,
		TotalRows:  totalRows,
		Errors:     sc.errs,
		Columns:    sc.cols,
	}
	return &sc.respView, nil
}

// ExecuteVBPBatchInto decodes a VBP request frame, runs exec under one
// Begin/End snapshot, and encodes the response into dst for a single write.
// Passing nil reqSess/respSess runs statelessly; non-nil uses stateful delta/ring.
func ExecuteVBPBatchInto(
	dst []byte,
	reqFrame []byte,
	exec VBPBatchExecutor,
	reqSess *VBPSession,
	respSess *VBPSession,
	reqSc *VBPScratch,
	respSc *VBPScratch,
) ([]byte, error) {
	if exec == nil {
		return dst, ErrVBPCorrupt
	}
	if reqSc == nil {
		reqSc = new(VBPScratch)
	}
	if respSc == nil {
		respSc = new(VBPScratch)
	}
	req, err := DecodeVBPRequestViewInto(reqFrame, reqSess, reqSc)
	if err != nil {
		return dst, err
	}
	resp := &respSc.respView
	*resp = VBPResponse{
		StmtID:     req.StmtID,
		QueryCount: req.QueryCount,
		Flags:      VBPFlagIsResp | (req.Flags & (VBPFlagCRC32C | VBPFlagStateless | VBPFlagReset)),
	}
	if req.QueryCount > 0 {
		if err := exec.Begin(); err != nil {
			return dst, err
		}
		defer exec.End()
		if err := exec.Execute(req, resp, respSc); err != nil {
			return dst, err
		}
	}
	outSess := respSess
	if req.Flags&VBPFlagStateless != 0 {
		outSess = nil
	}
	return EncodeVBPResponseInto(dst, resp, outSess, respSc)
}

// WriteVBPFrame writes an encoded VBP frame in a single Writer.Write call.
func WriteVBPFrame(w io.Writer, frame []byte) error {
	if len(frame) == 0 {
		return nil
	}
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

func appendVBPHeader(dst []byte, flags uint8, colCount int, queryCount, stmtID uint32, sess *VBPSession) []byte {
	var epoch uint16
	if sess == nil {
		flags |= VBPFlagStateless
		flags &^= VBPFlagReset
	} else {
		if flags&VBPFlagReset != 0 {
			sess.Reset()
		}
		epoch = sess.epoch
		sess.ensureAnchors(colCount)
	}
	hdrLen := vbpBaseHdrBytes
	if stmtID != 0 {
		flags |= VBPFlagHasStmtID
		hdrLen += vbpStmtIDBytes
	}
	start := len(dst)
	dst = slices.Grow(dst, hdrLen)[:start+hdrLen]
	dst[start+0] = vbpMagic[0]
	dst[start+1] = vbpMagic[1]
	dst[start+2] = vbpMagic[2]
	dst[start+3] = vbpMagic[3]
	dst[start+4] = vbpVersion
	dst[start+5] = flags
	binary.LittleEndian.PutUint16(dst[start+6:start+8], uint16(colCount))
	binary.LittleEndian.PutUint16(dst[start+8:start+10], epoch)
	binary.LittleEndian.PutUint16(dst[start+10:start+12], uint16(queryCount))
	if flags&VBPFlagHasStmtID != 0 {
		binary.LittleEndian.PutUint32(dst[start+12:start+16], stmtID)
	}
	return dst
}

type vbpFrame struct {
	body       []byte
	session    *VBPSession
	colCount   int
	queryCount uint32
	stmtID     uint32
	flags      uint8
}

// openVBPFrame checks the header and checksum before staging any column data.
// A reset is pending until the entire body has been consumed successfully.
func openVBPFrame(src []byte, expectResp bool, sess *VBPSession, sc *VBPScratch) (vbpFrame, error) {
	if len(src) < vbpBaseHdrBytes {
		return vbpFrame{}, ErrVBPCorrupt
	}
	if src[0] != vbpMagic[0] || src[1] != vbpMagic[1] || src[2] != vbpMagic[2] || src[3] != vbpMagic[3] {
		return vbpFrame{}, ErrVBPCorrupt
	}
	if src[4] != vbpVersion {
		return vbpFrame{}, ErrVBPCorrupt
	}
	flags := src[5]
	if expectResp != (flags&VBPFlagIsResp != 0) {
		return vbpFrame{}, ErrVBPCorrupt
	}
	if flags&VBPFlagStateless != 0 && flags&VBPFlagReset != 0 {
		return vbpFrame{}, ErrVBPCorrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	epoch := binary.LittleEndian.Uint16(src[8:10])
	queryCount := uint32(binary.LittleEndian.Uint16(src[10:12]))
	if colCount > vbpMaxCols || queryCount > vbpMaxQueries {
		return vbpFrame{}, ErrVBPLimit
	}
	var stmtID uint32
	hdrLen := vbpBaseHdrBytes
	if flags&VBPFlagHasStmtID != 0 {
		if len(src) < hdrLen+vbpStmtIDBytes {
			return vbpFrame{}, ErrVBPCorrupt
		}
		stmtID = binary.LittleEndian.Uint32(src[hdrLen : hdrLen+vbpStmtIDBytes])
		hdrLen += vbpStmtIDBytes
	}
	end := len(src)
	if flags&VBPFlagCRC32C != 0 {
		if end < hdrLen+vbpTrailerBytes {
			return vbpFrame{}, ErrVBPCorrupt
		}
		end -= vbpTrailerBytes
		want := binary.LittleEndian.Uint32(src[end:])
		if crc32.Checksum(src[:end], vbpCRCTable) != want {
			return vbpFrame{}, ErrVBPCorrupt
		}
	}
	if expectResp {
		if flags&VBPFlagAll0Row != 0 && flags&VBPFlagAll1Row != 0 {
			return vbpFrame{}, ErrVBPCorrupt
		}
	} else if colCount > 0 && int(queryCount) > vbpMaxTotalValues/colCount {
		return vbpFrame{}, ErrVBPLimit
	}

	reset := flags&VBPFlagReset != 0
	if flags&VBPFlagStateless != 0 {
		sess = nil
	} else {
		if sess == nil {
			return vbpFrame{}, ErrVBPDesync
		}
		want := sess.epoch
		if reset {
			want = vbpInitEpoch
		}
		if epoch != want {
			return vbpFrame{}, ErrVBPDesync
		}
	}
	prepareVBPDecodeScratch(sc, colCount, sess, reset)
	return vbpFrame{
		body:       src[hdrLen:end],
		session:    sess,
		colCount:   colCount,
		queryCount: queryCount,
		stmtID:     stmtID,
		flags:      flags,
	}, nil
}

func (f *vbpFrame) decodeColumns(pos, totalRows int, sc *VBPScratch) error {
	reset := f.flags&VBPFlagReset != 0
	simLoaded := false
	for c := range f.colCount {
		var col VBPColumn
		var err error
		pos, err = decodeVBPColumn(f.body, pos, totalRows, c, f.session, reset, &simLoaded, &col, sc)
		if err != nil {
			return err
		}
		sc.cols[c] = col
	}
	if pos != len(f.body) {
		return ErrVBPCorrupt
	}
	if f.session != nil {
		commitVBPSession(f.session, f.colCount, reset, sc)
	}
	return nil
}
