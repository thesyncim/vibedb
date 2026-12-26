package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math/bits"
	"slices"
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

	vbpFlagCRC32C    uint8 = 1 << 0
	vbpFlagAllOK     uint8 = 1 << 1
	vbpFlagAll1Row   uint8 = 1 << 2
	vbpFlagAll0Row   uint8 = 1 << 3
	vbpFlagIsResp    uint8 = 1 << 4
	vbpFlagStateless uint8 = 1 << 5
	vbpFlagReset     uint8 = 1 << 6
	vbpFlagHasStmtID uint8 = 1 << 7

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

// VBPFlags exposes the public VBP header flag bits.
const (
	VBPFlagCRC32C    = vbpFlagCRC32C
	VBPFlagAllOK     = vbpFlagAllOK
	VBPFlagAll1Row   = vbpFlagAll1Row
	VBPFlagAll0Row   = vbpFlagAll0Row
	VBPFlagIsResp    = vbpFlagIsResp
	VBPFlagStateless = vbpFlagStateless
	VBPFlagReset     = vbpFlagReset
	VBPFlagHasStmtID = vbpFlagHasStmtID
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

type vbpRingSlot struct {
	start uint64
	end   uint64
	hash  uint64
	off   uint32
	len   uint32
	live  bool
}

type vbpColAnchor struct {
	hasInt     bool
	hasStep    bool
	hasBytes   bool
	intVal     uint64
	intStep    uint64
	bytesLen   uint32
	bytesID    int32 // >=0 when referencing a ring slot, -1 when in anchorBuf
	bytesStart uint64
}

// VBPSession holds connection-scoped lockstep dictionary ring state and
// cross-batch temporal column anchors. All hot structures are flat
// pointer-free arrays/slices to stay invisible to GC. Not safe for concurrent use.
type VBPSession struct {
	epoch     uint16
	slots     [vbpRingCap]vbpRingSlot
	head      uint32
	tail      uint32
	count     uint32
	writePos  uint32
	streamPos uint64
	arena     []byte
	hashTab   [vbpHashCap]int32
	anchors   []vbpColAnchor
	anchorBuf []byte
}

// NewVBPSession allocates a fresh VBPSession pre-sized for colCount columns.
func NewVBPSession(colCount int) *VBPSession {
	if colCount < 0 {
		colCount = 0
	}
	if colCount > vbpMaxCols {
		colCount = vbpMaxCols
	}
	s := &VBPSession{arena: make([]byte, vbpArenaCap)}
	if colCount > 0 {
		s.anchors = make([]vbpColAnchor, colCount)
		s.anchorBuf = make([]byte, colCount*vbpAnchorSlotBytes)
	}
	s.Reset()
	return s
}

// Epoch returns the current 16-bit rolling session digest.
func (s *VBPSession) Epoch() uint16 {
	if s == nil {
		return 0
	}
	return s.epoch
}

// RingCount returns the number of live entries in the dictionary ring.
func (s *VBPSession) RingCount() int {
	if s == nil {
		return 0
	}
	return int(s.count)
}

// Reset clears the dictionary ring, lookup table, and temporal anchors back to
// the initial synchronized epoch without reallocating buffers.
func (s *VBPSession) Reset() {
	if s == nil {
		return
	}
	s.epoch = vbpInitEpoch
	s.head = 0
	s.tail = 0
	s.count = 0
	s.writePos = 0
	s.streamPos = 0
	clear(s.slots[:])
	for i := range s.hashTab {
		s.hashTab[i] = -1
	}
	clear(s.anchors)
	for i := range s.anchors {
		s.anchors[i].bytesID = -1
	}
	clear(s.anchorBuf)
}

func (s *VBPSession) ensureAnchors(colCount int) {
	if colCount <= len(s.anchors) {
		return
	}
	needBuf := colCount * vbpAnchorSlotBytes
	if cap(s.anchorBuf) < needBuf {
		nb := make([]byte, needBuf)
		copy(nb, s.anchorBuf)
		s.anchorBuf = nb
	} else {
		s.anchorBuf = s.anchorBuf[:needBuf]
	}
	if cap(s.anchors) >= colCount {
		old := len(s.anchors)
		s.anchors = s.anchors[:colCount]
		for i := old; i < colCount; i++ {
			s.anchors[i] = vbpColAnchor{bytesID: -1}
		}
		return
	}
	grown := make([]vbpColAnchor, colCount)
	copy(grown, s.anchors)
	for i := len(s.anchors); i < colCount; i++ {
		grown[i].bytesID = -1
	}
	s.anchors = grown
}

type vbpPendingAnchor struct {
	col          int
	kind         VBPColKind
	missEnd      int
	hasInt       bool
	hasStep      bool
	intVal       uint64
	intStep      uint64
	hasBytes     bool
	hasBytesHash bool
	bytesHash    uint64
	bytesVal     []byte
	bytesID      int32
}

type vbpPendingMiss struct {
	off uint32
	len uint32
}

type vbpSimSlot struct {
	start   uint64
	end     uint64
	live    bool
	fromNew bool
	missIdx int32
}

// VBPScratch owns reusable caller-allocated arenas for zero-allocation VBP
// encoding, decoding, and batch execution. Not safe for concurrent use.
type VBPScratch struct {
	nonNullU64  []uint64
	deltasU64   []uint64
	nonNullB    [][]byte
	dictCodes   []uint64
	dictTable   [vbpDictTableSize]int32
	dictHash    [vbpDictTableSize]uint64
	dictEntries [][]byte

	palRingIDs  [vbpMaxPalette]uint32
	palMap      [512]int32
	palMapKey   [512]uint32
	missBitmap  []byte
	missList    [][]byte
	hitIDs      []uint32
	pendingMiss []vbpPendingMiss
	pendingAnch []vbpPendingAnchor
	valArena    []byte
	missArena   []byte
	simSlots    [vbpRingCap]vbpSimSlot
	simHead     uint32
	simTail     uint32
	simCount    uint32
	simWritePos uint32
	simStream   uint64

	cols      []VBPColumn
	rowCounts []uint64
	errs      []VBPError
	u64Pool   []uint64
	u64Tmp    []uint64
	i64Pool   []int64
	bytePool  [][]byte

	reqView  VBPRequest
	respView VBPResponse
}

// Reset clears pointer references in scratch while preserving backing capacity.
func (s *VBPScratch) Reset() {
	if s == nil {
		return
	}
	clear(s.dictEntries)
	s.dictEntries = s.dictEntries[:0]
	clear(s.nonNullB)
	s.nonNullB = s.nonNullB[:0]
	clear(s.missList)
	s.missList = s.missList[:0]
	clear(s.bytePool)
	s.bytePool = s.bytePool[:0]
	clear(s.cols)
	s.cols = s.cols[:0]
	clear(s.errs)
	s.errs = s.errs[:0]
	clear(s.pendingAnch)
	s.pendingAnch = s.pendingAnch[:0]
	s.nonNullU64 = s.nonNullU64[:0]
	s.deltasU64 = s.deltasU64[:0]
	s.dictCodes = s.dictCodes[:0]
	s.missBitmap = s.missBitmap[:0]
	s.hitIDs = s.hitIDs[:0]
	s.pendingMiss = s.pendingMiss[:0]
	s.valArena = s.valArena[:0]
	s.missArena = s.missArena[:0]
	s.rowCounts = s.rowCounts[:0]
	s.u64Pool = s.u64Pool[:0]
	s.u64Tmp = s.u64Tmp[:0]
	s.i64Pool = s.i64Pool[:0]
	s.reqView = VBPRequest{}
	s.respView = VBPResponse{}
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
	flags := req.Flags & (vbpFlagCRC32C | vbpFlagReset)
	var preEpoch uint16
	if sess == nil {
		flags |= vbpFlagStateless
		flags &^= vbpFlagReset
	} else {
		if flags&vbpFlagReset != 0 {
			sess.Reset()
		}
		preEpoch = sess.epoch
		sess.ensureAnchors(len(req.Columns))
	}
	if req.StmtID != 0 {
		flags |= vbpFlagHasStmtID
	}

	start := len(dst)
	dst = appendVBPHeader(dst, flags, uint16(len(req.Columns)), preEpoch, uint16(req.QueryCount), req.StmtID)
	for i := range req.Columns {
		var err error
		dst, err = encodeVBPColumn(dst, sess, i, &req.Columns[i], totalRows, sc)
		if err != nil {
			return dst[:start], err
		}
	}
	if flags&vbpFlagCRC32C != 0 {
		dst = binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:], vbpCRCTable))
	}
	return dst, nil
}

// DecodeVBPRequestViewInto validates and decodes a VBP request frame into
// scratch-owned slices. Stateless frames require no session (sess may be nil);
// stateful frames require non-nil sess matching the header epoch.
func DecodeVBPRequestViewInto(src []byte, sess *VBPSession, sc *VBPScratch) (*VBPRequest, error) {
	if sc == nil {
		sc = new(VBPScratch)
	}
	flags, colCount, hdrEpoch, queryCount, stmtID, body, err := openVBPFrame(src, false)
	if err != nil {
		return nil, err
	}
	totalRows := int(queryCount)
	if colCount > 0 && totalRows > vbpMaxTotalValues/colCount {
		return nil, ErrVBPLimit
	}
	stateless := flags&vbpFlagStateless != 0
	var activeSess *VBPSession
	if !stateless {
		if sess == nil {
			return nil, ErrVBPDesync
		}
		if flags&vbpFlagReset != 0 {
			if hdrEpoch != vbpInitEpoch {
				return nil, ErrVBPDesync
			}
		} else if hdrEpoch != sess.epoch {
			return nil, ErrVBPDesync
		}
		activeSess = sess
	}
	resetPending := !stateless && flags&vbpFlagReset != 0
	prepareVBPDecodeScratch(sc, colCount, activeSess, resetPending)
	simLoaded := false

	pos := 0
	for c := range colCount {
		var col VBPColumn
		pos, err = decodeVBPColumn(body, pos, totalRows, c, activeSess, resetPending, &simLoaded, &col, sc)
		if err != nil {
			return nil, err
		}
		sc.cols[c] = col
	}
	if pos != len(body) {
		return nil, ErrVBPCorrupt
	}
	if activeSess != nil {
		commitVBPSession(activeSess, colCount, resetPending, sc)
	}
	sc.reqView = VBPRequest{
		StmtID:     stmtID,
		QueryCount: queryCount,
		Flags:      flags,
		Columns:    sc.cols[:colCount],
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
	flags := vbpFlagIsResp | (resp.Flags & (vbpFlagCRC32C | vbpFlagReset))
	allOK := len(resp.Errors) == 0
	if allOK {
		flags |= vbpFlagAllOK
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
		flags |= vbpFlagAll0Row
	} else if all1 {
		flags |= vbpFlagAll1Row
	}
	if len(resp.Columns) > 0 && totalRows > 0 && int(totalRows) > vbpMaxTotalValues/len(resp.Columns) {
		return dst, ErrVBPLimit
	}

	var preEpoch uint16
	if sess == nil {
		flags |= vbpFlagStateless
		flags &^= vbpFlagReset
	} else {
		if flags&vbpFlagReset != 0 {
			sess.Reset()
		}
		preEpoch = sess.epoch
		sess.ensureAnchors(len(resp.Columns))
	}
	if resp.StmtID != 0 {
		flags |= vbpFlagHasStmtID
	}

	start := len(dst)
	dst = appendVBPHeader(dst, flags, uint16(len(resp.Columns)), preEpoch, uint16(resp.QueryCount), resp.StmtID)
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
	for i := range resp.Columns {
		var err error
		dst, err = encodeVBPColumn(dst, sess, i, &resp.Columns[i], int(totalRows), sc)
		if err != nil {
			return dst[:start], err
		}
	}
	if flags&vbpFlagCRC32C != 0 {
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
	flags, colCount, hdrEpoch, queryCount, stmtID, body, err := openVBPFrame(src, true)
	if err != nil {
		return nil, err
	}
	if (flags&vbpFlagAll0Row != 0) && (flags&vbpFlagAll1Row != 0) {
		return nil, ErrVBPCorrupt
	}
	stateless := flags&vbpFlagStateless != 0
	var activeSess *VBPSession
	if !stateless {
		if sess == nil {
			return nil, ErrVBPDesync
		}
		if flags&vbpFlagReset != 0 {
			if hdrEpoch != vbpInitEpoch {
				return nil, ErrVBPDesync
			}
		} else if hdrEpoch != sess.epoch {
			return nil, ErrVBPDesync
		}
		activeSess = sess
	}
	resetPending := !stateless && flags&vbpFlagReset != 0
	prepareVBPDecodeScratch(sc, colCount, activeSess, resetPending)
	simLoaded := false

	pos := 0
	if flags&vbpFlagAllOK == 0 {
		ec, n := binary.Uvarint(body[pos:])
		if n <= 0 || ec == 0 || ec > uint64(queryCount) {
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
			if idx >= uint64(queryCount) {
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

	okCount := int(queryCount) - len(sc.errs)
	var totalRows uint64
	var rowCounts []uint64
	switch {
	case flags&vbpFlagAll0Row != 0:
		totalRows = 0
	case flags&vbpFlagAll1Row != 0:
		totalRows = uint64(okCount)
	default:
		var rcs []uint64
		rcs, pos, err = decodeVBPStatelessU64(body, pos, okCount, sc)
		if err != nil {
			return nil, err
		}
		rowCounts = rcs
		for _, rc := range rcs {
			if rc > uint64(vbpMaxTotalValues)-totalRows {
				return nil, ErrVBPLimit
			}
			totalRows += rc
		}
	}
	if colCount > 0 && totalRows > 0 && int(totalRows) > vbpMaxTotalValues/colCount {
		return nil, ErrVBPLimit
	}

	for c := range colCount {
		var col VBPColumn
		pos, err = decodeVBPColumn(body, pos, int(totalRows), c, activeSess, resetPending, &simLoaded, &col, sc)
		if err != nil {
			return nil, err
		}
		sc.cols[c] = col
	}
	if pos != len(body) {
		return nil, ErrVBPCorrupt
	}
	if activeSess != nil {
		commitVBPSession(activeSess, colCount, resetPending, sc)
	}
	sc.respView = VBPResponse{
		StmtID:     stmtID,
		QueryCount: queryCount,
		Flags:      flags,
		RowCounts:  rowCounts,
		TotalRows:  totalRows,
		Errors:     sc.errs,
		Columns:    sc.cols[:colCount],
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
		Flags:      vbpFlagIsResp | (req.Flags & (vbpFlagCRC32C | vbpFlagStateless | vbpFlagReset)),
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
	if req.Flags&vbpFlagStateless != 0 {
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

func appendVBPHeader(dst []byte, flags uint8, colCount, epoch, queryCount uint16, stmtID uint32) []byte {
	hdrLen := vbpBaseHdrBytes
	if flags&vbpFlagHasStmtID != 0 {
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
	binary.LittleEndian.PutUint16(dst[start+6:start+8], colCount)
	binary.LittleEndian.PutUint16(dst[start+8:start+10], epoch)
	binary.LittleEndian.PutUint16(dst[start+10:start+12], queryCount)
	if flags&vbpFlagHasStmtID != 0 {
		binary.LittleEndian.PutUint32(dst[start+12:start+16], stmtID)
	}
	return dst
}

func openVBPFrame(src []byte, expectResp bool) (flags uint8, colCount int, epoch uint16, queryCount, stmtID uint32, body []byte, err error) {
	if len(src) < vbpBaseHdrBytes {
		return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
	}
	if src[0] != vbpMagic[0] || src[1] != vbpMagic[1] || src[2] != vbpMagic[2] || src[3] != vbpMagic[3] {
		return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
	}
	if src[4] != vbpVersion {
		return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
	}
	flags = src[5]
	if expectResp != (flags&vbpFlagIsResp != 0) {
		return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
	}
	if flags&vbpFlagStateless != 0 && flags&vbpFlagReset != 0 {
		return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
	}
	colCount = int(binary.LittleEndian.Uint16(src[6:8]))
	epoch = binary.LittleEndian.Uint16(src[8:10])
	queryCount = uint32(binary.LittleEndian.Uint16(src[10:12]))
	if colCount > vbpMaxCols || queryCount > vbpMaxQueries {
		return 0, 0, 0, 0, 0, nil, ErrVBPLimit
	}
	hdrLen := vbpBaseHdrBytes
	if flags&vbpFlagHasStmtID != 0 {
		if len(src) < hdrLen+vbpStmtIDBytes {
			return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
		}
		stmtID = binary.LittleEndian.Uint32(src[hdrLen : hdrLen+vbpStmtIDBytes])
		hdrLen += vbpStmtIDBytes
	}
	end := len(src)
	if flags&vbpFlagCRC32C != 0 {
		if end < hdrLen+vbpTrailerBytes {
			return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
		}
		end -= vbpTrailerBytes
		want := binary.LittleEndian.Uint32(src[end:])
		if crc32.Checksum(src[:end], vbpCRCTable) != want {
			return 0, 0, 0, 0, 0, nil, ErrVBPCorrupt
		}
	}
	return flags, colCount, epoch, queryCount, stmtID, src[hdrLen:end], nil
}

func prepareVBPDecodeScratch(sc *VBPScratch, colCount int, sess *VBPSession, resetPending bool) {
	if cap(sc.cols) < colCount {
		sc.cols = make([]VBPColumn, colCount)
	} else {
		sc.cols = sc.cols[:colCount]
	}
	sc.u64Pool = sc.u64Pool[:0]
	sc.u64Tmp = sc.u64Tmp[:0]
	sc.i64Pool = sc.i64Pool[:0]
	sc.bytePool = sc.bytePool[:0]
	sc.dictEntries = sc.dictEntries[:0]
	sc.errs = sc.errs[:0]
	sc.rowCounts = sc.rowCounts[:0]
	sc.pendingMiss = sc.pendingMiss[:0]
	sc.pendingAnch = sc.pendingAnch[:0]
	sc.valArena = sc.valArena[:0]
	sc.missArena = sc.missArena[:0]
	if sess == nil || resetPending {
		sc.simHead = 0
		sc.simTail = 0
		sc.simCount = 0
		sc.simWritePos = 0
		sc.simStream = 0
	} else {
		sc.simHead = sess.head
		sc.simTail = sess.tail
		sc.simCount = sess.count
		sc.simWritePos = sess.writePos
		sc.simStream = sess.streamPos
	}
}

func commitVBPSession(sess *VBPSession, colCount int, resetPending bool, sc *VBPScratch) {
	if resetPending {
		sess.Reset()
	}
	sess.ensureAnchors(colCount)
	missAt := 0
	for _, pa := range sc.pendingAnch {
		for missAt < pa.missEnd {
			pm := sc.pendingMiss[missAt]
			val := sc.missArena[pm.off : pm.off+pm.len]
			sess.ringInsert(val, vbpFastHashBytes(val), false)
			missAt++
		}
		commitVBPAnchor(sess, pa)
	}
	for missAt < len(sc.pendingMiss) {
		pm := sc.pendingMiss[missAt]
		val := sc.missArena[pm.off : pm.off+pm.len]
		sess.ringInsert(val, vbpFastHashBytes(val), false)
		missAt++
	}
}

func (s *VBPSession) setIntAnchor(col int, intVal, intStep uint64, hasStep bool) {
	a := &s.anchors[col]
	a.hasInt = true
	a.intVal = intVal
	a.hasStep = hasStep
	a.intStep = intStep
	s.epoch = vbpMixAnchorEpoch(s.epoch, col, intVal, intStep, hasStep)
}

func (s *VBPSession) setBytesAnchor(col int, val []byte, ringID int32, knownHash uint64, hasHash bool) {
	a := &s.anchors[col]
	if ringID >= 0 {
		sl := s.slots[ringID]
		a.hasBytes = sl.live
		a.bytesID = ringID
		a.bytesStart = sl.start
		a.bytesLen = 0
	} else if len(val) <= vbpAnchorSlotBytes {
		off := col * vbpAnchorSlotBytes
		copy(s.anchorBuf[off:off+len(val)], val)
		a.hasBytes = true
		a.bytesID = -1
		a.bytesStart = 0
		a.bytesLen = uint32(len(val))
	} else {
		a.hasBytes = false
		a.bytesID = -1
		a.bytesStart = 0
		a.bytesLen = 0
	}
	h := knownHash
	if !hasHash {
		h = vbpFastHashBytes(val)
	}
	s.epoch = vbpMixAnchorEpoch(s.epoch, col, h, uint64(len(val)), true)
}

func commitVBPAnchor(s *VBPSession, pa vbpPendingAnchor) {
	if pa.hasInt {
		s.setIntAnchor(pa.col, pa.intVal, pa.intStep, pa.hasStep)
	}
	if pa.hasBytes {
		s.setBytesAnchor(pa.col, pa.bytesVal, pa.bytesID, pa.bytesHash, pa.hasBytesHash)
	}
}

// vbpFastHashBytes computes a deterministic 64-bit hash 8 bytes at a time
// (zero unsafe, zero allocations).
func vbpFastHashBytes(b []byte) uint64 {
	const (
		k0 = 0x9e3779b185ebca87
		k1 = 0xc2b2ae3d27d4eb4f
		k2 = 0x165667b19e3779f9
	)
	n := len(b)
	h0 := uint64(n)*k0 ^ k2
	h1 := uint64(n)*k1 ^ k0
	i := 0
	for i+16 <= n {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		h0 = (h0 ^ w0*k1) * k0
		h1 = (h1 ^ w1*k2) * k1
		i += 16
	}
	h := h0 ^ h1
	if i+8 <= n {
		w := binary.LittleEndian.Uint64(b[i:])
		h = (h ^ w*k1) * k0
		i += 8
	}
	if i < n {
		var tail uint64
		for j := i; j < n; j++ {
			tail = (tail << 8) | uint64(b[j])
		}
		h = (h ^ tail*k2) * k0
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func vbpMixEpoch(epoch uint16, slot uint32, h uint64, valLen uint32) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(slot) << 17) ^ h ^ uint64(valLen)*0xc2b2ae3d27d4eb4f
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return uint16(x ^ (x >> 16) ^ (x >> 32) ^ (x >> 48))
}

func vbpMixAnchorEpoch(epoch uint16, col int, v, step uint64, hasStep bool) uint16 {
	x := uint64(epoch)*0x9e3779b185ebca87 ^ (uint64(col+1) << 23) ^ v
	if hasStep {
		x ^= step * 0xbf58476d1ce4e5b9
	}
	x ^= x >> 29
	return uint16(x ^ (x >> 16))
}

func (s *VBPSession) hashDeleteSlot(slotIdx int32, h uint64) {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for {
		cur := s.hashTab[pos]
		if cur == -1 {
			return
		}
		if cur == slotIdx {
			break
		}
		pos = (pos + 1) & mask
	}
	hole := pos
	scan := (hole + 1) & mask
	for {
		cur := s.hashTab[scan]
		if cur == -1 {
			s.hashTab[hole] = -1
			return
		}
		ideal := int(s.slots[cur].hash & mask)
		if (hole < scan && (ideal <= hole || ideal > scan)) ||
			(hole > scan && (ideal <= hole && ideal > scan)) {
			s.hashTab[hole] = cur
			hole = scan
		}
		scan = (scan + 1) & mask
	}
}

func (s *VBPSession) hashLookup(val []byte, h uint64) int32 {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for {
		idx := s.hashTab[pos]
		if idx == -1 {
			return -1
		}
		sl := s.slots[idx]
		if sl.live && sl.hash == h && sl.len == uint32(len(val)) &&
			bytes.Equal(s.arena[sl.off:sl.off+sl.len], val) {
			return idx
		}
		pos = (pos + 1) & mask
	}
}

func (s *VBPSession) hashInsert(slotIdx int32, h uint64) {
	const mask = vbpHashCap - 1
	pos := int(h & mask)
	for s.hashTab[pos] != -1 {
		pos = (pos + 1) & mask
	}
	s.hashTab[pos] = slotIdx
}

func (s *VBPSession) evictTail() {
	t := int32(s.tail)
	sl := s.slots[t]
	if sl.live {
		s.hashDeleteSlot(t, sl.hash)
		s.slots[t] = vbpRingSlot{}
	}
	s.tail = (s.tail + 1) & (vbpRingCap - 1)
	s.count--
}

func (s *VBPSession) ringInsert(val []byte, h uint64, updateHash bool) uint32 {
	L := uint32(len(val))
	if s.writePos+L > vbpArenaCap {
		s.streamPos += uint64(vbpArenaCap - s.writePos)
		s.writePos = 0
	}
	start := s.streamPos
	end := start + uint64(L)
	for s.count > 0 && (s.count == vbpRingCap || end-s.slots[s.tail].start > vbpArenaCap) {
		if updateHash {
			s.evictTail()
		} else {
			s.slots[s.tail] = vbpRingSlot{}
			s.tail = (s.tail + 1) & (vbpRingCap - 1)
			s.count--
		}
	}
	off := s.writePos
	copy(s.arena[off:off+L], val)
	s.writePos += L
	s.streamPos = end

	idx := s.head
	s.slots[idx] = vbpRingSlot{start: start, end: end, hash: h, off: off, len: L, live: true}
	if updateHash {
		s.hashInsert(int32(idx), h)
	}
	s.head = (s.head + 1) & (vbpRingCap - 1)
	s.count++
	s.epoch = vbpMixEpoch(s.epoch, idx, h, L)
	return idx
}

func (s *VBPSession) ringGet(slot uint32) ([]byte, bool) {
	if slot >= vbpRingCap {
		return nil, false
	}
	sl := s.slots[slot]
	if !sl.live {
		return nil, false
	}
	return s.arena[sl.off : sl.off+sl.len], true
}

func (s *VBPSession) anchorBytes(col int) ([]byte, bool) {
	a := s.anchors[col]
	if !a.hasBytes {
		return nil, false
	}
	if a.bytesID >= 0 {
		sl := s.slots[a.bytesID]
		if !sl.live || sl.start != a.bytesStart {
			return nil, false
		}
		return s.arena[sl.off : sl.off+sl.len], true
	}
	off := col * vbpAnchorSlotBytes
	if off+int(a.bytesLen) > len(s.anchorBuf) {
		return nil, false
	}
	return s.anchorBuf[off : off+int(a.bytesLen)], true
}

func vbpNullBitmapBytes(n int) int { return (n + 7) >> 3 }

func vbpValidateNullBitmap(bm []byte, total int) (int, error) {
	need := vbpNullBitmapBytes(total)
	if len(bm) < need {
		return 0, ErrVBPCorrupt
	}
	if tail := uint(total & 7); tail != 0 && need > 0 && bm[need-1]>>tail != 0 {
		return 0, ErrVBPCorrupt
	}
	nc := 0
	for i := range need {
		nc += bits.OnesCount8(bm[i])
	}
	return nc, nil
}

func vbpPackedBytes(count int, bw uint8) (int, bool) {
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

func vbpPackU64(dst []byte, vals []uint64, bw uint8) []byte {
	n := len(vals)
	if n == 0 || bw == 0 {
		return dst
	}
	need, _ := vbpPackedBytes(n, bw)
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
		if accBits+bw >= 64 {
			binary.LittleEndian.PutUint64(out[pos:], acc)
			pos += 8
			rem := accBits + bw - 64
			if rem > 0 {
				acc = v >> (bw - rem)
			} else {
				acc = 0
			}
			accBits = rem
			continue
		}
		accBits += bw
	}
	for accBits > 0 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if accBits <= 8 {
			break
		}
		accBits -= 8
	}
	return dst
}

func vbpUnpackU64(dst []uint64, src []byte, bw uint8) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		clear(dst)
		return
	}
	switch bw {
	case 1:
		i := 0
		for ; i+8 <= n; i += 8 {
			b := uint64(src[i>>3])
			d := dst[i : i+8]
			d[0] = b & 1
			d[1] = (b >> 1) & 1
			d[2] = (b >> 2) & 1
			d[3] = (b >> 3) & 1
			d[4] = (b >> 4) & 1
			d[5] = (b >> 5) & 1
			d[6] = (b >> 6) & 1
			d[7] = (b >> 7) & 1
		}
		for ; i < n; i++ {
			dst[i] = uint64((src[i>>3] >> (uint(i) & 7)) & 1)
		}
		return
	case 2:
		i := 0
		for ; i+4 <= n; i += 4 {
			b := uint64(src[i>>2])
			d := dst[i : i+4]
			d[0] = b & 3
			d[1] = (b >> 2) & 3
			d[2] = (b >> 4) & 3
			d[3] = (b >> 6) & 3
		}
		for ; i < n; i++ {
			dst[i] = uint64((src[i>>2] >> (uint(i&3) * 2)) & 3)
		}
		return
	case 3:
		i := 0
		s := 0
		for ; i+8 <= n; i += 8 {
			w := uint32(src[s]) | uint32(src[s+1])<<8 | uint32(src[s+2])<<16
			d := dst[i : i+8]
			d[0] = uint64(w & 7)
			d[1] = uint64((w >> 3) & 7)
			d[2] = uint64((w >> 6) & 7)
			d[3] = uint64((w >> 9) & 7)
			d[4] = uint64((w >> 12) & 7)
			d[5] = uint64((w >> 15) & 7)
			d[6] = uint64((w >> 18) & 7)
			d[7] = uint64((w >> 21) & 7)
			s += 3
		}
		if i < n {
			bitPos := uint64(i) * 3
			srcLen := len(src)
			for ; i < n; i++ {
				bytePos := int(bitPos >> 3)
				shift := uint(bitPos & 7)
				var v uint64
				for k := 0; k < 2 && bytePos+k < srcLen; k++ {
					v |= uint64(src[bytePos+k]) << (uint(k) * 8)
				}
				dst[i] = (v >> shift) & 7
				bitPos += 3
			}
		}
		return
	case 4:
		i := 0
		for ; i+2 <= n; i += 2 {
			b := uint64(src[i>>1])
			dst[i] = b & 15
			dst[i+1] = b >> 4
		}
		if i < n {
			dst[i] = uint64(src[i>>1] & 15)
		}
		return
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
	start := 0
	if srcLen >= 8 && bw <= 57 {
		safe := int((uint64(srcLen-8)<<3)/uint64(bw)) + 1
		if safe > n {
			safe = n
		}
		for i := range safe {
			v := binary.LittleEndian.Uint64(src[bitPos>>3:]) >> (bitPos & 7)
			dst[i] = v & mask
			bitPos += uint64(bw)
		}
		start = safe
	}
	for i := start; i < n; i++ {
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

func vbpUvarintSize(u uint64) int { return (bits.Len64(u|1) + 6) / 7 }
func vbpZigzagEncode(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}
func vbpZigzagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func encodeVBPColumn(dst []byte, s *VBPSession, colIdx int, col *VBPColumn, total int, sc *VBPScratch) ([]byte, error) {
	if col.Kind != VBPColInt64 && col.Kind != VBPColUint64 && col.Kind != VBPColBytes {
		return dst, ErrVBPCorrupt
	}
	dst = append(dst, uint8(col.Kind))
	hasNulls := len(col.Nulls) > 0 && total > 0
	var nullCount int
	if hasNulls {
		need := vbpNullBitmapBytes(total)
		if len(col.Nulls) < need {
			return dst, ErrVBPCorrupt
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
		need := vbpNullBitmapBytes(total)
		start := len(dst)
		dst = append(dst, col.Nulls[:need]...)
		if tail := uint(total & 7); tail != 0 {
			dst[start+need-1] &= byte((1 << tail) - 1)
		}
	} else {
		dst = append(dst, 0)
	}
	nonNull := total - nullCount
	if nonNull == 0 {
		return dst, nil
	}

	switch col.Kind {
	case VBPColInt64:
		if len(col.Int64) < total {
			return dst, ErrVBPCorrupt
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		if !hasNulls {
			vals = vals[:nonNull]
			for i := range total {
				vals[i] = uint64(col.Int64[i])
			}
		} else {
			for i := range total {
				if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
					vals = append(vals, uint64(col.Int64[i]))
				}
			}
		}
		sc.nonNullU64 = vals
		return encodeVBPU64(dst, s, colIdx, vals, sc), nil

	case VBPColUint64:
		if len(col.Uint64) < total {
			return dst, ErrVBPCorrupt
		}
		if !hasNulls {
			return encodeVBPU64(dst, s, colIdx, col.Uint64[:total], sc), nil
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
		return encodeVBPU64(dst, s, colIdx, vals, sc), nil

	case VBPColBytes:
		if len(col.Bytes) < total {
			return dst, ErrVBPCorrupt
		}
		if !hasNulls {
			return encodeVBPBytes(dst, s, colIdx, col.Bytes[:total], sc), nil
		}
		vals := sc.nonNullB[:0]
		if cap(vals) < nonNull {
			vals = make([][]byte, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Bytes[i])
			}
		}
		sc.nonNullB = vals
		return encodeVBPBytes(dst, s, colIdx, vals, sc), nil
	}
	return dst, ErrVBPCorrupt
}

func encodeVBPStatelessU64(dst []byte, vals []uint64, sc *VBPScratch) []byte {
	if len(vals) == 0 {
		return dst
	}
	return encodeVBPU64(dst, nil, 0, vals, sc)
}

func encodeVBPU64(dst []byte, s *VBPSession, colIdx int, vals []uint64, sc *VBPScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	allSame := true
	minVal, maxVal := first, first
	var minStep, maxStep int64
	if n > 1 {
		minStep = int64(vals[1] - first)
		maxStep = minStep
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
	}

	var anc *vbpColAnchor
	var lastVal, lastStep uint64
	var hasLastStep bool
	if s != nil {
		anc = &s.anchors[colIdx]
		lastVal = vals[n-1]
		if n > 1 {
			hasLastStep = true
			lastStep = vals[n-1] - vals[n-2]
		} else if anc.hasInt {
			hasLastStep = true
			lastStep = lastVal - anc.intVal
		}
		if anc.hasInt && allSame && first == anc.intVal {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
			return append(dst, vbpEncIntSameAnchor)
		}
		if anc.hasInt && anc.hasStep {
			match := true
			expected := anc.intVal
			for _, v := range vals {
				expected += anc.intStep
				if v != expected {
					match = false
					break
				}
			}
			if match {
				s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
				return append(dst, vbpEncIntAnchorConstStep)
			}
		}
	}

	if allSame {
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntConst)
		return binary.AppendUvarint(dst, first)
	}

	anchorFORSize := int(^uint(0) >> 1)
	var aMin int64
	var aBW uint8
	if anc != nil && anc.hasInt {
		aMin = int64(vals[0] - anc.intVal)
		aMax := aMin
		for i := 1; i < n; i++ {
			d := int64(vals[i] - anc.intVal)
			if d < aMin {
				aMin = d
			}
			if d > aMax {
				aMax = d
			}
		}
		aBW = uint8(bits.Len64(uint64(aMax) - uint64(aMin)))
		pb, _ := vbpPackedBytes(n, aBW)
		anchorFORSize = 1 + vbpUvarintSize(vbpZigzagEncode(aMin)) + 1 + pb
	}

	forBW := uint8(bits.Len64(maxVal - minVal))
	forPacked, _ := vbpPackedBytes(n, forBW)
	forSize := 1 + vbpUvarintSize(minVal) + 1 + forPacked

	deltaRange := uint64(maxStep) - uint64(minStep)
	deltaBW := uint8(bits.Len64(deltaRange))
	deltaPacked, _ := vbpPackedBytes(n-1, deltaBW)
	deltaSize := 1 + 8 + 8 + 1 + deltaPacked

	rawSize := 1 + n*8

	if anchorFORSize < deltaSize && anchorFORSize < forSize && anchorFORSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		base := uint64(aMin)
		for i, v := range vals {
			deltas[i] = (v - anc.intVal) - base
		}
		sc.deltasU64 = deltas
		s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		dst = append(dst, vbpEncIntAnchorFOR)
		dst = binary.AppendUvarint(dst, vbpZigzagEncode(aMin))
		dst = append(dst, aBW)
		return vbpPackU64(dst, deltas, aBW)
	}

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
			deltas[i] = (cur - p) - baseStep
			p = cur
		}
		sc.deltasU64 = deltas
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntDelta)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, baseStep)
		dst = append(dst, deltaBW)
		return vbpPackU64(dst, deltas, deltaBW)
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
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntFOR)
		dst = binary.AppendUvarint(dst, minVal)
		dst = append(dst, forBW)
		return vbpPackU64(dst, deltas, forBW)
	}

	if s != nil {
		s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
	}
	dst = append(dst, vbpEncIntRaw64)
	start := len(dst)
	dst = slices.Grow(dst, n*8)[:start+n*8]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(dst[start+i*8:], v)
	}
	return dst
}

func encodeVBPBytes(dst []byte, s *VBPSession, colIdx int, vals [][]byte, sc *VBPScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	allSame := true
	runs := 1
	rawSize := 1
	rleSize := 1
	prev := first
	for i, v := range vals {
		rawSize += vbpUvarintSize(uint64(len(v))) + len(v)
		if i > 0 {
			if allSame {
				if !bytes.Equal(v, first) {
					allSame = false
					runs++
					rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
				}
			} else if !bytes.Equal(v, prev) {
				runs++
				rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
			}
			prev = v
		} else {
			rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
		}
	}
	rleSize += vbpUvarintSize(uint64(runs)) + runs

	if s != nil {
		anc := &s.anchors[colIdx]

		if allSame && anc.hasBytes {
			if pv, ok := s.anchorBytes(colIdx); ok && bytes.Equal(pv, first) {
				var h uint64
				hasHash := false
				if anc.bytesID >= 0 {
					h = s.slots[anc.bytesID].hash
					hasHash = true
				}
				s.setBytesAnchor(colIdx, first, anc.bytesID, h, hasHash)
				return append(dst, vbpEncBytesSameAnchor)
			}
		}
		if allSame && len(first) > 0 && len(first) <= vbpMaxDictVal {
			h := vbpFastHashBytes(first)
			if rid := s.hashLookup(first, h); rid >= 0 {
				s.setBytesAnchor(colIdx, first, rid, h, true)
				dst = append(dst, vbpEncBytesRingConst)
				return binary.AppendUvarint(dst, uint64(rid))
			}
		}
		if n >= 2 {
			for i := range sc.palMap {
				sc.palMap[i] = -1
			}
			palCount := 0
			codes := sc.dictCodes[:0]
			if cap(codes) < n {
				codes = make([]uint64, n)
			} else {
				codes = codes[:n]
			}
			allHit := true
			palHeaderBytes := 0
			var lastHash uint64
			const pMask = len(sc.palMap) - 1
			for i, v := range vals {
				if len(v) == 0 || len(v) > vbpMaxDictVal {
					allHit = false
					break
				}
				h := vbpFastHashBytes(v)
				rid := s.hashLookup(v, h)
				if rid < 0 {
					allHit = false
					break
				}
				lastHash = h
				pslot := int((uint32(rid) * 2654435761) & uint32(pMask))
				pidx := int32(-1)
				for {
					cur := sc.palMap[pslot]
					if cur == -1 {
						break
					}
					if sc.palMapKey[pslot] == uint32(rid) {
						pidx = cur
						break
					}
					pslot = (pslot + 1) & pMask
				}
				if pidx < 0 {
					if palCount >= vbpMaxPalette {
						allHit = false
						break
					}
					pidx = int32(palCount)
					sc.palRingIDs[palCount] = uint32(rid)
					sc.palMap[pslot] = pidx
					sc.palMapKey[pslot] = uint32(rid)
					palHeaderBytes += vbpUvarintSize(uint64(rid))
					palCount++
				}
				codes[i] = uint64(pidx)
			}
			sc.dictCodes = codes
			if allHit && palCount > 0 {
				codeBW := uint8(0)
				if palCount > 1 {
					codeBW = uint8(bits.Len(uint(palCount - 1)))
				}
				packed, _ := vbpPackedBytes(n, codeBW)
				est := 1 + vbpUvarintSize(uint64(palCount)) + palHeaderBytes + 1 + packed
				if est < rawSize {
					lastRID := int32(sc.palRingIDs[codes[n-1]])
					s.setBytesAnchor(colIdx, vals[n-1], lastRID, lastHash, true)
					dst = append(dst, vbpEncBytesRingPalette)
					dst = binary.AppendUvarint(dst, uint64(palCount))
					for i := range palCount {
						dst = binary.AppendUvarint(dst, uint64(sc.palRingIDs[i]))
					}
					dst = append(dst, codeBW)
					return vbpPackU64(dst, codes, codeBW)
				}
			}
		}

		canMix := true
		for _, v := range vals {
			if len(v) > vbpMaxDictVal {
				canMix = false
				break
			}
		}
		if canMix {
			needBM := vbpNullBitmapBytes(n)
			bm := sc.missBitmap[:0]
			if cap(bm) < needBM {
				bm = make([]byte, needBM)
			} else {
				bm = bm[:needBM]
				clear(bm)
			}
			misses := sc.missList[:0]
			hits := sc.hitIDs[:0]
			maxHitID := uint64(0)
			for i, v := range vals {
				if len(v) == 0 {
					bm[i>>3] |= 1 << (uint(i) & 7)
					misses = append(misses, v)
					continue
				}
				h := vbpFastHashBytes(v)
				if rid := s.hashLookup(v, h); rid >= 0 {
					hits = append(hits, uint32(rid))
					if uint64(rid) > maxHitID {
						maxHitID = uint64(rid)
					}
					continue
				}
				bm[i>>3] |= 1 << (uint(i) & 7)
				misses = append(misses, v)
				s.ringInsert(v, h, true)
			}
			sc.missBitmap = bm
			sc.missList = misses
			sc.hitIDs = hits

			hitBW := uint8(0)
			if len(hits) > 0 {
				hitBW = uint8(bits.Len64(maxHitID))
			}
			hitPacked, _ := vbpPackedBytes(len(hits), hitBW)
			mixSize := 1 + len(bm) + 1 + hitPacked
			for _, m := range misses {
				mixSize += vbpUvarintSize(uint64(len(m))) + len(m)
			}
			if mixSize <= rawSize+len(bm)+16 || len(misses) < n {
				s.setBytesAnchor(colIdx, vals[n-1], -1, 0, false)
				dst = append(dst, vbpEncBytesRingMix)
				dst = append(dst, bm...)
				for _, m := range misses {
					dst = binary.AppendUvarint(dst, uint64(len(m)))
					dst = append(dst, m...)
				}
				dst = append(dst, hitBW)
				if len(hits) > 0 {
					codes := sc.dictCodes[:0]
					if cap(codes) < len(hits) {
						codes = make([]uint64, len(hits))
					} else {
						codes = codes[:len(hits)]
					}
					for i, id := range hits {
						codes[i] = uint64(id)
					}
					sc.dictCodes = codes
					dst = vbpPackU64(dst, codes, hitBW)
				}
				return dst
			}
		}

		s.setBytesAnchor(colIdx, vals[n-1], -1, 0, false)
		dst = append(dst, vbpEncBytesRaw)
		for _, v := range vals {
			dst = binary.AppendUvarint(dst, uint64(len(v)))
			dst = append(dst, v...)
		}
		return dst
	}

	// Stateless path: Const / Dict / RLE / Raw.
	if allSame {
		dst = append(dst, vbpEncBytesConst)
		dst = binary.AppendUvarint(dst, uint64(len(first)))
		return append(dst, first...)
	}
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
		const mask = vbpDictTableSize - 1
		for i, v := range vals {
			h := vbpFastHashBytes(v)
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
				if len(entries) >= vbpMaxDictEntries {
					ok = false
					break
				}
				found = len(entries)
				entries = append(entries, v)
				sc.dictTable[slot] = int32(found)
				sc.dictHash[slot] = h
				dictBytes += vbpUvarintSize(uint64(len(v))) + len(v)
			}
			codes[i] = uint64(found)
		}
		sc.dictEntries = entries
		sc.dictCodes = codes
		if ok && len(entries) >= 2 {
			dictCount = len(entries)
			codeBW = uint8(bits.Len(uint(dictCount - 1)))
			packed, _ := vbpPackedBytes(n, codeBW)
			est := 1 + vbpUvarintSize(uint64(dictCount)) + dictBytes + 1 + packed
			if est < dictSize {
				dictOK = true
				dictSize = est
			}
		}
	}
	if dictOK && dictSize <= rleSize && dictSize < rawSize {
		dst = append(dst, vbpEncBytesDict)
		dst = binary.AppendUvarint(dst, uint64(dictCount))
		for _, e := range sc.dictEntries[:dictCount] {
			dst = binary.AppendUvarint(dst, uint64(len(e)))
			dst = append(dst, e...)
		}
		dst = append(dst, codeBW)
		return vbpPackU64(dst, sc.dictCodes[:n], codeBW)
	}
	if rleSize < rawSize {
		dst = append(dst, vbpEncBytesRLE)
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
	dst = append(dst, vbpEncBytesRaw)
	for _, v := range vals {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	return dst
}

func vbpSimEnsureLoaded(s *VBPSession, resetPending bool, simLoaded *bool, sc *VBPScratch) {
	if *simLoaded {
		return
	}
	*simLoaded = true
	if s == nil || resetPending {
		clear(sc.simSlots[:])
		return
	}
	for i := range vbpRingCap {
		sl := s.slots[i]
		sc.simSlots[i] = vbpSimSlot{start: sl.start, end: sl.end, live: sl.live}
	}
}

func vbpSimRingInsert(sc *VBPScratch, missIdx int32, L uint32) {
	if sc.simWritePos+L > vbpArenaCap {
		sc.simStream += uint64(vbpArenaCap - sc.simWritePos)
		sc.simWritePos = 0
	}
	start := sc.simStream
	end := start + uint64(L)
	for sc.simCount > 0 && (sc.simCount == vbpRingCap || end-sc.simSlots[sc.simTail].start > vbpArenaCap) {
		sc.simSlots[sc.simTail] = vbpSimSlot{}
		sc.simTail = (sc.simTail + 1) & (vbpRingCap - 1)
		sc.simCount--
	}
	sc.simWritePos += L
	sc.simStream = end
	idx := sc.simHead
	sc.simSlots[idx] = vbpSimSlot{start: start, end: end, live: true, fromNew: true, missIdx: missIdx}
	sc.simHead = (sc.simHead + 1) & (vbpRingCap - 1)
	sc.simCount++
}

func vbpSimRingGet(s *VBPSession, slot uint32, simLoaded, resetPending bool, sc *VBPScratch) ([]byte, bool) {
	if s == nil || slot >= vbpRingCap {
		return nil, false
	}
	if simLoaded {
		ss := sc.simSlots[slot]
		if !ss.live {
			return nil, false
		}
		if ss.fromNew {
			pm := sc.pendingMiss[ss.missIdx]
			return sc.missArena[pm.off : pm.off+pm.len], true
		}
		if resetPending {
			return nil, false
		}
		return s.ringGet(slot)
	}
	if resetPending {
		return nil, false
	}
	return s.ringGet(slot)
}

func decodeVBPStatelessU64(body []byte, pos, n int, sc *VBPScratch) ([]uint64, int, error) {
	if n == 0 {
		return nil, pos, nil
	}
	if pos >= len(body) {
		return nil, pos, ErrVBPCorrupt
	}
	mode := body[pos]
	pos++
	start := len(sc.u64Pool)
	sc.u64Pool = slices.Grow(sc.u64Pool, n)[:start+n]
	out := sc.u64Pool[start : start+n]
	next, err := decodeVBPU64Body(body, pos, n, mode, vbpColAnchor{}, out)
	if err != nil {
		return nil, pos, err
	}
	return out, next, nil
}

func decodeVBPU64Body(body []byte, pos, n int, mode uint8, anc vbpColAnchor, vals []uint64) (int, error) {
	switch mode {
	case vbpEncIntSameAnchor:
		if !anc.hasInt {
			return pos, ErrVBPDesync
		}
		for i := range n {
			vals[i] = anc.intVal
		}
		return pos, nil
	case vbpEncIntAnchorConstStep:
		if !anc.hasInt || !anc.hasStep {
			return pos, ErrVBPDesync
		}
		cur := anc.intVal
		for i := range n {
			cur += anc.intStep
			vals[i] = cur
		}
		return pos, nil
	case vbpEncIntAnchorFOR:
		if !anc.hasInt {
			return pos, ErrVBPDesync
		}
		zz, zn := binary.Uvarint(body[pos:])
		if zn <= 0 || pos+zn >= len(body) {
			return pos, ErrVBPCorrupt
		}
		pos += zn
		base := uint64(vbpZigzagDecode(zz))
		bw := body[pos]
		pos++
		need, ok := vbpPackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vbpUnpackU64(vals, body[pos:pos+need], bw)
		pos += need
		for i := range n {
			vals[i] += anc.intVal + base
		}
		return pos, nil
	case vbpEncIntConst:
		v, vn := binary.Uvarint(body[pos:])
		if vn <= 0 {
			return pos, ErrVBPCorrupt
		}
		pos += vn
		for i := range n {
			vals[i] = v
		}
		return pos, nil
	case vbpEncIntFOR:
		base, bn := binary.Uvarint(body[pos:])
		if bn <= 0 || pos+bn >= len(body) {
			return pos, ErrVBPCorrupt
		}
		pos += bn
		bw := body[pos]
		pos++
		need, ok := vbpPackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vbpUnpackU64(vals, body[pos:pos+need], bw)
		pos += need
		for i := range n {
			vals[i] += base
		}
		return pos, nil
	case vbpEncIntDelta:
		if len(body)-pos < 17 {
			return pos, ErrVBPCorrupt
		}
		first := binary.LittleEndian.Uint64(body[pos : pos+8])
		baseStep := binary.LittleEndian.Uint64(body[pos+8 : pos+16])
		bw := body[pos+16]
		pos += 17
		need, ok := vbpPackedBytes(n-1, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vals[0] = first
		if n > 1 {
			vbpUnpackU64(vals[1:], body[pos:pos+need], bw)
			pos += need
			cur := first
			for i := 1; i < n; i++ {
				cur += baseStep + vals[i]
				vals[i] = cur
			}
		}
		return pos, nil
	case vbpEncIntRaw64:
		need := n * 8
		if need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		for i := range n {
			vals[i] = binary.LittleEndian.Uint64(body[pos+i*8:])
		}
		return pos + need, nil
	default:
		return pos, ErrVBPCorrupt
	}
}

func decodeVBPColumn(
	body []byte,
	pos, total, colIdx int,
	s *VBPSession,
	resetPending bool,
	simLoaded *bool,
	col *VBPColumn,
	sc *VBPScratch,
) (int, error) {
	if len(body)-pos < 2 {
		return pos, ErrVBPCorrupt
	}
	kind := VBPColKind(body[pos])
	nullFlag := body[pos+1]
	pos += 2
	if nullFlag > 1 {
		return pos, ErrVBPCorrupt
	}
	var nulls []byte
	nullCount := 0
	if nullFlag == 1 {
		need := vbpNullBitmapBytes(total)
		if need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		bm := body[pos : pos+need]
		var err error
		nullCount, err = vbpValidateNullBitmap(bm, total)
		if err != nil {
			return pos, err
		}
		nulls = bm
		pos += need
	}
	nonNull := total - nullCount
	col.Kind = kind
	col.Nulls = nulls
	if nonNull == 0 {
		switch kind {
		case VBPColInt64:
			start := len(sc.i64Pool)
			sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
			clear(sc.i64Pool[start : start+total])
			col.Int64 = sc.i64Pool[start : start+total]
		case VBPColUint64:
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
			clear(sc.u64Pool[start : start+total])
			col.Uint64 = sc.u64Pool[start : start+total]
		case VBPColBytes:
			start := len(sc.bytePool)
			sc.bytePool = slices.Grow(sc.bytePool, total)[:start+total]
			clear(sc.bytePool[start : start+total])
			col.Bytes = sc.bytePool[start : start+total]
		default:
			return pos, ErrVBPCorrupt
		}
		return pos, nil
	}
	if pos >= len(body) {
		return pos, ErrVBPCorrupt
	}
	mode := body[pos]
	pos++

	switch kind {
	case VBPColInt64, VBPColUint64:
		var anc vbpColAnchor
		if s != nil && !resetPending && colIdx < len(s.anchors) {
			anc = s.anchors[colIdx]
		}
		var vals []uint64
		if kind == VBPColUint64 && nulls == nil {
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, nonNull)[:start+nonNull]
			vals = sc.u64Pool[start : start+nonNull]
		} else {
			start := len(sc.u64Tmp)
			sc.u64Tmp = slices.Grow(sc.u64Tmp, nonNull)[:start+nonNull]
			vals = sc.u64Tmp[start : start+nonNull]
		}
		next, err := decodeVBPU64Body(body, pos, nonNull, mode, anc, vals)
		if err != nil {
			return pos, err
		}
		pos = next
		if s != nil {
			lastVal := vals[nonNull-1]
			hasLastStep := false
			var lastStep uint64
			if nonNull > 1 {
				hasLastStep = true
				lastStep = vals[nonNull-1] - vals[nonNull-2]
			} else if anc.hasInt {
				hasLastStep = true
				lastStep = lastVal - anc.intVal
			}
			sc.pendingAnch = append(sc.pendingAnch, vbpPendingAnchor{
				col:     colIdx,
				kind:    kind,
				missEnd: len(sc.pendingMiss),
				hasInt:  true,
				hasStep: hasLastStep,
				intVal:  lastVal,
				intStep: lastStep,
			})
		}
		if kind == VBPColInt64 {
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
		} else if nulls == nil {
			col.Uint64 = vals
		} else {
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
		}
		return pos, nil

	case VBPColBytes:
		start := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, nonNull)[:start+nonNull]
		vals := sc.bytePool[start : start+nonNull]
		lastRID := int32(-1)
		var lastHash uint64
		hasLastHash := false

		switch mode {
		case vbpEncBytesSameAnchor:
			if s == nil || resetPending || colIdx >= len(s.anchors) {
				return pos, ErrVBPDesync
			}
			pv, ok := s.anchorBytes(colIdx)
			if !ok {
				return pos, ErrVBPDesync
			}
			for i := range nonNull {
				vals[i] = pv
			}
			lastRID = s.anchors[colIdx].bytesID
			if lastRID >= 0 {
				lastHash = s.slots[lastRID].hash
				hasLastHash = true
			}

		case vbpEncBytesRingConst:
			if s == nil {
				return pos, ErrVBPDesync
			}
			rid, rn := binary.Uvarint(body[pos:])
			if rn <= 0 || rid >= vbpRingCap {
				return pos, ErrVBPCorrupt
			}
			pos += rn
			val, ok := vbpSimRingGet(s, uint32(rid), *simLoaded, resetPending, sc)
			if !ok {
				return pos, ErrVBPDesync
			}
			for i := range nonNull {
				vals[i] = val
			}
			lastRID = int32(rid)
			if (!*simLoaded || !sc.simSlots[rid].fromNew) && !resetPending && s.slots[rid].live {
				lastHash = s.slots[rid].hash
				hasLastHash = true
			}

		case vbpEncBytesRingPalette:
			if s == nil {
				return pos, ErrVBPDesync
			}
			pc, pn := binary.Uvarint(body[pos:])
			if pn <= 0 || pc == 0 || pc > vbpMaxPalette {
				return pos, ErrVBPCorrupt
			}
			pos += pn
			for i := range int(pc) {
				rid, rn := binary.Uvarint(body[pos:])
				if rn <= 0 || rid >= vbpRingCap {
					return pos, ErrVBPCorrupt
				}
				pos += rn
				sc.palRingIDs[i] = uint32(rid)
			}
			if pos >= len(body) {
				return pos, ErrVBPCorrupt
			}
			bw := body[pos]
			pos++
			need, ok := vbpPackedBytes(nonNull, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBPCorrupt
			}
			codes := sc.dictCodes[:0]
			if cap(codes) < nonNull {
				codes = make([]uint64, nonNull)
			} else {
				codes = codes[:nonNull]
			}
			vbpUnpackU64(codes, body[pos:pos+need], bw)
			sc.dictCodes = codes
			pos += need
			for i, c := range codes {
				if c >= pc {
					return pos, ErrVBPCorrupt
				}
				v, ok := vbpSimRingGet(s, sc.palRingIDs[c], *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBPDesync
				}
				vals[i] = v
			}
			lastRID = int32(sc.palRingIDs[codes[nonNull-1]])
			if (!*simLoaded || !sc.simSlots[lastRID].fromNew) && !resetPending && s.slots[lastRID].live {
				lastHash = s.slots[lastRID].hash
				hasLastHash = true
			}

		case vbpEncBytesRingMix:
			if s == nil {
				return pos, ErrVBPDesync
			}
			needBM := vbpNullBitmapBytes(nonNull)
			if needBM > len(body)-pos {
				return pos, ErrVBPCorrupt
			}
			bm := body[pos : pos+needBM]
			missCount, err := vbpValidateNullBitmap(bm, nonNull)
			if err != nil {
				return pos, err
			}
			pos += needBM
			vbpSimEnsureLoaded(s, resetPending, simLoaded, sc)

			missPos := pos
			for range missCount {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > vbpMaxDictVal || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn + int(sz)
			}
			hitCount := nonNull - missCount
			if pos >= len(body) {
				return pos, ErrVBPCorrupt
			}
			hitBW := body[pos]
			pos++
			needHits, ok := vbpPackedBytes(hitCount, hitBW)
			if !ok || needHits > len(body)-pos {
				return pos, ErrVBPCorrupt
			}
			var codes []uint64
			if hitCount > 0 {
				codes = sc.dictCodes[:0]
				if cap(codes) < hitCount {
					codes = make([]uint64, hitCount)
				} else {
					codes = codes[:hitCount]
				}
				vbpUnpackU64(codes, body[pos:pos+needHits], hitBW)
				sc.dictCodes = codes
				pos += needHits
			}
			hk := 0
			for i := range nonNull {
				if (bm[i>>3]>>(uint(i)&7))&1 != 0 {
					sz, sn := binary.Uvarint(body[missPos:])
					missPos += sn
					raw := body[missPos : missPos+int(sz)]
					missPos += int(sz)
					if sz == 0 {
						vals[i] = body[missPos:missPos]
						continue
					}
					mOff := uint32(len(sc.missArena))
					sc.missArena = append(sc.missArena, raw...)
					missIdx := int32(len(sc.pendingMiss))
					sc.pendingMiss = append(sc.pendingMiss, vbpPendingMiss{off: mOff, len: uint32(sz)})
					vbpSimRingInsert(sc, missIdx, uint32(sz))
					vals[i] = sc.missArena[mOff : mOff+uint32(sz)]
					continue
				}
				rid := uint32(codes[hk])
				hk++
				v, ok := vbpSimRingGet(s, rid, *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBPDesync
				}
				vOff := uint32(len(sc.valArena))
				sc.valArena = append(sc.valArena, v...)
				vals[i] = sc.valArena[vOff : vOff+uint32(len(v))]
			}

		case vbpEncBytesConst:
			sz, sn := binary.Uvarint(body[pos:])
			if sn <= 0 || sz > uint64(len(body)-pos-sn) {
				return pos, ErrVBPCorrupt
			}
			pos += sn
			val := body[pos : pos+int(sz)]
			pos += int(sz)
			for i := range nonNull {
				vals[i] = val
			}

		case vbpEncBytesDict:
			dc, dn := binary.Uvarint(body[pos:])
			if dn <= 0 || dc == 0 || dc > vbpMaxDictEntries {
				return pos, ErrVBPCorrupt
			}
			pos += dn
			dStart := len(sc.dictEntries)
			sc.dictEntries = slices.Grow(sc.dictEntries, int(dc))[:dStart+int(dc)]
			dict := sc.dictEntries[dStart : dStart+int(dc)]
			for i := range int(dc) {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				dict[i] = body[pos : pos+int(sz)]
				pos += int(sz)
			}
			if pos >= len(body) {
				return pos, ErrVBPCorrupt
			}
			bw := body[pos]
			pos++
			need, ok := vbpPackedBytes(nonNull, bw)
			if !ok || need > len(body)-pos {
				return pos, ErrVBPCorrupt
			}
			codes := sc.dictCodes[:0]
			if cap(codes) < nonNull {
				codes = make([]uint64, nonNull)
			} else {
				codes = codes[:nonNull]
			}
			vbpUnpackU64(codes, body[pos:pos+need], bw)
			sc.dictCodes = codes
			pos += need
			for i, c := range codes {
				if c >= dc {
					return pos, ErrVBPCorrupt
				}
				vals[i] = dict[c]
			}

		case vbpEncBytesRLE:
			runs, rn := binary.Uvarint(body[pos:])
			if rn <= 0 || runs == 0 || runs > uint64(nonNull) {
				return pos, ErrVBPCorrupt
			}
			pos += rn
			at := 0
			for range int(runs) {
				rlm1, rln := binary.Uvarint(body[pos:])
				if rln <= 0 || rlm1 >= uint64(nonNull-at) {
					return pos, ErrVBPCorrupt
				}
				pos += rln
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				val := body[pos : pos+int(sz)]
				pos += int(sz)
				end := at + int(rlm1) + 1
				for i := at; i < end; i++ {
					vals[i] = val
				}
				at = end
			}
			if at != nonNull {
				return pos, ErrVBPCorrupt
			}

		case vbpEncBytesRaw:
			for i := range nonNull {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				vals[i] = body[pos : pos+int(sz)]
				pos += int(sz)
			}

		default:
			return pos, ErrVBPCorrupt
		}

		if s != nil {
			sc.pendingAnch = append(sc.pendingAnch, vbpPendingAnchor{
				col:          colIdx,
				kind:         VBPColBytes,
				missEnd:      len(sc.pendingMiss),
				hasBytes:     true,
				hasBytesHash: hasLastHash,
				bytesHash:    lastHash,
				bytesVal:     vals[nonNull-1],
				bytesID:      lastRID,
			})
		}
		if nulls == nil {
			col.Bytes = vals
			return pos, nil
		}
		oStart := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, total)[:oStart+total]
		out := sc.bytePool[oStart : oStart+total]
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
		return pos, ErrVBPCorrupt
	}
}
