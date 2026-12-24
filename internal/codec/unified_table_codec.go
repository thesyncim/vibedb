package codec

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
)

// UnifiedTableMagic identifies a UCT1 MDL-racing columnar table container.
//
// Frame layout (dual Castagnoli CRC32C, fail-closed):
//
//	[0..3]                 magic "UCT1"
//	[4]                    version = 1
//	[5]                    backend (UnifiedBackendRaw / CTR1 / XCR1)
//	[6..7]                 flags = 0 (any non-zero bit rejected fail-closed)
//	[8..11]                rows (uint32 LE)
//	[12..15]               bodyLen (uint32 LE)
//	[16..19]               headerCRC = crc32c([0..16])
//	[20..20+bodyLen)       backend payload (Raw / CTR1 frame / XCR1 frame)
//	[20+bodyLen..+4)       bodyCRC = crc32c([20..20+bodyLen])
//
// EncodeUnifiedTableInto races eligible backends (CTR1 for null-free tables
// including Float64, XCR1 for Int64/Bytes tables including nullable columns,
// and Raw fallback) and emits the strictly smallest frame.
const (
	UnifiedTableMagic   = "UCT1"
	UnifiedTableVersion = uint8(1)

	uctHeaderLen  = 20
	uctTrailerLen = 4
	uctMinFrame   = uctHeaderLen + uctTrailerLen
)

// UnifiedBackend identifies which backend encoded a UCT1 body.
type UnifiedBackend uint8

const (
	// UnifiedBackendRaw stores uncompressed columns verbatim (fallback).
	UnifiedBackendRaw UnifiedBackend = 0
	// UnifiedBackendCTR1 stores a complete CRC32C-protected CTR1 frame.
	UnifiedBackendCTR1 UnifiedBackend = 1
	// UnifiedBackendXCR1 stores a complete CRC32C-protected XCR1 frame.
	UnifiedBackendXCR1 UnifiedBackend = 2
)

// UnifiedColKind identifies the logical column type inside a UCT1 frame.
type UnifiedColKind uint8

const (
	UnifiedInt64   UnifiedColKind = 1
	UnifiedFloat64 UnifiedColKind = 2
	UnifiedBytes   UnifiedColKind = 3
)

var (
	// ErrUnifiedTableCorrupt indicates a malformed, truncated, unknown-backend,
	// or CRC32C-mismatched UCT1 frame.
	ErrUnifiedTableCorrupt = errors.New("codec: corrupt UCT1 unified table frame")
	// ErrUnifiedTableInput indicates invalid encoder dimensions or column specs.
	ErrUnifiedTableInput = errors.New("codec: invalid UCT1 unified table input")

	uctCRCTable = crc32c.Table
)

// UnifiedColumn describes one dense or nullable column passed to EncodeUnifiedTableInto.
// Nulls, when non-empty, is an LSB-first 1-bit bitmap of length (rows+7)/8
// where bit 1 indicates SQL NULL.
type UnifiedColumn struct {
	Kind   UnifiedColKind
	Ints   []int64
	Floats []float64
	Bytes  [][]byte
	Nulls  []byte
}

// UnifiedTableStats reports the winning backend and sizes for an encoded UCT1 frame.
type UnifiedTableStats struct {
	Backend   UnifiedBackend
	Rows      int
	RawBytes  int
	CTR1Bytes int // 0 if ineligible
	XCR1Bytes int // 0 if ineligible
	EncBytes  int
}

// UnifiedDecoded holds caller-owned reusable column slices populated by
// DecodeUnifiedTableInto with 0 B/op, 0 allocs/op once warmed.
type UnifiedDecoded struct {
	Backend   UnifiedBackend
	Rows      int
	Cols      int
	Kinds     []UnifiedColKind
	IntsData  [][]int64
	FltData   [][]float64
	BytesData [][][]byte
	Arenas    [][]byte
	NullsData [][]byte
	HasNulls  []bool
	xcrOut    XCR1Decoded
}

// UnifiedTableScratch holds caller-owned reusable scratch state for encoding
// and zero-allocation warm decoding of UCT1 frames.
type UnifiedTableScratch struct {
	treeFrame  TreeFrame
	treeCols   []TreeColumn
	treeEncode TreeEncodeScratch
	treeDecode TreeDecodeScratch
	xcrCols    []XCR1Column
	xcrScratch XCR1Scratch
	ctrBuf     []byte
	xcrBuf     []byte
	rawBuf     []byte
}

func unifiedColLen(c *UnifiedColumn) int {
	switch c.Kind {
	case UnifiedInt64:
		return len(c.Ints)
	case UnifiedFloat64:
		return len(c.Floats)
	case UnifiedBytes:
		return len(c.Bytes)
	default:
		return -1
	}
}

// EncodeUnifiedTableInto races CTR1, XCR1, and Raw over cols, writing the
// strictly smallest valid UCT1 frame appended to dst[:0].
func EncodeUnifiedTableInto(dst []byte, cols []UnifiedColumn, sc *UnifiedTableScratch) ([]byte, UnifiedTableStats, error) {
	nCols := len(cols)
	if nCols == 0 || nCols > xcrMaxCols {
		return dst[:0], UnifiedTableStats{}, ErrUnifiedTableInput
	}
	rows := unifiedColLen(&cols[0])
	if rows < 0 || uint64(rows) > math.MaxUint32 {
		return dst[:0], UnifiedTableStats{}, ErrUnifiedTableInput
	}
	nullBytes := (rows + 7) >> 3
	hasNulls := false
	hasFloats := false
	for i := range nCols {
		c := &cols[i]
		if unifiedColLen(c) != rows {
			return dst[:0], UnifiedTableStats{}, ErrUnifiedTableInput
		}
		if c.Kind == UnifiedFloat64 {
			hasFloats = true
		}
		if len(c.Nulls) != 0 {
			if len(c.Nulls) != nullBytes {
				return dst[:0], UnifiedTableStats{}, ErrUnifiedTableInput
			}
			hasNulls = true
		}
	}
	if sc == nil {
		sc = &UnifiedTableScratch{}
	}

	// Build raw baseline (always eligible).
	rawBody, err := encodeUnifiedRawBody(sc.rawBuf[:0], cols, rows, nullBytes)
	if err != nil {
		return dst[:0], UnifiedTableStats{}, err
	}
	sc.rawBuf = rawBody

	bestBackend := UnifiedBackendRaw
	bestBody := rawBody
	st := UnifiedTableStats{
		Rows:     rows,
		RawBytes: len(rawBody),
	}

	// Candidate 1: CTR1 (eligible when no column has nulls).
	if !hasNulls {
		if cap(sc.treeCols) < nCols {
			sc.treeCols = make([]TreeColumn, nCols)
		} else {
			sc.treeCols = sc.treeCols[:nCols]
		}
		for i := range nCols {
			switch cols[i].Kind {
			case UnifiedInt64:
				sc.treeCols[i] = TreeColumn{Kind: TreeInt64, Ints: cols[i].Ints}
			case UnifiedFloat64:
				sc.treeCols[i] = TreeColumn{Kind: TreeFloat64, Floats: cols[i].Floats}
			case UnifiedBytes:
				sc.treeCols[i] = TreeColumn{Kind: TreeBytes, Bytes: cols[i].Bytes}
			}
		}
		ctrFrame, _, cErr := EncodeTreeWithScratchInto(sc.ctrBuf[:0], sc.treeCols, &sc.treeEncode)
		if cErr == nil {
			sc.ctrBuf = ctrFrame
			st.CTR1Bytes = len(ctrFrame)
			if len(ctrFrame) < len(bestBody) {
				bestBackend = UnifiedBackendCTR1
				bestBody = ctrFrame
			}
		}
	}

	// Candidate 2: XCR1 (eligible when no column is Float64).
	if !hasFloats {
		if cap(sc.xcrCols) < nCols {
			sc.xcrCols = make([]XCR1Column, nCols)
		} else {
			sc.xcrCols = sc.xcrCols[:nCols]
		}
		for i := range nCols {
			switch cols[i].Kind {
			case UnifiedInt64:
				sc.xcrCols[i] = XCR1Column{Kind: XCR1Int64, Ints: cols[i].Ints, Nulls: cols[i].Nulls}
			case UnifiedBytes:
				sc.xcrCols[i] = XCR1Column{Kind: XCR1Bytes, Bytes: cols[i].Bytes, Nulls: cols[i].Nulls}
			}
		}
		xcrFrame, xErr := EncodeXCR1Into(sc.xcrBuf[:0], sc.xcrCols, &sc.xcrScratch)
		if xErr == nil {
			sc.xcrBuf = xcrFrame
			st.XCR1Bytes = len(xcrFrame)
			if len(xcrFrame) < len(bestBody) {
				bestBackend = UnifiedBackendXCR1
				bestBody = xcrFrame
			}
		}
	}

	if uint64(len(bestBody)) > math.MaxUint32 {
		return dst[:0], UnifiedTableStats{}, ErrUnifiedTableInput
	}
	total := uctHeaderLen + len(bestBody) + uctTrailerLen
	out := growBytes(dst, total)
	copy(out[0:4], UnifiedTableMagic)
	out[4] = UnifiedTableVersion
	out[5] = byte(bestBackend)
	out[6], out[7] = 0, 0
	binary.LittleEndian.PutUint32(out[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(out[12:16], uint32(len(bestBody)))
	binary.LittleEndian.PutUint32(out[16:20], crc32.Checksum(out[0:16], uctCRCTable))
	copy(out[uctHeaderLen:uctHeaderLen+len(bestBody)], bestBody)
	binary.LittleEndian.PutUint32(out[uctHeaderLen+len(bestBody):], crc32.Checksum(bestBody, uctCRCTable))

	st.Backend = bestBackend
	st.EncBytes = total
	return out, st, nil
}

func encodeUnifiedRawBody(dst []byte, cols []UnifiedColumn, rows, nullBytes int) ([]byte, error) {
	dst = binary.LittleEndian.AppendUint16(dst[:0], uint16(len(cols)))
	for i := range cols {
		c := &cols[i]
		var hasN uint8
		if len(c.Nulls) != 0 {
			hasN = 1
		}
		dst = append(dst, byte(c.Kind), hasN)
		if hasN != 0 {
			dst = append(dst, c.Nulls...)
		}
		switch c.Kind {
		case UnifiedInt64:
			for _, v := range c.Ints {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
			}
		case UnifiedFloat64:
			for _, v := range c.Floats {
				dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
			}
		case UnifiedBytes:
			offStart := len(dst)
			dst = growBytesLen(dst, (rows+1)*4)
			var cur uint32
			for r, b := range c.Bytes {
				binary.LittleEndian.PutUint32(dst[offStart+r*4:], cur)
				if uint64(cur)+uint64(len(b)) > math.MaxUint32 {
					return dst[:0], ErrUnifiedTableInput
				}
				cur += uint32(len(b))
			}
			binary.LittleEndian.PutUint32(dst[offStart+rows*4:], cur)
			for _, b := range c.Bytes {
				dst = append(dst, b...)
			}
		default:
			return dst[:0], ErrUnifiedTableInput
		}
	}
	return dst, nil
}

func growBytesLen(dst []byte, add int) []byte {
	need := len(dst) + add
	if cap(dst) < need {
		nd := make([]byte, need, max(cap(dst)*2, need))
		copy(nd, dst)
		return nd
	}
	return dst[:need]
}

// DecodeUnifiedTableInto validates a UCT1 frame (magic, version, flags, bounds,
// dual Castagnoli CRC32C, and backend frame integrity) and decodes all columns
// into caller-owned dst with 0 B/op, 0 allocs/op once dst and sc are warmed.
func DecodeUnifiedTableInto(dst *UnifiedDecoded, frame []byte, sc *UnifiedTableScratch) error {
	if dst == nil || len(frame) < uctMinFrame {
		return ErrUnifiedTableCorrupt
	}
	if string(frame[0:4]) != UnifiedTableMagic || frame[4] != UnifiedTableVersion {
		return ErrUnifiedTableCorrupt
	}
	if frame[6] != 0 || frame[7] != 0 {
		return ErrUnifiedTableCorrupt
	}
	if crc32.Checksum(frame[0:16], uctCRCTable) != binary.LittleEndian.Uint32(frame[16:20]) {
		return ErrUnifiedTableCorrupt
	}
	backend := UnifiedBackend(frame[5])
	rowsU := binary.LittleEndian.Uint32(frame[8:12])
	bodyLenU := binary.LittleEndian.Uint32(frame[12:16])
	if uint64(uctHeaderLen)+uint64(bodyLenU)+uint64(uctTrailerLen) != uint64(len(frame)) {
		return ErrUnifiedTableCorrupt
	}
	bodyLen := int(bodyLenU)
	body := frame[uctHeaderLen : uctHeaderLen+bodyLen]
	if crc32.Checksum(body, uctCRCTable) != binary.LittleEndian.Uint32(frame[uctHeaderLen+bodyLen:]) {
		return ErrUnifiedTableCorrupt
	}
	if sc == nil {
		sc = &UnifiedTableScratch{}
	}
	rows := int(rowsU)

	switch backend {
	case UnifiedBackendCTR1:
		if err := OpenTreeInto(&sc.treeFrame, body); err != nil {
			return err
		}
		if sc.treeFrame.RowCount() != rows {
			return ErrUnifiedTableCorrupt
		}
		nCols := sc.treeFrame.ColCount()
		prepareUnifiedDecoded(dst, backend, rows, nCols)
		for ci := range nCols {
			dst.HasNulls[ci] = false
			dst.NullsData[ci] = dst.NullsData[ci][:0]
			switch sc.treeFrame.cols[ci].kind {
			case TreeInt64:
				dst.Kinds[ci] = UnifiedInt64
				var err error
				dst.IntsData[ci], err = sc.treeFrame.DecodeColumnInt64Into(dst.IntsData[ci], ci, &sc.treeDecode)
				if err != nil {
					return err
				}
			case TreeFloat64:
				dst.Kinds[ci] = UnifiedFloat64
				var err error
				dst.FltData[ci], err = sc.treeFrame.DecodeColumnFloat64Into(dst.FltData[ci], ci, &sc.treeDecode)
				if err != nil {
					return err
				}
			case TreeBytes:
				dst.Kinds[ci] = UnifiedBytes
				var err error
				dst.BytesData[ci], dst.Arenas[ci], err = sc.treeFrame.DecodeColumnBytesInto(dst.BytesData[ci], dst.Arenas[ci], ci, &sc.treeDecode)
				if err != nil {
					return err
				}
			default:
				return ErrUnifiedTableCorrupt
			}
		}
		return nil

	case UnifiedBackendXCR1:
		if err := DecodeXCR1Into(&dst.xcrOut, body, &sc.xcrScratch); err != nil {
			return err
		}
		if dst.xcrOut.Rows != rows {
			return ErrUnifiedTableCorrupt
		}
		nCols := dst.xcrOut.Cols
		prepareUnifiedDecoded(dst, backend, rows, nCols)
		for ci := range nCols {
			dst.HasNulls[ci] = dst.xcrOut.HasNulls[ci]
			dst.NullsData[ci] = dst.xcrOut.NullsData[ci]
			switch dst.xcrOut.Kinds[ci] {
			case XCR1Int64:
				dst.Kinds[ci] = UnifiedInt64
				dst.IntsData[ci] = dst.xcrOut.IntsData[ci]
			case XCR1Bytes:
				dst.Kinds[ci] = UnifiedBytes
				dst.BytesData[ci] = dst.xcrOut.BytesData[ci]
			default:
				return ErrUnifiedTableCorrupt
			}
		}
		return nil

	case UnifiedBackendRaw:
		return decodeUnifiedRawBody(dst, body, rows)

	default:
		return ErrUnifiedTableCorrupt
	}
}

func decodeUnifiedRawBody(dst *UnifiedDecoded, body []byte, rows int) error {
	if len(body) < 2 {
		return ErrUnifiedTableCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(body[0:2]))
	if nCols == 0 || nCols > xcrMaxCols {
		return ErrUnifiedTableCorrupt
	}
	prepareUnifiedDecoded(dst, UnifiedBackendRaw, rows, nCols)
	nullBytes := (rows + 7) >> 3
	pos := 2
	for ci := range nCols {
		if pos+2 > len(body) {
			return ErrUnifiedTableCorrupt
		}
		kind := UnifiedColKind(body[pos])
		hasN := body[pos+1]
		pos += 2
		if hasN > 1 {
			return ErrUnifiedTableCorrupt
		}
		dst.Kinds[ci] = kind
		if hasN == 1 {
			if pos+nullBytes > len(body) {
				return ErrUnifiedTableCorrupt
			}
			dst.HasNulls[ci] = true
			dst.NullsData[ci] = body[pos : pos+nullBytes]
			pos += nullBytes
		} else {
			dst.HasNulls[ci] = false
			dst.NullsData[ci] = dst.NullsData[ci][:0]
		}
		switch kind {
		case UnifiedInt64:
			need := uint64(rows) * 8
			if uint64(pos)+need > uint64(len(body)) {
				return ErrUnifiedTableCorrupt
			}
			out := growInt64(dst.IntsData[ci], rows)
			for r := range rows {
				out[r] = int64(binary.LittleEndian.Uint64(body[pos+r*8:]))
			}
			dst.IntsData[ci] = out
			pos += int(need)
		case UnifiedFloat64:
			need := uint64(rows) * 8
			if uint64(pos)+need > uint64(len(body)) {
				return ErrUnifiedTableCorrupt
			}
			out := growFloat64(dst.FltData[ci], rows)
			for r := range rows {
				out[r] = math.Float64frombits(binary.LittleEndian.Uint64(body[pos+r*8:]))
			}
			dst.FltData[ci] = out
			pos += int(need)
		case UnifiedBytes:
			offBytes := uint64(rows+1) * 4
			if uint64(pos)+offBytes > uint64(len(body)) {
				return ErrUnifiedTableCorrupt
			}
			offs := body[pos : pos+int(offBytes)]
			pos += int(offBytes)
			prev := uint32(0)
			for r := range rows + 1 {
				v := binary.LittleEndian.Uint32(offs[r*4:])
				if (r == 0 && v != 0) || v < prev {
					return ErrUnifiedTableCorrupt
				}
				prev = v
			}
			if uint64(pos)+uint64(prev) > uint64(len(body)) {
				return ErrUnifiedTableCorrupt
			}
			data := body[pos : pos+int(prev)]
			pos += int(prev)
			out := dst.BytesData[ci]
			if cap(out) < rows {
				out = make([][]byte, rows)
			} else {
				out = out[:rows]
			}
			for r := range rows {
				s := binary.LittleEndian.Uint32(offs[r*4:])
				e := binary.LittleEndian.Uint32(offs[(r+1)*4:])
				out[r] = data[s:e]
			}
			dst.BytesData[ci] = out
		default:
			return ErrUnifiedTableCorrupt
		}
	}
	if pos != len(body) {
		return ErrUnifiedTableCorrupt
	}
	return nil
}

func prepareUnifiedDecoded(dst *UnifiedDecoded, backend UnifiedBackend, rows, nCols int) {
	dst.Backend = backend
	dst.Rows = rows
	dst.Cols = nCols
	if cap(dst.Kinds) < nCols {
		dst.Kinds = make([]UnifiedColKind, nCols)
		dst.IntsData = make([][]int64, nCols)
		dst.FltData = make([][]float64, nCols)
		dst.BytesData = make([][][]byte, nCols)
		dst.Arenas = make([][]byte, nCols)
		dst.NullsData = make([][]byte, nCols)
		dst.HasNulls = make([]bool, nCols)
		return
	}
	dst.Kinds = dst.Kinds[:nCols]
	dst.IntsData = dst.IntsData[:nCols]
	dst.FltData = dst.FltData[:nCols]
	dst.BytesData = dst.BytesData[:nCols]
	dst.Arenas = dst.Arenas[:nCols]
	dst.NullsData = dst.NullsData[:nCols]
	dst.HasNulls = dst.HasNulls[:nCols]
}
