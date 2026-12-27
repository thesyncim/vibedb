package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// XCR1 is a lossless, columnar Functional-Dependency Quotient + Conditional
// rANS codec.
//
// Frame layout (dual Castagnoli CRC32C, fail-closed):
//
//	[0..3]                 magic "XCR1"
//	[4]                    version = 1
//	[5]                    flags = 0 (non-zero rejected)
//	[6..9]                 rows (uint32 LE)
//	[10..11]               colCount (uint16 LE)
//	[12..15]               bodyLen (uint32 LE)
//	[16..19]               headerCRC = crc32c([0..16])
//	[20..20+bodyLen)       body (per-column encoded blocks)
//	[20+bodyLen..+4)       bodyCRC = crc32c([20..20+bodyLen])
//
// Each column independently races Raw, direct VRA1 rANS, FOR (int64),
// Dictionary (bytes/int64), Categorical FD Quotient (parent -> modal_Y[x] +
// sparse exception bitmap + exception codes), and Conditional Numeric Near-FD
// Residual (parent -> modal_Y[x] + VRA1 ZigZag residuals) under a strict MDL
// byte-size gate. Incompressible columns fall back directly to Raw (~1.00x).
const (
	XCR1Magic   = "XCR1"
	XCR1Version = uint8(1)

	xcrHeaderLen  = 20
	xcrTrailerLen = 4
	xcrMinFrame   = xcrHeaderLen + xcrTrailerLen

	xcrNoParent     uint16 = 0xFFFF
	xcrMaxDictCard         = 4096
	xcrMaxCols             = 1024
	xcrMaxFDParents        = 6
)

// XCR1Kind identifies the logical column element type.
type XCR1Kind uint8

const (
	// XCR1Bytes stores variable- or fixed-length byte slices.
	XCR1Bytes XCR1Kind = 1
	// XCR1Int64 stores signed 64-bit integers.
	XCR1Int64 XCR1Kind = 2
)

// XCR1Mode identifies the winning encoding strategy for one column.
type XCR1Mode uint8

const (
	// XCR1ModeRaw stores values verbatim (with fixed-length fast path for bytes).
	XCR1ModeRaw XCR1Mode = 0
	// XCR1ModeRANS stores values compressed directly with VRA1 8-way rANS.
	XCR1ModeRANS XCR1Mode = 1
	// XCR1ModeFOR stores int64 values as base + packed/VRA1 unsigned deltas.
	XCR1ModeFOR XCR1Mode = 2
	// XCR1ModeDict stores values via a compact dictionary + 1/2/4-byte codes.
	XCR1ModeDict XCR1Mode = 3
	// XCR1ModeFDCat stores exact/near-exact FD values as parent -> modal_Y[x] +
	// optional exception bitmap and exception codes.
	XCR1ModeFDCat XCR1Mode = 4
	// XCR1ModeFDIntResidual stores int64 near-FD values as parent -> modal_Y[x] +
	// VRA1-compressed ZigZag residuals.
	XCR1ModeFDIntResidual XCR1Mode = 5
)

const (
	xcrFlagHasNulls uint8 = 1 << 0
	xcrRawFixedLen  uint8 = 1 << 0
	xcrStreamRANS   uint8 = 1 << 0
	xcrFDHasExc     uint8 = 1 << 0
	xcrFDExcBMRANS  uint8 = 1 << 1
	xcrFDExcVRA1    uint8 = 1 << 2
	xcrFDModalRANS  uint8 = 1 << 3
)

var (
	// ErrXCR1Corrupt indicates a malformed, truncated, out-of-bounds, or
	// CRC-mismatched XCR1 frame.
	ErrXCR1Corrupt = errors.New("codec: corrupt XCR1 frame")
	// ErrXCR1Input indicates invalid encoder input dimensions or column specs.
	ErrXCR1Input = errors.New("codec: invalid XCR1 input")

	xcrCRCTable = crc32c.Table
)

// XCR1Column describes one column in an XCR1 batch.
// Nulls, when non-empty, is an LSB-first 1-bit null bitmap of length (rows+7)/8
// where bit 1 indicates SQL NULL.
type XCR1Column struct {
	Kind  XCR1Kind
	Bytes [][]byte
	Ints  []int64
	Nulls []byte
}

// XCR1Decoded holds caller-owned reusable output buffers populated by
// DecodeXCR1Into with zero heap allocations once warmed.
type XCR1Decoded struct {
	Rows      int
	Cols      int
	Kinds     []XCR1Kind
	Modes     []XCR1Mode
	Parents   []uint16
	BytesData [][][]byte
	ByteArena []byte
	IntsData  [][]int64
	NullsData [][]byte
	HasNulls  []bool
}

// XCR1ColumnMeta summarizes the decoded metadata for a single column.
type XCR1ColumnMeta struct {
	Kind       XCR1Kind
	Mode       XCR1Mode
	Parent     uint16
	HasNulls   bool
	NullsOff   int
	NullsLen   int
	PayloadOff int
	PayloadLen int
}

// XCR1Scratch holds caller-owned reusable state for zero-alloc encoding,
// decoding, and point reads. One XCR1Scratch serves one goroutine at a time.
type XCR1Scratch struct {
	rans storeio.RANSScratch

	byteDict bytemap.Table[uint32]
	intDict  intDictionary
	dictSlab bytemap.OrderedSlab
	intVals  []int64
	pairMap  intDictionary

	// Per-column state retained across calls for FD discovery.
	colDictOK []bool
	colCards  []uint32
	colCodes  [][]uint32
	colNulls  [][]byte

	// Encoding scratch buffers.
	rawBuf      []byte
	trialBuf    []byte
	bestBuf     []byte
	dictBuf     []byte
	codeBuf     []byte
	nullBuf     []byte
	excBM       []byte
	excRawBuf   []byte
	modalRawBuf []byte
	resBuf      []byte
	modalCodes  []uint32
	modalCounts []uint32
	modalInts   []int64

	// Decode / point-read scratch buffers.
	metas   []XCR1ColumnMeta
	decTmp  []byte
	decTmp2 []byte
	decTmp3 []byte
	ptDict  []uint32
	ptModal []uint32
	ptNull  []byte
	ptDec   XCR1Decoded
}

func (sc *XCR1Scratch) ensureCols(ncols int) {
	if cap(sc.colDictOK) < ncols {
		sc.colDictOK = make([]bool, ncols)
		sc.colCards = make([]uint32, ncols)
		sc.colCodes = make([][]uint32, ncols)
		sc.colNulls = make([][]byte, ncols)
	} else {
		sc.colDictOK = sc.colDictOK[:ncols]
		sc.colCards = sc.colCards[:ncols]
		sc.colCodes = sc.colCodes[:ncols]
		sc.colNulls = sc.colNulls[:ncols]
	}
	for i := range ncols {
		sc.colDictOK[i] = false
		sc.colCards[i] = 0
		sc.colCodes[i] = sc.colCodes[i][:0]
		sc.colNulls[i] = nil
	}
}

func codeWidthBytes(card uint32) int {
	if card <= 256 {
		return 1
	}
	if card <= 65536 {
		return 2
	}
	return 4
}

func packU32Width(dst []byte, vals []uint32, wb int) []byte {
	n := len(vals)
	out := growBytes(dst[:0], n*wb)
	switch wb {
	case 1:
		for i, v := range vals {
			out[i] = byte(v)
		}
	case 2:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
	default:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
	}
	return out
}

func unpackU32Width(dst []uint32, src []byte, n, wb int, maxVal uint32) ([]uint32, error) {
	if wb != 1 && wb != 2 && wb != 4 {
		return dst, ErrXCR1Corrupt
	}
	if uint64(n)*uint64(wb) != uint64(len(src)) {
		return dst, ErrXCR1Corrupt
	}
	out := growUint32(dst, n)
	switch wb {
	case 1:
		for i := range n {
			v := uint32(src[i])
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	case 2:
		for i := range n {
			v := uint32(binary.LittleEndian.Uint16(src[i*2:]))
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	default:
		for i := range n {
			v := binary.LittleEndian.Uint32(src[i*4:])
			if v >= maxVal {
				return out, ErrXCR1Corrupt
			}
			out[i] = v
		}
	}
	return out, nil
}

func isNullAt(nulls []byte, row int) bool {
	return len(nulls) > 0 && (nulls[row>>3]&(1<<uint(row&7))) != 0
}

func zigzagEncode64(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode64(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

// ParseXCR1Header validates magic, version, flags, exact frame length, dual
// Castagnoli CRC32C checksums, and populates metas with column offsets.
func ParseXCR1Header(frame []byte, metasDst []XCR1ColumnMeta) (rows, ncols int, metas []XCR1ColumnMeta, err error) {
	if len(frame) < xcrMinFrame {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	if frame[0] != XCR1Magic[0] || frame[1] != XCR1Magic[1] || frame[2] != XCR1Magic[2] || frame[3] != XCR1Magic[3] {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	if frame[4] != XCR1Version || frame[5] != 0 {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(frame[16:20])
	if crc32.Checksum(frame[0:16], xcrCRCTable) != wantHdrCRC {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	rowsU := binary.LittleEndian.Uint32(frame[6:10])
	ncolsU := binary.LittleEndian.Uint16(frame[10:12])
	bodyLen := binary.LittleEndian.Uint32(frame[12:16])
	if ncolsU == 0 || int(ncolsU) > xcrMaxCols {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	expectedTotal := uint64(xcrHeaderLen) + uint64(bodyLen) + uint64(xcrTrailerLen)
	if uint64(len(frame)) != expectedTotal {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}
	bodyEnd := xcrHeaderLen + int(bodyLen)
	wantBodyCRC := binary.LittleEndian.Uint32(frame[bodyEnd:])
	if crc32.Checksum(frame[xcrHeaderLen:bodyEnd], xcrCRCTable) != wantBodyCRC {
		return 0, 0, metasDst, ErrXCR1Corrupt
	}

	rows = int(rowsU)
	ncols = int(ncolsU)
	if cap(metasDst) < ncols {
		metas = make([]XCR1ColumnMeta, ncols)
	} else {
		metas = metasDst[:ncols]
	}

	pos := xcrHeaderLen
	for ci := range ncols {
		if pos+9 > bodyEnd {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		kind := XCR1Kind(frame[pos])
		mode := XCR1Mode(frame[pos+1])
		flags := frame[pos+2]
		parent := binary.LittleEndian.Uint16(frame[pos+3 : pos+5])
		payLen := binary.LittleEndian.Uint32(frame[pos+5 : pos+9])
		pos += 9

		if kind != XCR1Bytes && kind != XCR1Int64 {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if mode > XCR1ModeFDIntResidual || (flags&^xcrFlagHasNulls) != 0 {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if parent != xcrNoParent && int(parent) >= ci {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		if (mode == XCR1ModeFDCat || mode == XCR1ModeFDIntResidual) && parent == xcrNoParent {
			return 0, 0, metas, ErrXCR1Corrupt
		}

		m := XCR1ColumnMeta{
			Kind:     kind,
			Mode:     mode,
			Parent:   parent,
			HasNulls: (flags & xcrFlagHasNulls) != 0,
		}
		if m.HasNulls {
			if pos+4 > bodyEnd {
				return 0, 0, metas, ErrXCR1Corrupt
			}
			nl := binary.LittleEndian.Uint32(frame[pos : pos+4])
			pos += 4
			if uint64(nl) > uint64(bodyEnd-pos) {
				return 0, 0, metas, ErrXCR1Corrupt
			}
			m.NullsOff = pos
			m.NullsLen = int(nl)
			pos += int(nl)
		}
		if uint64(payLen) > uint64(bodyEnd-pos) {
			return 0, 0, metas, ErrXCR1Corrupt
		}
		m.PayloadOff = pos
		m.PayloadLen = int(payLen)
		pos += int(payLen)
		metas[ci] = m
	}
	if pos != bodyEnd {
		return 0, 0, metas, ErrXCR1Corrupt
	}
	return rows, ncols, metas, nil
}
