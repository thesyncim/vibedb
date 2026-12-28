package codec

import (
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// TreeMagic identifies a unified CTR1 MDL columnar tree frame.
	TreeMagic = "CTR1"
	// TreeVersion is the canonical CTR1 format version.
	TreeVersion uint8 = 1

	ctrHdrLen = 24

	treeMaxDictInt = 4096
	treeMaxDictStr = 8192
)

// ErrTreeCorrupt reports any magic, version, CRC32C, or bounds violation.
var ErrTreeCorrupt = errors.New("codec: corrupt CTR1 tree frame")

// TreeColKind identifies a logical column type inside a TreeFrame.
type TreeColKind uint8

const (
	TreeInt64 TreeColKind = iota
	TreeFloat64
	TreeBytes
)

// TreeStrategy identifies the MDL-selected encoding for one column.
type TreeStrategy uint8

const (
	StratRaw TreeStrategy = iota
	StratRANS
	StratFOR
	StratFORRANS
	StratDeltaFORRANS
	StratDictRANS
	StratDiffPred
	StratRatioPred
	StratSumPred
	StratScaledInt
	StratHexPack
	StratShredRANS
	StratCondRANS
	StratDotQuad
	StratAFM1
)

// TreeColumn describes one input column passed to EncodeTreeInto.
type TreeColumn struct {
	Kind   TreeColKind
	Ints   []int64
	Floats []float64
	Bytes  [][]byte
}

// TreeColStats summarizes the MDL choice and size for one encoded column.
type TreeColStats struct {
	Index    int
	Kind     TreeColKind
	Strategy TreeStrategy
	RawBytes int
	EncBytes int
}

// TreeStats summarizes the encoded CTR1 frame.
type TreeStats struct {
	RowCount int
	RawBytes int
	EncBytes int
	Cols     []TreeColStats
}

type treeColMeta struct {
	kind       TreeColKind
	strategy   TreeStrategy
	parent0    uint16
	parent1    uint16
	payloadOff uint32
	payloadLen uint32
}

// TreeFrame is an immutable, validated read view over a CTR1 frame.
// Safe for concurrent read-only use.
type TreeFrame struct {
	body     []byte
	rowCount uint32
	cols     []treeColMeta
}

// TreeDecodeScratch holds caller-owned reusable buffers for 0 B/op, 0 allocs/op
// warm column decoding.
type TreeDecodeScratch struct {
	rans           storeio.RANSScratch
	alp            ALPDecodeScratch
	tmp            []byte
	p0Ints         []int64
	p1Ints         []int64
	parentDepth    int
	parentPoolFlat []int64
	pArena         []byte
	pOffs          []uint32
	pLens          []uint32
	codes          []uint32
	dictRaw        []byte
	hexFrame       HexPackFrame
	hexTmp         []byte
	oct            [4][]int64
	condModel      CondModel
	condCol        CondColumn
	condRaw        []byte
	condKeyIdx     bytemap.Table[uint32]
	shred          ShredFrame
	rowBuf         []byte
}

// RowCount returns the number of rows in the CTR1 frame.
func (f *TreeFrame) RowCount() int { return int(f.rowCount) }

// ColCount returns the number of columns in the CTR1 frame.
func (f *TreeFrame) ColCount() int { return len(f.cols) }

// Strategy returns the MDL-selected strategy for column colIdx.
func (f *TreeFrame) Strategy(colIdx int) TreeStrategy { return f.cols[colIdx].strategy }

// TreeEncodeScratch holds caller-owned reusable buffers for 0 B/op, 0 allocs/op
// warm CTR1 frame encoding. Not safe for concurrent use on the same instance.
type TreeEncodeScratch struct {
	rans  storeio.RANSScratch
	shred ShredEncodeScratch

	body             []byte
	statCols         []TreeColStats
	prevStrCodesFlat []uint32
	prevStrCards     []uint32

	bestBuf []byte
	rawBuf  []byte
	ransBuf []byte

	deltas     []int64
	res        []int64
	ratioPay   []byte
	forRaw     []byte
	forDeltas  []uint64
	forBuf     []byte
	forComp    []byte
	forOut     [9]byte
	intDict    intDictionary
	intDictArr []int64
	intCodes   []uint16
	intHdr     []byte
	intCodeB   []byte
	intComp    []byte

	fltBits   []int64
	fltScaled []int64
	fltPay    []byte
	alpBuf    []byte

	bytesDictIdx   bytemap.Table[uint32]
	bytesDictArena []byte
	bytesDictOffs  []uint32
	bytesDictRaw   []byte
	bytesDictCmp   []byte
	bytesCodeB     []byte
	bytesCodeCmp   []byte
	bytesOut       []byte
	hexBuf         []byte
	shredBuf       []byte
	shredComp      []byte
	oct            [4][]int64
	dotOut         []byte
	condPack       []byte
	condComp       []byte
	condModelBuf   []byte
	condColBuf     []byte
	condModel      CondModel
	condCols       [2][]uint32
	condCards      [2]uint32
}

// EncodeTreeInto encodes cols into a CRC32C-protected CTR1 frame appended to
// dst[:0]. Every column independently runs an MDL race over raw, VRA1, FOR,
// Delta, Dict, HexPack (HXP1), Grammar Shredding (GSH1+VRA1), Cond (CNCD+VRA1),
// ScaledInt, and lossless inter-column predictors (Diff, Ratio, Sum).
func EncodeTreeInto(dst []byte, cols []TreeColumn) ([]byte, TreeStats, error) {
	return EncodeTreeWithScratchInto(dst, cols, nil)
}

// EncodeTreeWithScratchInto encodes cols into a CRC32C-protected CTR1 frame
// appended to dst[:0] while reusing caller-owned scratch buffers to eliminate
// warm heap allocations.
func EncodeTreeWithScratchInto(dst []byte, cols []TreeColumn, sc *TreeEncodeScratch) ([]byte, TreeStats, error) {
	nCols := len(cols)
	if nCols == 0 {
		out := growBytes(dst, ctrHdrLen+frameCRCLen)
		writeTreeHdr(out, 0, 0, 0)
		return out, TreeStats{}, nil
	}
	nRows := colLen(cols[0])
	for i := 1; i < nCols; i++ {
		if colLen(cols[i]) != nRows {
			return dst[:0], TreeStats{}, ErrTreeCorrupt
		}
	}
	if sc == nil {
		sc = &TreeEncodeScratch{}
	}
	if cap(sc.statCols) < nCols {
		sc.statCols = make([]TreeColStats, nCols)
	} else {
		sc.statCols = sc.statCols[:nCols]
	}
	if cap(sc.prevStrCards) < nCols {
		sc.prevStrCards = make([]uint32, nCols)
	} else {
		sc.prevStrCards = sc.prevStrCards[:nCols]
		clear(sc.prevStrCards)
	}
	flatNeed := nCols * nRows
	if cap(sc.prevStrCodesFlat) < flatNeed {
		sc.prevStrCodesFlat = make([]uint32, flatNeed)
	} else {
		sc.prevStrCodesFlat = sc.prevStrCodesFlat[:flatNeed]
	}

	stats := TreeStats{RowCount: nRows, Cols: sc.statCols}

	// Reserve metadata table (12 bytes per column).
	metaLen := nCols * 12
	body := growBytes(sc.body, metaLen)

	for ci, col := range cols {
		var strat TreeStrategy
		var p0, p1 uint16
		var payload []byte
		var rawBytes int

		switch col.Kind {
		case TreeInt64:
			rawBytes = nRows * 8
			strat, p0, p1, payload = sc.encodeBestInt64(col.Ints, cols[:ci])
		case TreeFloat64:
			rawBytes = nRows * 8
			strat, payload = sc.encodeBestFloat64(col.Floats)
		case TreeBytes:
			for _, s := range col.Bytes {
				rawBytes += len(s)
			}
			var card uint32
			strat, p0, payload, card = sc.encodeBestBytes(col.Bytes, ci, nRows, sc.prevStrCards[:ci])
			sc.prevStrCards[ci] = card
		default:
			sc.body = body
			return dst[:0], TreeStats{}, ErrTreeCorrupt
		}
		// Write the directory in place. OpenTree reconstructs payload offsets
		// from lengths, so only ten of the twelve bytes carry metadata.
		p := ci * 12
		body[p], body[p+1] = uint8(col.Kind), uint8(strat)
		binary.LittleEndian.PutUint16(body[p+2:], p0)
		binary.LittleEndian.PutUint16(body[p+4:], p1)
		binary.LittleEndian.PutUint32(body[p+6:], uint32(len(payload)))
		body = append(body, payload...)
		stats.RawBytes += rawBytes
		stats.Cols[ci] = TreeColStats{Index: ci, Kind: col.Kind, Strategy: strat, RawBytes: rawBytes, EncBytes: len(payload)}
	}
	sc.body = body

	out := growBytes(dst, ctrHdrLen+len(body)+frameCRCLen)
	copy(out[ctrHdrLen:], body)
	writeTreeHdr(out, uint32(nRows), uint32(nCols), uint32(len(body)))
	stats.EncBytes = len(out)
	return out, stats, nil
}

func colLen(c TreeColumn) int {
	switch c.Kind {
	case TreeInt64:
		return len(c.Ints)
	case TreeFloat64:
		return len(c.Floats)
	default:
		return len(c.Bytes)
	}
}

func writeTreeHdr(out []byte, rows, cols, bodyLen uint32) {
	copy(out[0:4], TreeMagic)
	out[4], out[5], out[6], out[7] = TreeVersion, 0, 0, 0
	binary.LittleEndian.PutUint32(out[8:12], rows)
	binary.LittleEndian.PutUint32(out[12:16], cols)
	binary.LittleEndian.PutUint32(out[16:20], bodyLen)
	putFrameCRCs(out, ctrHdrLen)
}

// OpenTree strictly validates a CTR1 frame (magic, version, header/body CRC32C,
// column bounds) and returns an immutable read view.
func OpenTree(data []byte) (*TreeFrame, error) {
	f := &TreeFrame{}
	if err := f.Open(data); err != nil {
		return nil, err
	}
	return f, nil
}

// Open strictly validates a CTR1 frame and populates dst, reusing
// dst.cols for 0 B/op, 0 allocs/op warm opens.
func (dst *TreeFrame) Open(data []byte) error {
	if dst == nil || !validFrameHeader(data, TreeMagic, TreeVersion, ctrHdrLen) || data[5] != 0 || data[6] != 0 || data[7] != 0 {
		return ErrTreeCorrupt
	}
	rows := binary.LittleEndian.Uint32(data[8:12])
	nCols := binary.LittleEndian.Uint32(data[12:16])
	bodyLen := binary.LittleEndian.Uint32(data[16:20])
	body, ok := checkedFrameBody(data, ctrHdrLen, bodyLen)
	if !ok {
		return ErrTreeCorrupt
	}
	metaBytes := uint64(nCols) * 12
	if metaBytes > uint64(len(body)) {
		return ErrTreeCorrupt
	}
	if cap(dst.cols) < int(nCols) {
		dst.cols = make([]treeColMeta, nCols)
	} else {
		dst.cols = dst.cols[:nCols]
	}
	off := uint32(metaBytes)
	for i := range int(nCols) {
		p := i * 12
		pl := binary.LittleEndian.Uint32(body[p+6:])
		if uint64(off)+uint64(pl) > uint64(len(body)) {
			return ErrTreeCorrupt
		}
		dst.cols[i] = treeColMeta{
			kind:       TreeColKind(body[p]),
			strategy:   TreeStrategy(body[p+1]),
			parent0:    binary.LittleEndian.Uint16(body[p+2:]),
			parent1:    binary.LittleEndian.Uint16(body[p+4:]),
			payloadOff: off,
			payloadLen: pl,
		}
		off += pl
	}
	if off != uint32(len(body)) {
		return ErrTreeCorrupt
	}
	dst.body = body
	dst.rowCount = rows
	return nil
}
