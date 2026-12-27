package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// TreeMagic identifies a unified CTR1 MDL columnar tree frame.
	TreeMagic = "CTR1"
	// TreeVersion is the canonical CTR1 format version.
	TreeVersion uint8 = 1

	ctrHdrLen = 24
	ctrCRCLen = 4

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
		out := growBytes(dst, ctrHdrLen+ctrCRCLen)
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
			strat, p0, p1, payload = encodeBestInt64(col.Ints, cols[:ci], sc)
		case TreeFloat64:
			rawBytes = nRows * 8
			strat, payload = encodeBestFloat64(col.Floats, sc)
		case TreeBytes:
			for _, s := range col.Bytes {
				rawBytes += len(s)
			}
			var card uint32
			strat, p0, payload, card = encodeBestBytes(col.Bytes, ci, nRows, sc.prevStrCards[:ci], sc)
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

	out := growBytes(dst, ctrHdrLen+len(body)+ctrCRCLen)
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
	binary.LittleEndian.PutUint32(out[20:24], crc32.Checksum(out[:20], shredCRCTable))
	binary.LittleEndian.PutUint32(out[ctrHdrLen+int(bodyLen):], crc32.Checksum(out[ctrHdrLen:ctrHdrLen+int(bodyLen)], shredCRCTable))
}

// OpenTree strictly validates a CTR1 frame (magic, version, header/body CRC32C,
// column bounds) and returns an immutable read view.
func OpenTree(data []byte) (*TreeFrame, error) {
	f := &TreeFrame{}
	if err := OpenTreeInto(f, data); err != nil {
		return nil, err
	}
	return f, nil
}

// OpenTreeInto strictly validates a CTR1 frame and populates dst, reusing
// dst.cols for 0 B/op, 0 allocs/op warm opens.
func OpenTreeInto(dst *TreeFrame, data []byte) error {
	if dst == nil || len(data) < ctrHdrLen+ctrCRCLen || string(data[:4]) != TreeMagic || data[4] != TreeVersion {
		return ErrTreeCorrupt
	}
	if data[5] != 0 || data[6] != 0 || data[7] != 0 {
		return ErrTreeCorrupt
	}
	if crc32.Checksum(data[:20], shredCRCTable) != binary.LittleEndian.Uint32(data[20:24]) {
		return ErrTreeCorrupt
	}
	rows := binary.LittleEndian.Uint32(data[8:12])
	nCols := binary.LittleEndian.Uint32(data[12:16])
	bodyLen := binary.LittleEndian.Uint32(data[16:20])
	if uint64(ctrHdrLen)+uint64(bodyLen)+uint64(ctrCRCLen) != uint64(len(data)) {
		return ErrTreeCorrupt
	}
	body := data[ctrHdrLen : ctrHdrLen+int(bodyLen)]
	if crc32.Checksum(body, shredCRCTable) != binary.LittleEndian.Uint32(data[ctrHdrLen+int(bodyLen):]) {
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

// DecodeColumnInt64Into decodes an Int64 column into dst[:0], achieving
// 0 B/op, 0 allocs/op warm when dst and sc are reused.
func (f *TreeFrame) DecodeColumnInt64Into(dst []int64, colIdx int, sc *TreeDecodeScratch) ([]int64, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeInt64 {
		return dst[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	m := f.cols[colIdx]
	pay := f.body[m.payloadOff : m.payloadOff+m.payloadLen]
	n := int(f.rowCount)
	out := growInt64(dst, n)
	switch m.strategy {
	case StratRaw:
		if len(pay) != n*8 {
			return out[:0], ErrTreeCorrupt
		}
		for i := range n {
			out[i] = int64(binary.LittleEndian.Uint64(pay[i*8:]))
		}
		return out, nil
	case StratRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay, n*8, &sc.rans)
		if err != nil || len(raw) != n*8 {
			return out[:0], ErrTreeCorrupt
		}
		sc.tmp = raw
		for i := range n {
			out[i] = int64(binary.LittleEndian.Uint64(raw[i*8:]))
		}
		return out, nil
	case StratFOR, StratFORRANS:
		if err := decodeFORInto(out, pay, n, sc); err != nil {
			return out[:0], err
		}
		return out, nil
	case StratDeltaFORRANS:
		if err := decodeFORInto(out, pay, n, sc); err != nil {
			return out[:0], err
		}
		for i := 1; i < n; i++ {
			out[i] += out[i-1]
		}
		return out, nil
	case StratDictRANS:
		if err := decodeInt64DictRANSInto(out, pay, n, sc); err != nil {
			return out[:0], err
		}
		return out, nil
	case StratDiffPred:
		px, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		if err := decodeFORInto(out, pay, n, sc); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += px[i]
		}
		return out, nil
	case StratRatioPred:
		if len(pay) < 24 {
			return out[:0], ErrTreeCorrupt
		}
		num := int64(binary.LittleEndian.Uint64(pay[0:8]))
		den := int64(binary.LittleEndian.Uint64(pay[8:16]))
		rnd := int64(binary.LittleEndian.Uint64(pay[16:24]))
		if den == 0 {
			return out[:0], ErrTreeCorrupt
		}
		px, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		if err := decodeFORInto(out, pay[24:], n, sc); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += (px[i]*num + rnd) / den
		}
		return out, nil
	case StratSumPred:
		pa, err := f.decodeParentInt64(int(m.parent0), n, sc)
		if err != nil {
			return out[:0], err
		}
		pb, err := f.DecodeColumnInt64Into(sc.p1Ints[:0], int(m.parent1), sc)
		if err != nil {
			return out[:0], err
		}
		sc.p1Ints = pb
		if err := decodeFORInto(out, pay, n, sc); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] += pa[i] + pb[i]
		}
		return out, nil
	}
	return out[:0], ErrTreeCorrupt
}

func (f *TreeFrame) decodeParentInt64(parentIdx, n int, sc *TreeDecodeScratch) ([]int64, error) {
	ps := f.cols[parentIdx].strategy
	if (ps >= StratDiffPred && ps <= StratSumPred) || sc.parentDepth > 0 {
		slot := sc.parentDepth
		sc.parentDepth++
		need := (slot + 1) * n
		if cap(sc.parentPoolFlat) < need {
			grown := make([]int64, need)
			copy(grown, sc.parentPoolFlat)
			sc.parentPoolFlat = grown
		} else if len(sc.parentPoolFlat) < need {
			sc.parentPoolFlat = sc.parentPoolFlat[:need]
		}
		buf := sc.parentPoolFlat[slot*n : need]
		res, err := f.DecodeColumnInt64Into(buf[:0], parentIdx, sc)
		sc.parentDepth--
		return res, err
	}
	px, err := f.DecodeColumnInt64Into(sc.p0Ints[:0], parentIdx, sc)
	if err != nil {
		return nil, err
	}
	sc.p0Ints = px
	return px, nil
}

func decodeFORInto(out []int64, pay []byte, n int, sc *TreeDecodeScratch) error {
	if len(pay) < 9 {
		return ErrTreeCorrupt
	}
	mn := binary.LittleEndian.Uint64(pay[0:8])
	wb := pay[8]
	rest := pay[9:]
	if wb == 0 {
		for i := range n {
			out[i] = int64(mn)
		}
		return nil
	}
	if wb&0x80 != 0 {
		bw := wb & 0x7f
		if bw > 64 || uint64(len(rest)) < packedByteLen(uint64(n), bw) {
			return ErrTreeCorrupt
		}
		for i := range n {
			out[i] = int64(mn + readPackedU64(rest, uint64(i), bw))
		}
		return nil
	}
	if wb > 8 {
		return ErrTreeCorrupt
	}
	raw := rest
	if len(raw) != n*int(wb) {
		var err error
		raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], rest, n*int(wb), &sc.rans)
		if err != nil || len(raw) != n*int(wb) {
			return ErrTreeCorrupt
		}
		sc.tmp = raw
	}
	for i := range n {
		var d uint64
		off := i * int(wb)
		for b := range int(wb) {
			d |= uint64(raw[off+b]) << (uint(b) * 8)
		}
		out[i] = int64(mn + d)
	}
	return nil
}

func decodeInt64DictRANSInto(out []int64, pay []byte, n int, sc *TreeDecodeScratch) error {
	if len(pay) < 2 {
		return ErrTreeCorrupt
	}
	dc := int(binary.LittleEndian.Uint16(pay[0:2]))
	hdrLen := 2 + dc*8
	if len(pay) < hdrLen || dc == 0 {
		return ErrTreeCorrupt
	}
	cw := 1
	if dc > 256 {
		cw = 2
	}
	cb, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay[hdrLen:], n*cw, &sc.rans)
	if err != nil || len(cb) != n*cw {
		return ErrTreeCorrupt
	}
	sc.tmp = cb
	for i := range n {
		var c int
		if cw == 1 {
			c = int(cb[i])
		} else {
			c = int(binary.LittleEndian.Uint16(cb[i*2:]))
		}
		if c >= dc {
			return ErrTreeCorrupt
		}
		out[i] = int64(binary.LittleEndian.Uint64(pay[2+c*8:]))
	}
	return nil
}

// DecodeColumnFloat64Into decodes a Float64 column bit-exact into dst[:0].
func (f *TreeFrame) DecodeColumnFloat64Into(dst []float64, colIdx int, sc *TreeDecodeScratch) ([]float64, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeFloat64 {
		return dst[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	m := f.cols[colIdx]
	pay := f.body[m.payloadOff : m.payloadOff+m.payloadLen]
	n := int(f.rowCount)
	out := growFloat64(dst, n)
	switch m.strategy {
	case StratRaw:
		if len(pay) != n*8 {
			return out[:0], ErrTreeCorrupt
		}
		for i := range n {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(pay[i*8:]))
		}
		return out, nil
	case StratRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay, n*8, &sc.rans)
		if err != nil || len(raw) != n*8 {
			return out[:0], ErrTreeCorrupt
		}
		sc.tmp = raw
		for i := range n {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(raw[i*8:]))
		}
		return out, nil
	case StratDictRANS:
		sc.p0Ints = growInt64(sc.p0Ints, n)
		if err := decodeInt64DictRANSInto(sc.p0Ints, pay, n, sc); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] = math.Float64frombits(uint64(sc.p0Ints[i]))
		}
		return out, nil
	case StratScaledInt:
		if len(pay) < 8 {
			return out[:0], ErrTreeCorrupt
		}
		scale := math.Float64frombits(binary.LittleEndian.Uint64(pay[0:8]))
		sc.p0Ints = growInt64(sc.p0Ints, n)
		if err := decodeFORInto(sc.p0Ints, pay[8:], n, sc); err != nil {
			return out[:0], err
		}
		for i := range n {
			out[i] = float64(sc.p0Ints[i]) / scale
		}
		return out, nil
	case StratAFM1:
		var af ALPFrame
		if err := openALPFrameValue(&af, pay); err != nil || af.Count() != n {
			return out[:0], ErrTreeCorrupt
		}
		return af.DecodeALPBatchInto(out, &sc.alp)
	}
	return out[:0], ErrTreeCorrupt
}

// DecodeColumnBytesInto decodes a Bytes column into dst[:0] backed by arena[:0].
func (f *TreeFrame) DecodeColumnBytesInto(dst [][]byte, arena []byte, colIdx int, sc *TreeDecodeScratch) ([][]byte, []byte, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeBytes {
		return dst[:0], arena[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	m := f.cols[colIdx]
	pay := f.body[m.payloadOff : m.payloadOff+m.payloadLen]
	n := int(f.rowCount)
	out := growByteSlices(dst, n)
	ar := arena[:0]

	switch m.strategy {
	case StratRaw:
		return decodeRawBytesInto(out, ar, pay, n)
	case StratRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay, 1<<28, &sc.rans)
		if err != nil {
			return out[:0], ar, ErrTreeCorrupt
		}
		sc.tmp = raw
		return decodeRawBytesInto(out, ar, raw, n)
	case StratHexPack:
		if err := OpenHexPackInto(&sc.hexFrame, pay); err != nil || sc.hexFrame.RowCount() != n {
			return out[:0], ar, ErrTreeCorrupt
		}
		rb := sc.hexTmp[:0]
		for i := range n {
			var err error
			rb, err = sc.hexFrame.DecodeAtInto(rb[:0], i)
			if err != nil {
				return out[:0], ar, err
			}
			s := len(ar)
			ar = append(ar, rb...)
			out[i] = ar[s:]
		}
		sc.hexTmp = rb
		return out, ar, nil
	case StratDotQuad:
		return decodeDotQuadInto(out, ar, pay, n, sc)
	case StratShredRANS:
		raw := pay
		if len(pay) >= 4 && string(pay[:4]) == "VRA1" {
			var err error
			raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], pay, 1<<28, &sc.rans)
			if err != nil {
				return out[:0], ar, ErrTreeCorrupt
			}
			sc.tmp = raw
		}
		if err := OpenShredFrameInto(&sc.shred, raw); err != nil || sc.shred.RowCount() != n {
			return out[:0], ar, ErrTreeCorrupt
		}
		rb := sc.rowBuf
		for i := range n {
			var err error
			rb, err = sc.shred.DecodeAtInto(rb[:0], i)
			if err != nil {
				sc.rowBuf = rb
				return out[:0], ar, err
			}
			s := len(ar)
			ar = append(ar, rb...)
			out[i] = ar[s:]
		}
		sc.rowBuf = rb
		return out, ar, nil
	case StratDictRANS:
		if len(pay) < 9 {
			return out[:0], ar, ErrTreeCorrupt
		}
		cw := int(pay[0])
		dc := int(binary.LittleEndian.Uint32(pay[1:5]))
		dcl := int(binary.LittleEndian.Uint32(pay[5:9]))
		if (cw != 1 && cw != 2) || 9+dcl > len(pay) {
			return out[:0], ar, ErrTreeCorrupt
		}
		dRaw := pay[9 : 9+dcl]
		if len(dRaw) >= 4 && string(dRaw[:4]) == "VRA1" {
			var err error
			dRaw, _, err = storeio.DecodeRANSInto(sc.dictRaw[:0], dRaw, 1<<28, &sc.rans)
			if err != nil {
				return out[:0], ar, ErrTreeCorrupt
			}
			sc.dictRaw = dRaw
		}
		offsBytes := (dc + 1) * 4
		if len(dRaw) < offsBytes {
			return out[:0], ar, ErrTreeCorrupt
		}
		data := dRaw[offsBytes:]
		base := len(ar)
		ar = append(ar, data...)
		cRaw := pay[9+dcl:]
		if len(cRaw) >= 4 && string(cRaw[:4]) == "VRA1" {
			var err error
			cRaw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], cRaw, n*cw, &sc.rans)
			if err != nil {
				return out[:0], ar, ErrTreeCorrupt
			}
			sc.tmp = cRaw
		}
		if len(cRaw) != n*cw {
			return out[:0], ar, ErrTreeCorrupt
		}
		for i := range n {
			c := int(cRaw[i])
			if cw == 2 {
				c = int(binary.LittleEndian.Uint16(cRaw[i*2:]))
			}
			if c >= dc {
				return out[:0], ar, ErrTreeCorrupt
			}
			lo := binary.LittleEndian.Uint32(dRaw[c*4:])
			hi := binary.LittleEndian.Uint32(dRaw[(c+1)*4:])
			if hi < lo || int(hi) > len(data) {
				return out[:0], ar, ErrTreeCorrupt
			}
			out[i] = ar[base+int(lo) : base+int(hi)]
		}
		return out, ar, nil
	case StratCondRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.condRaw[:0], pay, 1<<28, &sc.rans)
		if err != nil || len(raw) < 8 {
			return out[:0], ar, ErrTreeCorrupt
		}
		sc.condRaw = raw
		dLen := int(binary.LittleEndian.Uint32(raw[0:4]))
		mLen := int(binary.LittleEndian.Uint32(raw[4:8]))
		if 8+dLen+mLen > len(raw) {
			return out[:0], ar, ErrTreeCorrupt
		}
		if err := OpenCondModelInto(&sc.condModel, raw[8+dLen:8+dLen+mLen]); err != nil || len(sc.condModel.Edges) < 2 {
			return out[:0], ar, ErrTreeCorrupt
		}
		if err := OpenCondColumnInto(&sc.condCol, raw[8+dLen+mLen:], &sc.condModel.Edges[1]); err != nil || int(sc.condCol.Rows) != n {
			return out[:0], ar, ErrTreeCorrupt
		}
		dRaw := raw[8 : 8+dLen]
		dc := int(sc.condCol.CardY)
		offsBytes := (dc + 1) * 4
		if len(dRaw) < offsBytes {
			return out[:0], ar, ErrTreeCorrupt
		}
		dData := dRaw[offsBytes:]
		base := len(ar)
		ar = append(ar, dData...)
		// Decode parent bytes into a flat pointer-free arena and index with bytemap.Table[uint32].
		pAr, pOffs, pLens, err := f.decodeColumnBytesFlatInto(sc.pArena[:0], sc.pOffs[:0], sc.pLens[:0], int(m.parent0), sc)
		if err != nil {
			return out[:0], ar, err
		}
		sc.pArena, sc.pOffs, sc.pLens = pAr, pOffs, pLens
		sc.condKeyIdx.Reset()
		pCodes := growUint32(sc.codes, n)
		var nextCode uint32
		for i := range n {
			lo := pOffs[i]
			ps := pAr[lo : lo+pLens[i]]
			code, ok := sc.condKeyIdx.Get(ps)
			if !ok {
				code = nextCode
				nextCode++
				sc.condKeyIdx.Put(ps, code)
			}
			pCodes[i] = code
		}
		sc.codes = pCodes
		for i := range n {
			c := sc.condCol.DecodeCodeAt(uint32(i), pCodes[i], 0)
			if int(c) >= dc {
				return out[:0], ar, ErrTreeCorrupt
			}
			lo := binary.LittleEndian.Uint32(dRaw[int(c)*4:])
			hi := binary.LittleEndian.Uint32(dRaw[(int(c)+1)*4:])
			if hi < lo || int(hi) > len(dData) {
				return out[:0], ar, ErrTreeCorrupt
			}
			out[i] = ar[base+int(lo) : base+int(hi)]
		}
		return out, ar, nil
	}
	return out[:0], ar, ErrTreeCorrupt
}

// DecodeColumnBytesFlatInto decodes a Bytes column into a flat pointer-free
// arena with parallel uint32 offset and length arrays.
func (f *TreeFrame) DecodeColumnBytesFlatInto(dst []byte, offs, lens []uint32, colIdx int, sc *TreeDecodeScratch) ([]byte, []uint32, []uint32, error) {
	if colIdx < 0 || colIdx >= len(f.cols) || f.cols[colIdx].kind != TreeBytes {
		return dst[:0], offs[:0], lens[:0], ErrTreeCorrupt
	}
	if sc == nil {
		sc = &TreeDecodeScratch{}
	}
	return f.decodeColumnBytesFlatInto(dst, offs, lens, colIdx, sc)
}

func (f *TreeFrame) decodeColumnBytesFlatInto(ar []byte, offs, lens []uint32, colIdx int, sc *TreeDecodeScratch) ([]byte, []uint32, []uint32, error) {
	m := f.cols[colIdx]
	pay := f.body[m.payloadOff : m.payloadOff+m.payloadLen]
	n := int(f.rowCount)
	ar = ar[:0]
	offs = growUint32(offs, n)
	lens = growUint32(lens, n)

	switch m.strategy {
	case StratRaw:
		return decodeRawBytesFlatInto(ar, offs, lens, pay, n)
	case StratRANS:
		raw, _, err := storeio.DecodeRANSInto(sc.tmp[:0], pay, 1<<28, &sc.rans)
		if err != nil {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		sc.tmp = raw
		return decodeRawBytesFlatInto(ar, offs, lens, raw, n)
	case StratHexPack:
		if err := OpenHexPackInto(&sc.hexFrame, pay); err != nil || sc.hexFrame.RowCount() != n {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		rb := sc.hexTmp[:0]
		for i := range n {
			var err error
			rb, err = sc.hexFrame.DecodeAtInto(rb[:0], i)
			if err != nil {
				return ar, offs[:0], lens[:0], err
			}
			offs[i] = uint32(len(ar))
			lens[i] = uint32(len(rb))
			ar = append(ar, rb...)
		}
		sc.hexTmp = rb
		return ar, offs, lens, nil
	case StratDotQuad:
		return decodeDotQuadFlatInto(ar, offs, lens, pay, n, sc)
	case StratShredRANS:
		raw := pay
		if len(pay) >= 4 && string(pay[:4]) == "VRA1" {
			var err error
			raw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], pay, 1<<28, &sc.rans)
			if err != nil {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			sc.tmp = raw
		}
		if err := OpenShredFrameInto(&sc.shred, raw); err != nil || sc.shred.RowCount() != n {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		rb := sc.rowBuf
		for i := range n {
			var err error
			rb, err = sc.shred.DecodeAtInto(rb[:0], i)
			if err != nil {
				sc.rowBuf = rb
				return ar, offs[:0], lens[:0], err
			}
			offs[i] = uint32(len(ar))
			lens[i] = uint32(len(rb))
			ar = append(ar, rb...)
		}
		sc.rowBuf = rb
		return ar, offs, lens, nil
	case StratDictRANS:
		if len(pay) < 9 {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		cw := int(pay[0])
		dc := int(binary.LittleEndian.Uint32(pay[1:5]))
		dcl := int(binary.LittleEndian.Uint32(pay[5:9]))
		if (cw != 1 && cw != 2) || 9+dcl > len(pay) {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		dRaw := pay[9 : 9+dcl]
		if len(dRaw) >= 4 && string(dRaw[:4]) == "VRA1" {
			var err error
			dRaw, _, err = storeio.DecodeRANSInto(sc.dictRaw[:0], dRaw, 1<<28, &sc.rans)
			if err != nil {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			sc.dictRaw = dRaw
		}
		offsBytes := (dc + 1) * 4
		if len(dRaw) < offsBytes {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		data := dRaw[offsBytes:]
		base := uint32(len(ar))
		ar = append(ar, data...)
		cRaw := pay[9+dcl:]
		if len(cRaw) >= 4 && string(cRaw[:4]) == "VRA1" {
			var err error
			cRaw, _, err = storeio.DecodeRANSInto(sc.tmp[:0], cRaw, n*cw, &sc.rans)
			if err != nil {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			sc.tmp = cRaw
		}
		if len(cRaw) != n*cw {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		for i := range n {
			c := int(cRaw[i])
			if cw == 2 {
				c = int(binary.LittleEndian.Uint16(cRaw[i*2:]))
			}
			if c >= dc {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			lo := binary.LittleEndian.Uint32(dRaw[c*4:])
			hi := binary.LittleEndian.Uint32(dRaw[(c+1)*4:])
			if hi < lo || int(hi) > len(data) {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			offs[i] = base + lo
			lens[i] = hi - lo
		}
		return ar, offs, lens, nil
	case StratCondRANS:
		// Guard against nested Cond overwriting sc.condRaw by using local fallback.
		var outSlices [][]byte
		var err error
		outSlices, ar, err = f.DecodeColumnBytesInto(nil, ar, colIdx, sc)
		if err != nil {
			return ar, offs[:0], lens[:0], err
		}
		ar = ar[:0]
		for i, s := range outSlices {
			offs[i] = uint32(len(ar))
			lens[i] = uint32(len(s))
			ar = append(ar, s...)
		}
		return ar, offs, lens, nil
	}
	return ar, offs[:0], lens[:0], ErrTreeCorrupt
}

func decodeRawBytesFlatInto(ar []byte, offs, lens []uint32, raw []byte, n int) ([]byte, []uint32, []uint32, error) {
	offsBytes := (n + 1) * 4
	if len(raw) < offsBytes {
		return ar, offs[:0], lens[:0], ErrTreeCorrupt
	}
	data := raw[offsBytes:]
	base := uint32(len(ar))
	ar = append(ar, data...)
	for i := range n {
		lo := binary.LittleEndian.Uint32(raw[i*4:])
		hi := binary.LittleEndian.Uint32(raw[(i+1)*4:])
		if hi < lo || int(hi) > len(data) {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		offs[i] = base + lo
		lens[i] = hi - lo
	}
	return ar, offs, lens, nil
}

func decodeDotQuadFlatInto(ar []byte, offs, lens []uint32, pay []byte, n int, sc *TreeDecodeScratch) ([]byte, []uint32, []uint32, error) {
	var oct [4][]int64
	p := 0
	for k := range 4 {
		if p+4 > len(pay) {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		el := int(binary.LittleEndian.Uint32(pay[p:]))
		p += 4
		if p+el > len(pay) {
			return ar, offs[:0], lens[:0], ErrTreeCorrupt
		}
		buf := growInt64(sc.oct[k], n)
		if err := decodeFORInto(buf, pay[p:p+el], n, sc); err != nil {
			return ar, offs[:0], lens[:0], err
		}
		sc.oct[k] = buf
		oct[k] = buf
		p += el
	}
	if p != len(pay) {
		return ar, offs[:0], lens[:0], ErrTreeCorrupt
	}
	for i := range n {
		s := uint32(len(ar))
		for k := range 4 {
			if k > 0 {
				ar = append(ar, '.')
			}
			v := oct[k][i]
			if v < 0 || v > 255 {
				return ar, offs[:0], lens[:0], ErrTreeCorrupt
			}
			if v >= 100 {
				ar = append(ar, byte('0'+v/100), byte('0'+(v/10)%10), byte('0'+v%10))
			} else if v >= 10 {
				ar = append(ar, byte('0'+v/10), byte('0'+v%10))
			} else {
				ar = append(ar, byte('0'+v))
			}
		}
		offs[i] = s
		lens[i] = uint32(len(ar)) - s
	}
	return ar, offs, lens, nil
}

func decodeRawBytesInto(dst [][]byte, ar []byte, raw []byte, n int) ([][]byte, []byte, error) {
	offsBytes := (n + 1) * 4
	if len(raw) < offsBytes {
		return dst[:0], ar, ErrTreeCorrupt
	}
	out := growByteSlices(dst, n)
	data := raw[offsBytes:]
	base := len(ar)
	ar = append(ar, data...)
	for i := range n {
		lo := binary.LittleEndian.Uint32(raw[i*4:])
		hi := binary.LittleEndian.Uint32(raw[(i+1)*4:])
		if hi < lo || int(hi) > len(data) {
			return out[:0], ar, ErrTreeCorrupt
		}
		out[i] = ar[base+int(lo) : base+int(hi)]
	}
	return out, ar, nil
}

func growInt64(s []int64, n int) []int64 {
	if cap(s) < n {
		return make([]int64, n)
	}
	return s[:n]
}

func growFloat64(s []float64, n int) []float64 {
	if cap(s) < n {
		return make([]float64, n)
	}
	return s[:n]
}

func growUint32(s []uint32, n int) []uint32 {
	if cap(s) < n {
		return make([]uint32, n)
	}
	return s[:n]
}

func growByteSlices(s [][]byte, n int) [][]byte {
	if cap(s) < n {
		return make([][]byte, n)
	}
	return s[:n]
}

func decodeDotQuadInto(out [][]byte, ar, pay []byte, n int, sc *TreeDecodeScratch) ([][]byte, []byte, error) {
	var oct [4][]int64
	p := 0
	for k := range 4 {
		if p+4 > len(pay) {
			return out[:0], ar, ErrTreeCorrupt
		}
		el := int(binary.LittleEndian.Uint32(pay[p:]))
		p += 4
		if p+el > len(pay) {
			return out[:0], ar, ErrTreeCorrupt
		}
		buf := growInt64(sc.oct[k], n)
		if err := decodeFORInto(buf, pay[p:p+el], n, sc); err != nil {
			return out[:0], ar, err
		}
		sc.oct[k] = buf
		oct[k] = buf
		p += el
	}
	if p != len(pay) {
		return out[:0], ar, ErrTreeCorrupt
	}
	for i := range n {
		s := len(ar)
		for k := range 4 {
			if k > 0 {
				ar = append(ar, '.')
			}
			v := oct[k][i]
			if v < 0 || v > 255 {
				return out[:0], ar, ErrTreeCorrupt
			}
			if v >= 100 {
				ar = append(ar, byte('0'+v/100), byte('0'+(v/10)%10), byte('0'+v%10))
			} else if v >= 10 {
				ar = append(ar, byte('0'+v/10), byte('0'+v%10))
			} else {
				ar = append(ar, byte('0'+v))
			}
		}
		out[i] = ar[s:]
	}
	return out, ar, nil
}
