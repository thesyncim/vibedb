package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"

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
	treeMaxDictFlt = 4096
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
	parentPool     [][]int64
	pStrs          [][]byte
	pArena         []byte
	codes          []uint32
	dictRaw        []byte
	dictSlices     [][]byte
	dictArena      []byte
	hexFrame       HexPackFrame
	hexTmp         []byte
	oct            [4][]int64
	condModel      CondModel
	condCol        CondColumn
	condRaw        []byte
	condDictSlices [][]byte
	condDictArena  []byte
	condKeyBuf     []byte
	condKeyOff     []int
	shred          ShredFrame
	rowBuf         []byte
}

// RowCount returns the number of rows in the CTR1 frame.
func (f *TreeFrame) RowCount() int { return int(f.rowCount) }

// ColCount returns the number of columns in the CTR1 frame.
func (f *TreeFrame) ColCount() int { return len(f.cols) }

// Strategy returns the MDL-selected strategy for column colIdx.
func (f *TreeFrame) Strategy(colIdx int) TreeStrategy { return f.cols[colIdx].strategy }

// EncodeTreeInto encodes cols into a CRC32C-protected CTR1 frame appended to
// dst[:0]. Every column independently runs an MDL race over raw, VRA1, FOR,
// Delta, Dict, HexPack (HXP1), Grammar Shredding (GSH1+VRA1), Cond (CNCD+VRA1),
// ScaledInt, and lossless inter-column predictors (Diff, Ratio, Sum).
func EncodeTreeInto(dst []byte, cols []TreeColumn) ([]byte, TreeStats, error) {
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

	var sc storeio.RANSScratch
	var body []byte
	metas := make([]treeColMeta, nCols)
	stats := TreeStats{RowCount: nRows, Cols: make([]TreeColStats, nCols)}

	// Keep dictionary codes of previously encoded string columns for Cond edges.
	prevStrCodes := make([][]uint32, nCols)
	prevStrCards := make([]uint32, nCols)

	// Reserve metadata table (12 bytes per column).
	metaLen := nCols * 12
	body = growBytes(body, metaLen)

	for ci, col := range cols {
		var strat TreeStrategy
		var p0, p1 uint16
		var payload []byte
		var rawBytes int

		switch col.Kind {
		case TreeInt64:
			rawBytes = nRows * 8
			strat, p0, p1, payload = encodeBestInt64(col.Ints, cols[:ci], &sc)
		case TreeFloat64:
			rawBytes = nRows * 8
			strat, payload = encodeBestFloat64(col.Floats, &sc)
		case TreeBytes:
			for _, s := range col.Bytes {
				rawBytes += len(s)
			}
			var codes []uint32
			var card uint32
			strat, p0, payload, codes, card = encodeBestBytes(col.Bytes, prevStrCodes[:ci], prevStrCards[:ci], &sc)
			prevStrCodes[ci] = codes
			prevStrCards[ci] = card
		default:
			return dst[:0], TreeStats{}, ErrTreeCorrupt
		}
		metas[ci] = treeColMeta{
			kind:       col.Kind,
			strategy:   strat,
			parent0:    p0,
			parent1:    p1,
			payloadOff: uint32(len(body)),
			payloadLen: uint32(len(payload)),
		}
		body = append(body, payload...)
		stats.RawBytes += rawBytes
		stats.Cols[ci] = TreeColStats{Index: ci, Kind: col.Kind, Strategy: strat, RawBytes: rawBytes, EncBytes: len(payload)}
	}

	for ci, m := range metas {
		p := ci * 12
		body[p], body[p+1] = uint8(m.kind), uint8(m.strategy)
		binary.LittleEndian.PutUint16(body[p+2:], m.parent0)
		binary.LittleEndian.PutUint16(body[p+4:], m.parent1)
		binary.LittleEndian.PutUint32(body[p+6:], m.payloadLen)
		// payloadOff is reconstructed sequentially on OpenTree to save 4 B/col.
		_ = m.payloadOff
	}
	// Store explicit 12B meta without redundant offset (recomputed on OpenTree).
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

// --- Int64 MDL Tree ---------------------------------------------------------

func encodeBestInt64(vals []int64, prev []TreeColumn, sc *storeio.RANSScratch) (TreeStrategy, uint16, uint16, []byte) {
	n := len(vals)
	bestStrat := StratRaw
	var bestP0, bestP1 uint16
	best := make([]byte, n*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(best[i*8:], uint64(v))
	}
	consider := func(st TreeStrategy, p0, p1 uint16, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat, bestP0, bestP1, best = st, p0, p1, cand
		}
	}

	// 1. Direct VRA1 over raw bytes.
	if c, _, err := storeio.EncodeRANSInto(nil, best, sc); err == nil {
		consider(StratRANS, 0, 0, c)
	}
	// 2. FOR + FOR+VRA1.
	consider(StratFOR, 0, 0, encodeFORBytes(vals, false, sc))
	consider(StratFORRANS, 0, 0, encodeFORBytes(vals, true, sc))
	// 3. Delta + FOR + VRA1.
	if n > 1 {
		deltas := make([]int64, n)
		deltas[0] = vals[0]
		for i := 1; i < n; i++ {
			deltas[i] = vals[i] - vals[i-1]
		}
		consider(StratDeltaFORRANS, 0, 0, encodeFORBytes(deltas, true, sc))
	}
	// 4. Dictionary + VRA1 (low NDV).
	if dictCand, ok := encodeInt64DictRANS(vals, sc); ok {
		consider(StratDictRANS, 0, 0, dictCand)
	}
	// 5. Lossless inter-column predictors against earlier int64 columns.
	res := make([]int64, n)
	for pi := len(prev) - 1; pi >= 0; pi-- {
		if prev[pi].Kind != TreeInt64 {
			continue
		}
		px := prev[pi].Ints
		// Diff: y - x (only try when range shrinks clearly on sample).
		if sampleSpanSmaller(vals, px) {
			for i := range n {
				res[i] = vals[i] - px[i]
			}
			consider(StratDiffPred, uint16(pi), 0, encodeFORBytes(res, true, sc))
		}
		// Rounded ratio: y - (x*num + round)/den (exact for tax/discount/scaled derivations).
		if num, den, rnd, ok := detectExactRatio(vals, px); ok {
			for i := range n {
				res[i] = vals[i] - (px[i]*num+rnd)/den
			}
			var hdr [24]byte
			binary.LittleEndian.PutUint64(hdr[0:8], uint64(num))
			binary.LittleEndian.PutUint64(hdr[8:16], uint64(den))
			binary.LittleEndian.PutUint64(hdr[16:24], uint64(rnd))
			pay := append(hdr[:], encodeFORBytes(res, true, sc)...)
			consider(StratRatioPred, uint16(pi), 0, pay)
		}
	}
	// Pairwise sum: y - (x1 + x2) (e.g., total = price + tax -> 0 B/row!).
	if n > 0 {
		for a := 0; a < len(prev); a++ {
			if prev[a].Kind != TreeInt64 {
				continue
			}
			for b := a + 1; b < len(prev); b++ {
				if prev[b].Kind != TreeInt64 {
					continue
				}
				pa, pb := prev[a].Ints, prev[b].Ints
				if vals[0] != pa[0]+pb[0] {
					continue
				}
				okSample := true
				lim := min(n, 32)
				for i := 1; i < lim; i++ {
					if vals[i] != pa[i]+pb[i] {
						okSample = false
						break
					}
				}
				if !okSample {
					continue
				}
				for i := range n {
					res[i] = vals[i] - (pa[i] + pb[i])
				}
				consider(StratSumPred, uint16(a), uint16(b), encodeFORBytes(res, true, sc))
			}
		}
	}
	return bestStrat, bestP0, bestP1, best
}

func sampleSpanSmaller(y, x []int64) bool {
	lim := min(len(y), 64)
	if lim < 2 {
		return false
	}
	yMn, yMx := y[0], y[0]
	dMn, dMx := y[0]-x[0], y[0]-x[0]
	for i := 1; i < lim; i++ {
		if y[i] < yMn {
			yMn = y[i]
		}
		if y[i] > yMx {
			yMx = y[i]
		}
		d := y[i] - x[i]
		if d < dMn {
			dMn = d
		}
		if d > dMx {
			dMx = d
		}
	}
	return uint64(dMx-dMn) < uint64(yMx-yMn)
}

func detectExactRatio(y, x []int64) (num, den, rnd int64, ok bool) {
	lim := min(len(y), 64)
	if lim < 4 {
		return 0, 0, 0, false
	}
	// Find a non-zero positive sample pair.
	sx, sy := int64(0), int64(0)
	for i := range lim {
		if x[i] > 100 && y[i] >= 0 {
			sx, sy = x[i], y[i]
			break
		}
	}
	if sx == 0 {
		return 0, 0, 0, false
	}
	for _, d := range []int64{100, 1000} {
		n := (sy*d + sx/2) / sx
		for _, r := range []int64{d / 2, 0} {
			matches := 0
			for i := range lim {
				if y[i] == (x[i]*n+r)/d {
					matches++
				}
			}
			if matches >= lim*7/8 {
				return n, d, r, true
			}
		}
	}
	return 0, 0, 0, false
}

// encodeFORBytes encodes vals as minVal(8B) + widthBytes(1B) + fixed-width
// delta bytes (optionally wrapped in VRA1). widthBytes == 0 stores constant in 9B.
func encodeFORBytes(vals []int64, useRANS bool, sc *storeio.RANSScratch) []byte {
	n := len(vals)
	var out [9]byte
	if n == 0 {
		return out[:]
	}
	mn, mx := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	span := uint64(mx) - uint64(mn)
	wb := uint8((bits.Len64(span) + 7) / 8)
	binary.LittleEndian.PutUint64(out[0:8], uint64(mn))
	out[8] = wb
	if wb == 0 {
		return out[:]
	}
	// For tight bit-widths (<= 16), also compare packed bits vs byte-aligned VRA1.
	bw := uint8(bits.Len64(span))
	raw := make([]byte, n*int(wb))
	for i, v := range vals {
		d := uint64(v) - uint64(mn)
		off := i * int(wb)
		for b := range int(wb) {
			raw[off+b] = byte(d >> (uint(b) * 8))
		}
	}
	if !useRANS {
		// Store bit-packed deltas when smaller than byte-aligned.
		bpLen := int(packedByteLen(uint64(n), bw))
		if bpLen < len(raw) {
			deltas := make([]uint64, n)
			for i, v := range vals {
				deltas[i] = uint64(v) - uint64(mn)
			}
			buf := make([]byte, 9, 9+bpLen)
			copy(buf, out[:])
			buf[8] = bw | 0x80
			return appendPackedU64(buf, deltas, bw)
		}
		return append(out[:], raw...)
	}
	comp, _, err := storeio.EncodeRANSInto(nil, raw, sc)
	if err == nil && len(comp) < len(raw) {
		return append(out[:], comp...)
	}
	// Fall back to bit-packing inside FOR payload if rANS did not shrink.
	if int(packedByteLen(uint64(n), bw)) < len(raw) {
		deltas := make([]uint64, n)
		for i, v := range vals {
			deltas[i] = uint64(v) - uint64(mn)
		}
		buf := make([]byte, 9, 10+packedByteLen(uint64(n), bw))
		copy(buf, out[:])
		buf[8] = bw | 0x80
		return appendPackedU64(buf, deltas, bw)
	}
	return append(out[:], raw...)
}

func encodeInt64DictRANS(vals []int64, sc *storeio.RANSScratch) ([]byte, bool) {
	dict := make([]int64, 0, 32)
	idx := make(map[int64]uint16, 32)
	codes := make([]uint16, len(vals))
	for i, v := range vals {
		c, ok := idx[v]
		if !ok {
			if len(dict) >= treeMaxDictInt {
				return nil, false
			}
			c = uint16(len(dict))
			idx[v] = c
			dict = append(dict, v)
		}
		codes[i] = c
	}
	var hdr []byte
	hdr = appendU16LE(hdr, uint16(len(dict)))
	for _, dv := range dict {
		hdr = binary.LittleEndian.AppendUint64(hdr, uint64(dv))
	}
	var codeBytes []byte
	if len(dict) <= 256 {
		codeBytes = make([]byte, len(codes))
		for i, c := range codes {
			codeBytes[i] = byte(c)
		}
	} else {
		codeBytes = make([]byte, len(codes)*2)
		for i, c := range codes {
			binary.LittleEndian.PutUint16(codeBytes[i*2:], c)
		}
	}
	comp, _, err := storeio.EncodeRANSInto(nil, codeBytes, sc)
	if err != nil {
		return nil, false
	}
	return append(hdr, comp...), true
}

// --- Float64 MDL Tree -------------------------------------------------------

func encodeBestFloat64(vals []float64, sc *storeio.RANSScratch) (TreeStrategy, []byte) {
	n := len(vals)
	bestStrat := StratRaw
	best := make([]byte, n*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(best[i*8:], math.Float64bits(v))
	}
	consider := func(st TreeStrategy, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat, best = st, cand
		}
	}
	if c, _, err := storeio.EncodeRANSInto(nil, best, sc); err == nil {
		consider(StratRANS, c)
	}
	// Exact float bit-dictionary + VRA1.
	bitsArr := make([]int64, n)
	for i, v := range vals {
		bitsArr[i] = int64(math.Float64bits(v))
	}
	if dc, ok := encodeInt64DictRANS(bitsArr, sc); ok {
		consider(StratDictRANS, dc)
	}
	// Exact decimal-scaled int64 (100% IEEE754 bit-exact roundtrip verified!).
	for _, scale := range []float64{100, 1000, 10000} {
		scaled := make([]int64, n)
		exact := true
		for i, v := range vals {
			if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v)*scale > 9e15 {
				exact = false
				break
			}
			sv := int64(math.Round(v * scale))
			if math.Float64bits(float64(sv)/scale) != math.Float64bits(v) {
				exact = false
				break
			}
			scaled[i] = sv
		}
		if exact {
			var sh [8]byte
			binary.LittleEndian.PutUint64(sh[:], math.Float64bits(scale))
			consider(StratScaledInt, append(sh[:], encodeFORBytes(scaled, true, sc)...))
			break
		}
	}
	// Lossless AFM1 (ALP decimal scaling + Delta-FOR + byte-transposed XOR/Delta
	// + VRA1 + sorted exact IEEE-754 exception patches for -0.0/NaN/±Inf/subnormal).
	if afm := MarshalALPInto(nil, vals); len(afm) > 0 {
		consider(StratAFM1, afm)
	}
	return bestStrat, best
}

// --- Bytes MDL Tree ---------------------------------------------------------

func encodeBestBytes(rows [][]byte, prevCodes [][]uint32, prevCards []uint32, sc *storeio.RANSScratch) (TreeStrategy, uint16, []byte, []uint32, uint32) {
	rawBody := encodeRawBytesPayload(rows)
	bestStrat := StratRaw
	var bestP0 uint16
	best := rawBody
	consider := func(st TreeStrategy, p0 uint16, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat, bestP0, best = st, p0, cand
		}
	}

	// 1. Raw bytes through VRA1.
	if c, _, err := storeio.EncodeRANSInto(nil, rawBody, sc); err == nil {
		consider(StratRANS, 0, c)
	}
	// 2. 4-bit hex/UUID nibble packing (HXP1).
	if hp, ok := TryEncodeHexPackInto(nil, rows); ok {
		consider(StratHexPack, 0, hp)
	}
	// 2b. Dotted-quad canonical uint8 tuples (e.g. IPv4) compressed per-octet via FOR+VRA1.
	if dq, ok := encodeDotQuadInto(rows, sc); ok {
		consider(StratDotQuad, 0, dq)
	}
	// 3. GSH1 grammar shredding + VRA1 wrapper.
	shred := MarshalShredInto(nil, rows)
	if len(shred) > 0 {
		if sr, _, err := storeio.EncodeRANSInto(nil, shred, sc); err == nil {
			consider(StratShredRANS, 0, sr)
		} else {
			consider(StratShredRANS, 0, shred)
		}
	}
	// 4. Dictionary + VRA1 (and optional Cond Bayes-net child against earlier low-NDV string col).
	var myCodes []uint32
	var myCard uint32
	if dictCand, codes, card, ok := encodeBytesDictRANS(rows, sc); ok {
		myCodes, myCard = codes, card
		consider(StratDictRANS, 0, dictCand)
		// Try Cond against each previous low-NDV string column.
		for pi := len(prevCodes) - 1; pi >= 0; pi-- {
			if prevCodes[pi] == nil || prevCards[pi] == 0 || prevCards[pi] > 256 || card > 256 {
				continue
			}
			m, err := LearnCondModel([][]uint32{prevCodes[pi], codes}, []uint32{prevCards[pi], card}, CondLearnOptions{})
			if err != nil || len(m.Edges) < 2 {
				continue
			}
			edge := m.Edges[1]
			if edge.ParentCount != 1 {
				continue
			}
			cc, err := EncodeCondColumn(&edge, codes, prevCodes[pi], nil)
			if err != nil {
				continue
			}
			mf, err := m.MarshalModelInto(nil)
			if err != nil {
				continue
			}
			cf, err := cc.MarshalInto(nil)
			if err != nil {
				continue
			}
			// Pack dict entries + model frame + Cond frame wrapped in VRA1.
			dictHdr := encodeDictEntriesBytes(rows, codes, card)
			var pack []byte
			pack = appendU32LE(pack, uint32(len(dictHdr)))
			pack = appendU32LE(pack, uint32(len(mf)))
			pack = append(pack, dictHdr...)
			pack = append(pack, mf...)
			pack = append(pack, cf...)
			if cr, _, err := storeio.EncodeRANSInto(nil, pack, sc); err == nil {
				consider(StratCondRANS, uint16(pi), cr)
			}
		}
	}
	return bestStrat, bestP0, best, myCodes, myCard
}

func encodeRawBytesPayload(rows [][]byte) []byte {
	n := len(rows)
	dataLen := 0
	for _, r := range rows {
		dataLen += len(r)
	}
	out := make([]byte, (n+1)*4+dataLen)
	off := 0
	for i, r := range rows {
		binary.LittleEndian.PutUint32(out[i*4:], uint32(off))
		copy(out[(n+1)*4+off:], r)
		off += len(r)
	}
	binary.LittleEndian.PutUint32(out[n*4:], uint32(off))
	return out
}

func encodeBytesDictRANS(rows [][]byte, sc *storeio.RANSScratch) ([]byte, []uint32, uint32, bool) {
	n := len(rows)
	idx := make(map[string]uint32, 32)
	var dict [][]byte
	codes := make([]uint32, n)
	for i, r := range rows {
		c, ok := idx[string(r)]
		if !ok {
			if len(dict) >= treeMaxDictStr {
				return nil, nil, 0, false
			}
			c = uint32(len(dict))
			idx[string(r)] = c
			dict = append(dict, r)
		}
		codes[i] = c
	}
	dictRaw := encodeRawBytesPayload(dict)
	dictComp, _, err := storeio.EncodeRANSInto(nil, dictRaw, sc)
	if err != nil {
		dictComp = dictRaw
	}
	var codeBytes []byte
	codeWidth := uint8(1)
	if len(dict) <= 256 {
		codeBytes = make([]byte, n)
		for i, c := range codes {
			codeBytes[i] = byte(c)
		}
	} else {
		codeWidth = 2
		codeBytes = make([]byte, n*2)
		for i, c := range codes {
			binary.LittleEndian.PutUint16(codeBytes[i*2:], uint16(c))
		}
	}
	codeComp, _, err := storeio.EncodeRANSInto(nil, codeBytes, sc)
	if err != nil {
		codeComp = codeBytes
	}
	var out []byte
	out = append(out, codeWidth)
	out = appendU32LE(out, uint32(len(dict)))
	out = appendU32LE(out, uint32(len(dictComp)))
	out = append(out, dictComp...)
	out = append(out, codeComp...)
	return out, codes, uint32(len(dict)), true
}

func encodeDictEntriesBytes(rows [][]byte, codes []uint32, card uint32) []byte {
	dict := make([][]byte, card)
	seen := make([]bool, card)
	for i, c := range codes {
		if !seen[c] {
			seen[c] = true
			dict[c] = rows[i]
		}
	}
	return encodeRawBytesPayload(dict)
}

// --- Open & Decode ----------------------------------------------------------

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
	if ps >= StratDiffPred && ps <= StratSumPred {
		slot := sc.parentDepth
		sc.parentDepth++
		for len(sc.parentPool) <= slot {
			sc.parentPool = append(sc.parentPool, nil)
		}
		buf := growInt64(sc.parentPool[slot], n)
		res, err := f.DecodeColumnInt64Into(buf, parentIdx, sc)
		sc.parentPool[slot] = res
		sc.parentDepth--
		return res, err
	}
	// Avoid clobbering sc.p0Ints when called recursively (e.g., StratSumPred's second parent).
	var target []int64
	if sc.parentDepth > 0 {
		slot := sc.parentDepth
		sc.parentDepth++
		for len(sc.parentPool) <= slot {
			sc.parentPool = append(sc.parentPool, nil)
		}
		target = sc.parentPool[slot][:0]
		res, err := f.DecodeColumnInt64Into(target, parentIdx, sc)
		sc.parentPool[slot] = res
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

// openALPFrameValue validates an AFM1 frame into a caller-provided ALPFrame
// value so CTR1 -> AFM1 warm decoding performs zero heap allocations.
func openALPFrameValue(f *ALPFrame, data []byte) error {
	if len(data) < afmHdrLen+afmCRCLen || string(data[:4]) != ALPMagic || data[4] != ALPVersion {
		return ErrALPCorrupt
	}
	if crc32.Checksum(data[:20], shredCRCTable) != binary.LittleEndian.Uint32(data[20:24]) {
		return ErrALPCorrupt
	}
	mode, exp, fac := data[5], data[6], data[7]
	count := binary.LittleEndian.Uint32(data[8:12])
	patchCount := binary.LittleEndian.Uint32(data[12:16])
	bodyLen := binary.LittleEndian.Uint32(data[16:20])
	if mode > afmModeALP || exp > alpMaxExp || fac > exp || patchCount > count {
		return ErrALPCorrupt
	}
	if uint64(afmHdrLen)+uint64(bodyLen)+uint64(afmCRCLen) != uint64(len(data)) {
		return ErrALPCorrupt
	}
	body := data[afmHdrLen : afmHdrLen+int(bodyLen)]
	if crc32.Checksum(body, shredCRCTable) != binary.LittleEndian.Uint32(data[afmHdrLen+int(bodyLen):]) {
		return ErrALPCorrupt
	}
	*f = ALPFrame{body: body, mode: mode, exp: exp, fac: fac, count: count, patchCount: patchCount}
	switch mode {
	case afmModeRaw:
		if uint64(count)*8 != uint64(bodyLen) {
			return ErrALPCorrupt
		}
	case afmModeConst:
		if count > 0 && bodyLen != 8 {
			return ErrALPCorrupt
		}
	case afmModeALP:
		if len(body) < 15 {
			return ErrALPCorrupt
		}
		f.subMode = body[0]
		flags := body[1]
		if f.subMode > afmSubDeltaFOR || flags&^0x03 != 0 {
			return ErrALPCorrupt
		}
		f.bitPacked = flags&0x01 != 0
		f.ransEncoded = flags&0x02 != 0
		f.forBase = binary.LittleEndian.Uint64(body[2:10])
		f.forWidth = body[10]
		f.dataLen = binary.LittleEndian.Uint32(body[11:15])
		f.dataOff = 15
		if uint64(f.dataOff)+uint64(f.dataLen)+uint64(patchCount)*12 != uint64(bodyLen) {
			return ErrALPCorrupt
		}
		f.patchIdxOff = f.dataOff + f.dataLen
		f.patchBitsOff = f.patchIdxOff + patchCount*4
	}
	return nil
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
		dictSlices, dictAr, err := decodeRawBytesInto(sc.dictSlices[:0], sc.dictArena[:0], dRaw, dc)
		if err != nil {
			return out[:0], ar, err
		}
		sc.dictSlices = dictSlices
		sc.dictArena = dictAr
		cRaw := pay[9+dcl:]
		if len(cRaw) >= 4 && string(cRaw[:4]) == "VRA1" {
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
			out[i] = dictSlices[c]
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
		dictSlices, dictAr, err := decodeRawBytesInto(sc.condDictSlices[:0], sc.condDictArena[:0], raw[8:8+dLen], int(sc.condCol.CardY))
		if err != nil {
			return out[:0], ar, err
		}
		sc.condDictSlices = dictSlices
		sc.condDictArena = dictAr
		// Decode parent bytes & map to parent dictionary codes without allocating a Go map.
		pStrs, pAr, err := f.DecodeColumnBytesInto(sc.pStrs[:0], sc.pArena[:0], int(m.parent0), sc)
		if err != nil {
			return out[:0], ar, err
		}
		sc.pStrs, sc.pArena = pStrs, pAr
		sc.condKeyBuf = sc.condKeyBuf[:0]
		sc.condKeyOff = append(sc.condKeyOff[:0], 0)
		pCodes := growUint32(sc.codes, n)
		for i, ps := range pStrs {
			found := -1
			nKeys := len(sc.condKeyOff) - 1
			for k := range nKeys {
				if bytes.Equal(sc.condKeyBuf[sc.condKeyOff[k]:sc.condKeyOff[k+1]], ps) {
					found = k
					break
				}
			}
			if found < 0 {
				found = nKeys
				sc.condKeyBuf = append(sc.condKeyBuf, ps...)
				sc.condKeyOff = append(sc.condKeyOff, len(sc.condKeyBuf))
			}
			pCodes[i] = uint32(found)
		}
		sc.codes = pCodes
		for i := range n {
			c := sc.condCol.DecodeCodeAt(uint32(i), pCodes[i], 0)
			if int(c) >= len(dictSlices) {
				return out[:0], ar, ErrTreeCorrupt
			}
			out[i] = dictSlices[c]
		}
		return out, ar, nil
	}
	return out[:0], ar, ErrTreeCorrupt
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

// encodeDotQuadInto packs canonical dotted-quad strings (a.b.c.d with 0..255
// non-leading-zero decimal octets, e.g. IPv4 addresses) into 4 independent
// FOR+VRA1 octet columns for exact bit-exact roundtrip.
func encodeDotQuadInto(rows [][]byte, sc *storeio.RANSScratch) ([]byte, bool) {
	n := len(rows)
	if n == 0 {
		return nil, false
	}
	oct := [4][]int64{make([]int64, n), make([]int64, n), make([]int64, n), make([]int64, n)}
	for r, s := range rows {
		if len(s) < 7 || len(s) > 15 {
			return nil, false
		}
		p := 0
		for k := range 4 {
			if p >= len(s) {
				return nil, false
			}
			start := p
			var v int
			for p < len(s) && s[p] != '.' {
				c := s[p]
				if c < '0' || c > '9' {
					return nil, false
				}
				v = v*10 + int(c-'0')
				p++
			}
			dLen := p - start
			if dLen == 0 || dLen > 3 || v > 255 || (dLen > 1 && s[start] == '0') {
				return nil, false
			}
			if k < 3 {
				if p >= len(s) || s[p] != '.' {
					return nil, false
				}
				p++
			} else if p != len(s) {
				return nil, false
			}
			oct[k][r] = int64(v)
		}
	}
	var out []byte
	for k := range 4 {
		enc := encodeFORBytes(oct[k], true, sc)
		out = appendU32LE(out, uint32(len(enc)))
		out = append(out, enc...)
	}
	return out, true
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

var _ = bytes.Equal
