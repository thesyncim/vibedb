package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// FormulaMagic identifies an FRL1 cross-column formula synthesis frame.
	FormulaMagic = "FRL1"
	// FormulaVersion is the canonical FRL1 format version.
	FormulaVersion uint8 = 1

	frlHeaderLen    = 24
	frlDirLen       = 24
	frlCRCLen       = 4
	frlMaxCols      = 128
	frlMaxRows      = 1 << 22
	frlSampleMax    = 64
	frlNoCol        = uint8(0xFF)
	frlMaxAffixLen  = 64
	frlMaxExcPctNum = 25 // reject string concat if > 25% exceptions
	frlMaxStrBytes  = 256 << 20
	frlMaxDictStr   = 8192
)

var (
	// ErrFormulaCorrupt reports any magic, version, CRC32C, bounds, or DAG error.
	ErrFormulaCorrupt = errors.New("codec: corrupt FRL1 formula frame")
	// ErrFormulaInvalid reports malformed encoder input.
	ErrFormulaInvalid = errors.New("codec: invalid FRL1 encode input")
	// ErrFormulaRange reports an out-of-range column or row index on decode.
	ErrFormulaRange = errors.New("codec: FRL1 index out of range")
)

// FormulaColKind identifies the logical column type inside an FRL1 frame.
type FormulaColKind uint8

const (
	FormulaInt64 FormulaColKind = iota + 1
	FormulaBytes
)

// FormulaOp identifies the synthesized encoding for one column.
type FormulaOp uint8

const (
	OpIntRaw      FormulaOp = 0
	OpIntRANS     FormulaOp = 1
	OpIntAdd      FormulaOp = 2 // C = A + B + res
	OpIntSub      FormulaOp = 3 // C = A - B + res
	OpIntMul      FormulaOp = 4 // C = A * B + res
	OpIntRational FormulaOp = 5 // C = (A*num + bias)/den + res
	OpIntOLS      FormulaOp = 6 // C = slope*A + intercept + res
	OpIntFOR      FormulaOp = 7 // Frame-of-Reference bitpacked uint64 offsets

	OpStrRaw      FormulaOp = 10
	OpStrRANS     FormulaOp = 11
	OpStrConcat   FormulaOp = 12 // S_c = prefix + S_a + sep + S_b + suffix (+ exc patches)
	OpStrFixedRaw FormulaOp = 13 // Fixed-width raw bytes (paramA = length)
	OpStrDict     FormulaOp = 14 // Dictionary + bitpacked codes
)

// String returns a human-readable operator name.
func (op FormulaOp) String() string {
	switch op {
	case OpIntRaw:
		return "int_raw"
	case OpIntRANS:
		return "int_rans"
	case OpIntAdd:
		return "A+B"
	case OpIntSub:
		return "A-B"
	case OpIntMul:
		return "A*B"
	case OpIntRational:
		return "(A*num+bias)/den"
	case OpIntOLS:
		return "OLS(A)"
	case OpIntFOR:
		return "int_for"
	case OpStrRaw:
		return "str_raw"
	case OpStrRANS:
		return "str_rans"
	case OpStrConcat:
		return "str_concat"
	case OpStrFixedRaw:
		return "str_fixed"
	case OpStrDict:
		return "str_dict"
	default:
		return "unknown"
	}
}

// FormulaColumn supplies one dense column to EncodeFormulaInto.
type FormulaColumn struct {
	Kind  FormulaColKind
	Ints  []int64
	Bytes [][]byte
}

// FormulaColMeta summarizes the chosen encoding and parents for one column.
type FormulaColMeta struct {
	Kind   FormulaColKind
	Op     FormulaOp
	ColA   int // -1 if none
	ColB   int // -1 if none
	Bytes  int
	ParamA int64
	ParamB int64
}

// FormulaScratch owns caller-reusable working memory for zero-alloc warm
// encoding and decoding. One FormulaScratch serves one goroutine at a time.
type FormulaScratch struct {
	rans            storeio.RANSScratch
	rawBuf          []byte
	resBuf          []byte
	trialBuf        []byte
	bestBuf         []byte
	bodyBuf         []byte
	dictWork        []uint32
	excOffs         []uint32
	excData         []byte
	excBM           []byte
	ints            [][]int64
	strColBuf       [][]byte
	strCache        [][]byte
	strCacheValid   []bool
	strCacheHdrCRC  uint32
	strCacheBodyCRC uint32
	strCacheLen     int
	strCacheCols    int
}

type frlColDesc struct {
	kind    FormulaColKind
	op      FormulaOp
	colA    uint8
	colB    uint8
	dataOff uint32
	dataLen uint32
	paramA  int64
	paramB  int64
	// Parsed concat affixes (zero-copy views into frame.body).
	prefix     []byte
	sep        []byte
	suffix     []byte
	excCount   uint32
	excBM      []byte
	excOffsRaw []byte
	excData    []byte
	// Parsed string dictionary views (zero-copy into frame.body).
	dictCount   uint32
	dictBW      uint8
	dictOffsRaw []byte
	dictData    []byte
	dictCodes   []byte
}

// FormulaFrame is a validated, read-only view over an FRL1 frame.
type FormulaFrame struct {
	raw      []byte
	body     []byte
	hdrCRC   uint32
	bodyCRC  uint32
	colCount int
	rows     int
	cols     [frlMaxCols]frlColDesc
}

// RowCount returns the logical row count.
func (f *FormulaFrame) RowCount() int { return f.rows }

// ColCount returns the column count.
func (f *FormulaFrame) ColCount() int { return f.colCount }

// ColumnMeta returns the synthesized descriptor for column col.
func (f *FormulaFrame) ColumnMeta(col int) (FormulaColMeta, bool) {
	if f == nil || col < 0 || col >= f.colCount {
		return FormulaColMeta{}, false
	}
	d := &f.cols[col]
	a, b := -1, -1
	if d.colA != frlNoCol {
		a = int(d.colA)
	}
	if d.colB != frlNoCol {
		b = int(d.colB)
	}
	return FormulaColMeta{
		Kind:   d.kind,
		Op:     d.op,
		ColA:   a,
		ColB:   b,
		Bytes:  int(d.dataLen),
		ParamA: d.paramA,
		ParamB: d.paramB,
	}, true
}

// frlPackBits writes unsigned deltas from base. Dictionary codes use base zero.
func frlPackBits[T int64 | uint32](dst []byte, vals []T, base uint64, bw int) []byte {
	nBytes := (len(vals)*bw + 7) >> 3
	dst = slices.Grow(dst[:0], nBytes)[:nBytes]
	clear(dst)
	if bw == 0 || len(vals) == 0 {
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	mask := (uint64(1) << uint(bw)) - 1
	for _, v := range vals {
		acc |= ((uint64(v) - base) & mask) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
	return dst
}

func frlReadPacked(buf []byte, row, bw int) uint64 {
	if bw == 0 {
		return 0
	}
	bitPos := row * bw
	bytePos := bitPos >> 3
	shift := uint(bitPos & 7)
	var w uint64
	avail := len(buf) - bytePos
	if avail >= 8 {
		w = binary.LittleEndian.Uint64(buf[bytePos:])
	} else {
		for i := range avail {
			w |= uint64(buf[bytePos+i]) << uint(i*8)
		}
	}
	v := w >> shift
	if int(shift)+bw > 64 && bytePos+8 < len(buf) {
		v |= uint64(buf[bytePos+8]) << uint(64-shift)
	}
	return v & ((uint64(1) << uint(bw)) - 1)
}

func frlRationalPred(a, num, den, bias int64) int64 {
	if den == 0 {
		return bias
	}
	return (a*num + bias) / den
}

// EncodeFormulaInto synthesizes exact and residual cross-column integer formulas
// and string concatenations over cols (DAG order: parents strictly precede
// children), enforcing a strict MDL gate and appending a dual-CRC32C FRL1 frame
// to dst[:0].
func EncodeFormulaInto(dst []byte, cols []FormulaColumn, sc *FormulaScratch) ([]byte, []FormulaColMeta, error) {
	nCols := len(cols)
	if nCols == 0 || nCols > frlMaxCols {
		return dst[:0], nil, ErrFormulaInvalid
	}
	var rows int
	if cols[0].Kind == FormulaInt64 {
		rows = len(cols[0].Ints)
	} else if cols[0].Kind == FormulaBytes {
		rows = len(cols[0].Bytes)
	} else {
		return dst[:0], nil, ErrFormulaInvalid
	}
	if rows > frlMaxRows {
		return dst[:0], nil, ErrFormulaInvalid
	}
	for i := range nCols {
		switch cols[i].Kind {
		case FormulaInt64:
			if len(cols[i].Ints) != rows {
				return dst[:0], nil, ErrFormulaInvalid
			}
		case FormulaBytes:
			if len(cols[i].Bytes) != rows {
				return dst[:0], nil, ErrFormulaInvalid
			}
		default:
			return dst[:0], nil, ErrFormulaInvalid
		}
	}
	if sc == nil {
		sc = &FormulaScratch{}
	}

	dirLen := nCols * frlDirLen
	sc.bodyBuf = slices.Grow(sc.bodyBuf[:0], dirLen)[:dirLen]
	clear(sc.bodyBuf)
	metas := make([]FormulaColMeta, nCols)

	for c := range nCols {
		var op FormulaOp
		colA, colB := frlNoCol, frlNoCol
		var paramA, paramB int64
		var payload []byte
		if cols[c].Kind == FormulaInt64 {
			op, colA, colB, paramA, paramB, payload = encodeFormulaIntCol(cols, c, rows, sc)
		} else {
			op, colA, colB, paramA, payload = encodeFormulaStrCol(cols, c, rows, sc)
		}
		off := uint32(len(sc.bodyBuf))
		sc.bodyBuf = append(sc.bodyBuf, payload...)
		de := sc.bodyBuf[c*frlDirLen : (c+1)*frlDirLen]
		de[0] = byte(cols[c].Kind)
		de[1] = byte(op)
		de[2] = colA
		de[3] = colB
		binary.LittleEndian.PutUint32(de[4:8], off)
		binary.LittleEndian.PutUint32(de[8:12], uint32(len(payload)))
		binary.LittleEndian.PutUint64(de[12:20], uint64(paramA))
		binary.LittleEndian.PutUint32(de[20:24], uint32(paramB))

		ma, mb := -1, -1
		if colA != frlNoCol {
			ma = int(colA)
		}
		if colB != frlNoCol {
			mb = int(colB)
		}
		metas[c] = FormulaColMeta{
			Kind:   cols[c].Kind,
			Op:     op,
			ColA:   ma,
			ColB:   mb,
			Bytes:  len(payload),
			ParamA: paramA,
			ParamB: paramB,
		}
	}

	bodyLen := len(sc.bodyBuf)
	total := frlHeaderLen + bodyLen + frlCRCLen
	dst = slices.Grow(dst[:0], total)[:total]
	copy(dst[0:4], FormulaMagic)
	dst[4] = FormulaVersion
	dst[5] = 0
	binary.LittleEndian.PutUint16(dst[6:8], uint16(nCols))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(dst[16:20], 0)
	binary.LittleEndian.PutUint32(dst[20:24], storeio.PageChecksum(dst[0:20]))
	copy(dst[frlHeaderLen:frlHeaderLen+bodyLen], sc.bodyBuf)
	binary.LittleEndian.PutUint32(dst[frlHeaderLen+bodyLen:total], storeio.PageChecksum(dst[frlHeaderLen:frlHeaderLen+bodyLen]))
	return dst, metas, nil
}

func encodeFormulaIntCol(cols []FormulaColumn, colIdx, rows int, sc *FormulaScratch) (FormulaOp, uint8, uint8, int64, int64, []byte) {
	vals := cols[colIdx].Ints
	if rows == 0 {
		return OpIntRaw, frlNoCol, frlNoCol, 0, 0, nil
	}
	// Baseline: raw LE int64.
	rawLen := rows * 8
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], rawLen)[:rawLen]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(sc.rawBuf[i*8:], uint64(v))
	}
	bestOp := OpIntRaw
	bestA, bestB := frlNoCol, frlNoCol
	var bestPA, bestPB int64
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// Trial standalone VRA1 rANS.
	var err error
	sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans)
	if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
		bestOp = OpIntRANS
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// Trial standalone OpIntFOR bitpacking (O(1) point decode!).
	minV, maxV := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := uint64(maxV) - uint64(minV)
	if span < (1 << 56) {
		bw := bits.Len64(span)
		packedBytes := (rows*bw + 7) >> 3
		if packedBytes < len(sc.bestBuf) {
			sc.trialBuf = frlPackBits(sc.trialBuf[:0], vals, uint64(minV), bw)
			bestOp = OpIntFOR
			bestA, bestB = frlNoCol, frlNoCol
			bestPA, bestPB = minV, int64(bw)
			sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
		}
	}

	sampN := min(rows, frlSampleMax)
	tryCandidate := func(op FormulaOp, a, b uint8, pA, pB int64, pred func(i int) int64) {
		// Fast sample gate: bail if sample is obviously incompressible.
		exactSamp := true
		for i := range sampN {
			if vals[i] != pred(i) {
				exactSamp = false
				break
			}
		}
		if exactSamp {
			// Verify full column exactness first for 0-byte residual!
			allExact := true
			for i := sampN; i < rows; i++ {
				if vals[i] != pred(i) {
					allExact = false
					break
				}
			}
			if allExact {
				bestOp = op
				bestA, bestB = a, b
				bestPA, bestPB = pA, pB
				sc.bestBuf = sc.bestBuf[:0]
				return
			}
		}
		// Encode ZigZag-varint residuals + VRA1.
		sc.resBuf = sc.resBuf[:0]
		var tmp [binary.MaxVarintLen64]byte
		for i := range rows {
			d := vals[i] - pred(i)
			n := binary.PutUvarint(tmp[:], zigzagEncode64(d))
			sc.resBuf = append(sc.resBuf, tmp[:n]...)
			if len(sc.resBuf) >= len(sc.bestBuf)*2 && len(sc.bestBuf) > 0 {
				return
			}
		}
		if len(sc.bestBuf) == 0 {
			return
		}
		sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.resBuf, &sc.rans)
		if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
			bestOp = op
			bestA, bestB = a, b
			bestPA, bestPB = pA, pB
			sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
		}
	}

	// Collect prior int columns (DAG order: strictly < colIdx).
	for a := range colIdx {
		if cols[a].Kind != FormulaInt64 {
			continue
		}
		va := cols[a].Ints
		// 1) Binary formulas: A+B, A-B, A*B for b in [0..colIdx).
		for b := range colIdx {
			if cols[b].Kind != FormulaInt64 || len(sc.bestBuf) == 0 {
				continue
			}
			vb := cols[b].Ints
			if b >= a { // commutative
				tryCandidate(OpIntAdd, uint8(a), uint8(b), 0, 0, func(i int) int64 { return va[i] + vb[i] })
				if len(sc.bestBuf) == 0 {
					break
				}
				tryCandidate(OpIntMul, uint8(a), uint8(b), 0, 0, func(i int) int64 { return va[i] * vb[i] })
				if len(sc.bestBuf) == 0 {
					break
				}
			}
			if b != a {
				tryCandidate(OpIntSub, uint8(a), uint8(b), 0, 0, func(i int) int64 { return va[i] - vb[i] })
				if len(sc.bestBuf) == 0 {
					break
				}
			}
		}
		if len(sc.bestBuf) == 0 {
			break
		}

		// 2) Unary OLS linear regression (slope*A + intercept) on <= 64 sample rows.
		if sampN >= 2 {
			var sumX, sumY float64
			for i := range sampN {
				sumX += float64(va[i])
				sumY += float64(vals[i])
			}
			mx, my := sumX/float64(sampN), sumY/float64(sampN)
			var cov, vx float64
			for i := range sampN {
				dx := float64(va[i]) - mx
				cov += dx * (float64(vals[i]) - my)
				vx += dx * dx
			}
			if vx > 0 {
				slopeF := cov / vx
				// Test rational rounding denominators (10, 100, 1000, 10000) for exact tax/rate formulas.
				for _, den := range [4]int64{10, 100, 1000, 10000} {
					numF := math.Round(slopeF * float64(den))
					if math.Abs(numF) > 1e6 || numF == 0 {
						continue
					}
					num := int64(numF)
					// Try standard half-up rounding bias (den/2) and floor bias (0).
					for _, bias := range [2]int64{den / 2, 0} {
						// Quick sample match check (skip noisy rational candidates).
						hits := 0
						for i := range sampN {
							if frlRationalPred(va[i], num, den, bias) == vals[i] {
								hits++
							}
						}
						if hits*4 >= sampN*3 {
							tryCandidate(OpIntRational, uint8(a), frlNoCol, num, (den<<16)|bias, func(i int) int64 {
								return frlRationalPred(va[i], num, den, bias)
							})
							if len(sc.bestBuf) == 0 {
								return bestOp, bestA, bestB, bestPA, bestPB, sc.bestBuf
							}
						}
					}
				}
				// Plain integer OLS: slope*A + intercept (skip degenerate slope==0).
				slope := int64(math.Round(slopeF))
				if slope != 0 && math.Abs(float64(slope)) <= 1e9 {
					interceptF := math.Round(my - float64(slope)*mx)
					if interceptF >= math.MinInt32 && interceptF <= math.MaxInt32 {
						intercept := int64(interceptF)
						var maxErr int64
						for i := range sampN {
							d := vals[i] - (slope*va[i] + intercept)
							if d < 0 {
								d = -d
							}
							if d > maxErr {
								maxErr = d
							}
						}
						if maxErr < (1 << 32) {
							tryCandidate(OpIntOLS, uint8(a), frlNoCol, slope, intercept, func(i int) int64 {
								return slope*va[i] + intercept
							})
							if len(sc.bestBuf) == 0 {
								return bestOp, bestA, bestB, bestPA, bestPB, sc.bestBuf
							}
						}
					}
				}
			}
		}
	}
	return bestOp, bestA, bestB, bestPA, bestPB, sc.bestBuf
}

func encodeFormulaStrCol(cols []FormulaColumn, colIdx, rows int, sc *FormulaScratch) (FormulaOp, uint8, uint8, int64, []byte) {
	vals := cols[colIdx].Bytes
	if rows == 0 {
		return OpStrRaw, frlNoCol, frlNoCol, 0, nil
	}
	offBytes := (rows + 1) * 4
	dataLen := 0
	fixedLen := len(vals[0])
	isFixed := true
	for _, b := range vals {
		dataLen += len(b)
		if len(b) != fixedLen {
			isFixed = false
		}
	}
	sc.rawBuf = slices.Grow(sc.rawBuf[:0], offBytes+dataLen)[:offBytes+dataLen]
	cur := uint32(0)
	pos := offBytes
	for i, b := range vals {
		binary.LittleEndian.PutUint32(sc.rawBuf[i*4:], cur)
		copy(sc.rawBuf[pos:], b)
		cur += uint32(len(b))
		pos += len(b)
	}
	binary.LittleEndian.PutUint32(sc.rawBuf[rows*4:], cur)
	bestOp := OpStrRaw
	bestA, bestB := frlNoCol, frlNoCol
	var bestPA int64
	sc.bestBuf = append(sc.bestBuf[:0], sc.rawBuf...)

	// Trial fixed-width raw (eliminates +4 B/row offset array on UUIDs/hashes/tokens).
	if isFixed && dataLen < len(sc.bestBuf) {
		sc.trialBuf = slices.Grow(sc.trialBuf[:0], dataLen)[:dataLen]
		copy(sc.trialBuf, sc.rawBuf[offBytes:])
		bestOp = OpStrFixedRaw
		bestPA = int64(fixedLen)
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	var err error
	sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], sc.rawBuf, &sc.rans)
	if err == nil && len(sc.trialBuf) < len(sc.bestBuf) {
		bestOp = OpStrRANS
		bestPA = 0
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// Trial dictionary + bitpacked codes (O(1) zero-scratch decode!).
	if tryEncodeStrDict(vals, rows, len(sc.bestBuf), sc) {
		bestOp = OpStrDict
		bestPA = 0
		sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
	}

	// Discover S_c = prefix + S_a + sep + S_b + suffix over prior byte columns.
	for a := range colIdx {
		if cols[a].Kind != FormulaBytes {
			continue
		}
		va := cols[a].Bytes
		// Try unary: prefix + S_a + suffix.
		if pref, suf, ok := discoverUnaryConcat(vals, va); ok {
			if tryEncodeStrConcat(vals, va, nil, pref, nil, suf, rows, len(sc.bestBuf), sc) {
				bestOp = OpStrConcat
				bestA, bestB = uint8(a), frlNoCol
				bestPA = 0
				sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
			}
		}
		// Try binary: prefix + S_a + sep + S_b + suffix.
		for b := range colIdx {
			if cols[b].Kind != FormulaBytes || b == a {
				continue
			}
			vb := cols[b].Bytes
			if pref, sep, suf, ok := discoverBinaryConcat(vals, va, vb); ok {
				if tryEncodeStrConcat(vals, va, vb, pref, sep, suf, rows, len(sc.bestBuf), sc) {
					bestOp = OpStrConcat
					bestA, bestB = uint8(a), uint8(b)
					bestPA = 0
					sc.bestBuf, sc.trialBuf = sc.trialBuf, sc.bestBuf
				}
			}
		}
	}
	return bestOp, bestA, bestB, bestPA, sc.bestBuf
}

func tryEncodeStrDict(vals [][]byte, rows, limit int, sc *FormulaScratch) bool {
	// Keep row indexes instead of copying keys. Slots hold code+1 (zero
	// means empty), and first[code] preserves first-occurrence wire order.
	// At most half the slots are occupied, even at the dictionary limit.
	maxEntries := min(rows, frlMaxDictStr)
	slotCount := 1 << bits.Len(uint(2*maxEntries-1))
	size := slotCount + maxEntries + rows
	sc.dictWork = slices.Grow(sc.dictWork[:0], size)[:size]
	slots := sc.dictWork[:slotCount]
	first := sc.dictWork[slotCount : slotCount : slotCount+maxEntries]
	codes := sc.dictWork[slotCount+maxEntries:]
	clear(slots)
	seed := maphash.MakeSeed()
	mask := uint64(slotCount - 1)
	dictBytes := 0
	for i, b := range vals {
		slot := maphash.Bytes(seed, b) & mask
		for slots[slot] != 0 {
			code := slots[slot] - 1
			if bytes.Equal(vals[first[code]], b) {
				break
			}
			slot = (slot + 1) & mask
		}
		if slots[slot] == 0 {
			if len(first) == frlMaxDictStr {
				return false
			}
			first = append(first, uint32(i))
			slots[slot] = uint32(len(first))
			dictBytes += len(b)
		}
		codes[i] = slots[slot] - 1
	}
	dictCount := len(first)
	bw := bits.Len(uint(dictCount - 1))
	offsLen := (dictCount + 1) * 4
	packedLen := (rows*bw + 7) >> 3
	total := 8 + offsLen + dictBytes + packedLen
	if total >= limit {
		return false
	}
	dst := slices.Grow(sc.trialBuf[:0], total)[:total]
	binary.LittleEndian.PutUint32(dst[0:4], uint32(dictCount))
	dst[4] = uint8(bw)
	dst[5], dst[6], dst[7] = 0, 0, 0
	pos := 8
	dataOff := pos + offsLen
	cur := uint32(0)
	for _, row := range first {
		e := vals[row]
		binary.LittleEndian.PutUint32(dst[pos:pos+4], cur)
		copy(dst[dataOff+int(cur):], e)
		cur += uint32(len(e))
		pos += 4
	}
	binary.LittleEndian.PutUint32(dst[pos:pos+4], cur)
	packedStart := dataOff + int(cur)
	_ = frlPackBits(dst[packedStart:packedStart], codes, 0, bw)
	sc.trialBuf = dst
	return true
}

func discoverUnaryConcat(vc, va [][]byte) (pref, suf []byte, ok bool) {
	limit := min(len(vc), frlSampleMax)
	for i := range limit {
		if len(va[i]) == 0 {
			continue
		}
		idx := bytes.Index(vc[i], va[i])
		if idx >= 0 && idx <= frlMaxAffixLen && len(vc[i])-idx-len(va[i]) <= frlMaxAffixLen {
			return vc[i][:idx], vc[i][idx+len(va[i]):], true
		}
	}
	return nil, nil, false
}

func discoverBinaryConcat(vc, va, vb [][]byte) (pref, sep, suf []byte, ok bool) {
	limit := min(len(vc), frlSampleMax)
	for i := range limit {
		if len(va[i]) == 0 || len(vb[i]) == 0 {
			continue
		}
		ia := bytes.Index(vc[i], va[i])
		if ia < 0 || ia > frlMaxAffixLen {
			continue
		}
		afterA := ia + len(va[i])
		ib := bytes.Index(vc[i][afterA:], vb[i])
		if ib < 0 || ib > frlMaxAffixLen {
			continue
		}
		afterB := afterA + ib + len(vb[i])
		if len(vc[i])-afterB > frlMaxAffixLen {
			continue
		}
		return vc[i][:ia], vc[i][afterA : afterA+ib], vc[i][afterB:], true
	}
	return nil, nil, nil, false
}

func tryEncodeStrConcat(vc, va, vb [][]byte, pref, sep, suf []byte, rows, limit int, sc *FormulaScratch) bool {
	maxExc := (rows * frlMaxExcPctNum) / 100
	bmLen := (rows + 7) >> 3
	excCount := 0
	sc.excData = sc.excData[:0]
	sc.excOffs = append(sc.excOffs[:0], 0)
	sc.excBM = slices.Grow(sc.excBM[:0], bmLen)[:bmLen]
	clear(sc.excBM)

	for i := range rows {
		c := vc[i]
		a := va[i]
		match := len(c) >= len(pref)+len(a)+len(suf) &&
			bytes.HasPrefix(c, pref) &&
			bytes.HasSuffix(c, suf) &&
			bytes.HasPrefix(c[len(pref):], a)
		if match && vb != nil {
			b := vb[i]
			mid := c[len(pref)+len(a) : len(c)-len(suf)]
			match = len(mid) == len(sep)+len(b) &&
				bytes.HasPrefix(mid, sep) &&
				bytes.Equal(mid[len(sep):], b)
		} else if match {
			match = len(c) == len(pref)+len(a)+len(suf)
		}
		if !match {
			if excCount >= maxExc {
				return false
			}
			sc.excBM[i>>3] |= 1 << uint(i&7)
			excCount++
			sc.excData = append(sc.excData, c...)
			sc.excOffs = append(sc.excOffs, uint32(len(sc.excData)))
		}
	}

	total := 6 + len(pref) + len(sep) + len(suf) + 4
	if excCount > 0 {
		total += bmLen + (excCount+1)*4 + len(sc.excData)
	}
	if total >= limit {
		return false
	}
	dst := slices.Grow(sc.trialBuf[:0], total)[:total]
	binary.LittleEndian.PutUint16(dst[0:2], uint16(len(pref)))
	binary.LittleEndian.PutUint16(dst[2:4], uint16(len(sep)))
	binary.LittleEndian.PutUint16(dst[4:6], uint16(len(suf)))
	pos := 6
	pos += copy(dst[pos:], pref)
	pos += copy(dst[pos:], sep)
	pos += copy(dst[pos:], suf)
	binary.LittleEndian.PutUint32(dst[pos:pos+4], uint32(excCount))
	pos += 4
	if excCount > 0 {
		pos += copy(dst[pos:], sc.excBM[:bmLen])
		for _, off := range sc.excOffs {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], off)
			pos += 4
		}
		copy(dst[pos:], sc.excData)
	}
	sc.trialBuf = dst
	return true
}

// --- Open & Zero-Alloc Decode -----------------------------------------------

func validateRawStrLayout(p []byte, rows int) bool {
	if rows == 0 {
		return len(p) == 0
	}
	offBase := (rows + 1) * 4
	if len(p) < offBase {
		return false
	}
	dataLen := uint32(len(p) - offBase)
	prev := binary.LittleEndian.Uint32(p[0:4])
	if prev != 0 {
		return false
	}
	for i := 1; i <= rows; i++ {
		cur := binary.LittleEndian.Uint32(p[i*4:])
		if cur < prev || cur > dataLen {
			return false
		}
		prev = cur
	}
	return prev == dataLen
}

// OpenFormulaFrame strictly validates an FRL1 frame (magic, version, dual
// Castagnoli CRC32C, opcode/type integrity, DAG parent indices < col, contiguous
// offsets, affix & exception bounds) and returns a read-only view.
func OpenFormulaFrame(data []byte) (*FormulaFrame, error) {
	if len(data) < frlHeaderLen+frlCRCLen {
		return nil, ErrFormulaCorrupt
	}
	if string(data[:4]) != FormulaMagic || data[4] != FormulaVersion || data[5] != 0 {
		return nil, ErrFormulaCorrupt
	}
	if binary.LittleEndian.Uint32(data[16:20]) != 0 {
		return nil, ErrFormulaCorrupt
	}
	hdrCRC := binary.LittleEndian.Uint32(data[20:24])
	if storeio.PageChecksum(data[:20]) != hdrCRC {
		return nil, ErrFormulaCorrupt
	}
	nCols := int(binary.LittleEndian.Uint16(data[6:8]))
	rowsU := binary.LittleEndian.Uint32(data[8:12])
	bodyLen := uint64(binary.LittleEndian.Uint32(data[12:16]))
	if nCols <= 0 || nCols > frlMaxCols || rowsU > frlMaxRows {
		return nil, ErrFormulaCorrupt
	}
	if uint64(frlHeaderLen)+bodyLen+uint64(frlCRCLen) != uint64(len(data)) {
		return nil, ErrFormulaCorrupt
	}
	body := data[frlHeaderLen : frlHeaderLen+int(bodyLen)]
	bodyCRC := binary.LittleEndian.Uint32(data[frlHeaderLen+int(bodyLen):])
	if storeio.PageChecksum(body) != bodyCRC {
		return nil, ErrFormulaCorrupt
	}
	dirLen := uint64(nCols) * frlDirLen
	if bodyLen < dirLen {
		return nil, ErrFormulaCorrupt
	}

	f := &FormulaFrame{
		raw: data, body: body, hdrCRC: hdrCRC, bodyCRC: bodyCRC,
		colCount: nCols, rows: int(rowsU),
	}
	cursor := dirLen
	for c := range nCols {
		de := body[c*frlDirLen : (c+1)*frlDirLen]
		kind := FormulaColKind(de[0])
		op := FormulaOp(de[1])
		colA := de[2]
		colB := de[3]
		off := uint64(binary.LittleEndian.Uint32(de[4:8]))
		dLen := uint64(binary.LittleEndian.Uint32(de[8:12]))
		paramA := int64(binary.LittleEndian.Uint64(de[12:20]))
		paramB := int64(binary.LittleEndian.Uint32(de[20:24]))
		if op == OpIntOLS {
			paramB = int64(int32(binary.LittleEndian.Uint32(de[20:24])))
		}
		if off != cursor || off+dLen > bodyLen {
			return nil, ErrFormulaCorrupt
		}
		cursor += dLen
		p := body[off : off+dLen]

		switch kind {
		case FormulaInt64:
			switch op {
			case OpIntRaw:
				if colA != frlNoCol || colB != frlNoCol || dLen != uint64(rowsU)*8 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntRANS:
				if colA != frlNoCol || colB != frlNoCol || (rowsU > 0 && dLen == 0) {
					return nil, ErrFormulaCorrupt
				}
			case OpIntFOR:
				if colA != frlNoCol || colB != frlNoCol || paramB < 0 || paramB > 56 {
					return nil, ErrFormulaCorrupt
				}
				want := (uint64(rowsU)*uint64(paramB) + 7) >> 3
				if dLen != want {
					return nil, ErrFormulaCorrupt
				}
			case OpIntAdd, OpIntSub, OpIntMul:
				if colA == frlNoCol || colB == frlNoCol || int(colA) >= c || int(colB) >= c {
					return nil, ErrFormulaCorrupt
				}
				if f.cols[colA].kind != FormulaInt64 || f.cols[colB].kind != FormulaInt64 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntRational:
				if colA == frlNoCol || colB != frlNoCol || int(colA) >= c || f.cols[colA].kind != FormulaInt64 {
					return nil, ErrFormulaCorrupt
				}
				if (paramB >> 16) <= 0 {
					return nil, ErrFormulaCorrupt
				}
			case OpIntOLS:
				if colA == frlNoCol || colB != frlNoCol || int(colA) >= c || f.cols[colA].kind != FormulaInt64 {
					return nil, ErrFormulaCorrupt
				}
			default:
				return nil, ErrFormulaCorrupt
			}
		case FormulaBytes:
			switch op {
			case OpStrRaw:
				if colA != frlNoCol || colB != frlNoCol || !validateRawStrLayout(p, int(rowsU)) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrRANS:
				if colA != frlNoCol || colB != frlNoCol || (rowsU > 0 && dLen == 0) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrFixedRaw:
				if colA != frlNoCol || colB != frlNoCol || paramA < 0 {
					return nil, ErrFormulaCorrupt
				}
				if uint64(rowsU)*uint64(paramA) != dLen {
					return nil, ErrFormulaCorrupt
				}
			case OpStrDict:
				if colA != frlNoCol || colB != frlNoCol || (rowsU > 0 && len(p) < 12) {
					return nil, ErrFormulaCorrupt
				}
			case OpStrConcat:
				if colA == frlNoCol || int(colA) >= c || f.cols[colA].kind != FormulaBytes {
					return nil, ErrFormulaCorrupt
				}
				if colB != frlNoCol && (int(colB) >= c || f.cols[colB].kind != FormulaBytes) {
					return nil, ErrFormulaCorrupt
				}
			default:
				return nil, ErrFormulaCorrupt
			}
		default:
			return nil, ErrFormulaCorrupt
		}

		d := frlColDesc{
			kind: kind, op: op, colA: colA, colB: colB,
			dataOff: uint32(off), dataLen: uint32(dLen), paramA: paramA, paramB: paramB,
		}
		if op == OpStrDict && rowsU > 0 {
			if len(p) < 12 || p[5] != 0 || p[6] != 0 || p[7] != 0 {
				return nil, ErrFormulaCorrupt
			}
			dictCount := binary.LittleEndian.Uint32(p[0:4])
			bw := p[4]
			if dictCount == 0 || dictCount > frlMaxDictStr || bw > 13 {
				return nil, ErrFormulaCorrupt
			}
			wantBW := uint8(0)
			if dictCount > 1 {
				wantBW = uint8(bits.Len(uint(dictCount - 1)))
			}
			if bw != wantBW {
				return nil, ErrFormulaCorrupt
			}
			offsBytes := (int(dictCount) + 1) * 4
			packedLen := (int(rowsU)*int(bw) + 7) >> 3
			if 8+offsBytes+packedLen > len(p) {
				return nil, ErrFormulaCorrupt
			}
			d.dictCount = dictCount
			d.dictBW = bw
			d.dictOffsRaw = p[8 : 8+offsBytes]
			dataEnd := len(p) - packedLen
			d.dictData = p[8+offsBytes : dataEnd]
			d.dictCodes = p[dataEnd:]
			prev := binary.LittleEndian.Uint32(d.dictOffsRaw[0:4])
			if prev != 0 {
				return nil, ErrFormulaCorrupt
			}
			for di := 1; di <= int(dictCount); di++ {
				cur := binary.LittleEndian.Uint32(d.dictOffsRaw[di*4:])
				if cur < prev || int(cur) > len(d.dictData) {
					return nil, ErrFormulaCorrupt
				}
				prev = cur
			}
			if int(prev) != len(d.dictData) {
				return nil, ErrFormulaCorrupt
			}
		}
		if op == OpStrConcat && rowsU > 0 {
			if len(p) < 10 {
				return nil, ErrFormulaCorrupt
			}
			pL := int(binary.LittleEndian.Uint16(p[0:2]))
			sL := int(binary.LittleEndian.Uint16(p[2:4]))
			xL := int(binary.LittleEndian.Uint16(p[4:6]))
			pos := 6
			if pos+pL+sL+xL+4 > len(p) {
				return nil, ErrFormulaCorrupt
			}
			d.prefix = p[pos : pos+pL]
			pos += pL
			d.sep = p[pos : pos+sL]
			pos += sL
			d.suffix = p[pos : pos+xL]
			pos += xL
			d.excCount = binary.LittleEndian.Uint32(p[pos : pos+4])
			pos += 4
			if d.excCount > rowsU {
				return nil, ErrFormulaCorrupt
			}
			if d.excCount > 0 {
				bmLen := (int(rowsU) + 7) >> 3
				offsBytes := (int(d.excCount) + 1) * 4
				if pos+bmLen+offsBytes > len(p) {
					return nil, ErrFormulaCorrupt
				}
				d.excBM = p[pos : pos+bmLen]
				pos += bmLen
				d.excOffsRaw = p[pos : pos+offsBytes]
				pos += offsBytes
				d.excData = p[pos:]
				prev := binary.LittleEndian.Uint32(d.excOffsRaw[0:4])
				if prev != 0 {
					return nil, ErrFormulaCorrupt
				}
				for ei := 1; ei <= int(d.excCount); ei++ {
					cur := binary.LittleEndian.Uint32(d.excOffsRaw[ei*4:])
					if cur < prev || int(cur) > len(d.excData) {
						return nil, ErrFormulaCorrupt
					}
					prev = cur
				}
				if int(prev) != len(d.excData) {
					return nil, ErrFormulaCorrupt
				}
			} else if pos != len(p) {
				return nil, ErrFormulaCorrupt
			}
		}
		f.cols[c] = d
	}
	if cursor != bodyLen {
		return nil, ErrFormulaCorrupt
	}
	return f, nil
}

// DecodeInt64At evaluates exact integer formula column col at row in O(1) with
// zero allocations. Returns false if the column carries a residual stream.
func (f *FormulaFrame) DecodeInt64At(col, row int) (int64, bool) {
	if f == nil || col < 0 || col >= f.colCount || row < 0 || row >= f.rows {
		return 0, false
	}
	d := &f.cols[col]
	if d.kind != FormulaInt64 {
		return 0, false
	}
	switch d.op {
	case OpIntRaw:
		return int64(binary.LittleEndian.Uint64(f.body[int(d.dataOff)+row*8:])), true
	case OpIntFOR:
		idx := frlReadPacked(f.body[d.dataOff:d.dataOff+d.dataLen], row, int(d.paramB))
		return int64(uint64(d.paramA) + idx), true
	case OpIntAdd, OpIntSub, OpIntMul, OpIntRational, OpIntOLS:
		if d.dataLen != 0 {
			return 0, false
		}
		a, ok := f.DecodeInt64At(int(d.colA), row)
		if !ok {
			return 0, false
		}
		if d.op == OpIntRational {
			den := d.paramB >> 16
			bias := d.paramB & 0xffff
			return frlRationalPred(a, d.paramA, den, bias), true
		}
		if d.op == OpIntOLS {
			return d.paramA*a + d.paramB, true
		}
		b, ok := f.DecodeInt64At(int(d.colB), row)
		if !ok {
			return 0, false
		}
		switch d.op {
		case OpIntAdd:
			return a + b, true
		case OpIntSub:
			return a - b, true
		default:
			return a * b, true
		}
	default:
		return 0, false
	}
}

// DecodeInt64ColumnInto decodes an integer column (resolving any formula chain
// and VRA1 residual stream) into dst[:0] with 0 B/op, 0 allocs/op warm.
func (f *FormulaFrame) DecodeInt64ColumnInto(dst []int64, col int, sc *FormulaScratch) ([]int64, error) {
	if f == nil || col < 0 || col >= f.colCount || f.cols[col].kind != FormulaInt64 {
		return dst[:0], ErrFormulaRange
	}
	if sc == nil {
		sc = &FormulaScratch{}
	}
	if cap(sc.ints) < f.colCount {
		sc.ints = make([][]int64, f.colCount)
	}
	return f.decodeIntColCached(dst, col, sc)
}

func (f *FormulaFrame) decodeIntColCached(dst []int64, col int, sc *FormulaScratch) ([]int64, error) {
	d := &f.cols[col]
	n := f.rows
	dst = slices.Grow(dst[:0], n)[:n]
	if n == 0 {
		return dst, nil
	}
	payload := f.body[d.dataOff : d.dataOff+d.dataLen]
	switch d.op {
	case OpIntRaw:
		if len(payload) != n*8 {
			return dst[:0], ErrFormulaCorrupt
		}
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint64(payload[i*8:]))
		}
		return dst, nil
	case OpIntFOR:
		bw := int(d.paramB)
		base := uint64(d.paramA)
		for i := range n {
			dst[i] = int64(base + frlReadPacked(payload, i, bw))
		}
		return dst, nil
	case OpIntRANS:
		var err error
		sc.rawBuf, _, err = storeio.DecodeRANSInto(sc.rawBuf[:0], payload, n*8, &sc.rans)
		if err != nil || len(sc.rawBuf) != n*8 {
			return dst[:0], ErrFormulaCorrupt
		}
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint64(sc.rawBuf[i*8:]))
		}
		return dst, nil
	case OpIntAdd, OpIntSub, OpIntMul, OpIntRational, OpIntOLS:
		var err error
		sc.ints[d.colA], err = f.decodeIntColCached(sc.ints[d.colA], int(d.colA), sc)
		if err != nil {
			return dst[:0], err
		}
		va := sc.ints[d.colA]
		if d.op == OpIntRational {
			den := d.paramB >> 16
			bias := d.paramB & 0xffff
			for i := range n {
				dst[i] = frlRationalPred(va[i], d.paramA, den, bias)
			}
		} else if d.op == OpIntOLS {
			for i := range n {
				dst[i] = d.paramA*va[i] + d.paramB
			}
		} else {
			sc.ints[d.colB], err = f.decodeIntColCached(sc.ints[d.colB], int(d.colB), sc)
			if err != nil {
				return dst[:0], err
			}
			vb := sc.ints[d.colB]
			switch d.op {
			case OpIntAdd:
				for i := range n {
					dst[i] = va[i] + vb[i]
				}
			case OpIntSub:
				for i := range n {
					dst[i] = va[i] - vb[i]
				}
			case OpIntMul:
				for i := range n {
					dst[i] = va[i] * vb[i]
				}
			}
		}
		if d.dataLen > 0 {
			sc.resBuf, _, err = storeio.DecodeRANSInto(sc.resBuf[:0], payload, n*10, &sc.rans)
			if err != nil {
				return dst[:0], ErrFormulaCorrupt
			}
			off := 0
			for i := range n {
				u, k := binary.Uvarint(sc.resBuf[off:])
				if k <= 0 {
					return dst[:0], ErrFormulaCorrupt
				}
				off += k
				dst[i] += zigzagDecode64(u)
			}
			if off != len(sc.resBuf) {
				return dst[:0], ErrFormulaCorrupt
			}
		}
		return dst, nil
	default:
		return dst[:0], ErrFormulaCorrupt
	}
}

func (f *FormulaFrame) ensureStrScratch(sc *FormulaScratch) {
	if cap(sc.strColBuf) < f.colCount {
		sc.strColBuf = make([][]byte, f.colCount)
	}
	if cap(sc.strCache) < f.colCount {
		sc.strCache = make([][]byte, f.colCount)
	}
	if cap(sc.strCacheValid) < f.colCount {
		sc.strCacheValid = make([]bool, f.colCount)
	}
	if sc.strCacheHdrCRC != f.hdrCRC ||
		sc.strCacheBodyCRC != f.bodyCRC ||
		sc.strCacheLen != len(f.raw) ||
		sc.strCacheCols != f.colCount {
		clear(sc.strCacheValid[:f.colCount])
		sc.strCacheHdrCRC = f.hdrCRC
		sc.strCacheBodyCRC = f.bodyCRC
		sc.strCacheLen = len(f.raw)
		sc.strCacheCols = f.colCount
	}
}

// DecodeBytesAtInto reconstructs string cell (col, row) straight into dst[:0]
// with 0 B/op, 0 allocs/op warm (including OpStrRANS parents cached in sc).
func (f *FormulaFrame) DecodeBytesAtInto(dst []byte, col, row int, sc *FormulaScratch) ([]byte, error) {
	if f == nil || col < 0 || col >= f.colCount || row < 0 || row >= f.rows {
		return dst[:0], ErrFormulaRange
	}
	d := &f.cols[col]
	if d.kind != FormulaBytes {
		return dst[:0], ErrFormulaRange
	}
	switch d.op {
	case OpStrRaw:
		p := f.body[d.dataOff : d.dataOff+d.dataLen]
		s := binary.LittleEndian.Uint32(p[row*4:])
		e := binary.LittleEndian.Uint32(p[(row+1)*4:])
		offBase := (f.rows + 1) * 4
		return append(dst[:0], p[offBase+int(s):offBase+int(e)]...), nil
	case OpStrFixedRaw:
		p := f.body[d.dataOff : d.dataOff+d.dataLen]
		L := int(d.paramA)
		return append(dst[:0], p[row*L:(row+1)*L]...), nil
	case OpStrDict:
		idx := uint32(0)
		if d.dictBW > 0 {
			idx = uint32(frlReadPacked(d.dictCodes, row, int(d.dictBW)))
		}
		if idx >= d.dictCount {
			return dst[:0], ErrFormulaCorrupt
		}
		s := binary.LittleEndian.Uint32(d.dictOffsRaw[idx*4:])
		e := binary.LittleEndian.Uint32(d.dictOffsRaw[(idx+1)*4:])
		return append(dst[:0], d.dictData[s:e]...), nil
	case OpStrRANS:
		if sc == nil {
			sc = &FormulaScratch{}
		}
		f.ensureStrScratch(sc)
		if !sc.strCacheValid[col] {
			payload := f.body[d.dataOff : d.dataOff+d.dataLen]
			var err error
			sc.strCache[col], _, err = storeio.DecodeRANSInto(sc.strCache[col][:0], payload, frlMaxStrBytes, &sc.rans)
			if err != nil || !validateRawStrLayout(sc.strCache[col], f.rows) {
				return dst[:0], ErrFormulaCorrupt
			}
			sc.strCacheValid[col] = true
		}
		p := sc.strCache[col]
		s := binary.LittleEndian.Uint32(p[row*4:])
		e := binary.LittleEndian.Uint32(p[(row+1)*4:])
		offBase := (f.rows + 1) * 4
		return append(dst[:0], p[offBase+int(s):offBase+int(e)]...), nil
	case OpStrConcat:
		if d.excCount > 0 && (d.excBM[row>>3]>>uint(row&7))&1 != 0 {
			// Count set bits before row to locate exception slot in O(row/8).
			rank := 0
			full := row >> 3
			for i := range full {
				rank += bits.OnesCount8(d.excBM[i])
			}
			mask := byte((1 << uint(row&7)) - 1)
			rank += bits.OnesCount8(d.excBM[full] & mask)
			s := binary.LittleEndian.Uint32(d.excOffsRaw[rank*4:])
			e := binary.LittleEndian.Uint32(d.excOffsRaw[(rank+1)*4:])
			return append(dst[:0], d.excData[s:e]...), nil
		}
		if sc == nil {
			sc = &FormulaScratch{}
		}
		f.ensureStrScratch(sc)
		var err error
		sc.strColBuf[d.colA], err = f.DecodeBytesAtInto(sc.strColBuf[d.colA][:0], int(d.colA), row, sc)
		if err != nil {
			return dst[:0], err
		}
		if d.colB != frlNoCol {
			sc.strColBuf[d.colB], err = f.DecodeBytesAtInto(sc.strColBuf[d.colB][:0], int(d.colB), row, sc)
			if err != nil {
				return dst[:0], err
			}
		}
		out := append(dst[:0], d.prefix...)
		out = append(out, sc.strColBuf[d.colA]...)
		if d.colB != frlNoCol {
			out = append(out, d.sep...)
			out = append(out, sc.strColBuf[d.colB]...)
		}
		out = append(out, d.suffix...)
		return out, nil
	default:
		return dst[:0], ErrFormulaCorrupt
	}
}
