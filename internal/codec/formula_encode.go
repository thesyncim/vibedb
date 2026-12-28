package codec

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
			op, colA, colB, paramA, paramB, payload = sc.encodeIntCol(cols, c, rows)
		} else {
			op, colA, colB, paramA, payload = sc.encodeStrCol(cols, c, rows)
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
	total := frlHeaderLen + bodyLen + frameCRCLen
	dst = slices.Grow(dst[:0], total)[:total]
	copy(dst[0:4], FormulaMagic)
	dst[4] = FormulaVersion
	dst[5] = 0
	binary.LittleEndian.PutUint16(dst[6:8], uint16(nCols))
	binary.LittleEndian.PutUint32(dst[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(bodyLen))
	binary.LittleEndian.PutUint32(dst[16:20], 0)
	copy(dst[frlHeaderLen:], sc.bodyBuf)
	putFrameCRCs(dst, frlHeaderLen)
	return dst, metas, nil
}

func (sc *FormulaScratch) encodeIntCol(cols []FormulaColumn, colIdx, rows int) (FormulaOp, uint8, uint8, int64, int64, []byte) {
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

func (sc *FormulaScratch) encodeStrCol(cols []FormulaColumn, colIdx, rows int) (FormulaOp, uint8, uint8, int64, []byte) {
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
	if sc.tryEncodeStrDict(vals, rows, len(sc.bestBuf)) {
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
			if sc.tryEncodeStrConcat(vals, va, nil, pref, nil, suf, rows, len(sc.bestBuf)) {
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
				if sc.tryEncodeStrConcat(vals, va, vb, pref, sep, suf, rows, len(sc.bestBuf)) {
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

func (sc *FormulaScratch) tryEncodeStrDict(vals [][]byte, rows, limit int) bool {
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

func (sc *FormulaScratch) tryEncodeStrConcat(vc, va, vb [][]byte, pref, sep, suf []byte, rows, limit int) bool {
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
