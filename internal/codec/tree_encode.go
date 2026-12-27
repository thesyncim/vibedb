package codec

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// --- Int64 MDL Tree ---------------------------------------------------------

func encodeBestInt64(vals []int64, prev []TreeColumn, sc *TreeEncodeScratch) (TreeStrategy, uint16, uint16, []byte) {
	n := len(vals)
	bestStrat := StratRaw
	var bestP0, bestP1 uint16
	raw := growBytes(sc.rawBuf, n*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(raw[i*8:], uint64(v))
	}
	sc.rawBuf = raw
	best := growBytes(sc.bestBuf, len(raw))
	copy(best, raw)
	consider := func(st TreeStrategy, p0, p1 uint16, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat, bestP0, bestP1 = st, p0, p1
			best = append(best[:0], cand...)
		}
	}

	// 1. Direct VRA1 over raw bytes.
	if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], raw, &sc.rans); err == nil {
		sc.ransBuf = c
		consider(StratRANS, 0, 0, c)
	}
	// 2. FOR + FOR+VRA1.
	consider(StratFOR, 0, 0, encodeFORBytes(vals, false, sc))
	consider(StratFORRANS, 0, 0, encodeFORBytes(vals, true, sc))
	// 3. Delta + FOR + VRA1.
	if n > 1 {
		deltas := growInt64(sc.deltas, n)
		deltas[0] = vals[0]
		for i := 1; i < n; i++ {
			deltas[i] = vals[i] - vals[i-1]
		}
		sc.deltas = deltas
		consider(StratDeltaFORRANS, 0, 0, encodeFORBytes(deltas, true, sc))
	}
	// 4. Dictionary + VRA1 (low NDV).
	if dictCand, ok := encodeInt64DictRANS(vals, sc); ok {
		consider(StratDictRANS, 0, 0, dictCand)
	}
	// 5. Lossless inter-column predictors against earlier int64 columns.
	res := growInt64(sc.res, n)
	sc.res = res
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
			enc := encodeFORBytes(res, true, sc)
			pay := append(sc.ratioPay[:0], hdr[:]...)
			pay = append(pay, enc...)
			sc.ratioPay = pay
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
	sc.bestBuf = best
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
	for _, d := range [2]int64{100, 1000} {
		n := (sy*d + sx/2) / sx
		for _, r := range [2]int64{d / 2, 0} {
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
func encodeFORBytes(vals []int64, useRANS bool, sc *TreeEncodeScratch) []byte {
	n := len(vals)
	out := &sc.forOut
	if n == 0 {
		clear(out[:])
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
	raw := growBytes(sc.forRaw, n*int(wb))
	for i, v := range vals {
		d := uint64(v) - uint64(mn)
		off := i * int(wb)
		for b := range int(wb) {
			raw[off+b] = byte(d >> (uint(b) * 8))
		}
	}
	sc.forRaw = raw
	if !useRANS {
		// Store bit-packed deltas when smaller than byte-aligned.
		bpLen := int(packedByteLen(uint64(n), bw))
		if bpLen < len(raw) {
			deltas := sc.forDeltas
			if cap(deltas) < n {
				deltas = make([]uint64, n)
			} else {
				deltas = deltas[:n]
			}
			for i, v := range vals {
				deltas[i] = uint64(v) - uint64(mn)
			}
			sc.forDeltas = deltas
			buf := growBytes(sc.forBuf, 9)[:9]
			copy(buf, out[:])
			buf[8] = bw | 0x80
			buf = appendPackedU64(buf, deltas, bw)
			sc.forBuf = buf
			return buf
		}
		buf := append(sc.forBuf[:0], out[:]...)
		buf = append(buf, raw...)
		sc.forBuf = buf
		return buf
	}
	comp, _, err := storeio.EncodeRANSInto(sc.forComp[:0], raw, &sc.rans)
	if err == nil {
		sc.forComp = comp
		if len(comp) < len(raw) {
			buf := append(sc.forBuf[:0], out[:]...)
			buf = append(buf, comp...)
			sc.forBuf = buf
			return buf
		}
	}
	// Fall back to bit-packing inside FOR payload if rANS did not shrink.
	if int(packedByteLen(uint64(n), bw)) < len(raw) {
		deltas := sc.forDeltas
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		for i, v := range vals {
			deltas[i] = uint64(v) - uint64(mn)
		}
		sc.forDeltas = deltas
		buf := growBytes(sc.forBuf, 9)[:9]
		copy(buf, out[:])
		buf[8] = bw | 0x80
		buf = appendPackedU64(buf, deltas, bw)
		sc.forBuf = buf
		return buf
	}
	buf := append(sc.forBuf[:0], out[:]...)
	buf = append(buf, raw...)
	sc.forBuf = buf
	return buf
}

func encodeInt64DictRANS(vals []int64, sc *TreeEncodeScratch) ([]byte, bool) {
	sc.intDict.reset(64)
	dict := sc.intDictArr[:0]
	codes := sc.intCodes
	if cap(codes) < len(vals) {
		codes = make([]uint16, len(vals))
	} else {
		codes = codes[:len(vals)]
	}
	for i, v := range vals {
		c, isNew := sc.intDict.getOrInsert(v, uint32(len(dict)))
		if isNew {
			if len(dict) >= treeMaxDictInt {
				sc.intDictArr = dict
				sc.intCodes = codes
				return nil, false
			}
			dict = append(dict, v)
		}
		codes[i] = uint16(c)
	}
	sc.intDictArr = dict
	sc.intCodes = codes
	hdr := appendU16LE(sc.intHdr[:0], uint16(len(dict)))
	for _, dv := range dict {
		hdr = binary.LittleEndian.AppendUint64(hdr, uint64(dv))
	}
	var codeBytes []byte
	if len(dict) <= 256 {
		codeBytes = growBytes(sc.intCodeB, len(codes))
		for i, c := range codes {
			codeBytes[i] = byte(c)
		}
	} else {
		codeBytes = growBytes(sc.intCodeB, len(codes)*2)
		for i, c := range codes {
			binary.LittleEndian.PutUint16(codeBytes[i*2:], c)
		}
	}
	sc.intCodeB = codeBytes
	comp, _, err := storeio.EncodeRANSInto(sc.intComp[:0], codeBytes, &sc.rans)
	if err != nil {
		sc.intHdr = hdr
		return nil, false
	}
	sc.intComp = comp
	hdr = append(hdr, comp...)
	sc.intHdr = hdr
	return hdr, true
}

// --- Float64 MDL Tree -------------------------------------------------------

func encodeBestFloat64(vals []float64, sc *TreeEncodeScratch) (TreeStrategy, []byte) {
	n := len(vals)
	bestStrat := StratRaw
	raw := growBytes(sc.rawBuf, n*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(raw[i*8:], math.Float64bits(v))
	}
	sc.rawBuf = raw
	best := growBytes(sc.bestBuf, len(raw))
	copy(best, raw)
	consider := func(st TreeStrategy, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat = st
			best = append(best[:0], cand...)
		}
	}
	if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], raw, &sc.rans); err == nil {
		sc.ransBuf = c
		consider(StratRANS, c)
	}
	// Exact float bit-dictionary + VRA1.
	bitsArr := growInt64(sc.fltBits, n)
	for i, v := range vals {
		bitsArr[i] = int64(math.Float64bits(v))
	}
	sc.fltBits = bitsArr
	if dc, ok := encodeInt64DictRANS(bitsArr, sc); ok {
		consider(StratDictRANS, dc)
	}
	// Exact decimal-scaled int64 (100% IEEE754 bit-exact roundtrip verified!).
	scaled := growInt64(sc.fltScaled, n)
	sc.fltScaled = scaled
	for _, scale := range [3]float64{100, 1000, 10000} {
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
			enc := encodeFORBytes(scaled, true, sc)
			pay := append(sc.fltPay[:0], sh[:]...)
			pay = append(pay, enc...)
			sc.fltPay = pay
			consider(StratScaledInt, pay)
			break
		}
	}
	// Lossless AFM1 (ALP decimal scaling + Delta-FOR + byte-transposed XOR/Delta
	// + VRA1 + sorted exact IEEE-754 exception patches for -0.0/NaN/±Inf/subnormal).
	if afm := MarshalALPInto(sc.alpBuf[:0], vals); len(afm) > 0 {
		sc.alpBuf = afm
		consider(StratAFM1, afm)
	}
	sc.bestBuf = best
	return bestStrat, best
}

// --- Bytes MDL Tree ---------------------------------------------------------

func encodeBestBytes(rows [][]byte, ci, nRows int, prevCards []uint32, sc *TreeEncodeScratch) (TreeStrategy, uint16, []byte, uint32) {
	rawBody := encodeRawBytesPayloadInto(sc.rawBuf, rows)
	sc.rawBuf = rawBody
	bestStrat := StratRaw
	var bestP0 uint16
	best := growBytes(sc.bestBuf, len(rawBody))
	copy(best, rawBody)
	consider := func(st TreeStrategy, p0 uint16, cand []byte) {
		if len(cand) > 0 && len(cand) < len(best) {
			bestStrat, bestP0 = st, p0
			best = append(best[:0], cand...)
		}
	}

	// 1. Raw bytes through VRA1.
	if c, _, err := storeio.EncodeRANSInto(sc.ransBuf[:0], rawBody, &sc.rans); err == nil {
		sc.ransBuf = c
		consider(StratRANS, 0, c)
	}
	// 2. 4-bit hex/UUID nibble packing (HXP1).
	if hp, ok := TryEncodeHexPackInto(sc.hexBuf[:0], rows); ok {
		sc.hexBuf = hp
		consider(StratHexPack, 0, hp)
	}
	// 2b. Dotted-quad canonical uint8 tuples (e.g. IPv4) compressed per-octet via FOR+VRA1.
	if dq, ok := encodeDotQuadInto(rows, sc); ok {
		consider(StratDotQuad, 0, dq)
	}
	// 3. GSH1 grammar shredding + VRA1 wrapper.
	shred := MarshalShredWithScratchInto(sc.shredBuf[:0], rows, &sc.shred)
	sc.shredBuf = shred
	if len(shred) > 0 {
		if sr, _, err := storeio.EncodeRANSInto(sc.shredComp[:0], shred, &sc.rans); err == nil {
			sc.shredComp = sr
			consider(StratShredRANS, 0, sr)
		} else {
			consider(StratShredRANS, 0, shred)
		}
	}
	// 4. Dictionary + VRA1 (and optional Cond Bayes-net child against earlier low-NDV string col).
	var myCard uint32
	if dictCand, codes, card, ok := encodeBytesDictRANS(rows, ci, nRows, sc); ok {
		myCard = card
		consider(StratDictRANS, 0, dictCand)
		// sc.bytesDictRaw already stores dict entries in sequential code order 0..card-1.
		dictHdr := sc.bytesDictRaw
		// Try Cond against each previous low-NDV string column.
		for pi := len(prevCards) - 1; pi >= 0; pi-- {
			if prevCards[pi] == 0 || prevCards[pi] > 256 || card > 256 {
				continue
			}
			prevColCodes := sc.prevStrCodesFlat[pi*nRows : (pi+1)*nRows]
			sc.condCols[0], sc.condCols[1] = prevColCodes, codes
			sc.condCards[0], sc.condCards[1] = prevCards[pi], card
			if err := LearnCondModelInto(&sc.condModel, sc.condCols[:], sc.condCards[:], CondLearnOptions{}); err != nil || len(sc.condModel.Edges) < 2 {
				continue
			}
			m := &sc.condModel
			edge := m.Edges[1]
			if edge.ParentCount != 1 {
				continue
			}
			cc, err := EncodeCondColumn(&edge, codes, prevColCodes, nil)
			if err != nil {
				continue
			}
			mf, err := m.MarshalModelInto(sc.condModelBuf[:0])
			if err != nil {
				continue
			}
			sc.condModelBuf = mf
			cf, err := cc.MarshalInto(sc.condColBuf[:0])
			if err != nil {
				continue
			}
			sc.condColBuf = cf
			// Pack dict entries + model frame + Cond frame wrapped in VRA1.
			pack := sc.condPack[:0]
			pack = appendU32LE(pack, uint32(len(dictHdr)))
			pack = appendU32LE(pack, uint32(len(mf)))
			pack = append(pack, dictHdr...)
			pack = append(pack, mf...)
			pack = append(pack, cf...)
			sc.condPack = pack
			if cr, _, err := storeio.EncodeRANSInto(sc.condComp[:0], pack, &sc.rans); err == nil {
				sc.condComp = cr
				consider(StratCondRANS, uint16(pi), cr)
			}
		}
	}
	sc.bestBuf = best
	return bestStrat, bestP0, best, myCard
}

func encodeRawBytesPayloadInto(dst []byte, rows [][]byte) []byte {
	n := len(rows)
	dataLen := 0
	for _, r := range rows {
		dataLen += len(r)
	}
	out := growBytes(dst, (n+1)*4+dataLen)
	off := 0
	for i, r := range rows {
		binary.LittleEndian.PutUint32(out[i*4:], uint32(off))
		copy(out[(n+1)*4+off:], r)
		off += len(r)
	}
	binary.LittleEndian.PutUint32(out[n*4:], uint32(off))
	return out
}

func encodeBytesDictRANS(rows [][]byte, ci, nRows int, sc *TreeEncodeScratch) ([]byte, []uint32, uint32, bool) {
	n := len(rows)
	sc.bytesDictIdx.Reset()
	dictArena := sc.bytesDictArena[:0]
	dictOffs := sc.bytesDictOffs[:0]
	codes := sc.prevStrCodesFlat[ci*nRows : (ci+1)*nRows]
	for i, r := range rows {
		c, ok := sc.bytesDictIdx.Get(r)
		if !ok {
			if len(dictOffs) >= treeMaxDictStr {
				sc.bytesDictArena = dictArena
				sc.bytesDictOffs = dictOffs
				return nil, nil, 0, false
			}
			c = uint32(len(dictOffs))
			sc.bytesDictIdx.Put(r, c)
			dictOffs = append(dictOffs, uint32(len(dictArena)))
			dictArena = append(dictArena, r...)
		}
		codes[i] = c
	}
	sc.bytesDictArena = dictArena
	sc.bytesDictOffs = dictOffs
	nDict := len(dictOffs)
	offsBytes := (nDict + 1) * 4
	dictRaw := growBytes(sc.bytesDictRaw, offsBytes+len(dictArena))
	for i, off := range dictOffs {
		binary.LittleEndian.PutUint32(dictRaw[i*4:], off)
	}
	binary.LittleEndian.PutUint32(dictRaw[nDict*4:], uint32(len(dictArena)))
	copy(dictRaw[offsBytes:], dictArena)
	sc.bytesDictRaw = dictRaw
	dictComp := dictRaw
	if dc, _, err := storeio.EncodeRANSInto(sc.bytesDictCmp[:0], dictRaw, &sc.rans); err == nil {
		sc.bytesDictCmp = dc
		dictComp = dc
	}
	var codeBytes []byte
	codeWidth := uint8(1)
	if nDict <= 256 {
		codeBytes = growBytes(sc.bytesCodeB, n)
		for i, c := range codes {
			codeBytes[i] = byte(c)
		}
	} else {
		codeWidth = 2
		codeBytes = growBytes(sc.bytesCodeB, n*2)
		for i, c := range codes {
			binary.LittleEndian.PutUint16(codeBytes[i*2:], uint16(c))
		}
	}
	sc.bytesCodeB = codeBytes
	codeComp := codeBytes
	if cc, _, err := storeio.EncodeRANSInto(sc.bytesCodeCmp[:0], codeBytes, &sc.rans); err == nil {
		sc.bytesCodeCmp = cc
		codeComp = cc
	}
	out := sc.bytesOut[:0]
	out = append(out, codeWidth)
	out = appendU32LE(out, uint32(nDict))
	out = appendU32LE(out, uint32(len(dictComp)))
	out = append(out, dictComp...)
	out = append(out, codeComp...)
	sc.bytesOut = out
	return out, codes, uint32(nDict), true
}

// encodeDotQuadInto packs canonical dotted-quad strings (a.b.c.d with 0..255
// non-leading-zero decimal octets, e.g. IPv4 addresses) into 4 independent
// FOR+VRA1 octet columns for exact bit-exact roundtrip.
func encodeDotQuadInto(rows [][]byte, sc *TreeEncodeScratch) ([]byte, bool) {
	n := len(rows)
	if n == 0 {
		return nil, false
	}
	for k := range 4 {
		sc.oct[k] = growInt64(sc.oct[k], n)
	}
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
			sc.oct[k][r] = int64(v)
		}
	}
	out := sc.dotOut[:0]
	for k := range 4 {
		enc := encodeFORBytes(sc.oct[k], true, sc)
		out = appendU32LE(out, uint32(len(enc)))
		out = append(out, enc...)
	}
	sc.dotOut = out
	return out, true
}
