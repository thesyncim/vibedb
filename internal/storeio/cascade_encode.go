package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

func encodeCascadeIntNode(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) []byte {
	n := len(vals)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, 0)
	}
	minV, maxV := vals[0], vals[0]
	for i := 1; i < n; i++ {
		if vals[i] < minV {
			minV = vals[i]
		}
		if vals[i] > maxV {
			maxV = vals[i]
		}
	}
	if minV == maxV {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, uint64(minV))
	}

	rawCost := 1 + n*8
	best := rawCost
	var choice CascadeScheme = CascadeUncompressedInt
	if depth < cscMaxDepth {
		sampled := CascadeSelectInt64Scheme(vals)
		// Always consider FOR and DeltaFOR cheaply alongside the sampled pick.
		forRange := uint64(maxV - minV)
		forW := uint8(bits.Len64(forRange))
		forCost := 1 + 8 + 1 + cascadePackedBytes(n, int(forW))
		if forCost < best {
			best = forCost
			choice = CascadeBitPackFOR
		}
		// Compute exact delta range in one pass if DeltaFOR or sampled.
		if sampled == CascadeDeltaFOR || sampled == CascadeRLE || forW > 8 {
			if cap(sc.deltaBuf) < n-1 {
				sc.deltaBuf = make([]int64, n-1)
			}
			deltas := sc.deltaBuf[:n-1]
			dMin := vals[1] - vals[0]
			dMax := dMin
			deltas[0] = dMin
			for i := 2; i < n; i++ {
				d := vals[i] - vals[i-1]
				deltas[i-1] = d
				if d < dMin {
					dMin = d
				}
				if d > dMax {
					dMax = d
				}
			}
			dW := uint8(bits.Len64(uint64(dMax - dMin)))
			deltaCost := 1 + 8 + 8 + 1 + cascadePackedBytes(n-1, int(dW))
			if deltaCost < best {
				best = deltaCost
				choice = CascadeDeltaFOR
			}
		}
		// Try RLE when sampled or cheap.
		if sampled == CascadeRLE {
			runStart := len(dst)
			if cand, ok := tryEncodeIntRLE(dst[runStart:runStart], vals, depth+1, sc); ok && len(cand) < best {
				return append(dst[:runStart], cand...)
			}
		}
		// Try Dict when sampled.
		if sampled == CascadeDict {
			if cand, ok := tryEncodeIntDict(dst[:0], vals, depth+1, sc); ok && len(cand) < best {
				return cand
			}
		}
	}

	switch choice {
	case CascadeBitPackFOR:
		dst = append(dst, byte(CascadeBitPackFOR))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
		w := uint8(bits.Len64(uint64(maxV - minV)))
		dst = append(dst, w)
		if cap(sc.packBuf) < n {
			sc.packBuf = make([]uint64, n)
		}
		packed := sc.packBuf[:n]
		for i, v := range vals {
			packed[i] = uint64(v - minV)
		}
		sc.packBuf = packed
		return cascadeAppendBitpacked(dst, packed, int(w))
	case CascadeDeltaFOR:
		if cap(sc.deltaBuf) < n-1 {
			sc.deltaBuf = make([]int64, n-1)
		}
		deltas := sc.deltaBuf[:n-1]
		dMin := vals[1] - vals[0]
		dMax := dMin
		deltas[0] = dMin
		for i := 2; i < n; i++ {
			d := vals[i] - vals[i-1]
			deltas[i-1] = d
			if d < dMin {
				dMin = d
			}
			if d > dMax {
				dMax = d
			}
		}
		w := uint8(bits.Len64(uint64(dMax - dMin)))
		dst = append(dst, byte(CascadeDeltaFOR))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(vals[0]))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(dMin))
		dst = append(dst, w)
		if cap(sc.packBuf) < n-1 {
			sc.packBuf = make([]uint64, n-1)
		}
		packed := sc.packBuf[:n-1]
		for i, d := range deltas {
			packed[i] = uint64(d - dMin)
		}
		sc.packBuf = packed
		return cascadeAppendBitpacked(dst, packed, int(w))
	default:
		dst = append(dst, byte(CascadeUncompressedInt))
		for _, v := range vals {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
		}
		return dst
	}
}

func tryEncodeIntRLE(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sc.runValInt = sc.runValInt[:0]
	sc.runLens = sc.runLens[:0]
	cur := vals[0]
	cnt := int64(1)
	for i := 1; i < n; i++ {
		if vals[i] == cur {
			cnt++
			continue
		}
		sc.runValInt = append(sc.runValInt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur = vals[i]
		cnt = 1
	}
	sc.runValInt = append(sc.runValInt, cur)
	sc.runLens = append(sc.runLens, cnt)
	rc := len(sc.runValInt)
	if rc*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rc))
	vNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runValInt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func cscResetDictHash(sc *SotaCascadeScratch, slots int) {
	if cap(sc.dictHashKey) < slots {
		sc.dictHashKey = make([]uint64, slots)
		sc.dictHashVal = make([]int32, slots)
	}
	sc.dictHashKey = sc.dictHashKey[:slots]
	sc.dictHashVal = sc.dictHashVal[:slots]
	for i := range slots {
		sc.dictHashVal[i] = -1
	}
}

func tryEncodeIntDict(dst []byte, vals []int64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192 // power-of-two >= 2*cscMaxDict
	cscResetDictHash(sc, slots)
	sc.dictInt = sc.dictInt[:0]
	if cap(sc.dictCodes) < len(vals) {
		sc.dictCodes = make([]int64, len(vals))
	}
	codes := sc.dictCodes[:len(vals)]
	for i, v := range vals {
		h := ((uint64(v) * 0x9E3779B97F4A7C15) >> 51) & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictInt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictInt))
				sc.dictInt = append(sc.dictInt, v)
				sc.dictHashKey[h] = uint64(v)
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == uint64(v) {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictInt)))
	dNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.dictInt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func encodeCascadeFloatNode(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) []byte {
	n := len(vals)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, 0)
	}
	first := math.Float64bits(vals[0])
	allEq := true
	for i := 1; i < n; i++ {
		if math.Float64bits(vals[i]) != first {
			allEq = false
			break
		}
	}
	if allEq {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint64(dst, first)
	}

	rawCost := 1 + n*8
	sampled := CascadeSelectFloat64Scheme(vals)
	if depth < cscMaxDepth {
		if sampled == CascadeRLE {
			cand, ok := tryEncodeFloatRLE(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeDict {
			cand, ok := tryEncodeFloatDict(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadePseudoDecimal {
			cand, ok := tryEncodePseudoDecimal(sc.depthBuf[depth+1][:0], vals, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
	}

	// ALP1 (exact float64 bit round-trip + SIMD-ready range filter).
	cb := sc.depthBuf[depth+1][:0]
	cb = append(cb, byte(CascadeALP))
	cb, _ = EncodeALPFloat64Into(cb, vals, false, &sc.alp)
	sc.depthBuf[depth+1] = cb
	return append(dst, cb...)
}

func tryEncodeFloatRLE(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sc.runValFlt = sc.runValFlt[:0]
	sc.runLens = sc.runLens[:0]
	cur := vals[0]
	curB := math.Float64bits(cur)
	cnt := int64(1)
	for i := 1; i < n; i++ {
		vb := math.Float64bits(vals[i])
		if vb == curB {
			cnt++
			continue
		}
		sc.runValFlt = append(sc.runValFlt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur, curB = vals[i], vb
		cnt = 1
	}
	sc.runValFlt = append(sc.runValFlt, cur)
	sc.runLens = append(sc.runLens, cnt)
	if len(sc.runValFlt)*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.runValFlt)))
	vNode := encodeCascadeFloatNode(sc.depthBuf[depth+1][:0], sc.runValFlt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func tryEncodeFloatDict(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192
	cscResetDictHash(sc, slots)
	sc.dictFlt = sc.dictFlt[:0]
	if cap(sc.dictCodes) < len(vals) {
		sc.dictCodes = make([]int64, len(vals))
	}
	codes := sc.dictCodes[:len(vals)]
	for i, v := range vals {
		ub := math.Float64bits(v)
		h := ((ub * 0x9E3779B97F4A7C15) >> 51) & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictFlt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictFlt))
				sc.dictFlt = append(sc.dictFlt, v)
				sc.dictHashKey[h] = ub
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == ub {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictFlt)))
	dNode := encodeCascadeFloatNode(sc.depthBuf[depth+1][:0], sc.dictFlt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func tryEncodePseudoDecimal(dst []byte, vals []float64, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(vals)
	sampleN := min(n, cscSampleMax)
	step := max(1, n/sampleN)
	bestScale := -1
	bestHits := -1
	for scale := range 7 {
		mul := cscPow10F[scale]
		hits := 0
		for s := range sampleN {
			v := vals[s*step]
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				scaled := math.Round(v * mul)
				if scaled >= -9e15 && scaled <= 9e15 && math.Float64bits(scaled/mul) == math.Float64bits(v) {
					hits++
				}
			}
		}
		if hits > bestHits {
			bestHits = hits
			bestScale = scale
		}
	}
	if bestScale < 0 || bestHits*10 < sampleN*9 {
		return nil, false
	}
	mul := cscPow10F[bestScale]
	if cap(sc.intBuf) < n {
		sc.intBuf = make([]int64, n)
	}
	mants := sc.intBuf[:n]
	sc.excPos = sc.excPos[:0]
	sc.excBits = sc.excBits[:0]
	firstGood := int64(0)
	for i, v := range vals {
		if !math.IsNaN(v) && !math.IsInf(v, 0) && !(v == 0 && math.Signbit(v)) {
			scaled := math.Round(v * mul)
			if scaled >= -9e15 && scaled <= 9e15 && !(scaled == 0 && math.Signbit(scaled)) && math.Float64bits(scaled/mul) == math.Float64bits(v) {
				m := int64(scaled)
				mants[i] = m
				firstGood = m
				continue
			}
		}
		mants[i] = firstGood
		sc.excPos = append(sc.excPos, uint32(i))
		sc.excBits = append(sc.excBits, math.Float64bits(v))
	}
	// Reject if too many exceptions (> 15%).
	if len(sc.excPos)*20 > n*3 {
		return nil, false
	}
	sc.intBuf = mants
	dst = append(dst, byte(CascadePseudoDecimal), uint8(bestScale))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.excPos)))
	mNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], mants, depth+1, sc)
	sc.depthBuf[depth+1] = mNode
	dst = append(dst, mNode...)
	for i := range sc.excPos {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excPos[i])
		dst = binary.LittleEndian.AppendUint64(dst, sc.excBits[i])
	}
	return dst, true
}

func encodeCascadeBytesNode(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) []byte {
	n := len(rows)
	if n == 0 {
		dst = append(dst, byte(CascadeConstant))
		return binary.LittleEndian.AppendUint32(dst, 0)
	}
	first := rows[0]
	allEq := true
	totalRaw := len(first)
	for i := 1; i < n; i++ {
		totalRaw += len(rows[i])
		if allEq && !bytes.Equal(rows[i], first) {
			allEq = false
		}
	}
	if allEq {
		dst = append(dst, byte(CascadeConstant))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(first)))
		return append(dst, first...)
	}

	rawCost := 1 + (n+1)*4 + totalRaw
	sampled := CascadeSelectBytesScheme(rows)
	if depth < cscMaxDepth {
		if sampled == CascadeRLE {
			cand, ok := tryEncodeSotaBytesRLE(sc.depthBuf[depth+1][:0], rows, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeDict {
			cand, ok := tryEncodeSotaBytesDict(sc.depthBuf[depth+1][:0], rows, depth+1, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
		if sampled == CascadeFSST || totalRaw >= 64 {
			cand, ok := tryEncodeCascadeFSST(sc.depthBuf[depth+1][:0], rows, sc)
			if cand != nil {
				sc.depthBuf[depth+1] = cand
			}
			if ok && len(cand) < rawCost {
				return append(dst, cand...)
			}
		}
	}
	dst = append(dst, byte(CascadeUncompressedBytes))
	off := uint32(0)
	for _, r := range rows {
		dst = binary.LittleEndian.AppendUint32(dst, off)
		off += uint32(len(r))
	}
	dst = binary.LittleEndian.AppendUint32(dst, off)
	for _, r := range rows {
		dst = append(dst, r...)
	}
	return dst
}

func tryEncodeSotaBytesRLE(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	n := len(rows)
	sc.runValByt = sc.runValByt[:0]
	sc.runLens = sc.runLens[:0]
	cur := rows[0]
	cnt := int64(1)
	for i := 1; i < n; i++ {
		if bytes.Equal(rows[i], cur) {
			cnt++
			continue
		}
		sc.runValByt = append(sc.runValByt, cur)
		sc.runLens = append(sc.runLens, cnt)
		cur = rows[i]
		cnt = 1
	}
	sc.runValByt = append(sc.runValByt, cur)
	sc.runLens = append(sc.runLens, cnt)
	if len(sc.runValByt)*2 >= n {
		return nil, false
	}
	dst = append(dst, byte(CascadeRLE))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.runValByt)))
	vNode := encodeCascadeBytesNode(sc.depthBuf[depth+1][:0], sc.runValByt, depth+1, sc)
	sc.depthBuf[depth+1] = vNode
	dst = append(dst, vNode...)
	lNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], sc.runLens, depth+1, sc)
	sc.depthBuf[depth+1] = lNode
	dst = append(dst, lNode...)
	return dst, true
}

func tryEncodeSotaBytesDict(dst []byte, rows [][]byte, depth int, sc *SotaCascadeScratch) ([]byte, bool) {
	const slots = 8192
	cscResetDictHash(sc, slots)
	sc.dictByt = sc.dictByt[:0]
	if cap(sc.dictCodes) < len(rows) {
		sc.dictCodes = make([]int64, len(rows))
	}
	codes := sc.dictCodes[:len(rows)]
	for i, r := range rows {
		fh := cascadeFNV1a(r)
		h := fh & (slots - 1)
		found := int32(-1)
		for {
			idx := sc.dictHashVal[h]
			if idx < 0 {
				if len(sc.dictByt) >= cscMaxDict {
					return nil, false
				}
				found = int32(len(sc.dictByt))
				sc.dictByt = append(sc.dictByt, r)
				sc.dictHashKey[h] = fh
				sc.dictHashVal[h] = found
				break
			}
			if sc.dictHashKey[h] == fh && bytes.Equal(sc.dictByt[idx], r) {
				found = idx
				break
			}
			h = (h + 1) & (slots - 1)
		}
		codes[i] = int64(found)
	}
	sc.dictCodes = codes
	dst = append(dst, byte(CascadeDict))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(sc.dictByt)))
	// Dict-of-FSST: recursively compress dictionary strings with FSST/raw!
	dNode := encodeCascadeBytesNode(sc.depthBuf[depth+1][:0], sc.dictByt, depth+1, sc)
	sc.depthBuf[depth+1] = dNode
	dst = append(dst, dNode...)
	cNode := encodeCascadeIntNode(sc.depthBuf[depth+1][:0], codes, depth+1, sc)
	sc.depthBuf[depth+1] = cNode
	dst = append(dst, cNode...)
	return dst, true
}

func tryEncodeCascadeFSST(dst []byte, rows [][]byte, sc *SotaCascadeScratch) ([]byte, bool) {
	sc.fsst.hintBody = nil
	encoded, ok := tryEncodeFSST(sc.tmpBuf[:0], rows, &sc.fsst)
	if !ok {
		return nil, false
	}
	sc.tmpBuf = encoded
	dst = append(dst, byte(CascadeFSST))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(encoded)))
	return append(dst, encoded...), true
}

// --- Fail-closed Open / Validation ---

// OpenCascadeInto validates the CSC1 frame header, Castagnoli CRC32C, optional
// null bitmap, and entire recursive node tree before returning a zero-copy view.
