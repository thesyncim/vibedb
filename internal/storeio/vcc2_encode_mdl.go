package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// --- Extended MDL Encoders (VRA1 rANS / Delta / Dict / Rounded Affine / Hex / DotQuad) ---

// vcc2EstimateRANSSize predicts the encoded VRA1 byte size of src from a
// single-pass Shannon-Order-0 + consecutive-pair Order-1-delta entropy
// estimate over at most 512 strided positions. It runs in a few microseconds
// with zero allocations (stack [256]uint32) so encoders skip full-column VRA1
// trial encodes when estimated savings vs the raw baseline fall below the 12%
// MDL speed-efficiency margin.
func vcc2EstimateRANSSize(src []byte) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	const maxSample = 512
	var freq0, freq1 [256]uint32
	sampN := 0
	if n <= maxSample {
		prev := src[0]
		freq0[prev]++
		sampN = 1
		for i := 1; i < n; i++ {
			b := src[i]
			freq0[b]++
			freq1[b-prev]++
			prev = b
		}
		sampN = n
	} else {
		step := n / maxSample
		if step > 1 && step&1 == 0 {
			step--
		}
		for i := 1; i < n && sampN < maxSample; i += step {
			b := src[i]
			freq0[b]++
			freq1[b-src[i-1]]++
			sampN++
		}
	}
	est := vcc2RANSEstFromFreq(&freq0, sampN, n)
	if sampN > 1 {
		dSamp := sampN
		if n <= maxSample {
			dSamp = n - 1
		}
		if est1 := vcc2RANSEstFromFreq(&freq1, dSamp, n); est1 < est {
			est = est1
		}
	}
	return est
}

func vcc2EstimateRANSSizeStrs(strs [][]byte, total int) int {
	rows := len(strs)
	if rows == 0 || total == 0 {
		return 0
	}
	const maxSampleRows = 512
	var freq0, freq1 [256]uint32
	sampN := 0
	deltaN := 0
	if rows <= maxSampleRows {
		for _, s := range strs {
			if len(s) == 0 {
				continue
			}
			prev := s[0]
			freq0[prev]++
			for i := 1; i < len(s); i++ {
				b := s[i]
				freq0[b]++
				freq1[b-prev]++
				prev = b
				deltaN++
			}
			sampN += len(s)
		}
	} else {
		step := rows / maxSampleRows
		if step > 1 && step&1 == 0 {
			step--
		}
		for i := 0; i < rows && sampN < 16384; i += step {
			s := strs[i]
			if len(s) == 0 {
				continue
			}
			prev := s[0]
			freq0[prev]++
			for j := 1; j < len(s); j++ {
				b := s[j]
				freq0[b]++
				freq1[b-prev]++
				prev = b
				deltaN++
			}
			sampN += len(s)
		}
	}
	if sampN == 0 {
		return 0
	}
	est := vcc2RANSEstFromFreq(&freq0, sampN, total)
	if deltaN > 0 {
		if est1 := vcc2RANSEstFromFreq(&freq1, deltaN, total); est1 < est {
			est = est1
		}
	}
	return est
}

func vcc2RANSEstFromFreq(freq *[256]uint32, sampN, totalBytes int) int {
	if sampN <= 0 || totalBytes <= 0 {
		return 0
	}
	inv := 1.0 / float64(sampN)
	var entropy float64
	nonZero := 0
	for _, c := range freq {
		if c == 0 {
			continue
		}
		nonZero++
		p := float64(c) * inv
		entropy -= p * math.Log2(p)
	}
	return int(math.Ceil(float64(totalBytes)*entropy/8.0)) + 24 + nonZero*2
}

// vcc2RANSMDLWorth reports whether estimated VRA1 size beats baselineBytes by
// at least the 12% MDL speed-efficiency margin.
func vcc2RANSMDLWorth(estBytes, baselineBytes int) bool {
	return baselineBytes > 0 && estBytes > 0 && estBytes*100 < baselineBytes*88
}

func vcc2EncodeIntRootBest(dst []byte, vals []int64, rows int, sc *VCC2EncodeScratch) ([]byte, uint8, uint8) {
	dst, bestEnc, bestBW := vcc2EncodeIntRoot(dst[:0], vals, rows)
	if rows < 32 || bestEnc == VCCEncIntConst {
		return dst, bestEnc, bestBW
	}
	bestLen := len(dst)
	baseInt := int64(binary.LittleEndian.Uint64(dst[0:8]))
	rawPacked := dst[9:]

	// Sampled MDL winner selection: estimate VRA1 sizes across all candidate
	// transforms with zero full-column rANS calls, then run EncodeRANSInto only
	// on the single winning candidate that clears the 12% MDL margin.
	const (
		winNone = iota
		winFORPacked
		winFORU8
		winDelta1Packed
		winDelta1U8
		winDelta2Packed
		winDelta2U8
	)
	winKind := winNone
	winEst := bestLen
	var winBW uint8
	var winMin int64

	// Candidate 1: VCCEncIntFORRANS estimates.
	if bestBW > 0 && bestBW < 56 {
		if est := vcc2EstimateRANSSize(rawPacked); vcc2RANSMDLWorth(est, len(rawPacked)) && 10+est < winEst {
			winKind = winFORPacked
			winEst = 10 + est
			winBW = bestBW
			winMin = baseInt
		}
		if bestBW <= 8 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(uint64(vals[i]) - uint64(baseInt))
			}
			if est := vcc2EstimateRANSSize(u8); vcc2RANSMDLWorth(est, len(rawPacked)) && 10+est < winEst {
				winKind = winFORU8
				winEst = 10 + est
				winBW = bestBW
				winMin = baseInt
			}
		}
	}

	// Candidate 2: VCCEncIntDeltaFORRANS (order-1 delta and order-2 double-delta).
	for order := 1; order <= 2; order++ {
		if rows <= order+1 {
			continue
		}
		dLen := rows - order
		if cap(sc.deltaBuf) < dLen {
			sc.deltaBuf = make([]int64, dLen)
		}
		db := sc.deltaBuf[:dLen]
		var mn, mx int64
		if order == 1 {
			for i := range dLen {
				d := int64(uint64(vals[i+1]) - uint64(vals[i]))
				db[i] = d
				if i == 0 {
					mn, mx = d, d
				} else if d < mn {
					mn = d
				} else if d > mx {
					mx = d
				}
			}
		} else {
			for i := range dLen {
				d1 := int64(uint64(vals[i+2]) - uint64(vals[i+1]))
				d0 := int64(uint64(vals[i+1]) - uint64(vals[i]))
				dd := int64(uint64(d1) - uint64(d0))
				db[i] = dd
				if i == 0 {
					mn, mx = dd, dd
				} else if dd < mn {
					mn = dd
				} else if dd > mx {
					mx = dd
				}
			}
		}
		bw := uint8(bits.Len64(uint64(mx) - uint64(mn)))
		hdrLen := 1 + 8*order + 8 + 1
		var baseFlags uint8
		if order == 2 {
			baseFlags |= vcc2DeltaOrder2
		}
		writeDeltaHdr := func(b []byte, flags uint8) []byte {
			b = append(b, flags)
			b = binary.LittleEndian.AppendUint64(b, uint64(vals[0]))
			if order == 2 {
				b = binary.LittleEndian.AppendUint64(b, uint64(vals[1]))
			}
			b = binary.LittleEndian.AppendUint64(b, uint64(mn))
			b = append(b, bw)
			return b
		}
		if bw == 0 {
			if hdrLen < bestLen {
				sc.candBuf = writeDeltaHdr(sc.candBuf[:0], baseFlags)
				dst = append(dst[:0], sc.candBuf...)
				bestEnc = VCCEncIntDeltaFORRANS
				bestBW = bw
				bestLen = len(dst)
				if bestLen <= winEst {
					winKind = winNone
					winEst = bestLen
				}
			}
			continue
		}
		pLen := vccPackedBytes(dLen, bw)
		packed := false
		if hdrLen+pLen < bestLen {
			sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
			packI64DeltaLE(sc.candBuf2[:pLen], db, mn, bw)
			packed = true
			sc.candBuf = writeDeltaHdr(sc.candBuf[:0], baseFlags)
			sc.candBuf = append(sc.candBuf, sc.candBuf2[:pLen]...)
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncIntDeltaFORRANS
			bestBW = bw
			bestLen = len(dst)
			if bestLen <= winEst {
				winKind = winNone
				winEst = bestLen
			}
		}
		if bw < 56 && hdrLen+24 < winEst {
			if !packed {
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packI64DeltaLE(sc.candBuf2[:pLen], db, mn, bw)
			}
			if est := vcc2EstimateRANSSize(sc.candBuf2[:pLen]); vcc2RANSMDLWorth(est, pLen) && hdrLen+est < winEst {
				if order == 1 {
					winKind = winDelta1Packed
				} else {
					winKind = winDelta2Packed
				}
				winEst = hdrLen + est
				winBW = bw
				winMin = mn
			}
		}
		if bw <= 8 && hdrLen+24 < winEst {
			const maxSample = 512
			var freq0, freq1 [256]uint32
			sampN := 0
			if dLen <= maxSample {
				prev := byte(uint64(db[0]) - uint64(mn))
				freq0[prev]++
				sampN = 1
				for i := 1; i < dLen; i++ {
					b := byte(uint64(db[i]) - uint64(mn))
					freq0[b]++
					freq1[b-prev]++
					prev = b
				}
				sampN = dLen
			} else {
				step := dLen / maxSample
				if step > 1 && step&1 == 0 {
					step--
				}
				for i := 1; i < dLen && sampN < maxSample; i += step {
					b := byte(uint64(db[i]) - uint64(mn))
					p := byte(uint64(db[i-1]) - uint64(mn))
					freq0[b]++
					freq1[b-p]++
					sampN++
				}
			}
			est := vcc2RANSEstFromFreq(&freq0, sampN, dLen)
			if sampN > 1 {
				dSamp := sampN
				if dLen <= maxSample {
					dSamp = dLen - 1
				}
				if est1 := vcc2RANSEstFromFreq(&freq1, dSamp, dLen); est1 < est {
					est = est1
				}
			}
			if vcc2RANSMDLWorth(est, pLen) && hdrLen+est < winEst {
				if order == 1 {
					winKind = winDelta1U8
				} else {
					winKind = winDelta2U8
				}
				winEst = hdrLen + est
				winBW = bw
				winMin = mn
			}
		}
	}

	// Materialize and run full EncodeRANSInto ONLY on the winning rANS strategy.
	if winKind != winNone {
		switch winKind {
		case winFORPacked:
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], rawPacked, &sc.rans); err == nil {
				sc.ransBuf = rb
				if 10+len(rb) < bestLen {
					sc.candBuf = sc.candBuf[:0]
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW, 0)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		case winFORU8:
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(uint64(vals[i]) - uint64(winMin))
			}
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans); err == nil {
				sc.ransBuf = rb
				if 10+len(rb) < bestLen {
					sc.candBuf = sc.candBuf[:0]
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW, vcc2IntFORFlagU8)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		case winDelta1Packed, winDelta1U8, winDelta2Packed, winDelta2U8:
			order := 1
			var flags uint8 = vcc2DeltaRANS
			if winKind == winDelta2Packed || winKind == winDelta2U8 {
				order = 2
				flags |= vcc2DeltaOrder2
			}
			useU8 := winKind == winDelta1U8 || winKind == winDelta2U8
			if useU8 {
				flags |= vcc2DeltaU8
			}
			dLen := rows - order
			if cap(sc.deltaBuf) < dLen {
				sc.deltaBuf = make([]int64, dLen)
			}
			db := sc.deltaBuf[:dLen]
			if order == 1 {
				for i := range dLen {
					db[i] = int64(uint64(vals[i+1]) - uint64(vals[i]))
				}
			} else {
				for i := range dLen {
					d1 := int64(uint64(vals[i+2]) - uint64(vals[i+1]))
					d0 := int64(uint64(vals[i+1]) - uint64(vals[i]))
					db[i] = int64(uint64(d1) - uint64(d0))
				}
			}
			var src []byte
			if useU8 {
				if cap(sc.u8Buf) < dLen {
					sc.u8Buf = make([]byte, dLen)
				}
				u8 := sc.u8Buf[:dLen]
				for i := range dLen {
					u8[i] = byte(uint64(db[i]) - uint64(winMin))
				}
				src = u8
			} else {
				pLen := vccPackedBytes(dLen, winBW)
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packI64DeltaLE(sc.candBuf2[:pLen], db, winMin, winBW)
				src = sc.candBuf2[:pLen]
			}
			hdrLen := 1 + 8*order + 8 + 1
			if rb, _, err := EncodeRANSInto(sc.ransBuf[:0], src, &sc.rans); err == nil {
				sc.ransBuf = rb
				if hdrLen+len(rb) < bestLen {
					sc.candBuf = append(sc.candBuf[:0], flags)
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(vals[0]))
					if order == 2 {
						sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(vals[1]))
					}
					sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(winMin))
					sc.candBuf = append(sc.candBuf, winBW)
					sc.candBuf = append(sc.candBuf, rb...)
					dst = append(dst[:0], sc.candBuf...)
					bestEnc = VCCEncIntDeltaFORRANS
					bestBW = winBW
					bestLen = len(dst)
				}
			}
		}
	}

	// Candidate 3: VCCEncIntDictRANS (skewed discrete ints, <= 256 unique).
	if cand, ok := vcc2TryEncodeIntDictRANS(sc.candBuf[:0], vals, rows, 256, bestLen, sc); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncIntDictRANS
		bestBW = 0
	}
	return dst, bestEnc, bestBW
}

func vcc2TryEncodeIntDictRANS(dst []byte, vals []int64, rows, maxCard, bestLen int, sc *VCC2EncodeScratch) ([]byte, bool) {
	const tableSz = 1024
	if len(sc.intHash) < tableSz {
		sc.intHash = make([]uint32, tableSz)
	} else {
		clear(sc.intHash[:tableSz])
	}
	sc.intDict = sc.intDict[:0]
	if cap(sc.intCodes) < rows {
		sc.intCodes = make([]uint16, rows)
	}
	codes := sc.intCodes[:rows]
	mask := uint32(tableSz - 1)
	for i := range rows {
		v := vals[i]
		h := uint32((uint64(v)*0x9e3779b97f4a7c15)>>32) & mask
		found := false
		for {
			slot := sc.intHash[h]
			if slot == 0 {
				break
			}
			idx := slot - 1
			if sc.intDict[idx] == v {
				codes[i] = uint16(idx)
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := len(sc.intDict)
			if idx >= maxCard {
				return dst[:0], false
			}
			sc.intDict = append(sc.intDict, v)
			sc.intHash[h] = uint32(idx) + 1
			codes[i] = uint16(idx)
		}
	}
	dc := len(sc.intDict)
	if dc == 0 || dc >= rows/2 {
		return dst[:0], false
	}
	if cap(sc.u8Buf) < rows {
		sc.u8Buf = make([]byte, rows)
	}
	u8 := sc.u8Buf[:rows]
	for i := range rows {
		u8[i] = byte(codes[i])
	}
	if 2+dc*8+vcc2EstimateRANSSize(u8) >= bestLen {
		return dst[:0], false
	}
	rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans)
	sc.ransBuf = rb
	if err != nil {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint16(dst[:0], uint16(dc))
	for _, dv := range sc.intDict {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(dv))
	}
	dst = append(dst, rb...)
	return dst, true
}

func vcc2EncodeIntAffineBest(
	dst []byte,
	pVals, cVals []int64,
	parent int,
	mul int64,
	div uint32,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint8, uint32, bool) {
	if div == 0 {
		div = 1
	}
	dst, bestBW, bestExc, ok := vcc2EncodeIntAffine(dst[:0], pVals, cVals, parent, mul, div, rows, sc)
	bestEnc := VCCEncIntAffine
	bestLen := len(dst)
	if !ok {
		bestLen = math.MaxInt
	}

	nRounds := 1
	if div > 1 {
		nRounds = 2
	}
	for ri := range nRounds {
		roundHalf := ri == 1
		if cap(sc.resTmp) < rows {
			sc.resTmp = make([]uint64, rows)
		}
		diffs := sc.resTmp[:rows]
		var mn int64
		for i := range rows {
			pred := vcc2AffinePredictMode(pVals[i], mul, div, 0, roundHalf)
			d := cVals[i] - pred
			diffs[i] = uint64(d)
			if i == 0 || d < mn {
				mn = d
			}
		}
		mnU := uint64(mn)
		bw, _ := vccSelectPFORBitWidth(diffs, mnU, rows/20)
		if bw > 64 {
			continue
		}
		sc.excRows = sc.excRows[:0]
		sc.excVals = sc.excVals[:0]
		var mask uint64
		if bw == 64 {
			mask = ^uint64(0)
		} else if bw > 0 {
			mask = (uint64(1) << uint(bw)) - 1
		}
		for i := range rows {
			d := diffs[i] - mnU
			if bw < 64 && d > mask {
				sc.excRows = append(sc.excRows, uint32(i))
				sc.excVals = append(sc.excVals, cVals[i])
				d = 0
			}
			diffs[i] = d
		}
		excCount := uint32(len(sc.excRows))
		var baseFlags uint8
		if roundHalf {
			baseFlags |= vcc2AffFlagRound
		}
		const hdrLen = 31
		excBytes := int(excCount) * 12

		emit := func(flags uint8, res []byte) {
			if hdrLen+len(res)+excBytes >= bestLen {
				return
			}
			sc.candBuf = sc.candBuf[:0]
			sc.candBuf = append(sc.candBuf, uint8(parent), flags, bw)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, div)
			sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(mul))
			sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, mnU)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, excCount)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(res)))
			sc.candBuf = append(sc.candBuf, res...)
			for i := range len(sc.excRows) {
				sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, sc.excRows[i])
				sc.candBuf = binary.LittleEndian.AppendUint64(sc.candBuf, uint64(sc.excVals[i]))
			}
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncIntAffineV2
			bestBW = bw
			bestExc = excCount
			bestLen = len(dst)
			ok = true
		}

		if bw == 0 {
			emit(baseFlags, nil)
			continue
		}
		pLen := vccPackedBytes(rows, bw)
		sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
		packU64LE(sc.candBuf2[:pLen], diffs, bw)
		emit(baseFlags, sc.candBuf2[:pLen])

		estPacked := vcc2EstimateRANSSize(sc.candBuf2[:pLen])
		usePacked := vcc2RANSMDLWorth(estPacked, pLen) && hdrLen+estPacked+excBytes < bestLen
		estU8 := math.MaxInt
		useU8 := false
		if bw <= 8 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for i := range rows {
				u8[i] = byte(diffs[i])
			}
			estU8 = vcc2EstimateRANSSize(u8)
			useU8 = vcc2RANSMDLWorth(estU8, pLen) && hdrLen+estU8+excBytes < bestLen
		}
		if useU8 && estU8 <= estPacked {
			rb, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.u8Buf[:rows], &sc.rans)
			sc.ransBuf = rb
			if err == nil {
				emit(baseFlags|vcc2AffFlagRANS|vcc2AffFlagU8, rb)
			}
		} else if usePacked {
			rb, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.candBuf2[:pLen], &sc.rans)
			sc.ransBuf = rb
			if err == nil {
				emit(baseFlags|vcc2AffFlagRANS, rb)
			}
		}
	}
	return dst, bestEnc, bestBW, bestExc, ok
}

func vcc2EncodeStrRootBest(dst []byte, strs [][]byte, rows, colIdx int, sc *VCC2EncodeScratch) ([]byte, uint8, uint32) {
	dst, bestEnc, bestDictN := vcc2EncodeStrRoot(dst[:0], strs, rows, colIdx, sc)
	if rows < 32 {
		return dst, bestEnc, bestDictN
	}
	bestLen := len(dst)
	wasDict := sc.colIsDict[colIdx]
	origDictN := sc.colDictN[colIdx]

	// Candidate 1: VCCEncStrDictRANS (when dict succeeded).
	if wasDict && origDictN > 0 {
		codes := sc.colCodes[colIdx][:rows]
		dictBytesEnd := 2 + (origDictN+1)*4
		totalDictStrBytes := int(binary.LittleEndian.Uint32(dst[2+origDictN*4 : dictBytesEnd]))
		dictPrefixLen := dictBytesEnd + totalDictStrBytes
		dictPrefix := dst[:dictPrefixLen]

		tryDictMode := func(mode uint8, codePayload []byte) {
			candLen := dictPrefixLen + 1 + 4 + len(codePayload)
			if candLen >= bestLen {
				return
			}
			sc.candBuf = sc.candBuf[:0]
			sc.candBuf = append(sc.candBuf, dictPrefix...)
			sc.candBuf = append(sc.candBuf, mode)
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(codePayload)))
			sc.candBuf = append(sc.candBuf, codePayload...)
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncStrDictRANS
			bestDictN = uint32(origDictN)
			bestLen = len(dst)
		}

		if origDictN <= 256 {
			if cap(sc.u8Buf) < rows {
				sc.u8Buf = make([]byte, rows)
			}
			u8 := sc.u8Buf[:rows]
			for r := range rows {
				u8[r] = byte(codes[r])
			}
			bw := uint8(bits.Len(uint(max(origDictN-1, 0))))
			rawBP := vccPackedBytes(rows, bw)
			if est := vcc2EstimateRANSSize(u8); vcc2RANSMDLWorth(est, rawBP) && dictPrefixLen+5+est < bestLen {
				rb, _, err := EncodeRANSInto(sc.ransBuf[:0], u8, &sc.rans)
				sc.ransBuf = rb
				if err == nil {
					tryDictMode(vcc2StrDictModeU8RANS, rb)
				}
			}
		} else {
			if cap(sc.planeHi) < rows {
				sc.planeHi = make([]byte, rows)
				sc.planeLo = make([]byte, rows)
			}
			hi := sc.planeHi[:rows]
			lo := sc.planeLo[:rows]
			for r := range rows {
				v := codes[r]
				hi[r] = byte(v >> 8)
				lo[r] = byte(v)
			}
			bw := uint8(bits.Len(uint(origDictN - 1)))
			pLen := vccPackedBytes(rows, bw)
			estHi := vcc2EstimateRANSSize(hi)
			estLo := vcc2EstimateRANSSize(lo)
			estSplit := 4 + estHi + estLo
			if vcc2RANSMDLWorth(estSplit, pLen) && dictPrefixLen+5+estSplit < bestLen {
				rHi, _, err1 := EncodeRANSInto(sc.ransBuf[:0], hi, &sc.rans)
				sc.ransBuf = rHi
				rLo, _, err2 := EncodeRANSInto(sc.ransBuf2[:0], lo, &sc.rans)
				sc.ransBuf2 = rLo
				if err1 == nil && err2 == nil {
					sc.candBuf2 = sc.candBuf2[:0]
					sc.candBuf2 = binary.LittleEndian.AppendUint32(sc.candBuf2, uint32(len(rHi)))
					sc.candBuf2 = append(sc.candBuf2, rHi...)
					sc.candBuf2 = append(sc.candBuf2, rLo...)
					tryDictMode(vcc2StrDictModeU16Split, sc.candBuf2)
				}
			}
			if bw > 0 && bw < 16 {
				sc.candBuf2 = growZeroBytes(sc.candBuf2, pLen)
				packU16LE(sc.candBuf2[:pLen], codes, bw)
				tryDictMode(vcc2StrDictModeBitpack, sc.candBuf2[:pLen])
				if estBP := vcc2EstimateRANSSize(sc.candBuf2[:pLen]); vcc2RANSMDLWorth(estBP, pLen) && dictPrefixLen+5+estBP < bestLen {
					rbp, _, err := EncodeRANSInto(sc.ransBuf[:0], sc.candBuf2[:pLen], &sc.rans)
					sc.ransBuf = rbp
					if err == nil {
						tryDictMode(vcc2StrDictModeBitpackRANS, rbp)
					}
				}
			}
		}
	}

	// Candidate 2: VCCEncStrDotQuad (canonical IPv4 dotted-quad -> 4 VRA1 octet planes).
	if cand, ok := vcc2TryEncodeStrDotQuad(sc.candBuf[:0], strs, rows, sc); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncStrDotQuad
		bestDictN = 0
		bestLen = len(dst)
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}

	// Candidate 3: VCCEncStrHexPack (4-bit nibble packing for uniform-case hex / UUID strings).
	if cand, ok := vcc2TryEncodeStrHexPack(sc.candBuf[:0], strs, rows); ok && len(cand) < bestLen {
		sc.candBuf = cand
		dst = append(dst[:0], cand...)
		bestEnc = VCCEncStrHexPack
		bestDictN = 0
		bestLen = len(dst)
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}

	// Candidate 4: VCCEncStrRawRANS (raw bytes + offsets compressed with VRA1).
	if !wasDict || len(strs[0]) > 0 {
		if cand, ok := vcc2TryEncodeStrRawRANS(sc.candBuf[:0], strs, rows, bestLen, sc); ok && len(cand) < bestLen {
			sc.candBuf = cand
			dst = append(dst[:0], cand...)
			bestEnc = VCCEncStrRawRANS
			bestDictN = 0
			bestLen = len(dst)
			sc.colIsDict[colIdx] = false
			sc.colDictN[colIdx] = 0
		}
	}

	if bestEnc != VCCEncStrDict && bestEnc != VCCEncStrDictRANS {
		sc.colIsDict[colIdx] = false
		sc.colDictN[colIdx] = 0
	}
	return dst, bestEnc, bestDictN
}

func vcc2ParseIPv4Strict(b []byte) (byte, byte, byte, byte, bool) {
	if len(b) < 7 || len(b) > 15 {
		return 0, 0, 0, 0, false
	}
	var oct [4]byte
	pos := 0
	for oi := range 4 {
		if pos >= len(b) {
			return 0, 0, 0, 0, false
		}
		ch := b[pos]
		if ch < '0' || ch > '9' {
			return 0, 0, 0, 0, false
		}
		val := int(ch - '0')
		pos++
		digits := 1
		for pos < len(b) && b[pos] != '.' {
			if val == 0 {
				return 0, 0, 0, 0, false
			}
			ch = b[pos]
			if ch < '0' || ch > '9' {
				return 0, 0, 0, 0, false
			}
			val = val*10 + int(ch-'0')
			pos++
			digits++
			if digits > 3 || val > 255 {
				return 0, 0, 0, 0, false
			}
		}
		oct[oi] = byte(val)
		if oi < 3 {
			if pos >= len(b) || b[pos] != '.' {
				return 0, 0, 0, 0, false
			}
			pos++
		}
	}
	if pos != len(b) {
		return 0, 0, 0, 0, false
	}
	return oct[0], oct[1], oct[2], oct[3], true
}

func vcc2AppendIPv4(dst []byte, a, b, c, d byte) []byte {
	dst = vcc2AppendU8Dec(dst, a)
	dst = append(dst, '.')
	dst = vcc2AppendU8Dec(dst, b)
	dst = append(dst, '.')
	dst = vcc2AppendU8Dec(dst, c)
	dst = append(dst, '.')
	return vcc2AppendU8Dec(dst, d)
}

func vcc2AppendU8Dec(dst []byte, v byte) []byte {
	if v >= 100 {
		q := v / 100
		r := v - q*100
		t := r / 10
		return append(dst, '0'+q, '0'+t, '0'+(r-t*10))
	}
	if v >= 10 {
		t := v / 10
		return append(dst, '0'+t, '0'+(v-t*10))
	}
	return append(dst, '0'+v)
}

func vcc2TryEncodeStrDotQuad(dst []byte, strs [][]byte, rows int, sc *VCC2EncodeScratch) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	if _, _, _, _, ok := vcc2ParseIPv4Strict(strs[0]); !ok {
		return dst[:0], false
	}
	need := rows * 4
	if cap(sc.u8Buf) < need {
		sc.u8Buf = make([]byte, need)
	}
	p0 := sc.u8Buf[0:rows]
	p1 := sc.u8Buf[rows : rows*2]
	p2 := sc.u8Buf[rows*2 : rows*3]
	p3 := sc.u8Buf[rows*3 : rows*4]
	for r := range rows {
		a, b, c, d, ok := vcc2ParseIPv4Strict(strs[r])
		if !ok {
			return dst[:0], false
		}
		p0[r], p1[r], p2[r], p3[r] = a, b, c, d
	}
	dst = dst[:0]
	planes := [4][]byte{p0, p1, p2, p3}
	for pi := range 4 {
		rb, _, err := EncodeRANSInto(sc.ransBuf[:0], planes[pi], &sc.rans)
		sc.ransBuf = rb
		if err != nil {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rb)))
		dst = append(dst, rb...)
	}
	return dst, true
}

func vcc2HexCharVal(b byte, upper bool) (byte, bool) {
	if b >= '0' && b <= '9' {
		return b - '0', true
	}
	if !upper && b >= 'a' && b <= 'f' {
		return b - 'a' + 10, true
	}
	if upper && b >= 'A' && b <= 'F' {
		return b - 'A' + 10, true
	}
	return 0, false
}

func vcc2TryEncodeStrHexPack(dst []byte, strs [][]byte, rows int) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	upper := false
	caseDecided := false
	fixedLen := len(strs[0])
	allFixed := true
	hasDash := false
	var dashMask uint64
	rawTotal := 0
	for ri, r := range strs {
		rawTotal += len(r)
		if len(r) != fixedLen {
			allFixed = false
		}
		if len(r) == 0 && allFixed {
			continue
		}
		if ri == 0 && len(r) <= 64 {
			for i, b := range r {
				if b == '-' {
					hasDash = true
					dashMask |= uint64(1) << uint(i)
				}
			}
		}
		for i, b := range r {
			if b == '-' {
				if !allFixed || !hasDash || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
					return dst[:0], false
				}
				continue
			}
			if hasDash && allFixed && i < 64 && (dashMask&(uint64(1)<<uint(i))) != 0 {
				return dst[:0], false
			}
			if b >= '0' && b <= '9' {
				continue
			}
			if !caseDecided {
				if b >= 'a' && b <= 'f' {
					upper = false
					caseDecided = true
					continue
				}
				if b >= 'A' && b <= 'F' {
					upper = true
					caseDecided = true
					continue
				}
				return dst[:0], false
			}
			if _, ok := vcc2HexCharVal(b, upper); !ok {
				return dst[:0], false
			}
		}
	}
	if rawTotal < 64 || (hasDash && (!allFixed || fixedLen > 64)) {
		return dst[:0], false
	}
	var flags uint8
	if upper {
		flags |= vcc2HexFlagUpper
	}
	if hasDash {
		flags |= vcc2HexFlagHasDash
	}
	var totalNibbles uint64
	if allFixed && fixedLen <= 65535 {
		flags |= vcc2HexFlagFixedLen
		hexLen := 0
		for i := range fixedLen {
			if !hasDash || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
				hexLen++
			}
		}
		totalNibbles = uint64(rows) * uint64(hexLen)
	} else {
		for _, r := range strs {
			totalNibbles += uint64(len(r))
		}
	}
	dst = append(dst[:0], flags)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(fixedLen))
	dst = binary.LittleEndian.AppendUint64(dst, dashMask)
	dataBytes := int((totalNibbles + 1) / 2)
	if flags&vcc2HexFlagFixedLen == 0 {
		offStart := len(dst)
		dst = appendZeroTail(dst, (rows+1)*4)
		dataStart := len(dst)
		dst = appendZeroTail(dst, dataBytes)
		data := dst[dataStart:]
		wp := uint64(0)
		for i, r := range strs {
			binary.LittleEndian.PutUint32(dst[offStart+i*4:], uint32(wp))
			for _, b := range r {
				nib, _ := vcc2HexCharVal(b, upper)
				if wp&1 == 0 {
					data[wp>>1] |= nib << 4
				} else {
					data[wp>>1] |= nib
				}
				wp++
			}
		}
		binary.LittleEndian.PutUint32(dst[offStart+rows*4:], uint32(wp))
	} else {
		dataStart := len(dst)
		dst = appendZeroTail(dst, dataBytes)
		data := dst[dataStart:]
		wp := uint64(0)
		for _, r := range strs {
			for i, b := range r {
				if hasDash && i < 64 && (dashMask&(uint64(1)<<uint(i))) != 0 {
					continue
				}
				nib, _ := vcc2HexCharVal(b, upper)
				if wp&1 == 0 {
					data[wp>>1] |= nib << 4
				} else {
					data[wp>>1] |= nib
				}
				wp++
			}
		}
	}
	return dst, true
}

func vcc2TryEncodeStrRawRANS(dst []byte, strs [][]byte, rows, bestLen int, sc *VCC2EncodeScratch) ([]byte, bool) {
	if rows == 0 {
		return dst[:0], false
	}
	fixedLen := len(strs[0])
	allFixed := true
	maxLen := fixedLen
	total := 0
	for _, s := range strs {
		total += len(s)
		if len(s) != fixedLen {
			allFixed = false
		}
		if len(s) > maxLen {
			maxLen = len(s)
		}
	}
	if total == 0 {
		return dst[:0], false
	}
	// Sampled MDL gate BEFORE flattening all strings or running VRA1.
	estFlat := vcc2EstimateRANSSizeStrs(strs, total)
	if estFlat+9 >= bestLen {
		return dst[:0], false
	}
	if cap(sc.u8Buf2) < total {
		sc.u8Buf2 = make([]byte, total)
	}
	flat := sc.u8Buf2[:0]
	for _, s := range strs {
		flat = append(flat, s...)
	}
	rb, _, err := EncodeRANSInto(sc.ransBuf[:0], flat, &sc.rans)
	sc.ransBuf = rb
	if err != nil {
		return dst[:0], false
	}
	var offMode uint8
	var offPay []byte
	if allFixed {
		offMode = vcc2StrRawOffFixed
		sc.ransBuf2 = binary.LittleEndian.AppendUint32(sc.ransBuf2[:0], uint32(fixedLen))
		offPay = sc.ransBuf2
	} else if maxLen <= 255 {
		offMode = vcc2StrRawOffU8
		if cap(sc.u8Buf) < rows {
			sc.u8Buf = make([]byte, rows)
		}
		lens := sc.u8Buf[:rows]
		for r := range rows {
			lens[r] = byte(len(strs[r]))
		}
		rOff, _, err2 := EncodeRANSInto(sc.ransBuf2[:0], lens, &sc.rans)
		sc.ransBuf2 = rOff
		if err2 != nil {
			return dst[:0], false
		}
		offPay = rOff
	} else {
		offMode = vcc2StrRawOffRaw
		sc.ransBuf2 = growZeroBytes(sc.ransBuf2, (rows+1)*4)
		cur := uint32(0)
		for r := range rows {
			binary.LittleEndian.PutUint32(sc.ransBuf2[r*4:], cur)
			cur += uint32(len(strs[r]))
		}
		binary.LittleEndian.PutUint32(sc.ransBuf2[rows*4:], cur)
		offPay = sc.ransBuf2[:(rows+1)*4]
	}
	dst = append(dst[:0], offMode)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(offPay)))
	dst = append(dst, offPay...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rb)))
	dst = append(dst, rb...)
	return dst, true
}

func vcc2EncodeStrFDBest(
	dst []byte,
	childStrs [][]byte,
	parentCodes []uint16,
	parentDictN int,
	childCodes []uint16,
	childDictN int,
	parentIdx int,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint32, bool) {
	dst, excCount, ok := vcc2EncodeStrFDFromDict(dst[:0], childStrs, parentCodes, parentDictN, childCodes, childDictN, parentIdx, rows, sc)
	if !ok {
		return dst, 0, 0, false
	}
	bestEnc := VCCEncStrFDFromDict
	bestLen := len(dst)

	offEnd := 3 + (childDictN+1)*4
	dictBytesLen := int(binary.LittleEndian.Uint32(dst[3+childDictN*4 : offEnd]))
	dictPrefixLen := offEnd + dictBytesLen
	dictPrefix := dst[:dictPrefixLen]
	codeB := 1
	if childDictN > 256 {
		codeB = 2
	}
	mapLenOff := dictPrefixLen
	mapOff := mapLenOff + 4
	mapRawLen := parentDictN * codeB
	mapRaw := dst[mapOff : mapOff+mapRawLen]
	excOff := mapOff + mapRawLen + 4
	excRaw := dst[excOff:]

	var flags uint8
	mapPay := mapRaw
	if estMap := vcc2EstimateRANSSize(mapRaw); vcc2RANSMDLWorth(estMap, len(mapRaw)) {
		rMap, _, err := EncodeRANSInto(sc.ransBuf[:0], mapRaw, &sc.rans)
		sc.ransBuf = rMap
		if err == nil && len(rMap) < len(mapRaw) {
			flags |= vcc2FDFlagMapRANS
			mapPay = rMap
		}
	}
	// Keep raw sorted exception pairs for small exception sets (< 512) so
	// point reads (DecodeStringAtInto) stay O(log exc) with 0 allocs.
	if excCount >= 512 {
		rawRowB := int(excCount) * 4
		rawCodeB := int(excCount) * 2
		if cap(sc.u8Buf) < rawRowB+rawCodeB {
			sc.u8Buf = make([]byte, rawRowB+rawCodeB)
		}
		rowBytes := sc.u8Buf[:rawRowB]
		codeBytes := sc.u8Buf[rawRowB : rawRowB+rawCodeB]
		var prev uint32
		for i := range int(excCount) {
			er := sc.excRows[i]
			binary.LittleEndian.PutUint32(rowBytes[i*4:], er-prev)
			prev = er
			binary.LittleEndian.PutUint16(codeBytes[i*2:], sc.excCodes[i])
		}
		if vcc2RANSMDLWorth(4+vcc2EstimateRANSSize(rowBytes)+vcc2EstimateRANSSize(codeBytes), len(excRaw)) {
			rRows, _, e1 := EncodeRANSInto(sc.ransBuf2[:0], rowBytes, &sc.rans)
			sc.ransBuf2 = rRows
			rCodes, _, e2 := EncodeRANSInto(sc.candBuf2[:0], codeBytes, &sc.rans)
			sc.candBuf2 = rCodes
			if e1 == nil && e2 == nil && 4+len(rRows)+len(rCodes) < len(excRaw) {
				flags |= vcc2FDFlagExcRANS
			}
		}
	}
	if flags != 0 {
		sc.candBuf = sc.candBuf[:0]
		sc.candBuf = append(sc.candBuf, dictPrefix...)
		sc.candBuf = append(sc.candBuf, flags)
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(parentDictN))
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(mapPay)))
		sc.candBuf = append(sc.candBuf, mapPay...)
		sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, excCount)
		if flags&vcc2FDFlagExcRANS != 0 {
			sc.candBuf = binary.LittleEndian.AppendUint32(sc.candBuf, uint32(len(sc.ransBuf2)))
			sc.candBuf = append(sc.candBuf, sc.ransBuf2...)
			sc.candBuf = append(sc.candBuf, sc.candBuf2...)
		} else {
			sc.candBuf = append(sc.candBuf, excRaw...)
		}
		if len(sc.candBuf) < bestLen {
			dst = append(dst[:0], sc.candBuf...)
			bestEnc = VCCEncStrFDFromDictRANS
		}
	}
	return dst, bestEnc, excCount, true
}

func vcc2ValidateVRA1Span(pay []byte, wantOrigLen int) bool {
	if wantOrigLen < 0 || len(pay) < ransMinFrame {
		return false
	}
	if string(pay[0:4]) != ransMagic || pay[5] != 0 {
		return false
	}
	if RANSMode(pay[4]) > RANSModeXorRANS {
		return false
	}
	origLen := binary.LittleEndian.Uint32(pay[6:10])
	return uint64(origLen) == uint64(wantOrigLen)
}
