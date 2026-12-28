package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

func (e *StripeEncoder) buildU64Dict(col *Column, rows int) (dictCount int, bw int, dictBytes int, ok bool) {
	e.resetDictTable()
	table := (*[dictBuildTableSize]uint64)(e.dhTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	dictU64 := e.dictU64[:0]
	indices := e.resizeDictIndices(rows)
	_ = indices[rows-1]
	hasNulls := col.hasNulls
	nulls := col.Nulls
	f64Vals := col.F64[:rows]

	const hashMul uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < rows; i++ {
		var u uint64
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			u = math.Float64bits(f64Vals[i])
		} else if len(dictU64) > 0 {
			// Carry code 0 for NULL slots so NULLs never inflate dictionary cardinality.
			indices[i] = 0
			continue
		}
		h := (u ^ (u >> 30)) * hashMul
		h ^= h >> 33
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictBuildTableMask
		var idx uint32
		for {
			slot := table[pos]
			if slot>>48 != gen {
				if len(dictU64) >= maxScalarDictEntries {
					e.dictU64 = dictU64[:0]
					return 0, 0, 0, false
				}
				idx = uint32(len(dictU64))
				table[pos] = genTag | uint64(idx)
				dictU64 = append(dictU64, u)
				break
			}
			if slot&^uint64(0xffff) == genTag {
				candIdx := uint32(slot & 0xffff)
				if dictU64[candIdx] == u {
					idx = candIdx
					break
				}
			}
			pos = (pos + 1) & dictBuildTableMask
		}
		indices[i] = idx
	}
	e.dictU64 = dictU64
	dictCount = len(dictU64)
	if dictCount == 0 {
		return 0, 0, 0, false
	}
	bw = bits.Len32(uint32(dictCount - 1))
	dictBytes = 3 + dictCount*8 + packedByteLen(rows, bw)
	return dictCount, bw, dictBytes, true
}

func (e *StripeEncoder) appendU64Dict(dst []byte, dictCount, bw int) []byte {
	dst = binary.LittleEndian.AppendUint16(dst, uint16(dictCount))
	dst = append(dst, uint8(bw))
	for _, u := range e.dictU64[:dictCount] {
		dst = binary.LittleEndian.AppendUint64(dst, u)
	}
	return packUint32(dst, e.dictIndices, bw)
}

func (e *StripeEncoder) encodeInt64Column(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	if len(col.I64) < rows {
		return nil, 0, ErrInvalidColumn
	}
	vals := col.I64[:rows]
	hasNulls := col.hasNulls

	var firstVal, v0, minV, maxV, deltaMin, deltaMax int64
	runs := 1
	deltaBW := 64
	deltaBytes := math.MaxInt

	if !hasNulls {
		v0 = vals[0]
		firstVal = v0
		if rows == 1 {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		minV, maxV, deltaMin, deltaMax, runs = analyzeInt64StatsDense(vals)
		if minV == maxV {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		deltaSpan := uint64(deltaMax) - uint64(deltaMin)
		deltaBW = bits.Len64(deltaSpan)
		deltaBytes = 2 + 8 + 8 + packedByteLen(rows-1, deltaBW)
	} else {
		nulls := col.Nulls
		// Find first non-null value so leading NULLs carry it forward instead of dummy 0s.
		firstSet := false
		for i := 0; i < rows; i++ {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				firstVal = vals[i]
				firstSet = true
				break
			}
		}
		if !firstSet {
			dst = binary.LittleEndian.AppendUint64(dst, 0)
			return dst, EncConst, nil
		}
		v0 = vals[0]
		if (nulls[0] & 1) != 0 {
			v0 = firstVal
		}
		if rows == 1 {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		v1 := vals[1]
		if (nulls[0]>>1)&1 != 0 {
			v1 = v0
		}
		minV, maxV = v0, v0
		if v1 < minV {
			minV = v1
		} else if v1 > maxV {
			maxV = v1
		}
		d0 := int64(uint64(v1) - uint64(v0))
		deltaMin, deltaMax = d0, d0
		if v1 != v0 {
			runs = 2
		}
		prev := v1
		for i := 2; i < rows; i++ {
			v := vals[i]
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				v = prev
			}
			if v < minV {
				minV = v
			} else if v > maxV {
				maxV = v
			}
			d := int64(uint64(v) - uint64(prev))
			if d < deltaMin {
				deltaMin = d
			} else if d > deltaMax {
				deltaMax = d
			}
			if v != prev {
				runs++
				prev = v
			}
		}
		if minV == maxV {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(firstVal))
			return dst, EncConst, nil
		}
		deltaSpan := uint64(deltaMax) - uint64(deltaMin)
		deltaBW = bits.Len64(deltaSpan)
		deltaBytes = 2 + 8 + 8 + packedByteLen(rows-1, deltaBW)
	}

	forSpan := uint64(maxV) - uint64(minV)
	forBW := bits.Len64(forSpan)
	forBytes := 2 + 8 + packedByteLen(rows, forBW)
	rleBytes := 4 + runs*10
	rawBytes := rows * 8

	bestSize := rawBytes
	bestEnc := EncRaw
	useDelta := false
	if forBytes < bestSize {
		bestSize = forBytes
		bestEnc = EncDeltaFOR
		useDelta = false
	}
	if deltaBytes < bestSize {
		bestSize = deltaBytes
		bestEnc = EncDeltaFOR
		useDelta = true
	}
	if rleBytes < bestSize {
		bestSize = rleBytes
		bestEnc = EncRLE
	}
	// Try 64-row mini-block Delta-of-Delta (EncDoD) and pick when strictly smaller.
	var dodEncoded []byte
	if enc, ok := e.tryEncodeDoD(col, rows, bestSize); ok {
		bestSize = len(enc)
		bestEnc = EncDoD
		dodEncoded = enc
	}
	// Try sorted canonical-hash-anchored dictionary (EncDict, up to 8192 entries).
	var dictEncoded []byte
	if rows >= 8 && bestSize > rows*2 {
		if enc, ok := e.tryEncodeDictInt64(col, rows, bestSize); ok {
			bestEnc = EncDict
			dictEncoded = enc
		}
	}

	switch bestEnc {
	case EncDoD:
		dst = append(dst, dodEncoded...)
		return dst, EncDoD, nil

	case EncDict:
		dst = append(dst, dictEncoded...)
		return dst, EncDict, nil

	case EncDeltaFOR:
		if useDelta {
			dst = append(dst, 1 /*DeltaFOR*/, uint8(deltaBW))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(deltaMin))
			dst = col.packDeltaInt64(dst, vals, firstVal, deltaMin, deltaBW)
		} else {
			dst = append(dst, 0 /*FOR*/, uint8(forBW))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
			dst = col.packFORInt64(dst, vals, firstVal, minV, forBW)
		}
		return dst, EncDeltaFOR, nil

	case EncRLE:
		nulls := col.Nulls
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runVal := v0
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			v := vals[i]
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				v = runVal
			}
			if v == runVal {
				runLen++
			} else {
				dst = binary.LittleEndian.AppendUint16(dst, runLen)
				dst = binary.LittleEndian.AppendUint64(dst, uint64(runVal))
				runVal = v
				runLen = 1
			}
		}
		dst = binary.LittleEndian.AppendUint16(dst, runLen)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(runVal))
		return dst, EncRLE, nil

	default:
		// Try LZ4 over raw if raw is selected.
		rawScratch := e.resizeRawScratch(rows * 8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawScratch[i*8:i*8+8], uint64(v))
		}
		if out, ok := e.tryLZ4(dst, rawScratch); ok {
			return out, EncLZ4, nil
		}
		dst = append(dst, rawScratch...)
		return dst, EncRaw, nil
	}
}

func (e *StripeEncoder) encodeFloat64Column(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	if len(col.F64) < rows {
		return nil, 0, ErrInvalidColumn
	}
	vals := col.F64[:rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Single pass: check EncConst (bitwise exact), null-aware RLE runs, and
	// common trailing zero bytes (for lossless compact IEEE 754 storage).
	firstSet := false
	var firstBits uint64
	if !hasNulls {
		firstBits = math.Float64bits(vals[0])
		firstSet = true
	} else {
		for i := 0; i < rows; i++ {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				firstBits = math.Float64bits(vals[i])
				firstSet = true
				break
			}
		}
	}
	if !firstSet {
		dst = binary.LittleEndian.AppendUint64(dst, 0)
		return dst, EncConst, nil
	}
	if rows == 1 {
		dst = binary.LittleEndian.AppendUint64(dst, firstBits)
		return dst, EncConst, nil
	}

	b0 := math.Float64bits(vals[0])
	if hasNulls && (nulls[0]&1) != 0 {
		b0 = firstBits
	}
	orBits := b0
	prevBits := b0
	runs := 1
	allSame := true
	if !hasNulls {
		for _, v := range vals[1:] {
			b := math.Float64bits(v)
			orBits |= b
			if b != prevBits {
				allSame = false
				runs++
				prevBits = b
			}
		}
	} else {
		for i := 1; i < rows; i++ {
			b := math.Float64bits(vals[i])
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				b = prevBits
			}
			orBits |= b
			if b != prevBits {
				allSame = false
				runs++
				prevBits = b
			}
		}
	}
	if allSame {
		dst = binary.LittleEndian.AppendUint64(dst, firstBits)
		return dst, EncConst, nil
	}

	rawBytes := rows * 8
	bestSize := rawBytes
	bestEnc := EncRaw

	tzBytes := bits.TrailingZeros64(orBits) >> 3
	if tzBytes > 7 {
		tzBytes = 7
	}
	if tzBytes >= 1 {
		compactBytes := 1 + rows*(8-tzBytes)
		if compactBytes < bestSize {
			bestSize = compactBytes
			bestEnc = EncDeltaFOR
		}
	}
	rleBytes := 4 + runs*10
	if rleBytes < bestSize {
		bestSize = rleBytes
		bestEnc = EncRLE
	}
	dictCount, dictBW := 0, 0
	if rows >= 8 && bestSize > rows*2 {
		if dc, dbw, dBytes, ok := e.buildU64Dict(col, rows); ok && dBytes < bestSize {
			bestSize = dBytes
			bestEnc = EncDict
			dictCount = dc
			dictBW = dbw
		}
	}
	var alpEncoded []byte
	if enc, ok := e.tryEncodeALP(col, rows, bestSize); ok {
		bestEnc = EncALP
		alpEncoded = enc
	}

	switch bestEnc {
	case EncALP:
		dst = append(dst, alpEncoded...)
		return dst, EncALP, nil

	case EncDict:
		dst = e.appendU64Dict(dst, dictCount, dictBW)
		return dst, EncDict, nil

	case EncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runBits := b0
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			b := math.Float64bits(vals[i])
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				b = runBits
			}
			if b == runBits {
				runLen++
			} else {
				dst = binary.LittleEndian.AppendUint16(dst, runLen)
				dst = binary.LittleEndian.AppendUint64(dst, runBits)
				runBits = b
				runLen = 1
			}
		}
		dst = binary.LittleEndian.AppendUint16(dst, runLen)
		dst = binary.LittleEndian.AppendUint64(dst, runBits)
		return dst, EncRLE, nil

	case EncDeltaFOR:
		keep := 8 - tzBytes
		shift := uint(tzBytes * 8)
		dst = append(dst, uint8(tzBytes))
		var out []byte
		dst, out = extendUninit(dst, rows*keep)
		if keep == 4 && !hasNulls {
			_ = out[rows*4-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(math.Float64bits(v)>>32))
			}
			return dst, EncDeltaFOR, nil
		}
		pos := 0
		for i, v := range vals {
			var u uint64
			if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				u = math.Float64bits(v) >> shift
			}
			for k := 0; k < keep; k++ {
				out[pos+k] = byte(u >> uint(k*8))
			}
			pos += keep
		}
		return dst, EncDeltaFOR, nil

	default:
		rawScratch := e.resizeRawScratch(rows * 8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawScratch[i*8:i*8+8], math.Float64bits(v))
		}
		if out, ok := e.tryLZ4(dst, rawScratch); ok {
			return out, EncLZ4, nil
		}
		dst = append(dst, rawScratch...)
		return dst, EncRaw, nil
	}
}

func (col *Column) encodeBool(dst []byte, rows int) ([]byte, Encoding, error) {
	nw := NullWords(rows)
	if len(col.Bools) < nw {
		return nil, 0, ErrInvalidColumn
	}
	// Word-at-a-time EncConst check across valid bits.
	var anyTrue, anyFalse bool
	hasNulls := col.hasNulls
	nulls := col.Nulls
	for w := 0; w < nw; w++ {
		validMask := ^uint64(0)
		if w == nw-1 && (rows&63) != 0 {
			validMask = (uint64(1) << uint(rows&63)) - 1
		}
		if hasNulls {
			validMask &^= nulls[w]
		}
		if validMask == 0 {
			continue
		}
		bw := col.Bools[w]
		if bw&validMask != 0 {
			anyTrue = true
		}
		if (^bw)&validMask != 0 {
			anyFalse = true
		}
		if anyTrue && anyFalse {
			break
		}
	}
	if anyTrue != anyFalse {
		var b byte
		if anyTrue {
			b = 1
		}
		dst = append(dst, b)
		return dst, EncConst, nil
	}

	// Count boolean runs using word-level XOR transitions when !hasNulls and rows >= 64.
	if !hasNulls && nw >= 2 {
		firstBit := col.Bools[0] & 1
		prevBit := firstBit
		runs := 1
		for w := 0; w < nw; w++ {
			word := col.Bools[w]
			shifted := (word << 1) | prevBit
			diff := word ^ shifted
			if w == nw-1 && (rows&63) != 0 {
				diff &= (uint64(1) << uint(rows&63)) - 1
			}
			runs += bits.OnesCount64(diff)
			prevBit = word >> 63
		}
		if 5+runs*2 < nw*8 {
			dst = append(dst, byte(firstBit))
			dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
			curBit := firstBit
			runLen := uint16(0)
			for i := 0; i < rows; i++ {
				b := (col.Bools[i>>6] >> (uint(i) & 63)) & 1
				if b == curBit {
					runLen++
				} else {
					dst = binary.LittleEndian.AppendUint16(dst, runLen)
					curBit = b
					runLen = 1
				}
			}
			dst = binary.LittleEndian.AppendUint16(dst, runLen)
			return dst, EncRLE, nil
		}
	}

	for w := 0; w < nw; w++ {
		word := col.Bools[w]
		if w == nw-1 && (rows&63) != 0 {
			word &= (uint64(1) << uint(rows&63)) - 1
		}
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst, EncRaw, nil
}
