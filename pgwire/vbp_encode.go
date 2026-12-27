package pgwire

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
)

func encodeVBPColumn(dst []byte, s *VBPSession, colIdx int, col *VBPColumn, total int, sc *VBPScratch) ([]byte, error) {
	if col.Kind != VBPColInt64 && col.Kind != VBPColUint64 && col.Kind != VBPColBytes {
		return dst, ErrVBPCorrupt
	}
	dst = append(dst, uint8(col.Kind))
	hasNulls := len(col.Nulls) > 0 && total > 0
	var nullCount int
	if hasNulls {
		need := vbpNullBitmapBytes(total)
		if len(col.Nulls) < need {
			return dst, ErrVBPCorrupt
		}
		nc := 0
		for i := range need {
			b := col.Nulls[i]
			if i == need-1 {
				if tail := uint(total & 7); tail != 0 {
					b &= byte((1 << tail) - 1)
				}
			}
			nc += bits.OnesCount8(b)
		}
		if nc == 0 {
			hasNulls = false
		} else {
			nullCount = nc
		}
	}
	if hasNulls {
		dst = append(dst, 1)
		need := vbpNullBitmapBytes(total)
		start := len(dst)
		dst = append(dst, col.Nulls[:need]...)
		if tail := uint(total & 7); tail != 0 {
			dst[start+need-1] &= byte((1 << tail) - 1)
		}
	} else {
		dst = append(dst, 0)
	}
	nonNull := total - nullCount
	if nonNull == 0 {
		return dst, nil
	}

	switch col.Kind {
	case VBPColInt64:
		if len(col.Int64) < total {
			return dst, ErrVBPCorrupt
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		if !hasNulls {
			vals = vals[:nonNull]
			for i := range total {
				vals[i] = uint64(col.Int64[i])
			}
		} else {
			for i := range total {
				if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
					vals = append(vals, uint64(col.Int64[i]))
				}
			}
		}
		sc.nonNullU64 = vals
		return encodeVBPU64(dst, s, colIdx, vals, sc), nil

	case VBPColUint64:
		if len(col.Uint64) < total {
			return dst, ErrVBPCorrupt
		}
		if !hasNulls {
			return encodeVBPU64(dst, s, colIdx, col.Uint64[:total], sc), nil
		}
		vals := sc.nonNullU64[:0]
		if cap(vals) < nonNull {
			vals = make([]uint64, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Uint64[i])
			}
		}
		sc.nonNullU64 = vals
		return encodeVBPU64(dst, s, colIdx, vals, sc), nil

	case VBPColBytes:
		if len(col.Bytes) < total {
			return dst, ErrVBPCorrupt
		}
		if !hasNulls {
			return encodeVBPBytes(dst, s, colIdx, col.Bytes[:total], sc), nil
		}
		vals := sc.nonNullB[:0]
		if cap(vals) < nonNull {
			vals = make([][]byte, 0, nonNull)
		}
		for i := range total {
			if (col.Nulls[i>>3]>>(uint(i)&7))&1 == 0 {
				vals = append(vals, col.Bytes[i])
			}
		}
		sc.nonNullB = vals
		return encodeVBPBytes(dst, s, colIdx, vals, sc), nil
	}
	return dst, ErrVBPCorrupt
}

func encodeVBPStatelessU64(dst []byte, vals []uint64, sc *VBPScratch) []byte {
	if len(vals) == 0 {
		return dst
	}
	return encodeVBPU64(dst, nil, 0, vals, sc)
}

func encodeVBPU64(dst []byte, s *VBPSession, colIdx int, vals []uint64, sc *VBPScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	allSame := true
	minVal, maxVal := first, first
	var minStep, maxStep int64
	if n > 1 {
		minStep = int64(vals[1] - first)
		maxStep = minStep
		prev := first
		for i := 1; i < n; i++ {
			v := vals[i]
			if v != first {
				allSame = false
			}
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
			step := int64(v - prev)
			if step < minStep {
				minStep = step
			}
			if step > maxStep {
				maxStep = step
			}
			prev = v
		}
	}

	var anc *vbpColAnchor
	var lastVal, lastStep uint64
	var hasLastStep bool
	if s != nil {
		anc = &s.anchors[colIdx]
		lastVal = vals[n-1]
		if n > 1 {
			hasLastStep = true
			lastStep = vals[n-1] - vals[n-2]
		} else if anc.hasInt {
			hasLastStep = true
			lastStep = lastVal - anc.intVal
		}
		if anc.hasInt && allSame && first == anc.intVal {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
			return append(dst, vbpEncIntSameAnchor)
		}
		if anc.hasInt && anc.hasStep {
			match := true
			expected := anc.intVal
			for _, v := range vals {
				expected += anc.intStep
				if v != expected {
					match = false
					break
				}
			}
			if match {
				s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
				return append(dst, vbpEncIntAnchorConstStep)
			}
		}
	}

	if allSame {
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntConst)
		return binary.AppendUvarint(dst, first)
	}

	anchorFORSize := int(^uint(0) >> 1)
	var aMin int64
	var aBW uint8
	if anc != nil && anc.hasInt {
		aMin = int64(vals[0] - anc.intVal)
		aMax := aMin
		for i := 1; i < n; i++ {
			d := int64(vals[i] - anc.intVal)
			if d < aMin {
				aMin = d
			}
			if d > aMax {
				aMax = d
			}
		}
		aBW = uint8(bits.Len64(uint64(aMax) - uint64(aMin)))
		pb, _ := vbpPackedBytes(n, aBW)
		anchorFORSize = 1 + vbpUvarintSize(vbpZigzagEncode(aMin)) + 1 + pb
	}

	forBW := uint8(bits.Len64(maxVal - minVal))
	forPacked, _ := vbpPackedBytes(n, forBW)
	forSize := 1 + vbpUvarintSize(minVal) + 1 + forPacked

	deltaRange := uint64(maxStep) - uint64(minStep)
	deltaBW := uint8(bits.Len64(deltaRange))
	deltaPacked, _ := vbpPackedBytes(n-1, deltaBW)
	deltaSize := 1 + 8 + 8 + 1 + deltaPacked

	rawSize := 1 + n*8

	if anchorFORSize < deltaSize && anchorFORSize < forSize && anchorFORSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		base := uint64(aMin)
		for i, v := range vals {
			deltas[i] = (v - anc.intVal) - base
		}
		sc.deltasU64 = deltas
		s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		dst = append(dst, vbpEncIntAnchorFOR)
		dst = binary.AppendUvarint(dst, vbpZigzagEncode(aMin))
		dst = append(dst, aBW)
		return vbpPackU64(dst, deltas, aBW)
	}

	if deltaSize < forSize && deltaSize < rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n-1 {
			deltas = make([]uint64, n-1)
		} else {
			deltas = deltas[:n-1]
		}
		p := first
		baseStep := uint64(minStep)
		for i := range n - 1 {
			cur := vals[i+1]
			deltas[i] = (cur - p) - baseStep
			p = cur
		}
		sc.deltasU64 = deltas
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntDelta)
		dst = binary.LittleEndian.AppendUint64(dst, first)
		dst = binary.LittleEndian.AppendUint64(dst, baseStep)
		dst = append(dst, deltaBW)
		return vbpPackU64(dst, deltas, deltaBW)
	}

	if forSize <= rawSize {
		deltas := sc.deltasU64[:0]
		if cap(deltas) < n {
			deltas = make([]uint64, n)
		} else {
			deltas = deltas[:n]
		}
		for i, v := range vals {
			deltas[i] = v - minVal
		}
		sc.deltasU64 = deltas
		if s != nil {
			s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
		}
		dst = append(dst, vbpEncIntFOR)
		dst = binary.AppendUvarint(dst, minVal)
		dst = append(dst, forBW)
		return vbpPackU64(dst, deltas, forBW)
	}

	if s != nil {
		s.setIntAnchor(colIdx, lastVal, lastStep, hasLastStep)
	}
	dst = append(dst, vbpEncIntRaw64)
	start := len(dst)
	dst = slices.Grow(dst, n*8)[:start+n*8]
	for i, v := range vals {
		binary.LittleEndian.PutUint64(dst[start+i*8:], v)
	}
	return dst
}

func encodeVBPBytes(dst []byte, s *VBPSession, colIdx int, vals [][]byte, sc *VBPScratch) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	first := vals[0]
	allSame := true
	runs := 1
	rawSize := 1
	rleSize := 1
	prev := first
	for i, v := range vals {
		rawSize += vbpUvarintSize(uint64(len(v))) + len(v)
		if i > 0 {
			if allSame {
				if !bytes.Equal(v, first) {
					allSame = false
					runs++
					rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
				}
			} else if !bytes.Equal(v, prev) {
				runs++
				rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
			}
			prev = v
		} else {
			rleSize += vbpUvarintSize(uint64(len(v))) + len(v)
		}
	}
	rleSize += vbpUvarintSize(uint64(runs)) + runs

	if s != nil {
		anc := &s.anchors[colIdx]

		if allSame && anc.hasBytes {
			if pv, ok := s.anchorBytes(colIdx); ok && bytes.Equal(pv, first) {
				var h uint64
				hasHash := false
				if anc.bytesID >= 0 {
					h = s.slots[anc.bytesID].hash
					hasHash = true
				}
				s.setBytesAnchor(colIdx, first, anc.bytesID, h, hasHash)
				return append(dst, vbpEncBytesSameAnchor)
			}
		}
		if allSame && len(first) > 0 && len(first) <= vbpMaxDictVal {
			h := vbpFastHashBytes(first)
			if rid := s.hashLookup(first, h); rid >= 0 {
				s.setBytesAnchor(colIdx, first, rid, h, true)
				dst = append(dst, vbpEncBytesRingConst)
				return binary.AppendUvarint(dst, uint64(rid))
			}
		}
		if n >= 2 {
			for i := range sc.palMap {
				sc.palMap[i] = -1
			}
			palCount := 0
			codes := sc.dictCodes[:0]
			if cap(codes) < n {
				codes = make([]uint64, n)
			} else {
				codes = codes[:n]
			}
			allHit := true
			palHeaderBytes := 0
			var lastHash uint64
			const pMask = len(sc.palMap) - 1
			for i, v := range vals {
				if len(v) == 0 || len(v) > vbpMaxDictVal {
					allHit = false
					break
				}
				h := vbpFastHashBytes(v)
				rid := s.hashLookup(v, h)
				if rid < 0 {
					allHit = false
					break
				}
				lastHash = h
				pslot := int((uint32(rid) * 2654435761) & uint32(pMask))
				pidx := int32(-1)
				for {
					cur := sc.palMap[pslot]
					if cur == -1 {
						break
					}
					if sc.palMapKey[pslot] == uint32(rid) {
						pidx = cur
						break
					}
					pslot = (pslot + 1) & pMask
				}
				if pidx < 0 {
					if palCount >= vbpMaxPalette {
						allHit = false
						break
					}
					pidx = int32(palCount)
					sc.palRingIDs[palCount] = uint32(rid)
					sc.palMap[pslot] = pidx
					sc.palMapKey[pslot] = uint32(rid)
					palHeaderBytes += vbpUvarintSize(uint64(rid))
					palCount++
				}
				codes[i] = uint64(pidx)
			}
			sc.dictCodes = codes
			if allHit && palCount > 0 {
				codeBW := uint8(0)
				if palCount > 1 {
					codeBW = uint8(bits.Len(uint(palCount - 1)))
				}
				packed, _ := vbpPackedBytes(n, codeBW)
				est := 1 + vbpUvarintSize(uint64(palCount)) + palHeaderBytes + 1 + packed
				if est < rawSize {
					lastRID := int32(sc.palRingIDs[codes[n-1]])
					s.setBytesAnchor(colIdx, vals[n-1], lastRID, lastHash, true)
					dst = append(dst, vbpEncBytesRingPalette)
					dst = binary.AppendUvarint(dst, uint64(palCount))
					for i := range palCount {
						dst = binary.AppendUvarint(dst, uint64(sc.palRingIDs[i]))
					}
					dst = append(dst, codeBW)
					return vbpPackU64(dst, codes, codeBW)
				}
			}
		}

		canMix := true
		for _, v := range vals {
			if len(v) > vbpMaxDictVal {
				canMix = false
				break
			}
		}
		if canMix {
			needBM := vbpNullBitmapBytes(n)
			bm := sc.missBitmap[:0]
			if cap(bm) < needBM {
				bm = make([]byte, needBM)
			} else {
				bm = bm[:needBM]
				clear(bm)
			}
			misses := sc.missList[:0]
			hits := sc.hitIDs[:0]
			maxHitID := uint64(0)
			for i, v := range vals {
				if len(v) == 0 {
					bm[i>>3] |= 1 << (uint(i) & 7)
					misses = append(misses, v)
					continue
				}
				h := vbpFastHashBytes(v)
				if rid := s.hashLookup(v, h); rid >= 0 {
					hits = append(hits, uint32(rid))
					if uint64(rid) > maxHitID {
						maxHitID = uint64(rid)
					}
					continue
				}
				bm[i>>3] |= 1 << (uint(i) & 7)
				misses = append(misses, v)
				s.ringInsert(v, h, true)
			}
			sc.missBitmap = bm
			sc.missList = misses
			sc.hitIDs = hits

			hitBW := uint8(0)
			if len(hits) > 0 {
				hitBW = uint8(bits.Len64(maxHitID))
			}
			hitPacked, _ := vbpPackedBytes(len(hits), hitBW)
			mixSize := 1 + len(bm) + 1 + hitPacked
			for _, m := range misses {
				mixSize += vbpUvarintSize(uint64(len(m))) + len(m)
			}
			if mixSize <= rawSize+len(bm)+16 || len(misses) < n {
				s.setBytesAnchor(colIdx, vals[n-1], -1, 0, false)
				dst = append(dst, vbpEncBytesRingMix)
				dst = append(dst, bm...)
				for _, m := range misses {
					dst = binary.AppendUvarint(dst, uint64(len(m)))
					dst = append(dst, m...)
				}
				dst = append(dst, hitBW)
				if len(hits) > 0 {
					codes := sc.dictCodes[:0]
					if cap(codes) < len(hits) {
						codes = make([]uint64, len(hits))
					} else {
						codes = codes[:len(hits)]
					}
					for i, id := range hits {
						codes[i] = uint64(id)
					}
					sc.dictCodes = codes
					dst = vbpPackU64(dst, codes, hitBW)
				}
				return dst
			}
		}

		s.setBytesAnchor(colIdx, vals[n-1], -1, 0, false)
		dst = append(dst, vbpEncBytesRaw)
		for _, v := range vals {
			dst = binary.AppendUvarint(dst, uint64(len(v)))
			dst = append(dst, v...)
		}
		return dst
	}

	// Stateless path: Const / Dict / RLE / Raw.
	if allSame {
		dst = append(dst, vbpEncBytesConst)
		dst = binary.AppendUvarint(dst, uint64(len(first)))
		return append(dst, first...)
	}
	dictOK := false
	dictSize := rawSize
	dictCount := 0
	codeBW := uint8(0)
	if n >= 4 {
		for i := range sc.dictTable {
			sc.dictTable[i] = -1
		}
		entries := sc.dictEntries[:0]
		codes := sc.dictCodes[:0]
		if cap(codes) < n {
			codes = make([]uint64, n)
		} else {
			codes = codes[:n]
		}
		dictBytes := 0
		ok := true
		const mask = vbpDictTableSize - 1
		for i, v := range vals {
			h := vbpFastHashBytes(v)
			slot := int(h & mask)
			found := -1
			for {
				idx := sc.dictTable[slot]
				if idx < 0 {
					break
				}
				if sc.dictHash[slot] == h && bytes.Equal(entries[idx], v) {
					found = int(idx)
					break
				}
				slot = (slot + 1) & mask
			}
			if found < 0 {
				if len(entries) >= vbpMaxDictEntries {
					ok = false
					break
				}
				found = len(entries)
				entries = append(entries, v)
				sc.dictTable[slot] = int32(found)
				sc.dictHash[slot] = h
				dictBytes += vbpUvarintSize(uint64(len(v))) + len(v)
			}
			codes[i] = uint64(found)
		}
		sc.dictEntries = entries
		sc.dictCodes = codes
		if ok && len(entries) >= 2 {
			dictCount = len(entries)
			codeBW = uint8(bits.Len(uint(dictCount - 1)))
			packed, _ := vbpPackedBytes(n, codeBW)
			est := 1 + vbpUvarintSize(uint64(dictCount)) + dictBytes + 1 + packed
			if est < dictSize {
				dictOK = true
				dictSize = est
			}
		}
	}
	if dictOK && dictSize <= rleSize && dictSize < rawSize {
		dst = append(dst, vbpEncBytesDict)
		dst = binary.AppendUvarint(dst, uint64(dictCount))
		for _, e := range sc.dictEntries[:dictCount] {
			dst = binary.AppendUvarint(dst, uint64(len(e)))
			dst = append(dst, e...)
		}
		dst = append(dst, codeBW)
		return vbpPackU64(dst, sc.dictCodes[:n], codeBW)
	}
	if rleSize < rawSize {
		dst = append(dst, vbpEncBytesRLE)
		dst = binary.AppendUvarint(dst, uint64(runs))
		cur := vals[0]
		runLen := uint64(1)
		for i := 1; i < n; i++ {
			if bytes.Equal(vals[i], cur) {
				runLen++
				continue
			}
			dst = binary.AppendUvarint(dst, runLen-1)
			dst = binary.AppendUvarint(dst, uint64(len(cur)))
			dst = append(dst, cur...)
			cur = vals[i]
			runLen = 1
		}
		dst = binary.AppendUvarint(dst, runLen-1)
		dst = binary.AppendUvarint(dst, uint64(len(cur)))
		return append(dst, cur...)
	}
	dst = append(dst, vbpEncBytesRaw)
	for _, v := range vals {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	return dst
}
