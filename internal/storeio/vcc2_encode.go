package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
)

// --- Encoder (Guaranteed <= Independent Per-Column Encoding) -----------------

// EncodeVCC2Into analyzes cols (when plan == nil), encodes roots and MST child
// columns in topological order, falls back to independent encoding for any edge
// that fails to strictly save bytes on the full dataset, and appends a
// Castagnoli CRC32C-authenticated VCC2 frame to dst.
func EncodeVCC2Into(dst []byte, cols []VCC2ColumnInput, plan *VCC2Plan, sc *VCC2EncodeScratch) ([]byte, VCC2Plan, error) {
	colCount := len(cols)
	if colCount == 0 || colCount > VCCMaxCols {
		return dst, VCC2Plan{}, ErrVCC2InvalidInput
	}
	rows := vcc2ColLen(&cols[0])
	if rows > vcc2MaxRows {
		return dst, VCC2Plan{}, ErrVCC2InvalidInput
	}
	for i := range colCount {
		if (cols[i].Kind != VCC2Int64 && cols[i].Kind != VCC2String) || vcc2ColLen(&cols[i]) != rows {
			return dst, VCC2Plan{}, ErrVCC2InvalidInput
		}
	}
	if sc == nil {
		sc = &VCC2EncodeScratch{}
	}
	var chosen VCC2Plan
	var err error
	if plan == nil {
		chosen, err = AnalyzeVCC2MST(cols, sc)
		if err != nil {
			return dst, VCC2Plan{}, err
		}
	} else {
		if plan.ColCount != colCount || len(plan.Edges) != colCount {
			return dst, VCC2Plan{}, ErrVCC2InvalidInput
		}
		parents := make([]int, colCount)
		for i, e := range plan.Edges {
			parents[i] = e.Parent
		}
		order, err := vcc2TopoOrder(parents)
		if err != nil {
			return dst, VCC2Plan{}, err
		}
		chosen = *plan
		chosen.Edges = slices.Clone(plan.Edges)
		chosen.DecodeOrder = order
	}

	dirLen := colCount * vcc2DirEntryLen
	sc.payload = growZeroBytes(sc.payload, dirLen)
	for i := range colCount {
		sc.colIsDict[i] = false
		sc.colDictN[i] = 0
	}

	for _, c := range chosen.DecodeOrder {
		in := &cols[c]
		edge := &chosen.Edges[c]
		off := uint32(len(sc.payload))
		var enc uint8
		var parent int = -1
		var bw uint8
		var dictN uint32
		var excN uint32

		// Compute independent baseline into sc.indepBuf.
		var indepEnc uint8
		var indepBW uint8
		var indepDictN uint32
		if in.Kind == VCC2Int64 {
			sc.indepBuf, indepEnc, indepBW = vcc2EncodeIntRootBest(sc.indepBuf[:0], in.Ints, rows, sc)
		} else {
			sc.indepBuf, indepEnc, indepDictN = vcc2EncodeStrRootBest(sc.indepBuf[:0], in.Strings, rows, c, sc)
		}
		edge.IndepBytes = len(sc.indepBuf)

		useChild := false
		if edge.Parent >= 0 && rows > 0 {
			p := edge.Parent
			if in.Kind == VCC2Int64 && edge.Encoding == VCCEncIntAffine && cols[p].Kind == VCC2Int64 {
				var cEnc uint8
				var cBW uint8
				var cExc uint32
				var ok bool
				sc.tmpBuf, cEnc, cBW, cExc, ok = vcc2EncodeIntAffineBest(sc.tmpBuf[:0], cols[p].Ints, in.Ints, p, edge.Mul, edge.Div, rows, sc)
				if ok && len(sc.tmpBuf) < len(sc.indepBuf) {
					sc.payload = append(sc.payload, sc.tmpBuf...)
					enc = cEnc
					parent = p
					bw = cBW
					excN = cExc
					useChild = true
				}
			} else if in.Kind == VCC2String && edge.Encoding == VCCEncStrFDFromDict && sc.colIsDict[p] && sc.colIsDict[c] {
				var cEnc uint8
				var cExc uint32
				var ok bool
				sc.tmpBuf, cEnc, cExc, ok = vcc2EncodeStrFDBest(
					sc.tmpBuf[:0],
					in.Strings,
					sc.colCodes[p][:rows],
					sc.colDictN[p],
					sc.colCodes[c][:rows],
					sc.colDictN[c],
					p,
					rows,
					sc,
				)
				if ok && len(sc.tmpBuf) < len(sc.indepBuf) {
					sc.payload = append(sc.payload, sc.tmpBuf...)
					enc = cEnc
					parent = p
					dictN = uint32(sc.colDictN[c])
					excN = cExc
					useChild = true
				}
			}
		}

		if !useChild {
			sc.payload = append(sc.payload, sc.indepBuf...)
			enc = indepEnc
			bw = indepBW
			dictN = indepDictN
			parent = -1
			if in.Kind == VCC2String && enc != VCCEncStrDict && enc != VCCEncStrDictRANS {
				sc.colIsDict[c] = false
			}
		}

		dataLen := uint32(len(sc.payload)) - off
		edge.Parent = parent
		edge.Encoding = enc
		edge.ActualBytes = int(dataLen)
		edge.SavedBytes = edge.IndepBytes - edge.ActualBytes

		de := sc.payload[c*vcc2DirEntryLen : (c+1)*vcc2DirEntryLen]
		de[0] = byte(in.Kind)
		de[1] = enc
		de[2] = byte(int8(parent))
		de[3] = bw
		binary.LittleEndian.PutUint32(de[4:8], off)
		binary.LittleEndian.PutUint32(de[8:12], dataLen)
		binary.LittleEndian.PutUint32(de[12:16], dictN)
		binary.LittleEndian.PutUint32(de[16:20], excN)
	}

	totalLen := vcc2HeaderLen + len(sc.payload) + vcc2TrailerLen
	start := len(dst)
	if cap(dst)-start < totalLen {
		nd := make([]byte, start, max(cap(dst)*2, start+totalLen))
		copy(nd, dst)
		dst = nd
	}
	dst = dst[:start+totalLen]
	hdr := dst[start : start+vcc2HeaderLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = vcc2Magic0, vcc2Magic1, vcc2Magic2, vcc2Magic3
	hdr[4] = vcc2Version
	hdr[5] = 0
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(len(sc.payload)))
	edgeCount := uint16(0)
	for _, e := range chosen.Edges {
		if e.Parent >= 0 {
			edgeCount++
		}
	}
	binary.LittleEndian.PutUint16(hdr[16:18], edgeCount)
	binary.LittleEndian.PutUint16(hdr[18:20], 0)
	binary.LittleEndian.PutUint32(hdr[20:24], 0)

	copy(dst[start+vcc2HeaderLen:start+vcc2HeaderLen+len(sc.payload)], sc.payload)
	crc := PageChecksum(dst[start : start+vcc2HeaderLen+len(sc.payload)])
	binary.LittleEndian.PutUint32(dst[start+vcc2HeaderLen+len(sc.payload):], crc)
	return dst, chosen, nil
}

func vcc2EncodeIntRoot(dst []byte, vals []int64, rows int) ([]byte, uint8, uint8) {
	if rows == 0 {
		return dst, VCCEncIntConst, 0
	}
	mn, mx := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < mn {
			mn = v
		} else if v > mx {
			mx = v
		}
	}
	if mn == mx {
		return binary.LittleEndian.AppendUint64(dst, uint64(mn)), VCCEncIntConst, 0
	}
	bw := uint8(bits.Len64(uint64(mx) - uint64(mn)))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mn))
	dst = append(dst, bw)
	pStart := len(dst)
	pLen := vccPackedBytes(rows, bw)
	dst = appendZeroTail(dst, pLen)
	packI64DeltaLE(dst[pStart:pStart+pLen], vals, mn, bw)
	return dst, VCCEncIntFOR, bw
}

func vcc2EncodeIntAffine(
	dst []byte,
	pVals, cVals []int64,
	parent int,
	mul int64,
	div uint32,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint8, uint32, bool) {
	if div == 0 {
		div = 1
	}
	if cap(sc.resTmp) < rows {
		sc.resTmp = make([]uint64, rows)
	}
	diffs := sc.resTmp[:rows]
	var mn int64
	for i := range rows {
		pred := vcc2AffinePredict(pVals[i], mul, div, 0)
		d := cVals[i] - pred
		diffs[i] = uint64(d)
		if i == 0 || d < mn {
			mn = d
		}
	}
	// Select PFOR bitwidth minimizing (packed + 12*exceptions) bytes; cap at <= 5% rows.
	mnU := uint64(mn)
	bestBW, _ := vccSelectPFORBitWidth(diffs, mnU, rows/20)
	if bestBW > 64 {
		return dst, 0, 0, false
	}
	sc.excRows = sc.excRows[:0]
	sc.excVals = sc.excVals[:0]
	var mask uint64
	if bestBW == 64 {
		mask = ^uint64(0)
	} else if bestBW > 0 {
		mask = (uint64(1) << uint(bestBW)) - 1
	}

	// Header: parent(1) | bw(1) | div(4) | mul(8) | bias(8) | excCount(4) = 26B
	dst = append(dst, uint8(parent), bestBW)
	dst = binary.LittleEndian.AppendUint32(dst, div)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(mul))
	dst = binary.LittleEndian.AppendUint64(dst, mnU)
	excCountPos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)

	pStart := len(dst)
	pLen := vccPackedBytes(rows, bestBW)
	dst = appendZeroTail(dst, pLen)
	packed := dst[pStart : pStart+pLen]
	for i := range rows {
		d := diffs[i] - mnU
		if bestBW < 64 && d > mask {
			sc.excRows = append(sc.excRows, uint32(i))
			sc.excVals = append(sc.excVals, cVals[i])
			d = 0
		}
		diffs[i] = d
	}
	if bestBW > 0 {
		packU64LE(packed, diffs, bestBW)
	}
	excCount := uint32(len(sc.excRows))
	binary.LittleEndian.PutUint32(dst[excCountPos:excCountPos+4], excCount)
	for i := range len(sc.excRows) {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excRows[i])
		dst = binary.LittleEndian.AppendUint64(dst, uint64(sc.excVals[i]))
	}
	return dst, bestBW, excCount, true
}

func vcc2EncodeStrRoot(dst []byte, strs [][]byte, rows, colIdx int, sc *VCC2EncodeScratch) ([]byte, uint8, uint32) {
	if len(sc.dictHash) < 256 {
		sc.dictHash = make([]uint32, 256)
	} else {
		clear(sc.dictHash)
	}
	sc.dictOff = append(sc.dictOff[:0], 0)
	sc.dictBuf = sc.dictBuf[:0]
	if cap(sc.colCodes[colIdx]) < rows {
		sc.colCodes[colIdx] = make([]uint16, rows)
	}
	codes := sc.colCodes[colIdx][:rows]
	rawTotal := 0
	dictOK := true
	mask := uint32(len(sc.dictHash) - 1)
	for r := range rows {
		v := strs[r]
		rawTotal += len(v)
		if !dictOK {
			continue
		}
		h := vcc2HashBytes(v) & mask
		found := false
		for {
			slot := sc.dictHash[h]
			if slot == 0 {
				break
			}
			idx := slot - 1
			s, e := sc.dictOff[idx], sc.dictOff[idx+1]
			if bytes.Equal(sc.dictBuf[s:e], v) {
				codes[r] = uint16(idx)
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := len(sc.dictOff) - 1
			if idx >= 65535 {
				dictOK = false
				continue
			}
			if (idx+2)*2 > len(sc.dictHash) {
				vcc2GrowDictHash(sc)
				mask = uint32(len(sc.dictHash) - 1)
				h = vcc2HashBytes(v) & mask
				for sc.dictHash[h] != 0 {
					h = (h + 1) & mask
				}
			}
			sc.dictBuf = append(sc.dictBuf, v...)
			sc.dictOff = append(sc.dictOff, uint32(len(sc.dictBuf)))
			sc.dictHash[h] = uint32(idx) + 1
			codes[r] = uint16(idx)
		}
	}
	dictCount := len(sc.dictOff) - 1
	codeB := 1
	if dictCount > 256 {
		codeB = 2
	}
	rawEst := (rows+1)*4 + rawTotal
	dictEst := 2 + (dictCount+1)*4 + len(sc.dictBuf) + rows*codeB
	if dictOK && dictEst <= rawEst {
		sc.colIsDict[colIdx] = true
		sc.colDictN[colIdx] = dictCount
		dst = binary.LittleEndian.AppendUint16(dst, uint16(dictCount))
		for _, off := range sc.dictOff {
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		dst = append(dst, sc.dictBuf...)
		if codeB == 1 {
			start := len(dst)
			dst = appendZeroTail(dst, rows)
			out := dst[start:]
			for r := range rows {
				out[r] = uint8(codes[r])
			}
		} else {
			start := len(dst)
			dst = appendZeroTail(dst, rows*2)
			out := dst[start:]
			for r := range rows {
				binary.LittleEndian.PutUint16(out[r*2:], codes[r])
			}
		}
		return dst, VCCEncStrDict, uint32(dictCount)
	}
	sc.colIsDict[colIdx] = false
	sc.colDictN[colIdx] = 0
	offStart := len(dst)
	dst = appendZeroTail(dst, (rows+1)*4)
	cur := uint32(0)
	for r := range rows {
		binary.LittleEndian.PutUint32(dst[offStart+r*4:], cur)
		cur += uint32(len(strs[r]))
	}
	binary.LittleEndian.PutUint32(dst[offStart+rows*4:], cur)
	for r := range rows {
		dst = append(dst, strs[r]...)
	}
	return dst, VCCEncStrRaw, 0
}

func vcc2EncodeStrFDFromDict(
	dst []byte,
	childStrs [][]byte,
	parentCodes []uint16,
	parentDictN int,
	childCodes []uint16,
	childDictN int,
	parentIdx int,
	rows int,
	sc *VCC2EncodeScratch,
) ([]byte, uint32, bool) {
	if parentDictN == 0 || childDictN == 0 || parentDictN > 4096 || childDictN > 65535 {
		return dst, 0, false
	}
	// Compute exact majority child code per parent code.
	if cap(sc.fdBest) < parentDictN {
		sc.fdBest = make([]uint16, parentDictN)
	}
	fdBest := sc.fdBest[:parentDictN]
	if parentDictN*childDictN <= 65536 {
		need := parentDictN * childDictN
		if cap(sc.fdCounts) < need {
			sc.fdCounts = make([]uint32, need)
		}
		counts := sc.fdCounts[:need]
		clear(counts)
		for r := range rows {
			counts[int(parentCodes[r])*childDictN+int(childCodes[r])]++
		}
		for p := range parentDictN {
			base := p * childDictN
			var bestC uint16
			var bestCnt uint32
			for c := range childDictN {
				if cnt := counts[base+c]; cnt > bestCnt {
					bestCnt = cnt
					bestC = uint16(c)
				}
			}
			fdBest[p] = bestC
		}
	} else {
		// Boyer-Moore majority fallback for wide dicts (zero extra allocs).
		if cap(sc.fdTopCode) < parentDictN {
			sc.fdTopCode = make([]uint16, parentDictN)
			sc.fdTopCnt = make([]uint32, parentDictN)
		}
		topC := sc.fdTopCode[:parentDictN]
		topCnt := sc.fdTopCnt[:parentDictN]
		clear(topCnt)
		for r := range rows {
			p := parentCodes[r]
			c := childCodes[r]
			if topCnt[p] == 0 {
				topC[p] = c
				topCnt[p] = 1
			} else if topC[p] == c {
				topCnt[p]++
			} else {
				topCnt[p]--
			}
		}
		copy(fdBest, topC)
	}

	sc.excRows = sc.excRows[:0]
	sc.excCodes = sc.excCodes[:0]
	for r := range rows {
		if childCodes[r] != fdBest[parentCodes[r]] {
			sc.excRows = append(sc.excRows, uint32(r))
			sc.excCodes = append(sc.excCodes, childCodes[r])
		}
	}
	excCount := len(sc.excRows)
	// Reject weak FDs (> 15% exceptions).
	if excCount*100 > rows*15 {
		return dst, 0, false
	}

	// Layout:
	// parentIdx(1) | childDictCount(2) | childDictOff[dictCount+1](4) | childDictBytes |
	// mapLen(4) | mapCodes(1B/2B) | excCount(4) | excPairs(u32 row, u16 code)
	dst = append(dst, uint8(parentIdx))
	dst = binary.LittleEndian.AppendUint16(dst, uint16(childDictN))
	// Rebuild child dict bytes cleanly in sc.dictOff/sc.dictBuf?
	// We collect unique bytes in first-seen order using childCodes directly.
	offPos := len(dst)
	dst = appendZeroTail(dst, (childDictN+1)*4)
	var seen []bool
	if childDictN <= 256 {
		var stackSeen [256]bool
		seen = stackSeen[:childDictN]
	} else {
		seen = make([]bool, childDictN)
	}
	uniqLens := make([]uint32, childDictN)
	uniqIdx := make([]int, childDictN)
	for r := range rows {
		cc := childCodes[r]
		if !seen[cc] {
			seen[cc] = true
			uniqLens[cc] = uint32(len(childStrs[r]))
			uniqIdx[cc] = r
		}
	}
	cur := uint32(0)
	for c := range childDictN {
		binary.LittleEndian.PutUint32(dst[offPos+c*4:], cur)
		cur += uniqLens[c]
	}
	binary.LittleEndian.PutUint32(dst[offPos+childDictN*4:], cur)
	for c := range childDictN {
		dst = append(dst, childStrs[uniqIdx[c]]...)
	}

	dst = binary.LittleEndian.AppendUint32(dst, uint32(parentDictN))
	if childDictN <= 256 {
		for p := range parentDictN {
			dst = append(dst, uint8(fdBest[p]))
		}
	} else {
		for p := range parentDictN {
			dst = binary.LittleEndian.AppendUint16(dst, fdBest[p])
		}
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(excCount))
	for i := range excCount {
		dst = binary.LittleEndian.AppendUint32(dst, sc.excRows[i])
		dst = binary.LittleEndian.AppendUint16(dst, sc.excCodes[i])
	}
	return dst, uint32(excCount), true
}
