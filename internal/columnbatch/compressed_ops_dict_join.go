package columnbatch

import (
	"encoding/binary"
	"math/bits"
)

// JoinMode identifies the join semantics of JoinEncodedDictStripes.
type JoinMode uint8

const (
	JoinInner JoinMode = iota
	JoinSemi
	JoinAnti
)

// JoinPair holds a matching (BuildRow, ProbeRow) pair (BuildRow is 0 for Semi/Anti).
type JoinPair struct {
	BuildRow uint32
	ProbeRow uint32
}

// buildDictJoinCSR constructs a CSR posting list of non-null build row indices
// keyed by dictionary code inside sc.{joinCounts,joinOffsets,joinCursor,joinRows}.
func (bci *stripeColInfo) buildDictJoinCSR(bv *dictLikeView, sc *CompressedOpScratch) error {
	bCount := bv.dictCount
	sc.joinCounts = growScratch(sc.joinCounts, bCount)
	clear(sc.joinCounts)
	sc.joinOffsets = growScratch(sc.joinOffsets, bCount+1)
	sc.joinCursor = growScratch(sc.joinCursor, bCount)

	var bCodes []uint32
	switch bv.enc {
	case EncConst:
		sc.joinCounts[0] = uint32(bci.nonNullInRange(0, bci.rows))
	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < bv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(bv.rleData[off : off+2]))
			bc := uint32(binary.LittleEndian.Uint16(bv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > bci.rows || bc >= uint32(bCount) {
				return ErrCorruptStream
			}
			sc.joinCounts[bc] += uint32(bci.nonNullInRange(row, row+runLen))
			row += runLen
		}
		if row != bci.rows {
			return ErrCorruptStream
		}
	default: // EncDict
		bBW, bPacked := bv.dictPacked()
		bCodes = sc.ensureU32(bci.rows)
		unpackUint32(bCodes, bPacked, bBW)
		if !bci.hasNulls {
			for br := 0; br < bci.rows; br++ {
				bc := bCodes[br]
				if bc >= uint32(bCount) {
					return ErrCorruptStream
				}
				sc.joinCounts[bc]++
			}
		} else {
			pos := 0
			for pos < bci.rows {
				w := pos >> 6
				take := min(bci.rows-pos, 64)
				valid := ^binary.LittleEndian.Uint64(bci.nullData[w*8 : w*8+8])
				if take < 64 {
					valid &= (uint64(1) << uint(take)) - 1
				}
				for valid != 0 {
					bit := bits.TrailingZeros64(valid)
					bc := bCodes[pos+bit]
					if bc >= uint32(bCount) {
						return ErrCorruptStream
					}
					sc.joinCounts[bc]++
					valid &= valid - 1
				}
				pos += take
			}
		}
	}

	var sum uint32
	for d := 0; d < bCount; d++ {
		sc.joinOffsets[d] = sum
		sc.joinCursor[d] = sum
		sum += sc.joinCounts[d]
	}
	sc.joinOffsets[bCount] = sum
	sc.joinRows = growScratch(sc.joinRows, int(sum))

	switch bv.enc {
	case EncConst:
		sc.joinRows = bci.emitAllNonNull(sc.joinRows[:0])
		sc.joinCursor[0] = uint32(len(sc.joinRows))
	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < bv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(bv.rleData[off : off+2]))
			bc := uint32(binary.LittleEndian.Uint16(bv.rleData[off+2 : off+4]))
			off += 4
			pos := sc.joinCursor[bc]
			end := row + runLen
			if !bci.hasNulls {
				for br := row; br < end; br++ {
					sc.joinRows[pos] = uint32(br)
					pos++
				}
			} else {
				for br := row; br < end; br++ {
					if !bci.isNull(br) {
						sc.joinRows[pos] = uint32(br)
						pos++
					}
				}
			}
			sc.joinCursor[bc] = pos
			row = end
		}
	default: // EncDict
		if !bci.hasNulls {
			for br := 0; br < bci.rows; br++ {
				bc := bCodes[br]
				pos := sc.joinCursor[bc]
				sc.joinRows[pos] = uint32(br)
				sc.joinCursor[bc] = pos + 1
			}
		} else {
			pos := 0
			for pos < bci.rows {
				w := pos >> 6
				take := min(bci.rows-pos, 64)
				valid := ^binary.LittleEndian.Uint64(bci.nullData[w*8 : w*8+8])
				if take < 64 {
					valid &= (uint64(1) << uint(take)) - 1
				}
				for valid != 0 {
					bit := bits.TrailingZeros64(valid)
					br := pos + bit
					bc := bCodes[br]
					cur := sc.joinCursor[bc]
					sc.joinRows[cur] = uint32(br)
					sc.joinCursor[bc] = cur + 1
					valid &= valid - 1
				}
				pos += take
			}
		}
	}
	return nil
}

func (pci *stripeColInfo) emitSemiAntiPairsRange(start, end int, dst []JoinPair) []JoinPair {
	if start >= end || pci.allNull {
		return dst
	}
	if !pci.hasNulls {
		n := end - start
		pos := len(dst)
		need := pos + n
		if cap(dst) < need {
			grown := make([]JoinPair, need)
			copy(grown, dst)
			dst = grown
		} else {
			dst = dst[:need]
		}
		d := dst[pos:need]
		base := uint32(start)
		i := 0
		for ; i+4 <= n; i += 4 {
			w := d[i : i+4 : i+4]
			b := base + uint32(i)
			w[0] = JoinPair{ProbeRow: b}
			w[1] = JoinPair{ProbeRow: b + 1}
			w[2] = JoinPair{ProbeRow: b + 2}
			w[3] = JoinPair{ProbeRow: b + 3}
		}
		for ; i < n; i++ {
			d[i] = JoinPair{ProbeRow: base + uint32(i)}
		}
		return dst
	}
	pos := start
	for pos < end {
		w := pos >> 6
		lo := uint(pos & 63)
		take := min(end-pos, 64-int(lo))
		valid := ^(binary.LittleEndian.Uint64(pci.nullData[w*8:w*8+8]) >> lo)
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		base := uint32(pos)
		for valid != 0 {
			bit := bits.TrailingZeros64(valid)
			dst = append(dst, JoinPair{ProbeRow: base + uint32(bit)})
			valid &= valid - 1
		}
		pos += take
	}
	return dst
}

// joinSemiAntiDictBW8 probes 8-bit packed dictionary codes directly against
// probeMatched without unpacking codes or issuing per-row null reads.
func (pci *stripeColInfo) joinSemiAntiDictBW8(
	packed []byte,
	dictCount int,
	probeMatched []uint64,
	wantMatch bool,
	dst []JoinPair,
) ([]JoinPair, error) {
	rows := pci.rows
	dc := uint32(dictCount)
	// Fast direct-write path when dst has room for the whole stripe (common warm case).
	if !pci.hasNulls {
		if cap(dst)-len(dst) >= rows {
			out := len(dst)
			buf := dst[:cap(dst)]
			for pr := 0; pr < rows; pr++ {
				pc := uint32(packed[pr])
				if pc >= dc {
					return buf[:out], ErrCorruptStream
				}
				matched := (probeMatched[pc>>6]>>(pc&63))&1 != 0
				if matched == wantMatch {
					buf[out] = JoinPair{ProbeRow: uint32(pr)}
					out++
				}
			}
			return buf[:out], nil
		}
		for pr := 0; pr < rows; pr++ {
			pc := uint32(packed[pr])
			if pc >= dc {
				return dst, ErrCorruptStream
			}
			matched := (probeMatched[pc>>6]>>(pc&63))&1 != 0
			if matched == wantMatch {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
		}
		return dst, nil
	}
	pos := 0
	for pos < rows {
		w := pos >> 6
		take := min(rows-pos, 64)
		valid := ^binary.LittleEndian.Uint64(pci.nullData[w*8 : w*8+8])
		if take < 64 {
			valid &= (uint64(1) << uint(take)) - 1
		}
		for valid != 0 {
			bit := bits.TrailingZeros64(valid)
			pr := pos + bit
			pc := uint32(packed[pr])
			if pc >= dc {
				return dst, ErrCorruptStream
			}
			matched := (probeMatched[pc>>6]>>(pc&63))&1 != 0
			if matched == wantMatch {
				dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
			}
			valid &= valid - 1
		}
		pos += take
	}
	return dst, nil
}

// JoinEncodedDictStripes executes Inner, Semi, or Anti equi-JOIN directly on
// EncDict integer codes, EncRLE runs (O(runs)), or EncConst stripes (O(1)) —
// zero string decoding and zero row-level hashing.
// NULL rows never match in Inner/Semi and are excluded from Anti.
func JoinEncodedDictStripes(
	buildStripe []byte, buildCol int,
	probeStripe []byte, probeCol int,
	mode JoinMode,
	codeMap *EncodedDictCodeMap,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	dst = dst[:0]
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	if codeMap == nil {
		ok, err := BuildEncodedDictCodeMap(buildStripe, buildCol, probeStripe, probeCol, &sc.codeMap, sc)
		if err != nil || !ok {
			return dst, ok, err
		}
		codeMap = &sc.codeMap
	}

	bci, err := locateStripeCol(buildStripe, buildCol)
	if err != nil {
		return dst, false, err
	}
	pci, err := locateStripeCol(probeStripe, probeCol)
	if err != nil {
		return dst, false, err
	}
	if bci.colType != pci.colType {
		return dst, false, nil
	}
	if pci.rows == 0 || pci.allNull {
		return dst, true, nil
	}

	pv, pOffs, okP, err := pci.parseDictLikeMeta(sc.dictOffsB)
	sc.dictOffsB = pOffs
	if err != nil || !okP {
		return dst, okP, err
	}
	if pv.dictCount != codeMap.ProbeCount {
		return dst, false, ErrInvalidBatch
	}

	if mode == JoinSemi || mode == JoinAnti {
		wantMatch := mode == JoinSemi
		if wantMatch && codeMap.MatchedCount == 0 {
			return dst, true, nil
		}
		if !wantMatch && codeMap.MatchedCount == pv.dictCount {
			return dst, true, nil
		}
		switch pv.enc {
		case EncConst:
			matched := (codeMap.ProbeMatched[0] & 1) != 0
			if matched == wantMatch {
				dst = pci.emitSemiAntiPairsRange(0, pci.rows, dst)
			}
			return dst, true, nil
		case EncRLE:
			row := 0
			off := 0
			for r := 0; r < pv.rleRuns; r++ {
				runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
				pc := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
				off += 4
				if runLen == 0 || row+runLen > pci.rows || pc >= uint32(pv.dictCount) {
					return dst, false, ErrCorruptStream
				}
				matched := (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0
				if matched == wantMatch {
					dst = pci.emitSemiAntiPairsRange(row, row+runLen, dst)
				}
				row += runLen
			}
			if row != pci.rows {
				return dst, false, ErrCorruptStream
			}
			return dst, true, nil
		default: // EncDict
			pBW, pPacked := pv.dictPacked()
			if pBW == 8 {
				dst, err = pci.joinSemiAntiDictBW8(pPacked, pv.dictCount, codeMap.ProbeMatched, wantMatch, dst)
				return dst, true, err
			}
			pCodes := sc.ensureU32b(pci.rows)
			unpackUint32(pCodes, pPacked, pBW)
			if !pci.hasNulls {
				dc := uint32(pv.dictCount)
				for pr := 0; pr < pci.rows; pr++ {
					pc := pCodes[pr]
					if pc >= dc {
						return dst, false, ErrCorruptStream
					}
					matched := (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0
					if matched == wantMatch {
						dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
					}
				}
				return dst, true, nil
			}
			pos := 0
			dc := uint32(pv.dictCount)
			for pos < pci.rows {
				w := pos >> 6
				take := min(pci.rows-pos, 64)
				valid := ^binary.LittleEndian.Uint64(pci.nullData[w*8 : w*8+8])
				if take < 64 {
					valid &= (uint64(1) << uint(take)) - 1
				}
				for valid != 0 {
					bit := bits.TrailingZeros64(valid)
					pr := pos + bit
					pc := pCodes[pr]
					if pc >= dc {
						return dst, false, ErrCorruptStream
					}
					matched := (codeMap.ProbeMatched[pc>>6]>>(pc&63))&1 != 0
					if matched == wantMatch {
						dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
					}
					valid &= valid - 1
				}
				pos += take
			}
			return dst, true, nil
		}
	}

	if mode != JoinInner {
		return dst, false, ErrInvalidBatch
	}
	if bci.rows == 0 || bci.allNull || codeMap.MatchedCount == 0 {
		return dst, true, nil
	}
	bv, bOffs, okB, err := bci.parseDictLikeMeta(sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return dst, okB, err
	}
	if bv.dictCount != codeMap.BuildCount {
		return dst, false, ErrInvalidBatch
	}

	if err := bci.buildDictJoinCSR(&bv, sc); err != nil {
		return dst, false, err
	}

	// Probe directly by integer code mapping (O(1) Const, O(runs) RLE, packed Dict).
	switch pv.enc {
	case EncConst:
		bc := codeMap.ProbeToBuild[0]
		if bc < 0 {
			return dst, true, nil
		}
		start := sc.joinOffsets[bc]
		end := sc.joinOffsets[bc+1]
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil

	case EncRLE:
		row := 0
		off := 0
		for r := 0; r < pv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
			pc := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > pci.rows || pc >= uint32(pv.dictCount) {
				return dst, false, ErrCorruptStream
			}
			bc := codeMap.ProbeToBuild[pc]
			if bc >= 0 {
				start := sc.joinOffsets[bc]
				end := sc.joinOffsets[bc+1]
				rEnd := row + runLen
				for pr := row; pr < rEnd; pr++ {
					if pci.isNull(pr) {
						continue
					}
					for k := start; k < end; k++ {
						dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
					}
				}
			}
			row += runLen
		}
		if row != pci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	default: // EncDict
		pBW, pPacked := pv.dictPacked()
		pCodes := sc.ensureU32b(pci.rows)
		unpackUint32(pCodes, pPacked, pBW)
		for pr := 0; pr < pci.rows; pr++ {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pv.dictCount) {
				return dst, false, ErrCorruptStream
			}
			bc := codeMap.ProbeToBuild[pc]
			if bc < 0 {
				continue
			}
			start := sc.joinOffsets[bc]
			end := sc.joinOffsets[bc+1]
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: uint32(pr)})
			}
		}
		return dst, true, nil
	}
}

// ProbeEncodedDictSelected probes ONLY the strictly ascending rows in sel from
// an EncDict, EncRLE, or EncConst fact stripe against the prebuilt codeMap,
// emitting matching (BuildRow, ProbeRow) pairs in strictly ascending ProbeRow order.
// For EncRLE, runs are intersected directly with sel via two-pointer scan in
// O(runs + |sel|) time with zero full-block expansion.
func ProbeEncodedDictSelected(
	dimStripe []byte,
	dimCol int,
	factStripe []byte,
	factCol int,
	sel []uint32,
	codeMap *EncodedDictCodeMap,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	dst = dst[:0]
	if len(sel) == 0 {
		return dst, true, nil
	}
	if codeMap == nil || len(codeMap.ProbeToBuild) == 0 {
		return dst, false, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	bci, err := locateStripeCol(dimStripe, dimCol)
	if err != nil {
		return dst, false, err
	}
	pci, err := locateStripeCol(factStripe, factCol)
	if err != nil {
		return dst, false, err
	}
	if bci.colType != pci.colType || bci.rows == 0 || pci.rows == 0 || bci.allNull || pci.allNull {
		return dst, true, nil
	}
	bv, bOffs, bOK, err := bci.parseDictLikeMeta(sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil {
		return dst, false, err
	}
	pv, pOffs, pOK, err := pci.parseDictLikeMeta(sc.dictOffsB)
	sc.dictOffsB = pOffs
	if err != nil {
		return dst, false, err
	}
	if !bOK || !pOK || bv.dictCount != codeMap.BuildCount || pv.dictCount != codeMap.ProbeCount {
		return dst, false, nil
	}
	if len(codeMap.ProbeToBuild) < pv.dictCount {
		return dst, false, nil
	}

	if err := bci.buildDictJoinCSR(&bv, sc); err != nil {
		return dst, false, err
	}

	// Probe ONLY sel rows in strictly ascending ProbeRow order.
	switch pci.enc {
	case EncConst:
		bc := codeMap.ProbeToBuild[0]
		if bc < 0 {
			return dst, true, nil
		}
		start := sc.joinOffsets[bc]
		end := sc.joinOffsets[bc+1]
		for _, prU32 := range sel {
			pr := int(prU32)
			if pr >= pci.rows {
				return dst, false, ErrBoundsExceeded
			}
			if pci.isNull(pr) {
				continue
			}
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: prU32})
			}
		}
		return dst, true, nil

	case EncRLE:
		row := 0
		off := 0
		si := 0
		selLen := len(sel)
		for r := 0; r < pv.rleRuns && si < selLen; r++ {
			runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > pci.rows || code >= uint32(pv.dictCount) {
				return dst, false, ErrCorruptStream
			}
			runEnd := row + runLen
			bc := codeMap.ProbeToBuild[code]
			if bc < 0 {
				for si < selLen && int(sel[si]) < runEnd {
					si++
				}
				row = runEnd
				continue
			}
			start := sc.joinOffsets[bc]
			end := sc.joinOffsets[bc+1]
			for si < selLen && int(sel[si]) < runEnd {
				prU32 := sel[si]
				if !pci.isNull(int(prU32)) {
					for k := start; k < end; k++ {
						dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: prU32})
					}
				}
				si++
			}
			row = runEnd
		}
		return dst, true, nil

	default: // EncDict
		pBW, pPacked := pv.dictPacked()
		if len(sel)*4 <= pci.rows {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if pci.isNull(pr) {
					continue
				}
				pc := uint32(unpackBitWidthAt(pPacked, pr, pBW))
				if pc >= uint32(pv.dictCount) {
					return dst, false, ErrCorruptStream
				}
				bc := codeMap.ProbeToBuild[pc]
				if bc < 0 {
					continue
				}
				start := sc.joinOffsets[bc]
				end := sc.joinOffsets[bc+1]
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: prU32})
				}
			}
			return dst, true, nil
		}
		pCodes := sc.ensureU32b(pci.rows)
		unpackUint32(pCodes, pPacked, pBW)
		for _, prU32 := range sel {
			pr := int(prU32)
			if pr >= pci.rows {
				return dst, false, ErrBoundsExceeded
			}
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(pv.dictCount) {
				return dst, false, ErrCorruptStream
			}
			bc := codeMap.ProbeToBuild[pc]
			if bc < 0 {
				continue
			}
			start := sc.joinOffsets[bc]
			end := sc.joinOffsets[bc+1]
			for k := start; k < end; k++ {
				dst = append(dst, JoinPair{BuildRow: sc.joinRows[k], ProbeRow: prU32})
			}
		}
		return dst, true, nil
	}
}
