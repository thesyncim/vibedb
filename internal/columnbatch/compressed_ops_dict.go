package columnbatch

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// parseRLEBytesMeta validates a TypeBytes EncRLE payload and populates offsetsBuf.
// Returns (dictCount, lengths, arena, offsets, runs, runData, err).
func parseRLEBytesMeta(data []byte, rows int, offsetsBuf []uint32) (dictCount int, lengths, arena []byte, offsets []uint32, runs int, runData []byte, err error) {
	if rows <= 0 || len(data) < 8 {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
	dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
	if dictCountU32 == 0 || dictCountU32 > uint32(rows) || dictCountU32 > maxDictEntries || uint64(dictArenaLenU32) > stripeMaxArenaSize {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	dictCount = int(dictCountU32)
	dictArenaLen := int(dictArenaLenU32)
	lensBytes := uint64(dictCount) * 4
	headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 4
	if headerAndArena > uint64(len(data)) {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	lengths = data[8 : 8+int(lensBytes)]
	arenaStart := 8 + int(lensBytes)
	arena = data[arenaStart : arenaStart+dictArenaLen]
	offsetsBuf = growScratch(offsetsBuf, dictCount)
	arenaOff := 0
	for d := 0; d < dictCount; d++ {
		lU32 := binary.LittleEndian.Uint32(lengths[d*4 : d*4+4])
		if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
			return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
		}
		offsetsBuf[d] = uint32(arenaOff)
		arenaOff += int(lU32)
	}
	if arenaOff != dictArenaLen {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	rPos := arenaStart + dictArenaLen
	runsU32 := binary.LittleEndian.Uint32(data[rPos : rPos+4])
	rPos += 4
	if runsU32 == 0 || runsU32 > uint32(rows) || uint64(len(data)-rPos) != uint64(runsU32)*4 {
		return 0, nil, nil, offsetsBuf, 0, nil, ErrCorruptStream
	}
	return dictCount, lengths, arena, offsetsBuf, int(runsU32), data[rPos:], nil
}

func rleBytesEntryAt(lengths, arena []byte, offsets []uint32, d int) []byte {
	off := int(offsets[d])
	l := int(binary.LittleEndian.Uint32(lengths[d*4 : d*4+4]))
	return arena[off : off+l]
}

// dictLikeView unifies EncDict, EncRLE, and EncConst for zero-decompress equi-joins.
type dictLikeView struct {
	enc        Encoding
	colType    ColType
	dictCount  int
	bytesView  dictBytesView
	i64View    dictInt64View
	rleLens    []byte
	rleArena   []byte
	rleOffsets []uint32
	rleRuns    int
	rleData    []byte
	constBytes []byte
	constI64   int64
}

func parseDictLikeMeta(ci *stripeColInfo, offsBuf []uint32) (dictLikeView, []uint32, bool, error) {
	var dv dictLikeView
	dv.enc = ci.enc
	dv.colType = ci.colType
	switch ci.enc {
	case EncDict:
		switch ci.colType {
		case TypeBytes:
			v, newOffs, err := parseDictBytesMeta(ci.data, ci.rows, offsBuf)
			if err != nil {
				return dv, newOffs, false, err
			}
			dv.bytesView = v
			dv.dictCount = v.dictCount
			return dv, newOffs, true, nil
		case TypeInt64, TypeDecimal:
			v, err := parseDictInt64Meta(ci.data, ci.rows)
			if err != nil {
				return dv, offsBuf, false, err
			}
			dv.i64View = v
			dv.dictCount = v.dictCount
			return dv, offsBuf, true, nil
		}
	case EncRLE:
		if ci.colType == TypeBytes {
			dc, lens, arena, newOffs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, offsBuf)
			if err != nil {
				return dv, newOffs, false, err
			}
			dv.dictCount = dc
			dv.rleLens = lens
			dv.rleArena = arena
			dv.rleOffsets = newOffs
			dv.rleRuns = runs
			dv.rleData = rData
			return dv, newOffs, true, nil
		}
	case EncConst:
		switch ci.colType {
		case TypeBytes:
			if len(ci.data) < 4 {
				return dv, offsBuf, false, ErrCorruptStream
			}
			l := binary.LittleEndian.Uint32(ci.data[0:4])
			if uint64(l) != uint64(len(ci.data)-4) {
				return dv, offsBuf, false, ErrCorruptStream
			}
			dv.constBytes = ci.data[4:]
			dv.dictCount = 1
			return dv, offsBuf, true, nil
		case TypeInt64, TypeDecimal:
			if len(ci.data) != 8 {
				return dv, offsBuf, false, ErrCorruptStream
			}
			dv.constI64 = int64(binary.LittleEndian.Uint64(ci.data))
			dv.dictCount = 1
			return dv, offsBuf, true, nil
		}
	}
	return dv, offsBuf, false, nil
}

func (dv *dictLikeView) dictPacked() (int, []byte) {
	if dv.colType == TypeBytes {
		return dv.bytesView.bw, dv.bytesView.packed
	}
	return dv.i64View.bw, dv.i64View.packed
}

func (dv *dictLikeView) hashAt(d int) uint64 {
	if dv.colType == TypeBytes {
		switch dv.enc {
		case EncDict:
			return dv.bytesView.hashAt(d)
		case EncRLE:
			return CanonicalHash64(rleBytesEntryAt(dv.rleLens, dv.rleArena, dv.rleOffsets, d))
		default:
			return CanonicalHash64(dv.constBytes)
		}
	}
	if dv.enc == EncDict {
		return dv.i64View.hashAt(d)
	}
	return CanonicalHash64Int64(dv.constI64)
}

func (dv *dictLikeView) bytesAt(d int) []byte {
	switch dv.enc {
	case EncDict:
		return dv.bytesView.entryAt(d)
	case EncRLE:
		return rleBytesEntryAt(dv.rleLens, dv.rleArena, dv.rleOffsets, d)
	default:
		return dv.constBytes
	}
}

func (dv *dictLikeView) int64At(d int) int64 {
	if dv.enc == EncDict {
		return dv.i64View.valueAt(d)
	}
	return dv.constI64
}

// EncodedDictCodeMap stores the exact dictionary-to-dictionary code mapping
// between two EncDict/EncRLE/EncConst columns computed solely via CanonicalHash64
// anchors with exact value verification on hash match (zero false positives).
type EncodedDictCodeMap struct {
	ProbeToBuild []int32  // len = ProbeCount; matching build code or -1
	ProbeMatched []uint64 // bitset len = NullWords(ProbeCount)
	BuildCount   int
	ProbeCount   int
	MatchedCount int
}

// BuildEncodedDictCodeMap matches |D_build| vs |D_probe| via CanonicalHash64
// values and verifies exact equality on hash match across all combinations of
// EncDict, EncRLE, and EncConst.
func BuildEncodedDictCodeMap(
	buildStripe []byte, buildCol int,
	probeStripe []byte, probeCol int,
	dst *EncodedDictCodeMap,
	sc *CompressedOpScratch,
) (bool, error) {
	if dst == nil {
		return false, ErrInvalidBatch
	}
	bci, err := locateStripeCol(buildStripe, buildCol)
	if err != nil {
		return false, err
	}
	pci, err := locateStripeCol(probeStripe, probeCol)
	if err != nil {
		return false, err
	}
	if bci.colType != pci.colType {
		return false, nil
	}
	if bci.rows == 0 || pci.rows == 0 || bci.allNull || pci.allNull {
		dst.BuildCount = 0
		dst.ProbeCount = 0
		dst.MatchedCount = 0
		dst.ProbeToBuild = dst.ProbeToBuild[:0]
		dst.ProbeMatched = dst.ProbeMatched[:0]
		return true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}

	bv, bOffs, okB, err := parseDictLikeMeta(&bci, sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return okB, err
	}
	pv, pOffs, okP, err := parseDictLikeMeta(&pci, sc.dictOffsB)
	sc.dictOffsB = pOffs
	if err != nil || !okP {
		return okP, err
	}

	tab := sc.ensureHashTab(bv.dictCount * 2)
	mask := uint64(len(tab) - 1)
	for d := 0; d < bv.dictCount; d++ {
		pos := bv.hashAt(d) & mask
		for tab[pos] != 0 {
			pos = (pos + 1) & mask
		}
		tab[pos] = uint64(d + 1)
	}
	dst.reset(bv.dictCount, pv.dictCount)
	matched := 0
	if bv.colType == TypeBytes {
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pBytes := pv.bytesAt(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bytes.Equal(bv.bytesAt(bd), pBytes) {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
	} else {
		for p := 0; p < pv.dictCount; p++ {
			ph := pv.hashAt(p)
			pvVal := pv.int64At(p)
			pos := ph & mask
			for {
				slot := tab[pos]
				if slot == 0 {
					break
				}
				bd := int(slot - 1)
				if bv.hashAt(bd) == ph && bv.int64At(bd) == pvVal {
					dst.ProbeToBuild[p] = int32(bd)
					dst.ProbeMatched[p>>6] |= uint64(1) << (uint(p) & 63)
					matched++
					break
				}
				pos = (pos + 1) & mask
			}
		}
	}
	dst.MatchedCount = matched
	return true, nil
}

func (m *EncodedDictCodeMap) reset(buildCount, probeCount int) {
	m.BuildCount = buildCount
	m.ProbeCount = probeCount
	m.MatchedCount = 0
	m.ProbeToBuild = growScratch(m.ProbeToBuild, probeCount)
	for i := range m.ProbeToBuild {
		m.ProbeToBuild[i] = -1
	}
	nw := NullWords(probeCount)
	m.ProbeMatched = growScratch(m.ProbeMatched, nw)
	clear(m.ProbeMatched)
}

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
func buildDictJoinCSR(bci *stripeColInfo, bv *dictLikeView, sc *CompressedOpScratch) error {
	bCount := bv.dictCount
	sc.joinCounts = growScratch(sc.joinCounts, bCount)
	clear(sc.joinCounts)
	sc.joinOffsets = growScratch(sc.joinOffsets, bCount+1)
	sc.joinCursor = growScratch(sc.joinCursor, bCount)

	var bCodes []uint32
	switch bv.enc {
	case EncConst:
		sc.joinCounts[0] = uint32(nonNullInRange(bci, 0, bci.rows))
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
			sc.joinCounts[bc] += uint32(nonNullInRange(bci, row, row+runLen))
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
		sc.joinRows = emitAllNonNull(bci, sc.joinRows[:0])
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

func emitSemiAntiPairsRange(pci *stripeColInfo, start, end int, dst []JoinPair) []JoinPair {
	if start >= end || pci.allNull {
		return dst
	}
	if !pci.hasNulls {
		for pr := start; pr < end; pr++ {
			dst = append(dst, JoinPair{ProbeRow: uint32(pr)})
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
func joinSemiAntiDictBW8(
	pci *stripeColInfo,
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

	pv, pOffs, okP, err := parseDictLikeMeta(&pci, sc.dictOffsB)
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
				dst = emitSemiAntiPairsRange(&pci, 0, pci.rows, dst)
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
					dst = emitSemiAntiPairsRange(&pci, row, row+runLen, dst)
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
				dst, err = joinSemiAntiDictBW8(&pci, pPacked, pv.dictCount, codeMap.ProbeMatched, wantMatch, dst)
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
	bv, bOffs, okB, err := parseDictLikeMeta(&bci, sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return dst, okB, err
	}
	if bv.dictCount != codeMap.BuildCount {
		return dst, false, ErrInvalidBatch
	}

	if err := buildDictJoinCSR(&bci, &bv, sc); err != nil {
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
	bv, bOffs, bOK, err := parseDictLikeMeta(&bci, sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil {
		return dst, false, err
	}
	pv, pOffs, pOK, err := parseDictLikeMeta(&pci, sc.dictOffsB)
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

	if err := buildDictJoinCSR(&bci, &bv, sc); err != nil {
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

// JoinSmallDimBytesToEncodedFact probes a small dimension key list (bytes)
// against an EncDict, EncRLE, or EncConst fact stripe with ONE header+CRC32C
// validation. When hasSel is true, only rows in sel (strictly ascending) are
// probed; for EncRLE, runs are intersected directly with sel in O(runs + |sel|).
// Emits (BuildRow, ProbeRow) pairs in strictly ascending ProbeRow order.
func JoinSmallDimBytesToEncodedFact(
	factStripe []byte,
	factCol int,
	dimKeys [][]byte,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	return joinSmallDimToEncodedFact(factStripe, factCol, TypeBytes, dimKeys, nil, dimBuildRows, sel, hasSel, dst, sc)
}

// JoinSmallDimInt64ToEncodedFact is the int64/decimal counterpart to JoinSmallDimBytesToEncodedFact.
func JoinSmallDimInt64ToEncodedFact(
	factStripe []byte,
	factCol int,
	dimKeys []int64,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	return joinSmallDimToEncodedFact(factStripe, factCol, TypeInt64, nil, dimKeys, dimBuildRows, sel, hasSel, dst, sc)
}

func joinSmallDimToEncodedFact(
	factStripe []byte,
	factCol int,
	wantType ColType,
	dimBytes [][]byte,
	dimI64 []int64,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	dst = dst[:0]
	nDim := len(dimBuildRows)
	if nDim == 0 || (hasSel && len(sel) == 0) {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	pci, err := locateStripeCol(factStripe, factCol)
	if err != nil {
		return dst, false, err
	}
	if wantType == TypeBytes {
		if pci.colType != TypeBytes {
			return dst, false, nil
		}
	} else {
		if pci.colType != TypeInt64 && pci.colType != TypeDecimal {
			return dst, false, nil
		}
	}
	if pci.rows == 0 || pci.allNull || pci.enc == EncAllNull {
		return dst, true, nil
	}
	pv, pOffs, pOK, err := parseDictLikeMeta(&pci, sc.dictOffs)
	sc.dictOffs = pOffs
	if err != nil {
		return dst, false, err
	}
	if !pOK {
		return dst, false, nil
	}
	dc := pv.dictCount
	sc.joinDimOff = growScratch(sc.joinDimOff, dc)
	sc.joinDimCnt = growScratch(sc.joinDimCnt, dc)
	clear(sc.joinDimCnt)
	sc.joinDimIdx = sc.joinDimIdx[:0]
	// Map each fact dictionary entry to matching dim build rows (handles duplicates too).
	anyMatch := false
	for d := 0; d < dc; d++ {
		sc.joinDimOff[d] = uint32(len(sc.joinDimIdx))
		var cnt uint32
		if wantType == TypeBytes {
			entry := pv.bytesAt(d)
			for i := 0; i < nDim; i++ {
				if bytes.Equal(entry, dimBytes[i]) {
					sc.joinDimIdx = append(sc.joinDimIdx, dimBuildRows[i])
					cnt++
				}
			}
		} else {
			entry := pv.int64At(d)
			for i := 0; i < nDim; i++ {
				if entry == dimI64[i] {
					sc.joinDimIdx = append(sc.joinDimIdx, dimBuildRows[i])
					cnt++
				}
			}
		}
		sc.joinDimCnt[d] = cnt
		if cnt > 0 {
			anyMatch = true
		}
	}
	if !anyMatch {
		return dst, true, nil
	}

	dimOff := sc.joinDimOff
	dimCnt := sc.joinDimCnt
	dimIdx := sc.joinDimIdx

	switch pci.enc {
	case EncConst:
		cnt := dimCnt[0]
		if cnt == 0 {
			return dst, true, nil
		}
		start := dimOff[0]
		end := start + cnt
		if hasSel {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if pci.isNull(pr) {
					continue
				}
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: prU32})
				}
			}
		} else {
			for pr := 0; pr < pci.rows; pr++ {
				if pci.isNull(pr) {
					continue
				}
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: uint32(pr)})
				}
			}
		}
		return dst, true, nil

	case EncRLE:
		row := 0
		off := 0
		si := 0
		selLen := len(sel)
		for r := 0; r < pv.rleRuns; r++ {
			runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > pci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			runEnd := row + runLen
			cnt := dimCnt[code]
			if hasSel {
				if si >= selLen {
					break
				}
				if cnt == 0 {
					for si < selLen && int(sel[si]) < runEnd {
						si++
					}
					row = runEnd
					continue
				}
				start := dimOff[code]
				end := start + cnt
				for si < selLen && int(sel[si]) < runEnd {
					prU32 := sel[si]
					if !pci.isNull(int(prU32)) {
						for k := start; k < end; k++ {
							dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: prU32})
						}
					}
					si++
				}
			} else if cnt > 0 {
				start := dimOff[code]
				end := start + cnt
				for pr := row; pr < runEnd; pr++ {
					if pci.isNull(pr) {
						continue
					}
					for k := start; k < end; k++ {
						dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: uint32(pr)})
					}
				}
			}
			row = runEnd
		}
		return dst, true, nil

	default: // EncDict
		pBW, pPacked := pv.dictPacked()
		if hasSel && len(sel)*4 <= pci.rows {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if pci.isNull(pr) {
					continue
				}
				pc := uint32(unpackBitWidthAt(pPacked, pr, pBW))
				if pc >= uint32(dc) {
					return dst, false, ErrCorruptStream
				}
				cnt := dimCnt[pc]
				if cnt == 0 {
					continue
				}
				start := dimOff[pc]
				end := start + cnt
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: prU32})
				}
			}
			return dst, true, nil
		}
		pCodes := sc.ensureU32(pci.rows)
		unpackUint32(pCodes, pPacked, pBW)
		if hasSel {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if pci.isNull(pr) {
					continue
				}
				pc := pCodes[pr]
				if pc >= uint32(dc) {
					return dst, false, ErrCorruptStream
				}
				cnt := dimCnt[pc]
				if cnt == 0 {
					continue
				}
				start := dimOff[pc]
				end := start + cnt
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: prU32})
				}
			}
		} else {
			for pr := 0; pr < pci.rows; pr++ {
				if pci.isNull(pr) {
					continue
				}
				pc := pCodes[pr]
				if pc >= uint32(dc) {
					return dst, false, ErrCorruptStream
				}
				cnt := dimCnt[pc]
				if cnt == 0 {
					continue
				}
				start := dimOff[pc]
				end := start + cnt
				for k := start; k < end; k++ {
					dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: uint32(pr)})
				}
			}
		}
		return dst, true, nil
	}
}

// FilterEncodedDictEq finds all non-null rows equal to needle in an EncDict,
// EncRLE, or EncConst TypeBytes column using O(1) Const, O(runs) RLE, or SWAR
// 64-bit word-parallel code filtering on EncDict.
func FilterEncodedDictEq(
	stripe []byte, colIdx int, needle []byte, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	return filterEncodedDictEqCol(ci, needle, dst, sc)
}

func filterEncodedDictEqCol(
	ci stripeColInfo, needle []byte, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	switch ci.enc {
	case EncConst, EncRLE, EncDict:
	default:
		return dst, false, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesEqSimple(&ci, ci.enc, ci.data, ci.rows, needle, dst, sc)
}

// FilterEncodedDictRange finds all non-null rows with lo <= val <= hi (respecting hasLo/hasHi)
// in an EncDict, EncRLE, or EncConst TypeBytes column.
func FilterEncodedDictRange(
	stripe []byte, colIdx int, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	return filterEncodedDictRangeCol(ci, lo, hi, hasLo, hasHi, dst, sc)
}

func filterEncodedDictRangeCol(
	ci stripeColInfo, lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if hasLo && hasHi && bytes.Compare(lo, hi) > 0 {
		return dst, true, nil
	}
	if !hasLo && !hasHi {
		return emitAllNonNull(&ci, dst), true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	switch ci.enc {
	case EncConst:
		if len(ci.data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(ci.data[0:4])
		if uint64(l) != uint64(len(ci.data)-4) {
			return dst, false, ErrCorruptStream
		}
		val := ci.data[4:]
		if (!hasLo || bytes.Compare(val, lo) >= 0) && (!hasHi || bytes.Compare(val, hi) <= 0) {
			return emitAllNonNull(&ci, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(dc)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < dc; d++ {
			e := rleBytesEntryAt(lens, arena, offs, d)
			if (!hasLo || bytes.Compare(e, lo) >= 0) && (!hasHi || bytes.Compare(e, hi) <= 0) {
				sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
			}
		}
		if matchCount == 0 {
			return dst, true, nil
		}
		if matchCount == dc {
			return emitAllNonNull(&ci, dst), true, nil
		}
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > ci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if (sc.matchBits[code>>6]>>(code&63))&1 != 0 {
				dst = emitNonNullRange(&ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != ci.rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(ci.data, ci.rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		codeLo := 0
		if hasLo {
			codeLo = v.lowerBound(lo)
		}
		codeHi := v.dictCount - 1
		if hasHi {
			codeHi = v.upperBound(hi) - 1
		}
		if codeLo > codeHi {
			return dst, true, nil
		}
		if codeLo == 0 && codeHi == v.dictCount-1 {
			return emitAllNonNull(&ci, dst), true, nil
		}
		loU := uint32(codeLo)
		hiU := uint32(codeHi)
		if swarDst, handled, err := swarFilterPacked(&ci, v.packed, ci.rows, v.bw, loU, hiU, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
		}
		codes := sc.ensureU32(ci.rows)
		unpackUint32(codes, v.packed, v.bw)
		dst, err = filterCodesRangeU32(&ci, codes, ci.rows, v.dictCount, loU, hiU, dst)
		return dst, true, err

	default:
		return dst, false, nil
	}
}

// FilterEncodedDictLike evaluates SQL LIKE directly on EncDict, EncRLE, or EncConst
// dictionary entries once per unique value. Fails safe (handled=false) on non-ASCII
// case-insensitive edge cases.
func FilterEncodedDictLike(
	stripe []byte, colIdx int, pattern string, caseInsensitive bool, dst []uint32, sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
	if caseInsensitive && !isASCIIString(pattern) {
		return dst, false, nil
	}
	ci, err := locateStripeCol(stripe, colIdx)
	if err != nil {
		return dst, false, err
	}
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	if ci.rows == 0 || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	switch ci.enc {
	case EncConst, EncRLE, EncDict:
	default:
		return dst, false, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesLikeRangeSimple(&ci, ci.enc, ci.data, ci.rows, pattern, caseInsensitive, 0, ci.rows, dst, sc)
}
