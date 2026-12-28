package columnbatch

import (
	"bytes"
	"encoding/binary"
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

func (ci *stripeColInfo) parseDictLikeMeta(offsBuf []uint32) (dictLikeView, []uint32, bool, error) {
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

	bv, bOffs, okB, err := bci.parseDictLikeMeta(sc.dictOffs)
	sc.dictOffs = bOffs
	if err != nil || !okB {
		return okB, err
	}
	pv, pOffs, okP, err := pci.parseDictLikeMeta(sc.dictOffsB)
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
	return ci.filterDictEq(needle, dst, sc)
}

func (ci *stripeColInfo) filterDictEq(
	needle []byte, dst []uint32, sc *CompressedOpScratch,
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
	return ci.matchBytesEqSimple(needle, dst, sc)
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
	return ci.filterDictRange(lo, hi, hasLo, hasHi, dst, sc)
}

func (ci *stripeColInfo) filterDictRange(
	lo, hi []byte, hasLo, hasHi bool, dst []uint32, sc *CompressedOpScratch,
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
		return ci.emitAllNonNull(dst), true, nil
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
			return ci.emitAllNonNull(dst), true, nil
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
			return ci.emitAllNonNull(dst), true, nil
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
				dst = ci.emitNonNullRange(row, row+runLen, dst)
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
			return ci.emitAllNonNull(dst), true, nil
		}
		loU := uint32(codeLo)
		hiU := uint32(codeHi)
		if swarDst, handled, err := ci.swarFilterPacked(v.packed, ci.rows, v.bw, loU, hiU, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
		}
		codes := sc.ensureU32(ci.rows)
		unpackUint32(codes, v.packed, v.bw)
		dst, err = ci.filterCodesRangeU32(codes, ci.rows, v.dictCount, loU, hiU, dst)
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
	return ci.matchBytesLikeRangeSimple(pattern, caseInsensitive, 0, ci.rows, dst, sc)
}
