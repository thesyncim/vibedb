package columnbatch

import (
	"bytes"
	"encoding/binary"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	fsstDFAMaxPatLen = 64
	fsstDFASpecial   = uint8(253) // fsstEscape (0xFF) byte marker
	fsstDFAInvalid   = uint8(254) // code >= symCount
	fsstDFAMatch     = uint8(255) // pattern matched within/at end of symbol
)

// ---------- Zero-decompress text equality & SQL LIKE / ILIKE ----------

// MatchEncodedTextEq matches exact equality on EncDict, EncConst, EncRLE,
// EncFSST, and EncTemplate TypeBytes columns without decompressing non-matching rows.
func MatchEncodedTextEq(
	stripe []byte,
	colIdx int,
	needle []byte,
	dst []uint32,
	sc *CompressedOpScratch,
) ([]uint32, bool, error) {
	dst = dst[:0]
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
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadEq(&ci, ci.enc, ci.data, ci.rows, needle, dst, sc)
}

func matchBytesEqSimple(ci *stripeColInfo, enc Encoding, data []byte, rows int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(data[0:4])
		if uint64(l) != uint64(len(data)-4) {
			return dst, false, ErrCorruptStream
		}
		if bytes.Equal(data[4:], needle) {
			return emitNonNullRange(ci, 0, rows, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		target := -1
		for d := 0; d < dc; d++ {
			if bytes.Equal(rleBytesEntryAt(lens, arena, offs, d), needle) {
				target = d
				break
			}
		}
		if target < 0 {
			return dst, true, nil
		}
		tU := uint32(target)
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			if code == tU {
				dst = emitNonNullRange(ci, row, row+runLen, dst)
			}
			row += runLen
		}
		if row != rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		idx := v.lowerBound(needle)
		if idx >= v.dictCount || !bytes.Equal(v.entryAt(idx), needle) {
			return dst, true, nil
		}
		target := uint32(idx)
		if swarDst, handled, err := swarFilterPacked(ci, v.packed, rows, v.bw, target, target, uint32(v.dictCount-1), dst); handled {
			return swarDst, true, err
		}
		codes := sc.ensureU32(rows)
		unpackUint32(codes, v.packed, v.bw)
		dst, err = filterCodesRangeU32(ci, codes, rows, v.dictCount, target, target, dst)
		return dst, true, err

	default:
		return dst, false, nil
	}
}

func matchBytesPayloadEq(ci *stripeColInfo, enc Encoding, data []byte, rows int, needle []byte, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch enc {
	case EncConst, EncRLE, EncDict:
		return matchBytesEqSimple(ci, enc, data, rows, needle, dst, sc)

	case EncFSST:
		v, err := parseFSSTMeta(data, rows)
		if err != nil {
			return dst, false, err
		}
		// Direct byte-cursor state machine over FSST code stream:
		// exits immediately on first mismatched symbol without decompressing rows!
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			codes := v.rowCodes(i)
			m := 0
			matched := true
			for p := 0; p < len(codes); p++ {
				c := codes[p]
				if c == fsstEscape {
					p++
					if p >= len(codes) {
						return dst, false, ErrCorruptStream
					}
					if m >= len(needle) || needle[m] != codes[p] {
						matched = false
						break
					}
					m++
					continue
				}
				if int(c) >= v.symCount {
					return dst, false, ErrCorruptStream
				}
				sb := v.symBytes(c)
				if m+len(sb) > len(needle) || !bytes.Equal(sb, needle[m:m+len(sb)]) {
					matched = false
					break
				}
				m += len(sb)
			}
			if matched && m == len(needle) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, true, nil

	case EncTemplate:
		var hasNulls bool
		var nulls []uint64
		if ci != nil && ci.hasNulls && !ci.allNull {
			hasNulls = true
			nw := NullWords(rows)
			sc.nullsU64 = growScratch(sc.nullsU64, nw)
			nulls = sc.nullsU64
			for w := 0; w < nw; w++ {
				nulls[w] = binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
		}
		v, err := parseTemplateMeta(data, rows, hasNulls, nulls)
		if err != nil {
			return dst, false, err
		}
		ids := sc.ensureU32(rows)
		unpackUint32(ids, v.idsPacked, v.idBW)

		// Template-level static framing pruning BEFORE touching any slot sub-stripes!
		var tplPossible [tplMaxTemplates]bool
		var slotVals [tplMaxTemplates][tplMaxSlots][]byte
		anyPossible := v.residualRows > 0
		for t := 0; t < v.numTemplates; t++ {
			td := &v.tpls[t]
			var tp tplPattern
			tp.numSlots = td.numSlots
			for p := 0; p <= td.numSlots; p++ {
				tp.parts[p] = td.parts[p]
			}
			if tp.match(needle, slotVals[t][:td.numSlots]) {
				tplPossible[t] = true
				anyPossible = true
			}
		}
		if !anyPossible {
			return dst, true, nil
		}

		// Build per-template row match vectors only for surviving templates.
		var tplMatched [tplMaxTemplates][]bool
		for t := 0; t < v.numTemplates; t++ {
			if !tplPossible[t] {
				continue
			}
			td := &v.tpls[t]
			matchVec := make([]bool, td.rows)
			for k := range matchVec {
				matchVec[k] = true
			}
			for s := 0; s < td.numSlots; s++ {
				sm := &td.slots[s]
				want := slotVals[t][s]
				if sm.kind == tplSlotInt64 {
					wantInt, ok := isCanonicalNonNegInt64(want)
					if !ok {
						clear(matchVec)
						break
					}
					sc.wideCol.Reset()
					sc.wideCol.Type = TypeInt64
					sc.wideCol.Rows = td.rows
					if err := decodeInt64Column(&sc.wideBatch, &sc.wideCol, sm.enc, td.rows, sm.data); err != nil {
						return dst, false, err
					}
					for k := 0; k < td.rows; k++ {
						if matchVec[k] && sc.wideCol.I64[k] != wantInt {
							matchVec[k] = false
						}
					}
				} else {
					subDst, ok, err := matchBytesPayloadEq(nil, sm.enc, sm.data, td.rows, want, sc.u32b[:0], sc)
					sc.u32b = subDst
					if err != nil {
						return dst, false, err
					}
					if ok {
						hit := make([]bool, td.rows)
						for _, idx := range subDst {
							hit[idx] = true
						}
						for k := 0; k < td.rows; k++ {
							matchVec[k] = matchVec[k] && hit[k]
						}
					} else {
						sc.wideCol.Reset()
						sc.wideCol.Type = TypeBytes
						sc.wideCol.Rows = td.rows
						if err := decodeColumn(&sc.wideBatch, &sc.wideCol, sm.enc, colFlagAllValid, td.rows, sm.data); err != nil {
							return dst, false, err
						}
						for k := 0; k < td.rows; k++ {
							if matchVec[k] && !bytes.Equal(sc.wideCol.Bytes(k), want) {
								matchVec[k] = false
							}
						}
					}
				}
			}
			tplMatched[t] = matchVec
		}

		var resHit []bool
		if v.residualRows > 0 {
			resHit = make([]bool, v.residualRows)
			subDst, ok, err := matchBytesPayloadEq(nil, v.resEnc, v.resData, v.residualRows, needle, sc.u32b[:0], sc)
			sc.u32b = subDst
			if err != nil {
				return dst, false, err
			}
			if ok {
				for _, idx := range subDst {
					resHit[idx] = true
				}
			} else {
				rc := &sc.wideCol
				rc.Reset()
				rc.Type = TypeBytes
				rc.Rows = v.residualRows
				if err := decodeColumn(&sc.wideBatch, rc, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
					return dst, false, err
				}
				for k := 0; k < v.residualRows; k++ {
					if bytes.Equal(rc.Bytes(k), needle) {
						resHit[k] = true
					}
				}
			}
		}

		// Map template/residual hits back to original row indices.
		var cur [tplMaxTemplates]int
		resCur := 0
		for i := 0; i < rows; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				idx := cur[id]
				cur[id]++
				if tplPossible[id] && tplMatched[id][idx] {
					dst = append(dst, uint32(i))
				}
			} else if id == v.numTemplates && v.residualRows > 0 {
				if resHit[resCur] {
					dst = append(dst, uint32(i))
				}
				resCur++
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// MatchEncodedTextLike evaluates SQL LIKE ('%', '_', and '\' escapes) directly
// on EncDict, EncConst, EncRLE, EncFSST (with inline 256-bit trigram mini-block
// blooms and compressed-domain symbol DFA), and EncTemplate columns. Fails safe
// (handled=false) on non-ASCII Unicode case-folding edge cases.
func MatchEncodedTextLike(
	stripe []byte,
	colIdx int,
	pattern string,
	caseInsensitive bool,
	dst []uint32,
	sc *CompressedOpScratch,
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
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadLikeRange(&ci, ci.enc, ci.data, ci.rows, pattern, caseInsensitive, 0, ci.rows, dst, sc)
}

// MatchEncodedTextLikeRange evaluates SQL LIKE / ILIKE against ONLY rows in
// [rowLo, rowHi) of an EncDict, EncConst, EncRLE, EncFSST, or EncTemplate column.
// On EncFSST it skips all 64-row mini-blocks outside [rowLo, rowHi), and on
// EncTemplate it skips decoding/matching rows outside [rowLo, rowHi).
func MatchEncodedTextLikeRange(
	stripe []byte,
	colIdx int,
	pattern string,
	caseInsensitive bool,
	rowLo, rowHi int,
	dst []uint32,
	sc *CompressedOpScratch,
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
	if rowLo < 0 {
		rowLo = 0
	}
	if rowHi > ci.rows {
		rowHi = ci.rows
	}
	if ci.rows == 0 || rowLo >= rowHi || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return matchBytesPayloadLikeRange(&ci, ci.enc, ci.data, ci.rows, pattern, caseInsensitive, rowLo, rowHi, dst, sc)
}

func tplCanSkipByLit(td *tplDef, litBytes []byte, pattern string, caseInsensitive bool, sc *CompressedOpScratch) (foundStatic, canSkip bool) {
	for p := 0; p <= td.numSlots; p++ {
		if bytesContainsFold(td.parts[p], litBytes, caseInsensitive) {
			return true, false
		}
	}
	if !tplLitContainedInSingleSlot(td, litBytes, caseInsensitive) {
		return false, false
	}
	for s := 0; s < td.numSlots; s++ {
		sm := &td.slots[s]
		if sm.kind == tplSlotInt64 {
			if isAllASCIIDigits(litBytes) {
				return false, false
			}
			continue
		}
		if tplBytesSlotCanMatchSubstring(sm.enc, sm.data, td.rows, litBytes, pattern, caseInsensitive, sc) {
			return false, false
		}
	}
	return false, true
}

func matchBytesLikeRangeSimple(ci *stripeColInfo, enc Encoding, data []byte, rows int, pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return dst, false, ErrCorruptStream
		}
		l := binary.LittleEndian.Uint32(data[0:4])
		if uint64(l) != uint64(len(data)-4) {
			return dst, false, ErrCorruptStream
		}
		val := data[4:]
		if caseInsensitive && !isASCIIBytes(val) {
			return dst, false, nil
		}
		if matchLikeBytes(val, pattern, caseInsensitive) {
			return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
		}
		return dst, true, nil

	case EncRLE:
		dc, lens, arena, offs, runs, rData, err := parseRLEBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		words := NullWords(dc)
		clear(sc.matchBits[:words])
		matchCount := 0
		for d := 0; d < dc; d++ {
			entry := rleBytesEntryAt(lens, arena, offs, d)
			if caseInsensitive && !isASCIIBytes(entry) {
				return dst, false, nil
			}
			if matchLikeBytes(entry, pattern, caseInsensitive) {
				sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
			}
		}
		if matchCount == 0 {
			return dst, true, nil
		}
		if matchCount == dc {
			return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
		}
		row := 0
		off := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(rData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(rData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			runEnd := row + runLen
			if runEnd > rowLo && row < rowHi && (sc.matchBits[code>>6]>>(code&63))&1 != 0 {
				lo := max(row, rowLo)
				hi := min(runEnd, rowHi)
				dst = emitNonNullRange(ci, lo, hi, dst)
			}
			row = runEnd
		}
		if row != rows {
			return dst, false, ErrCorruptStream
		}
		return dst, true, nil

	case EncDict:
		v, offs, err := parseDictBytesMeta(data, rows, sc.dictOffs)
		sc.dictOffs = offs
		if err != nil {
			return dst, false, err
		}
		subLit, isPureSub := asPureSubstringPattern(pattern)
		var subLitBytes []byte
		if isPureSub {
			subLitBytes = byteview.Bytes(subLit)
			if len(subLitBytes) == 0 {
				return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
			}
		}
		words := NullWords(v.dictCount)
		clear(sc.matchBits[:words])
		matchCount := 0
		minMatch, maxMatch := v.dictCount, -1
		longLit, hasLongLit := "", false
		if !isPureSub {
			longLit, hasLongLit = longestUnescapedLiteralRun(pattern)
		}
		for d := 0; d < v.dictCount; d++ {
			entry := v.entryAt(d)
			if caseInsensitive && !isASCIIBytes(entry) {
				return dst, false, nil
			}
			var matched bool
			if isPureSub {
				matched = bytesContainsFold(entry, subLitBytes, caseInsensitive)
			} else if hasLongLit && !bytesContainsFoldString(entry, longLit, caseInsensitive) {
				matched = false
			} else {
				matched = matchLikeBytes(entry, pattern, caseInsensitive)
			}
			if matched {
				sc.matchBits[d>>6] |= uint64(1) << (uint(d) & 63)
				matchCount++
				if d < minMatch {
					minMatch = d
				}
				maxMatch = d
			}
		}
		if matchCount == 0 {
			return dst, true, nil
		}
		if matchCount == v.dictCount {
			return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
		}
		if rowLo == 0 && rowHi == rows {
			maxValid := uint32(v.dictCount - 1)
			if matchCount == maxMatch-minMatch+1 {
				if swarDst, handled, err := swarFilterPacked(ci, v.packed, rows, v.bw, uint32(minMatch), uint32(maxMatch), maxValid, dst); handled {
					return swarDst, true, err
				}
			}
			if swarDst, handled, err := swarFilterPackedBitset(ci, v.packed, rows, v.bw, sc.matchBits[:words], maxValid, dst); handled {
				return swarDst, true, err
			}
		}
		if (rowHi-rowLo)*4 <= rows {
			for i := rowLo; i < rowHi; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				c := uint32(unpackBitWidthAt(v.packed, i, v.bw))
				if c >= uint32(v.dictCount) {
					return dst, false, ErrCorruptStream
				}
				if (sc.matchBits[c>>6]>>(c&63))&1 != 0 {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}
		codes := sc.ensureU32(rows)
		unpackUint32(codes, v.packed, v.bw)
		dst, err = filterCodesBitsetU32(ci, codes, rowLo, rowHi, v.dictCount, sc.matchBits[:words], dst)
		return dst, true, err

	default:
		return dst, false, nil
	}
}

func matchBytesPayloadLikeRange(ci *stripeColInfo, enc Encoding, data []byte, rows int, pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	if rowLo < 0 {
		rowLo = 0
	}
	if rowHi > rows {
		rowHi = rows
	}
	if rowLo >= rowHi {
		return dst, true, nil
	}
	switch enc {
	case EncConst, EncRLE, EncDict:
		return matchBytesLikeRangeSimple(ci, enc, data, rows, pattern, caseInsensitive, rowLo, rowHi, dst, sc)

	case EncFSST:
		v, err := parseFSSTMeta(data, rows)
		if err != nil {
			return dst, false, err
		}
		qBloom, hasQBloom := extractLikeTrigramBloom(pattern)

		symNonASCII := false
		if caseInsensitive {
			for c := 0; c < v.symCount; c++ {
				if !isASCIIBytes(v.symBytes(uint8(c))) {
					symNonASCII = true
					break
				}
			}
		}

		blkLo := rowLo >> 6
		blkHi := (rowHi - 1) >> 6

		// Fast path 1: pure prefix pattern "lit%" (no '_', inner '%', or '\').
		if lit, ok := asPurePrefixPattern(pattern); ok {
			litBytes := byteview.Bytes(lit)
			for b := blkLo; b <= blkHi; b++ {
				hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
				if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
					continue
				}
				if hasFold {
					return dst, false, nil
				}
				rowStart := max(b<<6, rowLo)
				rowEnd := min((b<<6)+fsstMiniBlockRows, rowHi)
				for i := rowStart; i < rowEnd; i++ {
					if ci != nil && ci.isNull(i) {
						continue
					}
					if symNonASCII {
						return dst, false, nil
					}
					if fsstRowHasPrefix(&v, i, litBytes, caseInsensitive) {
						dst = append(dst, uint32(i))
					}
				}
			}
			return dst, true, nil
		}

		// Fast path 2: pure substring pattern "%lit%" (no '_', inner '%', or '\').
		if lit, ok := asPureSubstringPattern(pattern); ok {
			if len(lit) == 0 {
				return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
			}
			litBytes := byteview.Bytes(lit)
			lps := buildKMPLPS(sc, litBytes, caseInsensitive)

			// Compressed-domain symbol DFA: 1 table lookup per FSST code instead of per-byte KMP.
			// Use only when enough rows amortize table construction.
			if rows >= 64 && len(litBytes) <= fsstDFAMaxPatLen && v.symCount <= int(fsstEscape) {
				dfa := buildFSSTSubstringDFA(sc, &v, litBytes, lps, caseInsensitive)
				row0 := dfa[:256]
				for b := blkLo; b <= blkHi; b++ {
					hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
					if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
						continue
					}
					if hasFold {
						return dst, false, nil
					}
					if caseInsensitive && symNonASCII {
						return dst, false, nil
					}
					rowStart := max(b<<6, rowLo)
					rowEnd := min((b<<6)+fsstMiniBlockRows, rowHi)
					prevOff := binary.LittleEndian.Uint32(v.offsets[rowStart*4 : rowStart*4+4])
					for i := rowStart; i < rowEnd; i++ {
						nextOff := binary.LittleEndian.Uint32(v.offsets[(i+1)*4 : (i+1)*4+4])
						codes := v.stream[prevOff:nextOff]
						prevOff = nextOff
						if ci != nil && ci.isNull(i) {
							continue
						}
						if caseInsensitive && fsstCodesHaveNonASCIIEscape(codes) {
							return dst, false, nil
						}
						if fsstCodesContainDFA(codes, dfa, row0, litBytes, lps, caseInsensitive) {
							dst = append(dst, uint32(i))
						}
					}
				}
				return dst, true, nil
			}

			var patByteMask [4]uint64
			for _, pb := range litBytes {
				if caseInsensitive {
					pb = toLowerASCII(pb)
				}
				patByteMask[pb>>6] |= uint64(1) << (uint(pb) & 63)
			}
			var symInstantMatch [4]uint64
			var symHasPatByte [4]uint64
			var symStartState [fsstMaxSymbols]uint16
			m := len(litBytes)
			for c := 0; c < v.symCount; c++ {
				sb := v.symBytes(uint8(c))
				state := 0
				matched := false
				hasPatByte := false
				for _, by := range sb {
					if caseInsensitive {
						by = toLowerASCII(by)
					}
					if (patByteMask[by>>6]>>(uint(by)&63))&1 != 0 {
						hasPatByte = true
					}
					for state > 0 && !byteEqFold(by, litBytes[state], caseInsensitive) {
						state = lps[state-1]
					}
					if byteEqFold(by, litBytes[state], caseInsensitive) {
						state++
						if state == m {
							matched = true
							break
						}
					}
				}
				if matched {
					symInstantMatch[c>>6] |= uint64(1) << (uint(c) & 63)
				} else {
					symStartState[c] = uint16(state)
				}
				if hasPatByte {
					symHasPatByte[c>>6] |= uint64(1) << (uint(c) & 63)
				}
			}
			for b := blkLo; b <= blkHi; b++ {
				hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
				if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
					continue
				}
				if hasFold {
					return dst, false, nil
				}
				if caseInsensitive && symNonASCII {
					return dst, false, nil
				}
				rowStart := max(b<<6, rowLo)
				rowEnd := min((b<<6)+fsstMiniBlockRows, rowHi)
				for i := rowStart; i < rowEnd; i++ {
					if ci != nil && ci.isNull(i) {
						continue
					}
					if caseInsensitive && fsstRowHasNonASCIIEscape(&v, i) {
						return dst, false, nil
					}
					if fsstRowContainsKMPBitset(&v, i, litBytes, lps, &symInstantMatch, &symHasPatByte, &symStartState, caseInsensitive) {
						dst = append(dst, uint32(i))
					}
				}
			}
			return dst, true, nil
		}

		// General LIKE pattern (including '_', inner '%', and '\' escapes).
		longLit, hasLongLit := longestUnescapedLiteralRun(pattern)
		for b := blkLo; b <= blkHi; b++ {
			hasFold := caseInsensitive && v.blockHasFoldToASCII(b)
			if !hasFold && hasQBloom && !v.blockMatchesBloom(b, &qBloom) {
				continue
			}
			if hasFold {
				return dst, false, nil
			}
			rowStart := max(b<<6, rowLo)
			rowEnd := min((b<<6)+fsstMiniBlockRows, rowHi)
			for i := rowStart; i < rowEnd; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				rowBuf, err := v.decodeRowInto(sc.tmpBytes[:0], i)
				sc.tmpBytes = rowBuf
				if err != nil {
					return dst, false, err
				}
				if caseInsensitive && !isASCIIBytes(rowBuf) {
					return dst, false, nil
				}
				if hasLongLit && !bytesContainsFoldString(rowBuf, longLit, caseInsensitive) {
					continue
				}
				if matchLikeBytes(rowBuf, pattern, caseInsensitive) {
					dst = append(dst, uint32(i))
				}
			}
		}
		return dst, true, nil

	case EncTemplate:
		var hasNulls bool
		var nulls []uint64
		if ci != nil && ci.hasNulls && !ci.allNull {
			hasNulls = true
			nw := NullWords(rows)
			sc.nullsU64 = growScratch(sc.nullsU64, nw)
			nulls = sc.nullsU64
			for w := 0; w < nw; w++ {
				nulls[w] = binary.LittleEndian.Uint64(ci.nullData[w*8 : w*8+8])
			}
		}
		v, err := parseTemplateMeta(data, rows, hasNulls, nulls)
		if err != nil {
			return dst, false, err
		}

		const (
			tplSkip   uint8 = 0
			tplHitAll uint8 = 1
			tplCheck  uint8 = 2
		)
		var tplState [tplMaxTemplates]uint8
		for t := 0; t < v.numTemplates; t++ {
			td := &v.tpls[t]
			if lit, ok := asPureSubstringPattern(pattern); ok {
				litBytes := byteview.Bytes(lit)
				if len(litBytes) == 0 {
					tplState[t] = tplHitAll
					continue
				}
				foundStatic, canSkip := tplCanSkipByLit(td, litBytes, pattern, caseInsensitive, sc)
				if foundStatic {
					tplState[t] = tplHitAll
					continue
				}
				if canSkip {
					tplState[t] = tplSkip
					continue
				}
			} else if longLit, hasLongLit := longestUnescapedLiteralRun(pattern); hasLongLit {
				// Necessary-condition pruning for general LIKE patterns containing '_'.
				if _, canSkip := tplCanSkipByLit(td, byteview.Bytes(longLit), pattern, caseInsensitive, sc); canSkip {
					tplState[t] = tplSkip
					continue
				}
			}
			if lit, ok := asPurePrefixPattern(pattern); ok {
				litBytes := byteview.Bytes(lit)
				p0 := td.parts[0]
				if len(litBytes) <= len(p0) {
					if bytesHasPrefixFold(p0, litBytes, caseInsensitive) {
						tplState[t] = tplHitAll
					} else {
						tplState[t] = tplSkip
					}
					continue
				}
				if !bytesHasPrefixFold(litBytes, p0, caseInsensitive) {
					tplState[t] = tplSkip
					continue
				}
			}
			tplState[t] = tplCheck
		}

		needDecode := v.residualRows > 0
		allHit := v.residualRows == 0
		for t := 0; t < v.numTemplates; t++ {
			if tplState[t] == tplCheck {
				needDecode = true
			}
			if tplState[t] != tplHitAll {
				allHit = false
			}
		}
		// Fast path: every template statically hits and no residual rows -> skip unpacking ids!
		if allHit {
			return emitNonNullRange(ci, rowLo, rowHi, dst), true, nil
		}

		ids := sc.ensureU32(rows)
		unpackUint32(ids, v.idsPacked, v.idBW)

		if !needDecode {
			for i := rowLo; i < rowHi; i++ {
				if ci != nil && ci.isNull(i) {
					continue
				}
				id := int(ids[i])
				if id < v.numTemplates && tplState[id] == tplHitAll {
					dst = append(dst, uint32(i))
				}
			}
			return dst, true, nil
		}

		var tplStart [tplMaxTemplates]int
		var tplCount [tplMaxTemplates]int
		resStart, resCount := 0, 0
		for i := 0; i < rowLo; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				tplStart[id]++
			} else if id == v.numTemplates {
				resStart++
			}
		}
		for i := rowLo; i < rowHi; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				tplCount[id]++
			} else if id == v.numTemplates {
				resCount++
			}
		}

		var tplCols [tplMaxTemplates][tplMaxSlots]Column
		var tmpBatch Batch
		for t := 0; t < v.numTemplates; t++ {
			if tplState[t] != tplCheck || tplCount[t] == 0 {
				continue
			}
			td := &v.tpls[t]
			for s := 0; s < td.numSlots; s++ {
				sm := &td.slots[s]
				ct := TypeBytes
				if sm.kind == tplSlotInt64 {
					ct = TypeInt64
				}
				col, err := decodeSubStripeColumn(&tmpBatch, ct, sm.enc, td.rows, sm.data)
				if err != nil {
					return dst, false, err
				}
				tplCols[t][s] = col
			}
		}

		var resHit []bool
		var resHitBuf [256]bool
		if v.residualRows > 0 && resCount > 0 {
			if resCount <= len(resHitBuf) {
				resHit = resHitBuf[:resCount]
				clear(resHit)
			} else {
				resHit = make([]bool, resCount)
			}
			subDst, ok, err := matchBytesPayloadLikeRange(nil, v.resEnc, v.resData, v.residualRows, pattern, caseInsensitive, resStart, resStart+resCount, sc.u32b[:0], sc)
			sc.u32b = subDst
			if err != nil {
				return dst, false, err
			}
			if ok {
				for _, idx := range subDst {
					resHit[int(idx)-resStart] = true
				}
			} else {
				rc := &sc.wideCol
				rc.Reset()
				rc.Type = TypeBytes
				rc.Rows = v.residualRows
				if err := decodeColumn(&sc.wideBatch, rc, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
					return dst, false, err
				}
				for k := 0; k < resCount; k++ {
					rb := rc.Bytes(resStart + k)
					if caseInsensitive && !isASCIIBytes(rb) {
						return dst, false, nil
					}
					if matchLikeBytes(rb, pattern, caseInsensitive) {
						resHit[k] = true
					}
				}
			}
		}

		var cur [tplMaxTemplates]int
		copy(cur[:], tplStart[:])
		resCur := 0
		var numBuf [24]byte
		for i := rowLo; i < rowHi; i++ {
			if ci != nil && ci.isNull(i) {
				continue
			}
			id := int(ids[i])
			if id < v.numTemplates {
				idx := cur[id]
				cur[id]++
				switch tplState[id] {
				case tplSkip:
					continue
				case tplHitAll:
					dst = append(dst, uint32(i))
				case tplCheck:
					td := &v.tpls[id]
					rowBuf := sc.tmpBytes[:0]
					for s := 0; s < td.numSlots; s++ {
						rowBuf = append(rowBuf, td.parts[s]...)
						if td.slots[s].kind == tplSlotInt64 {
							rowBuf = append(rowBuf, strconv.AppendInt(numBuf[:0], tplCols[id][s].I64[idx], 10)...)
						} else {
							rowBuf = append(rowBuf, tplCols[id][s].Bytes(idx)...)
						}
					}
					rowBuf = append(rowBuf, td.parts[td.numSlots]...)
					sc.tmpBytes = rowBuf
					if caseInsensitive && !isASCIIBytes(rowBuf) {
						return dst, false, nil
					}
					if matchLikeBytes(rowBuf, pattern, caseInsensitive) {
						dst = append(dst, uint32(i))
					}
				}
			} else if id == v.numTemplates && v.residualRows > 0 {
				if resHit[resCur] {
					dst = append(dst, uint32(i))
				}
				resCur++
			}
		}
		return dst, true, nil

	default:
		return dst, false, nil
	}
}

// ---------- ASCII / LIKE / FSST stream helpers ----------

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func isASCIIBytes(b []byte) bool {
	for _, c := range b {
		if c >= 0x80 {
			return false
		}
	}
	return true
}

func toLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func byteEqFold(a, b byte, caseInsensitive bool) bool {
	if caseInsensitive {
		return toLowerASCII(a) == toLowerASCII(b)
	}
	return a == b
}

func bytesHasPrefixFold(s, pfx []byte, caseInsensitive bool) bool {
	if len(s) < len(pfx) {
		return false
	}
	if !caseInsensitive {
		return bytes.HasPrefix(s, pfx)
	}
	for i := 0; i < len(pfx); i++ {
		if toLowerASCII(s[i]) != toLowerASCII(pfx[i]) {
			return false
		}
	}
	return true
}

func bytesContainsFold(s, sub []byte, caseInsensitive bool) bool {
	if len(sub) == 0 {
		return true
	}
	if !caseInsensitive {
		return bytes.Contains(s, sub)
	}
	limit := len(s) - len(sub)
	first := toLowerASCII(sub[0])
	for i := 0; i <= limit; i++ {
		if toLowerASCII(s[i]) != first {
			continue
		}
		ok := true
		for j := 1; j < len(sub); j++ {
			if toLowerASCII(s[i+j]) != toLowerASCII(sub[j]) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func longestUnescapedLiteralRun(p string) (string, bool) {
	bestStart, bestLen := 0, 0
	curStart := 0
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '%' || c == '_' || c == '\\' {
			if l := i - curStart; l > bestLen {
				bestStart = curStart
				bestLen = l
			}
			if c == '\\' && i+1 < len(p) {
				i++
			}
			curStart = i + 1
		}
	}
	if l := len(p) - curStart; l > bestLen {
		bestStart = curStart
		bestLen = l
	}
	if bestLen == 0 {
		return "", false
	}
	return p[bestStart : bestStart+bestLen], true
}

func bytesContainsFoldString(s []byte, sub string, caseInsensitive bool) bool {
	return bytesContainsFold(s, byteview.Bytes(sub), caseInsensitive)
}

func asPurePrefixPattern(p string) (string, bool) {
	if len(p) == 0 || p[len(p)-1] != '%' {
		return "", false
	}
	for i := 0; i < len(p)-1; i++ {
		if p[i] == '%' || p[i] == '_' || p[i] == '\\' {
			return "", false
		}
	}
	return p[:len(p)-1], true
}

func asPureSubstringPattern(p string) (string, bool) {
	if len(p) < 2 || p[0] != '%' || p[len(p)-1] != '%' {
		return "", false
	}
	for i := 1; i < len(p)-1; i++ {
		if p[i] == '%' || p[i] == '_' || p[i] == '\\' {
			return "", false
		}
	}
	return p[1 : len(p)-1], true
}

func buildKMPLPS(sc *CompressedOpScratch, pat []byte, caseInsensitive bool) []int {
	m := len(pat)
	sc.kmpLPS = growScratch(sc.kmpLPS, m)
	lps := sc.kmpLPS
	lps[0] = 0
	length := 0
	for i := 1; i < m; {
		if byteEqFold(pat[i], pat[length], caseInsensitive) {
			length++
			lps[i] = length
			i++
		} else if length != 0 {
			length = lps[length-1]
		} else {
			lps[i] = 0
			i++
		}
	}
	return lps
}

// buildFSSTSubstringDFA builds an L1-resident KMP transition table indexed by
// (state << 8) | fsstCode so each compressed FSST symbol advances in O(1).
// Valid states are [0, len(pat)) (<= 63); sentinel values >= 253 mark
// fsstEscape, invalid symbol codes, and match.
func buildFSSTSubstringDFA(sc *CompressedOpScratch, v *fsstView, pat []byte, lps []int, caseInsensitive bool) []uint8 {
	m := len(pat)
	tableSize := m << 8
	dfa := sc.ensureU8(&sc.fsstDFA, tableSize)

	var patByteMask [4]uint64
	for _, pb := range pat {
		if caseInsensitive {
			pb = toLowerASCII(pb)
		}
		patByteMask[pb>>6] |= uint64(1) << (uint(pb) & 63)
	}
	var symHasPatByte [4]uint64
	var symInstantMatch [4]uint64
	row0 := dfa[:256]
	if !caseInsensitive {
		for c := 0; c < v.symCount; c++ {
			sb := v.symBytes(uint8(c))
			state := 0
			matched := false
			hasPatByte := false
			for _, by := range sb {
				if (patByteMask[by>>6]>>(uint(by)&63))&1 != 0 {
					hasPatByte = true
				}
				for state > 0 && by != pat[state] {
					state = lps[state-1]
				}
				if by == pat[state] {
					state++
					if state == m {
						matched = true
						break
					}
				}
			}
			if matched {
				row0[c] = fsstDFAMatch
				symInstantMatch[c>>6] |= uint64(1) << (uint(c) & 63)
			} else {
				row0[c] = uint8(state)
			}
			if hasPatByte {
				symHasPatByte[c>>6] |= uint64(1) << (uint(c) & 63)
			}
		}
	} else {
		for c := 0; c < v.symCount; c++ {
			sb := v.symBytes(uint8(c))
			state := 0
			matched := false
			hasPatByte := false
			for _, by := range sb {
				by = toLowerASCII(by)
				if (patByteMask[by>>6]>>(uint(by)&63))&1 != 0 {
					hasPatByte = true
				}
				for state > 0 && by != toLowerASCII(pat[state]) {
					state = lps[state-1]
				}
				if by == toLowerASCII(pat[state]) {
					state++
					if state == m {
						matched = true
						break
					}
				}
			}
			if matched {
				row0[c] = fsstDFAMatch
				symInstantMatch[c>>6] |= uint64(1) << (uint(c) & 63)
			} else {
				row0[c] = uint8(state)
			}
			if hasPatByte {
				symHasPatByte[c>>6] |= uint64(1) << (uint(c) & 63)
			}
		}
	}
	for c := v.symCount; c < int(fsstEscape); c++ {
		row0[c] = fsstDFAInvalid
	}
	row0[fsstEscape] = fsstDFASpecial

	for q := 1; q < m; q++ {
		row := dfa[q<<8 : (q+1)<<8]
		copy(row, row0)
		if !caseInsensitive {
			for c := 0; c < v.symCount; c++ {
				word := c >> 6
				bit := uint64(1) << (uint(c) & 63)
				if (symHasPatByte[word]&bit) == 0 || (symInstantMatch[word]&bit) != 0 {
					continue
				}
				sb := v.symBytes(uint8(c))
				state := q
				matched := false
				for _, by := range sb {
					for state > 0 && by != pat[state] {
						state = lps[state-1]
					}
					if by == pat[state] {
						state++
						if state == m {
							matched = true
							break
						}
					}
				}
				if matched {
					row[c] = fsstDFAMatch
				} else {
					row[c] = uint8(state)
				}
			}
		} else {
			for c := 0; c < v.symCount; c++ {
				word := c >> 6
				bit := uint64(1) << (uint(c) & 63)
				if (symHasPatByte[word]&bit) == 0 || (symInstantMatch[word]&bit) != 0 {
					continue
				}
				sb := v.symBytes(uint8(c))
				state := q
				matched := false
				for _, by := range sb {
					by = toLowerASCII(by)
					for state > 0 && by != toLowerASCII(pat[state]) {
						state = lps[state-1]
					}
					if by == toLowerASCII(pat[state]) {
						state++
						if state == m {
							matched = true
							break
						}
					}
				}
				if matched {
					row[c] = fsstDFAMatch
				} else {
					row[c] = uint8(state)
				}
			}
		}
	}
	return dfa
}

func fsstRowHasNonASCIIEscape(v *fsstView, row int) bool {
	return fsstCodesHaveNonASCIIEscape(v.rowCodes(row))
}

func fsstCodesHaveNonASCIIEscape(codes []byte) bool {
	for p := 0; p < len(codes); p++ {
		if codes[p] == fsstEscape {
			p++
			if p < len(codes) && codes[p] >= 0x80 {
				return true
			}
		}
	}
	return false
}

func fsstCodesContainDFA(codes, dfa, row0, pat []byte, lps []int, caseInsensitive bool) bool {
	q := 0
	m := len(pat)
	tableRow := row0
	for p := 0; p < len(codes); p++ {
		next := tableRow[codes[p]]
		if next == 0 {
			if q != 0 {
				q = 0
				tableRow = row0
			}
			continue
		}
		if next < fsstDFASpecial {
			q = int(next)
			off := q << 8
			tableRow = dfa[off : off+256]
			continue
		}
		if next == fsstDFAMatch {
			return true
		}
		if next == fsstDFAInvalid {
			return false
		}
		// fsstDFASpecial (fsstEscape): step single escaped literal byte through KMP.
		p++
		if p >= len(codes) {
			return false
		}
		b := codes[p]
		for q > 0 && !byteEqFold(b, pat[q], caseInsensitive) {
			q = lps[q-1]
		}
		if byteEqFold(b, pat[q], caseInsensitive) {
			q++
			if q == m {
				return true
			}
		}
		off := q << 8
		tableRow = dfa[off : off+256]
	}
	return false
}

func fsstRowHasPrefix(v *fsstView, row int, prefix []byte, caseInsensitive bool) bool {
	if len(prefix) == 0 {
		return true
	}
	codes := v.rowCodes(row)
	m := 0
	for p := 0; p < len(codes); p++ {
		c := codes[p]
		if c == fsstEscape {
			p++
			if p >= len(codes) {
				return false
			}
			if !byteEqFold(codes[p], prefix[m], caseInsensitive) {
				return false
			}
			m++
			if m == len(prefix) {
				return true
			}
			continue
		}
		if int(c) >= v.symCount {
			return false
		}
		sb := v.symBytes(c)
		for _, b := range sb {
			if !byteEqFold(b, prefix[m], caseInsensitive) {
				return false
			}
			m++
			if m == len(prefix) {
				return true
			}
		}
	}
	return m == len(prefix)
}

func fsstRowContainsKMPBitset(
	v *fsstView,
	row int,
	pat []byte,
	lps []int,
	symInstantMatch *[4]uint64,
	symHasPatByte *[4]uint64,
	symStartState *[fsstMaxSymbols]uint16,
	caseInsensitive bool,
) bool {
	codes := v.rowCodes(row)
	q := 0
	m := len(pat)
	for p := 0; p < len(codes); p++ {
		c := codes[p]
		if c == fsstEscape {
			p++
			if p >= len(codes) {
				return false
			}
			b := codes[p]
			for q > 0 && !byteEqFold(b, pat[q], caseInsensitive) {
				q = lps[q-1]
			}
			if byteEqFold(b, pat[q], caseInsensitive) {
				q++
				if q == m {
					return true
				}
			}
			continue
		}
		if int(c) >= v.symCount {
			return false
		}
		word := c >> 6
		bit := uint64(1) << (uint(c) & 63)
		if (symInstantMatch[word] & bit) != 0 {
			return true
		}
		if q == 0 {
			q = int(symStartState[c])
			continue
		}
		if (symHasPatByte[word] & bit) == 0 {
			q = 0
			continue
		}
		sb := v.symBytes(c)
		for _, b := range sb {
			for q > 0 && !byteEqFold(b, pat[q], caseInsensitive) {
				q = lps[q-1]
			}
			if byteEqFold(b, pat[q], caseInsensitive) {
				q++
				if q == m {
					return true
				}
			}
		}
	}
	return false
}

// tplLitContainedInSingleSlot reports whether a pure substring literal lit
// (already proven not to occur inside any static part of td) cannot possibly
// cross any static-part boundary, guaranteeing any match lies strictly inside
// a single variable slot.
func tplLitContainedInSingleSlot(td *tplDef, lit []byte, caseInsensitive bool) bool {
	if len(lit) == 0 {
		return false
	}
	for p := 0; p <= td.numSlots; p++ {
		part := td.parts[p]
		if len(part) == 0 {
			continue
		}
		if bytesContainsFold(lit, part, caseInsensitive) {
			return false
		}
		maxOvl := min(len(part), len(lit)-1)
		if p < td.numSlots {
			// Check non-empty suffix of part == prefix of lit.
			for k := 1; k <= maxOvl; k++ {
				if bytesHasPrefixFold(lit, part[len(part)-k:], caseInsensitive) {
					return false
				}
			}
		}
		if p > 0 {
			// Check non-empty prefix of part == suffix of lit.
			for k := 1; k <= maxOvl; k++ {
				if bytesHasPrefixFold(lit[len(lit)-k:], part[:k], caseInsensitive) {
					return false
				}
			}
		}
	}
	return true
}

func isAllASCIIDigits(b []byte) bool {
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return len(b) > 0
}

func tplBytesSlotCanMatchSubstring(enc Encoding, data []byte, rows int, lit []byte, pattern string, caseInsensitive bool, sc *CompressedOpScratch) bool {
	switch enc {
	case EncConst:
		if len(data) < 4 {
			return true
		}
		val := data[4:]
		if caseInsensitive && !isASCIIBytes(val) {
			return true
		}
		return bytesContainsFold(val, lit, caseInsensitive)
	case EncDict:
		var offsBuf []uint32
		if sc != nil {
			offsBuf = sc.dictOffs
		}
		v, offs, err := parseDictBytesMeta(data, rows, offsBuf)
		if sc != nil {
			sc.dictOffs = offs
		}
		if err != nil {
			return true
		}
		for d := 0; d < v.dictCount; d++ {
			entry := v.entryAt(d)
			if caseInsensitive && !isASCIIBytes(entry) {
				return true
			}
			if bytesContainsFold(entry, lit, caseInsensitive) {
				return true
			}
		}
		return false
	case EncRLE:
		var offsBuf []uint32
		if sc != nil {
			offsBuf = sc.dictOffs
		}
		dc, lens, arena, offs, _, _, err := parseRLEBytesMeta(data, rows, offsBuf)
		if sc != nil {
			sc.dictOffs = offs
		}
		if err != nil {
			return true
		}
		for d := 0; d < dc; d++ {
			entry := rleBytesEntryAt(lens, arena, offs, d)
			if caseInsensitive && !isASCIIBytes(entry) {
				return true
			}
			if bytesContainsFold(entry, lit, caseInsensitive) {
				return true
			}
		}
		return false
	case EncFSST:
		fv, err := parseFSSTMeta(data, rows)
		if err != nil {
			return true
		}
		qBloom, hasQBloom := extractLikeTrigramBloom(pattern)
		if !hasQBloom {
			return true
		}
		for b := 0; b < fv.numBlocks; b++ {
			if caseInsensitive && fv.blockHasFoldToASCII(b) {
				return true
			}
			if fv.blockMatchesBloom(b, &qBloom) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

// matchLikeBytes implements zero-allocation SQL LIKE matching ('%', '_', and '\' escapes).
func matchLikeBytes(s []byte, pat string, caseInsensitive bool) bool {
	si, pi := 0, 0
	starPI, starSI := -1, 0
	for si < len(s) {
		if pi < len(pat) {
			if pat[pi] == '%' {
				starPI = pi
				starSI = si
				pi++
				continue
			}
			if pat[pi] == '\\' && pi+1 < len(pat) {
				if byteEqFold(s[si], pat[pi+1], caseInsensitive) {
					si++
					pi += 2
					continue
				}
			} else if pat[pi] == '_' || byteEqFold(s[si], pat[pi], caseInsensitive) {
				si++
				pi++
				continue
			}
		}
		if starPI != -1 {
			pi = starPI + 1
			starSI++
			si = starSI
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '%' {
		pi++
	}
	return pi == len(pat)
}
