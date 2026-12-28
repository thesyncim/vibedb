package columnbatch

import (
	"bytes"
	"encoding/binary"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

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
	return MatchEncodedTextLikeRange(stripe, colIdx, pattern, caseInsensitive, 0, MaxWideStripeRows, dst, sc)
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
	return ci.matchTextLikeRange(pattern, caseInsensitive, rowLo, rowHi, dst, sc)
}

func (ci *stripeColInfo) matchTextLikeRange(pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	if ci.colType != TypeBytes {
		return dst, false, nil
	}
	rowLo = max(rowLo, 0)
	rowHi = min(rowHi, ci.rows)
	if ci.rows == 0 || rowLo >= rowHi || ci.allNull || ci.enc == EncAllNull {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	return ci.matchBytesPayloadLikeRange(pattern, caseInsensitive, rowLo, rowHi, dst, sc)
}

func (td *tplDef) canSkipByLit(litBytes []byte, pattern string, caseInsensitive bool, sc *CompressedOpScratch) (foundStatic, canSkip bool) {
	for p := 0; p <= td.numSlots; p++ {
		if bytesContainsFold(td.parts[p], litBytes, caseInsensitive) {
			return true, false
		}
	}
	if !td.litContainedInSingleSlot(litBytes, caseInsensitive) {
		return false, false
	}
	for s := 0; s < td.numSlots; s++ {
		sm := &td.slots[s]
		if sm.colType == TypeInt64 {
			if isAllASCIIDigits(litBytes) {
				return false, false
			}
			continue
		}
		if sc.tplBytesSlotCanMatchSubstring(sm.enc, sm.data, td.rows, litBytes, pattern, caseInsensitive) {
			return false, false
		}
	}
	return false, true
}

func (ci *stripeColInfo) matchBytesLikeRangeSimple(pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	data, rows := ci.data, ci.rows
	switch ci.enc {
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
			return ci.emitNonNullRange(rowLo, rowHi, dst), true, nil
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
			return ci.emitNonNullRange(rowLo, rowHi, dst), true, nil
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
				dst = ci.emitNonNullRange(lo, hi, dst)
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
				return ci.emitNonNullRange(rowLo, rowHi, dst), true, nil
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
			return ci.emitNonNullRange(rowLo, rowHi, dst), true, nil
		}
		if rowLo == 0 && rowHi == rows {
			maxValid := uint32(v.dictCount - 1)
			if matchCount == maxMatch-minMatch+1 {
				if swarDst, handled, err := ci.swarFilterPacked(v.packed, rows, v.bw, uint32(minMatch), uint32(maxMatch), maxValid, dst); handled {
					return swarDst, true, err
				}
			}
			if swarDst, handled, err := ci.swarFilterPackedBitset(v.packed, rows, v.bw, sc.matchBits[:words], maxValid, dst); handled {
				return swarDst, true, err
			}
		}
		if (rowHi-rowLo)*4 <= rows {
			for i := rowLo; i < rowHi; i++ {
				if ci.isNull(i) {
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
		dst, err = ci.filterCodesBitsetU32(codes, rowLo, rowHi, v.dictCount, sc.matchBits[:words], dst)
		return dst, true, err

	default:
		return dst, false, nil
	}
}

func (ci *stripeColInfo) matchBytesPayloadLikeRange(pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	switch ci.enc {
	case EncConst, EncRLE, EncDict:
		return ci.matchBytesLikeRangeSimple(pattern, caseInsensitive, rowLo, rowHi, dst, sc)

	case EncFSST:
		return ci.matchFSSTLikeRange(pattern, caseInsensitive, rowLo, rowHi, dst, sc)
	case EncTemplate:
		return ci.matchTemplateLikeRange(pattern, caseInsensitive, rowLo, rowHi, dst, sc)
	default:
		return dst, false, nil
	}
}

func (ci *stripeColInfo) matchTemplateLikeRange(pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
	data, rows := ci.data, ci.rows
	v, err := parseTemplateMeta(data, rows, ci.nonNullInRange(0, rows))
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
			foundStatic, canSkip := td.canSkipByLit(litBytes, pattern, caseInsensitive, sc)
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
			if _, canSkip := td.canSkipByLit(byteview.Bytes(longLit), pattern, caseInsensitive, sc); canSkip {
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
		return ci.emitNonNullRange(rowLo, rowHi, dst), true, nil
	}

	// A dictionary filter on the residual rows uses the start of sc.u32.
	offset := 0
	if v.resEnc == EncDict {
		offset = v.residualRows
	}
	ids := sc.ensureU32(offset + rows)[offset:]
	unpackUint32(ids, v.idsPacked, v.idBW)

	if !needDecode {
		for i := rowLo; i < rowHi; i++ {
			if ci.isNull(i) {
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
		if ci.isNull(i) {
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
		if ci.isNull(i) {
			continue
		}
		id := int(ids[i])
		if id < v.numTemplates {
			tplCount[id]++
		} else if id == v.numTemplates {
			resCount++
		}
	}

	// Only materialize slots needed in this range. The scratch batch owns
	// both the columns and their backing arrays across repeated matches.
	nSlots := 0
	for t := range v.numTemplates {
		if tplStart[t]+tplCount[t] > v.tpls[t].rows {
			return dst, false, ErrCorruptStream
		}
		if tplState[t] == tplCheck && tplCount[t] > 0 {
			nSlots += v.tpls[t].numSlots
		}
	}
	if resStart+resCount > v.residualRows {
		return dst, false, ErrCorruptStream
	}
	sc.wideBatch.Cols = growScratch(sc.wideBatch.Cols, nSlots)
	cols := sc.wideBatch.Cols
	var tplCols [tplMaxTemplates][]Column
	for t := range v.numTemplates {
		if tplState[t] != tplCheck || tplCount[t] == 0 {
			continue
		}
		td := &v.tpls[t]
		tplCols[t], cols = cols[:td.numSlots], cols[td.numSlots:]
		if err := td.decodeSlots(&sc.wideBatch, tplCols[t]); err != nil {
			return dst, false, err
		}
	}

	var resHit []bool
	var resHitBuf [256]bool
	if v.residualRows > 0 && resCount > 0 {
		if resCount <= len(resHitBuf) {
			resHit = resHitBuf[:resCount]
			clear(resHit)
		} else {
			sc.tplMatches = growScratch(sc.tplMatches, resCount)
			resHit = sc.tplMatches
			clear(resHit)
		}
		residual := stripeColInfo{enc: v.resEnc, data: v.resData, rows: v.residualRows}
		subDst, ok, err := residual.matchBytesPayloadLikeRange(pattern, caseInsensitive, resStart, resStart+resCount, sc.u32b[:0], sc)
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
			if err := sc.wideBatch.decodeColumn(rc, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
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
		if ci.isNull(i) {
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
					if td.slots[s].colType == TypeInt64 {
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
}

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

// litContainedInSingleSlot reports whether a pure substring literal lit
// (already proven not to occur inside any static part of td) cannot possibly
// cross any static-part boundary, guaranteeing any match lies strictly inside
// a single variable slot.
func (td *tplDef) litContainedInSingleSlot(lit []byte, caseInsensitive bool) bool {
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

func (sc *CompressedOpScratch) tplBytesSlotCanMatchSubstring(enc Encoding, data []byte, rows int, lit []byte, pattern string, caseInsensitive bool) bool {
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
