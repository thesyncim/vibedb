package columnbatch

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	fsstDFAMaxPatLen = 64
	fsstDFASpecial   = uint8(253) // fsstEscape (0xFF) byte marker
	fsstBadSymbol    = uint8(254) // code >= symCount
	fsstDFAMatch     = uint8(255) // pattern matched within/at end of symbol
)

func matchFSSTEq(ci *stripeColInfo, data []byte, rows int, needle []byte, dst []uint32) ([]uint32, bool, error) {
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
}

func matchFSSTLikeRange(ci *stripeColInfo, data []byte, rows int, pattern string, caseInsensitive bool, rowLo, rowHi int, dst []uint32, sc *CompressedOpScratch) ([]uint32, bool, error) {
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
	sc.fsstDFA = growScratch(sc.fsstDFA, tableSize)
	dfa := sc.fsstDFA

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
		row0[c] = fsstBadSymbol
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
		if next == fsstBadSymbol {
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
