package query

import (
	"bytes"
	"unicode/utf8"
)

// Count returns the exact number of matching non-NULL rows with 0 allocs warm.
func (c *CompiledFSSTLike) Count(col *CDEFSSTColumn, idx *CompressedLikeBlockIndex, sc *CompressedLikeScratch) (uint64, error) {
	return c.scan(col, idx, sc, false)
}

// ScanIndicesInto appends matching row indices into sc.Matches (resetting its
// length to 0 first) and returns it with 0 B/op, 0 allocs/op warm.
func (c *CompiledFSSTLike) ScanIndicesInto(col *CDEFSSTColumn, idx *CompressedLikeBlockIndex, sc *CompressedLikeScratch) ([]uint32, error) {
	if sc == nil {
		sc = &CompressedLikeScratch{}
	}
	if _, err := c.scan(col, idx, sc, true); err != nil {
		return sc.Matches[:0], err
	}
	return sc.Matches, nil
}

func (c *CompiledFSSTLike) scan(col *CDEFSSTColumn, idx *CompressedLikeBlockIndex, sc *CompressedLikeScratch, emit bool) (uint64, error) {
	if col == nil || c == nil || col.SymCount > cdeFSSTMaxSymbols || (col.SymCount != c.symCount && c.kind == likeKindContains) {
		return 0, ErrCDEInvalidInput
	}
	rows := col.RowCount()
	if (idx != nil && idx.rowCount != rows) || (len(col.Nulls) != 0 && len(col.Nulls) < (rows+63)/64) {
		return 0, ErrCDEInvalidInput
	}
	if rows > 0 && (col.Offsets[0] != 0 || uint64(col.Offsets[len(col.Offsets)-1]) != uint64(len(col.Data))) {
		return 0, ErrCDEInvalidInput
	}
	if sc == nil {
		sc = &CompressedLikeScratch{}
	}
	sc.Matches, sc.BlocksScanned, sc.BlocksSkipped, sc.RowsDecompressed = sc.Matches[:0], 0, 0, 0
	if rows == 0 || c.kind == likeKindNever {
		return 0, nil
	}
	var count uint64
	if c.kind == likeKindAll {
		for r := range rows {
			if !col.isNull(r) {
				count++
				if emit {
					sc.Matches = append(sc.Matches, uint32(r))
				}
			}
		}
		return count, nil
	}
	offsets := col.Offsets
	data := col.Data
	dataLen := uint64(len(data))
	numBlocks := (rows + CompressedLikeBlockRows - 1) / CompressedLikeBlockRows
	for b := range numBlocks {
		canMatch, blockFold := c.blockCanMatch(idx, b)
		if !canMatch {
			sc.BlocksSkipped++
			continue
		}
		sc.BlocksScanned++
		useFallback := c.kind == likeKindGeneral || (c.insensitive && (!c.asciiLiteral || (blockFold && c.needleHasKOrS)))
		for r, end := b*CompressedLikeBlockRows, min((b+1)*CompressedLikeBlockRows, rows); r < end; r++ {
			if col.isNull(r) {
				continue
			}
			lo, hi := offsets[r], offsets[r+1]
			if hi < lo || uint64(hi) > dataLen {
				return 0, ErrCDEInvalidInput
			}
			enc := data[lo:hi]
			var matched bool
			var err error
			if useFallback || (idx == nil && c.insensitive && c.needleHasKOrS && c.encHasNonASCII(enc)) {
				matched, err = c.matchRowDecompressed(col, r, sc)
			} else {
				switch c.kind {
				case likeKindEmpty:
					matched = len(enc) == 0
				case likeKindExact:
					matched, err = c.matchRowPrefixExact(col, enc, true)
				case likeKindPrefix:
					matched, err = c.matchRowPrefixExact(col, enc, false)
				case likeKindSuffix:
					matched, err = c.matchRowSuffix(col, enc)
				case likeKindContains:
					matched, err = c.matchRowContains(col, enc)
				}
			}
			if err != nil {
				return 0, err
			}
			if matched {
				count++
				if emit {
					sc.Matches = append(sc.Matches, uint32(r))
				}
			}
		}
	}
	return count, nil
}

func (c *CompiledFSSTLike) encHasNonASCII(enc []byte) bool {
	for p := 0; p < len(enc); p++ {
		code := enc[p]
		if code == cdeFSSTEscapeCode {
			if p+1 < len(enc) && enc[p+1] >= 0x80 {
				return true
			}
			p++
			continue
		}
		if (c.symHasNonASCII[code>>6] & (uint64(1) << (uint(code) & 63))) != 0 {
			return true
		}
	}
	return false
}

func (c *CompiledFSSTLike) matchRowDecompressed(col *CDEFSSTColumn, row int, sc *CompressedLikeScratch) (bool, error) {
	dec, isNull, err := col.DecodeRowInto(sc.rowBuf, row)
	if err != nil {
		return false, err
	}
	sc.rowBuf = dec
	sc.RowsDecompressed++
	return !isNull && likeMatchBytes(c.pattern, dec, c.insensitive), nil
}

func (c *CompiledFSSTLike) matchRowPrefixExact(col *CDEFSSTColumn, enc []byte, exact bool) (bool, error) {
	needle := c.needle
	if !exact && len(needle) == 0 {
		return true, nil
	}
	pos := 0
	for p := 0; p < len(enc); {
		code := enc[p]
		if code == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			if pos >= len(needle) {
				return !exact, nil
			}
			b := enc[p+1]
			if c.insensitive {
				b = foldASCII(b)
			}
			if b != needle[pos] {
				return false, nil
			}
			pos++
			if !exact && pos == len(needle) {
				return true, nil
			}
			p += 2
			continue
		}
		if uint16(code) >= col.SymCount {
			return false, ErrCDEInvalidInput
		}
		sl := int(col.SymLen[code])
		if exact && pos+sl > len(needle) {
			return false, nil
		}
		if !exact && sl > len(needle)-pos {
			sl = len(needle) - pos
		}
		sb := col.SymBytes[code][:sl]
		if !c.insensitive {
			if !bytes.Equal(sb, needle[pos:pos+sl]) {
				return false, nil
			}
		} else {
			for i := range sl {
				if foldASCII(sb[i]) != needle[pos+i] {
					return false, nil
				}
			}
		}
		pos += sl
		if !exact && pos == len(needle) {
			return true, nil
		}
		p++
	}
	return pos == len(needle), nil
}

func (c *CompiledFSSTLike) matchRowSuffix(col *CDEFSSTColumn, enc []byte) (bool, error) {
	needle := c.needle
	if len(needle) == 0 {
		return true, nil
	}
	pos := len(needle)
	ins := c.insensitive
	symCount := col.SymCount
	for p := len(enc) - 1; p >= 0; {
		prev255 := 0
		for q := p - 1; q >= 0 && enc[q] == cdeFSSTEscapeCode; q-- {
			prev255++
		}
		if prev255&1 == 1 {
			b := enc[p]
			if ins {
				b = foldASCII(b)
			}
			if b != needle[pos-1] {
				return false, nil
			}
			if pos--; pos == 0 {
				return true, nil
			}
			p -= 2
			prev255--
		} else {
			code := enc[p]
			if code == cdeFSSTEscapeCode || uint16(code) >= symCount {
				return false, ErrCDEInvalidInput
			}
			sl := int(col.SymLen[code])
			sb := col.SymBytes[code][:sl]
			for i := sl - 1; i >= 0; i-- {
				b := sb[i]
				if ins {
					b = foldASCII(b)
				}
				if b != needle[pos-1] {
					return false, nil
				}
				if pos--; pos == 0 {
					return true, nil
				}
			}
			p--
		}
		// Match any remaining paired escape bytes (literal 0xFF) in O(pairs)
		// instead of rescanning the escape run quadratically.
		for pairs := prev255 >> 1; pairs > 0; pairs-- {
			if needle[pos-1] != cdeFSSTEscapeCode {
				return false, nil
			}
			if pos--; pos == 0 {
				return true, nil
			}
			p -= 2
		}
	}
	return false, nil
}

func (c *CompiledFSSTLike) matchRowContains(col *CDEFSSTColumn, enc []byte) (bool, error) {
	needle, n, lps, ins, sc := c.needle, len(c.needle), c.kmpNext, c.insensitive, col.SymCount
	state := 0
	for p := 0; p < len(enc); {
		code := enc[p]
		if code == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			b := enc[p+1]
			if ins {
				b = foldASCII(b)
			}
			for state > 0 && b != needle[state] {
				state = lps[state-1]
			}
			if b == needle[state] {
				if state++; state == n {
					return true, nil
				}
			}
			p += 2
			continue
		}
		if uint16(code) >= sc {
			return false, ErrCDEInvalidInput
		}
		word := code >> 6
		bit := uint64(1) << (uint(code) & 63)
		if (c.symInstantMatch[word] & bit) != 0 {
			return true, nil
		}
		if state == 0 {
			state = int(c.symStartState[code])
			p++
			continue
		}
		if (c.symHasPatByte[word] & bit) == 0 {
			state = 0
			p++
			continue
		}
		sl := int(col.SymLen[code])
		sb := col.SymBytes[code][:sl]
		for i := range sl {
			b := sb[i]
			if ins {
				b = foldASCII(b)
			}
			for state > 0 && b != needle[state] {
				state = lps[state-1]
			}
			if b == needle[state] {
				if state++; state == n {
					return true, nil
				}
			}
		}
		p++
	}
	return false, nil
}

func likeMatchBytes(pattern string, text []byte, insensitive bool) bool {
	pi, ti, star, starText := 0, 0, -1, -1
	for ti < len(text) {
		kind, r, next, ok := likeToken(pattern, pi)
		tr, tsz := utf8.DecodeRune(text[ti:])
		switch {
		case ok && kind == '%':
			star, starText, pi = next, ti, next
		case ok && (kind == '_' || (kind == 'c' && runeEqual(r, tr, insensitive))):
			pi, ti = next, ti+tsz
		case star >= 0:
			_, ssz := utf8.DecodeRune(text[starText:])
			starText += ssz
			ti, pi = starText, star
		default:
			return false
		}
	}
	for pi < len(pattern) {
		kind, _, next, ok := likeToken(pattern, pi)
		if !ok || kind != '%' {
			return false
		}
		pi = next
	}
	return true
}
