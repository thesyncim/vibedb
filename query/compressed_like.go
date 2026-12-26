package query

import (
	"unicode"
	"unicode/utf8"
)

// CompressedLikeBlockRows is the number of rows summarized by each 256-bit
// bigram/trigram filter block in CompressedLikeBlockIndex.
const CompressedLikeBlockRows = 64

type likePatternKind uint8

const (
	likeKindNever likePatternKind = iota
	likeKindAll
	likeKindEmpty
	likeKindExact
	likeKindPrefix
	likeKindSuffix
	likeKindContains
	likeKindGeneral
)

type compressedLikeTok struct {
	kind byte
	r    rune
}

// CompressedLikeBlockIndex stores compact per-block 256-bit bigram and trigram
// Bloom filters (exact and ASCII case-folded) over a CDEFSSTColumn so LIKE and
// ILIKE queries skip non-matching blocks without decompressing any row.
type CompressedLikeBlockIndex struct {
	rowCount       int
	blockCount     int
	caseBigram     [][4]uint64
	caseTrigram    [][4]uint64
	foldBigram     [][4]uint64
	foldTrigram    [][4]uint64
	hasFoldToASCII []uint64 // 1 bit per block: true if any non-ASCII rune folds to ASCII
}

// CompressedLikeScratch holds caller-owned reusable buffers and diagnostic
// counters for 0 B/op, 0 allocs/op warm compressed-domain LIKE/ILIKE scans.
type CompressedLikeScratch struct {
	rowBuf           []byte
	Matches          []uint32
	BlocksScanned    uint64
	BlocksSkipped    uint64
	RowsDecompressed uint64
}

// CompiledFSSTLike is a precompiled LIKE/ILIKE matcher bound to a CDEFSSTColumn
// symbol table, combining block Bloom filters with a zero-decompression FSST
// symbol-sequence automaton.
type CompiledFSSTLike struct {
	pattern          string
	insensitive      bool
	kind             likePatternKind
	needle           []byte
	asciiLiteral     bool
	needleHasKOrS    bool
	reqCaseBigram    [4]uint64
	reqCaseTrigram   [4]uint64
	reqFoldBigram    [4]uint64
	reqFoldTrigram   [4]uint64
	hasReqBigram     bool
	hasReqTrigram    bool
	hasFoldReqBigram bool
	hasFoldReqTri    bool
	symCount         uint16
	symInstantMatch  [4]uint64
	symHasPatByte    [4]uint64
	symStartState    [cdeFSSTMaxSymbols]uint16
	symHasNonASCII   [4]uint64
	kmpNext          []int
}

func foldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func hashBigram(b0, b1 byte) uint8 {
	h := uint32(b0)*0x9e3779b1 ^ uint32(b1)*0x85ebca77
	return uint8(h ^ (h >> 13))
}

func hashTrigram(b0, b1, b2 byte) uint8 {
	h := uint32(b0)*0x9e3779b1 ^ uint32(b1)*0x85ebca77 ^ uint32(b2)*0xc2b2ae3d
	return uint8(h ^ (h >> 15))
}

func setBloomBit(f *[4]uint64, h uint8) { f[h>>6] |= uint64(1) << (uint(h) & 63) }

func bloomContains(f, req *[4]uint64) bool {
	return (f[0]&req[0]) == req[0] && (f[1]&req[1]) == req[1] &&
		(f[2]&req[2]) == req[2] && (f[3]&req[3]) == req[3]
}

func addRunBloom(run []byte, bg, tg *[4]uint64, hasBG, hasTG *bool) {
	if len(run) >= 2 {
		*hasBG = true
		for i := 0; i+1 < len(run); i++ {
			setBloomBit(bg, hashBigram(run[i], run[i+1]))
		}
	}
	if len(run) >= 3 {
		*hasTG = true
		for i := 0; i+2 < len(run); i++ {
			setBloomBit(tg, hashTrigram(run[i], run[i+1], run[i+2]))
		}
	}
}

func nonASCIIFoldsToASCII(r rune) bool {
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if f < 0x80 {
			return true
		}
	}
	return false
}

// BuildCompressedLikeBlockIndex constructs per-block 256-bit bigram and trigram
// Bloom filters for col. Validates col fail-closed during construction.
func BuildCompressedLikeBlockIndex(col *CDEFSSTColumn) (*CompressedLikeBlockIndex, error) {
	if col == nil {
		return nil, ErrCDEInvalidInput
	}
	if len(col.Offsets) > 0 {
		if col.Offsets[0] != 0 || int(col.Offsets[len(col.Offsets)-1]) != len(col.Data) {
			return nil, ErrCDEInvalidInput
		}
		for i := 1; i < len(col.Offsets); i++ {
			if col.Offsets[i] < col.Offsets[i-1] || uint64(col.Offsets[i]) > uint64(len(col.Data)) {
				return nil, ErrCDEInvalidInput
			}
		}
	}
	if err := col.Validate(); err != nil {
		return nil, err
	}
	rows := col.RowCount()
	blocks := (rows + CompressedLikeBlockRows - 1) / CompressedLikeBlockRows
	idx := &CompressedLikeBlockIndex{
		rowCount:       rows,
		blockCount:     blocks,
		caseBigram:     make([][4]uint64, blocks),
		caseTrigram:    make([][4]uint64, blocks),
		foldBigram:     make([][4]uint64, blocks),
		foldTrigram:    make([][4]uint64, blocks),
		hasFoldToASCII: make([]uint64, (blocks+63)/64),
	}
	var buf []byte
	for r := range rows {
		dec, isNull, err := col.DecodeRowInto(buf, r)
		if err != nil {
			return nil, err
		}
		buf = dec
		if isNull || len(dec) == 0 {
			continue
		}
		b := r / CompressedLikeBlockRows
		cb, ct, fb, ft := &idx.caseBigram[b], &idx.caseTrigram[b], &idx.foldBigram[b], &idx.foldTrigram[b]
		for i := 0; i+1 < len(dec); i++ {
			setBloomBit(cb, hashBigram(dec[i], dec[i+1]))
			setBloomBit(fb, hashBigram(foldASCII(dec[i]), foldASCII(dec[i+1])))
		}
		for i := 0; i+2 < len(dec); i++ {
			setBloomBit(ct, hashTrigram(dec[i], dec[i+1], dec[i+2]))
			setBloomBit(ft, hashTrigram(foldASCII(dec[i]), foldASCII(dec[i+1]), foldASCII(dec[i+2])))
		}
		for i := 0; i < len(dec); {
			if dec[i] < 0x80 {
				i++
				continue
			}
			ru, sz := utf8.DecodeRune(dec[i:])
			if nonASCIIFoldsToASCII(ru) {
				idx.hasFoldToASCII[b>>6] |= uint64(1) << (uint(b) & 63)
			}
			i += sz
		}
	}
	return idx, nil
}

// CompileFSSTLike parses a PostgreSQL LIKE/ILIKE pattern (supporting '%', '_',
// and '\' escapes) and precomputes FSST symbol-table transition metadata for col.
func CompileFSSTLike(col *CDEFSSTColumn, pattern string, insensitive bool) (*CompiledFSSTLike, error) {
	if col == nil || col.SymCount > cdeFSSTMaxSymbols {
		return nil, ErrCDEInvalidInput
	}
	c := &CompiledFSSTLike{pattern: pattern, insensitive: insensitive, asciiLiteral: true, symCount: col.SymCount}

	var toks []compressedLikeTok
	for pos := 0; pos < len(pattern); {
		k, r, next, ok := likeToken(pattern, pos)
		if !ok {
			c.kind = likeKindNever
			return c, nil
		}
		if k == '%' && len(toks) > 0 && toks[len(toks)-1].kind == '%' {
			pos = next
			continue
		}
		toks = append(toks, compressedLikeTok{kind: k, r: r})
		pos = next
	}

	var runBuf, foldRunBuf []byte
	var utfBuf [utf8.UTFMax]byte
	for _, tk := range toks {
		if tk.kind != 'c' {
			addRunBloom(runBuf, &c.reqCaseBigram, &c.reqCaseTrigram, &c.hasReqBigram, &c.hasReqTrigram)
			addRunBloom(foldRunBuf, &c.reqFoldBigram, &c.reqFoldTrigram, &c.hasFoldReqBigram, &c.hasFoldReqTri)
			runBuf, foldRunBuf = runBuf[:0], foldRunBuf[:0]
			continue
		}
		n := utf8.EncodeRune(utfBuf[:], tk.r)
		runBuf = append(runBuf, utfBuf[:n]...)
		if tk.r < 0x80 {
			foldRunBuf = append(foldRunBuf, foldASCII(byte(tk.r)))
		} else {
			c.asciiLiteral = false
			addRunBloom(foldRunBuf, &c.reqFoldBigram, &c.reqFoldTrigram, &c.hasFoldReqBigram, &c.hasFoldReqTri)
			foldRunBuf = foldRunBuf[:0]
		}
	}
	addRunBloom(runBuf, &c.reqCaseBigram, &c.reqCaseTrigram, &c.hasReqBigram, &c.hasReqTrigram)
	addRunBloom(foldRunBuf, &c.reqFoldBigram, &c.reqFoldTrigram, &c.hasFoldReqBigram, &c.hasFoldReqTri)

	if len(toks) == 0 {
		c.kind = likeKindEmpty
		return c, nil
	}
	hasUnderscore, wildCount := false, 0
	for _, tk := range toks {
		if tk.kind == '_' {
			hasUnderscore = true
		} else if tk.kind == '%' {
			wildCount++
		}
	}
	switch {
	case len(toks) == 1 && toks[0].kind == '%':
		c.kind = likeKindAll
		return c, nil
	case hasUnderscore:
		c.kind = likeKindGeneral
	case wildCount == 0:
		c.kind = likeKindExact
		c.appendLiteralBytes(toks)
	case wildCount == 1 && toks[len(toks)-1].kind == '%':
		c.kind = likeKindPrefix
		c.appendLiteralBytes(toks[:len(toks)-1])
	case wildCount == 1 && toks[0].kind == '%':
		c.kind = likeKindSuffix
		c.appendLiteralBytes(toks[1:])
	case wildCount == 2 && toks[0].kind == '%' && toks[len(toks)-1].kind == '%':
		c.kind = likeKindContains
		c.appendLiteralBytes(toks[1 : len(toks)-1])
	default:
		c.kind = likeKindGeneral
	}

	for s := range int(col.SymCount) {
		sl := col.SymLen[s]
		if sl == 0 || sl > cdeFSSTMaxSymLen {
			return nil, ErrCDEInvalidInput
		}
		for _, b := range col.SymBytes[s][:sl] {
			if b >= 0x80 {
				c.symHasNonASCII[s>>6] |= uint64(1) << (uint(s) & 63)
				break
			}
		}
	}
	if c.kind == likeKindContains && len(c.needle) > 0 && (!c.insensitive || c.asciiLiteral) {
		c.buildKMPAndSymbolTables(col)
	}
	return c, nil
}

func (c *CompiledFSSTLike) appendLiteralBytes(toks []compressedLikeTok) {
	var utfBuf [utf8.UTFMax]byte
	for _, tk := range toks {
		if tk.r < 0x80 {
			b := byte(tk.r)
			if c.insensitive && c.asciiLiteral {
				b = foldASCII(b)
			}
			if b == 'k' || b == 'K' || b == 's' || b == 'S' {
				c.needleHasKOrS = true
			}
			c.needle = append(c.needle, b)
			continue
		}
		n := utf8.EncodeRune(utfBuf[:], tk.r)
		c.needle = append(c.needle, utfBuf[:n]...)
	}
}

func (c *CompiledFSSTLike) buildKMPAndSymbolTables(col *CDEFSSTColumn) {
	needle := c.needle
	n := len(needle)
	lps := make([]int, n)
	for i, j := 1, 0; i < n; {
		if needle[i] == needle[j] {
			j++
			lps[i] = j
			i++
		} else if j > 0 {
			j = lps[j-1]
		} else {
			i++
		}
	}
	c.kmpNext = lps

	var patByteMask [4]uint64
	for _, b := range needle {
		patByteMask[b>>6] |= uint64(1) << (uint(b) & 63)
	}
	var symFold [cdeFSSTMaxSymLen]byte
	for s := range int(col.SymCount) {
		sl := int(col.SymLen[s])
		sb := col.SymBytes[s][:sl]
		if c.insensitive {
			for i := range sl {
				symFold[i] = foldASCII(sb[i])
			}
			sb = symFold[:sl]
		}
		state, matched, hasPatByte := 0, false, false
		for i := range sl {
			b := sb[i]
			if (patByteMask[b>>6] & (uint64(1) << (uint(b) & 63))) != 0 {
				hasPatByte = true
			}
			for state > 0 && b != needle[state] {
				state = lps[state-1]
			}
			if b == needle[state] {
				if state++; state == n {
					matched = true
					break
				}
			}
		}
		if matched {
			c.symInstantMatch[s>>6] |= uint64(1) << (uint(s) & 63)
		} else {
			c.symStartState[s] = uint16(state)
		}
		if hasPatByte {
			c.symHasPatByte[s>>6] |= uint64(1) << (uint(s) & 63)
		}
	}
}

func (c *CompiledFSSTLike) blockCanMatch(idx *CompressedLikeBlockIndex, b int) (bool, bool) {
	if idx == nil || b >= idx.blockCount {
		return true, true
	}
	foldToASCII := (idx.hasFoldToASCII[b>>6] & (uint64(1) << (uint(b) & 63))) != 0
	if !c.insensitive {
		if c.hasReqBigram && !bloomContains(&idx.caseBigram[b], &c.reqCaseBigram) {
			return false, foldToASCII
		}
		if c.hasReqTrigram && !bloomContains(&idx.caseTrigram[b], &c.reqCaseTrigram) {
			return false, foldToASCII
		}
		return true, foldToASCII
	}
	if foldToASCII && c.needleHasKOrS {
		return true, true
	}
	if c.hasFoldReqBigram && !bloomContains(&idx.foldBigram[b], &c.reqFoldBigram) {
		return false, foldToASCII
	}
	if c.hasFoldReqTri && !bloomContains(&idx.foldTrigram[b], &c.reqFoldTrigram) {
		return false, foldToASCII
	}
	return true, foldToASCII
}
