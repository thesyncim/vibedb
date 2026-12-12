package pgfts

import (
	"bytes"
	"fmt"
	"strconv"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/tin"
)

// ToTSVectorInto tokenizes and normalizes text under cfg into dst, returning dst.
// Warm calls reusing dst execute with 0 B/op, 0 allocs/op.
func ToTSVectorInto(dst *TSVector, cfg Config, text string) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	dst.Reset()
	dst.rawToks = dst.rawToks[:0]
	dst.rawArena = dst.rawArena[:0]

	if len(text) == 0 {
		return dst
	}

	switch cfg {
	case ConfigPortuguese:
		dst.portToks, dst.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeInto(text, dst.portToks, dst.rawArena)
		for _, pt := range dst.portToks {
			pos := pt.Pos + 1
			if pos > uint32(MaxPosition) {
				pos = uint32(MaxPosition)
			}
			dst.rawToks = append(dst.rawToks, rawLexPos{
				off:    pt.ArenaOff,
				length: pt.ArenaLen,
				pos:    MakePosEntry(uint16(pos), WeightD),
			})
		}
	default:
		scanTSVectorString(dst, cfg, text)
	}

	finalizeTSVector(dst)
	return dst
}

// ToTSVectorBytesInto is the []byte twin of ToTSVectorInto. Warm calls reusing
// dst execute with 0 B/op, 0 allocs/op.
func ToTSVectorBytesInto(dst *TSVector, cfg Config, text []byte) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	dst.Reset()
	dst.rawToks = dst.rawToks[:0]
	dst.rawArena = dst.rawArena[:0]

	if len(text) == 0 {
		return dst
	}

	switch cfg {
	case ConfigPortuguese:
		dst.portToks, dst.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeBytesInto(text, dst.portToks, dst.rawArena)
		for _, pt := range dst.portToks {
			pos := pt.Pos + 1
			if pos > uint32(MaxPosition) {
				pos = uint32(MaxPosition)
			}
			dst.rawToks = append(dst.rawToks, rawLexPos{
				off:    pt.ArenaOff,
				length: pt.ArenaLen,
				pos:    MakePosEntry(uint16(pos), WeightD),
			})
		}
	default:
		scanTSVectorBytes(dst, cfg, text)
	}

	finalizeTSVector(dst)
	return dst
}

func scanTSVectorString(dst *TSVector, cfg Config, text string) {
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		pos++
		if cfg == ConfigEnglish && IsEnglishStopword(w) {
			w = w[:0]
			return
		}
		if cfg == ConfigEnglish {
			w = stemEnglishInPlace(w)
		}
		off := uint32(len(dst.rawArena))
		dst.rawArena = append(dst.rawArena, w...)
		p := pos
		if p > uint32(MaxPosition) {
			p = uint32(MaxPosition)
		}
		dst.rawToks = append(dst.rawToks, rawLexPos{
			off:    off,
			length: uint32(len(w)),
			pos:    MakePosEntry(uint16(p), WeightD),
		})
		w = w[:0]
	}

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if b := scanTab[c]; b != 0 {
				w = append(w, b)
			} else {
				flush()
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldRune(r); f != 0 {
			w = append(w, f)
			continue
		}
		if r == utf8.RuneError && size <= 1 {
			flush()
			continue
		}
		l := unicode.ToLower(r)
		if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
			flush()
			continue
		}
		var enc [utf8.UTFMax]byte
		en := utf8.EncodeRune(enc[:], l)
		w = append(w, enc[:en]...)
	}
	flush()
}

func scanTSVectorBytes(dst *TSVector, cfg Config, text []byte) {
	var wordBuf [128]byte
	w := wordBuf[:0]
	var pos uint32

	flush := func() {
		if len(w) == 0 {
			return
		}
		pos++
		if cfg == ConfigEnglish && IsEnglishStopword(w) {
			w = w[:0]
			return
		}
		if cfg == ConfigEnglish {
			w = stemEnglishInPlace(w)
		}
		off := uint32(len(dst.rawArena))
		dst.rawArena = append(dst.rawArena, w...)
		p := pos
		if p > uint32(MaxPosition) {
			p = uint32(MaxPosition)
		}
		dst.rawToks = append(dst.rawToks, rawLexPos{
			off:    off,
			length: uint32(len(w)),
			pos:    MakePosEntry(uint16(p), WeightD),
		})
		w = w[:0]
	}

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if b := scanTab[c]; b != 0 {
				w = append(w, b)
			} else {
				flush()
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(text[i:])
		i += size
		if isCombiningMark(r) {
			continue
		}
		if f := foldRune(r); f != 0 {
			w = append(w, f)
			continue
		}
		if r == utf8.RuneError && size <= 1 {
			flush()
			continue
		}
		l := unicode.ToLower(r)
		if !unicode.IsLetter(l) && !unicode.IsDigit(l) {
			flush()
			continue
		}
		var enc [utf8.UTFMax]byte
		en := utf8.EncodeRune(enc[:], l)
		w = append(w, enc[:en]...)
	}
	flush()
}

// finalizeTSVector sorts dst.rawToks and compacts unique lexemes and sorted
// deduplicated positions into dst.Entries, dst.Positions, and dst.Arena.
func finalizeTSVector(dst *TSVector) {
	n := len(dst.rawToks)
	if n == 0 {
		return
	}
	sortRawLexPos(dst.rawToks, dst.rawArena)

	rawArena := dst.rawArena
	toks := dst.rawToks
	i := 0
	for i < n {
		first := toks[i]
		lex := rawArena[first.off : first.off+first.length]
		arenaOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, lex...)
		posOff := uint32(len(dst.Positions))

		j := i
		for j < n {
			cur := toks[j]
			if j > i {
				curLex := rawArena[cur.off : cur.off+cur.length]
				if !bytes.Equal(lex, curLex) {
					break
				}
			}
			if cur.pos != 0 {
				pLen := len(dst.Positions)
				if pLen > int(posOff) && dst.Positions[pLen-1].Pos() == cur.pos.Pos() {
					// Keep the higher weight (cur.pos >= prev because sorted ascending).
					if cur.pos > dst.Positions[pLen-1] {
						dst.Positions[pLen-1] = cur.pos
					}
				} else {
					dst.Positions = append(dst.Positions, cur.pos)
				}
			}
			j++
		}

		dst.Entries = append(dst.Entries, LexemeEntry{
			ArenaOff: arenaOff,
			ArenaLen: first.length,
			PosOff:   posOff,
			PosLen:   uint32(len(dst.Positions)) - posOff,
		})
		i = j
	}
}

// --- Zero-Alloc Introsort for rawLexPos --------------------------------------

func lessRawLexPos(a, b rawLexPos, arena []byte) bool {
	cmp := bytes.Compare(arena[a.off:a.off+a.length], arena[b.off:b.off+b.length])
	if cmp != 0 {
		return cmp < 0
	}
	return a.pos < b.pos
}

func sortRawLexPos(toks []rawLexPos, arena []byte) {
	n := len(toks)
	if n < 2 {
		return
	}
	maxDepth := 0
	for m := n; m > 0; m >>= 1 {
		maxDepth++
	}
	introSortRawLexPos(toks, arena, 0, n, maxDepth*2)
}

func introSortRawLexPos(toks []rawLexPos, arena []byte, lo, hi, depth int) {
	for hi-lo > 16 {
		if depth == 0 {
			heapSortRawLexPos(toks[lo:hi], arena)
			return
		}
		depth--
		mid := lo + (hi-lo)/2
		// Median-of-three pivot selection into hi-1.
		if lessRawLexPos(toks[mid], toks[lo], arena) {
			toks[lo], toks[mid] = toks[mid], toks[lo]
		}
		if lessRawLexPos(toks[hi-1], toks[lo], arena) {
			toks[lo], toks[hi-1] = toks[hi-1], toks[lo]
		}
		if lessRawLexPos(toks[mid], toks[hi-1], arena) {
			toks[mid], toks[hi-1] = toks[hi-1], toks[mid]
		}
		pivot := toks[hi-1]
		i := lo
		for j := lo; j < hi-1; j++ {
			if lessRawLexPos(toks[j], pivot, arena) {
				toks[i], toks[j] = toks[j], toks[i]
				i++
			}
		}
		toks[i], toks[hi-1] = toks[hi-1], toks[i]

		// Recurse on smaller partition, tail-loop on larger.
		if i-lo < hi-(i+1) {
			introSortRawLexPos(toks, arena, lo, i, depth)
			lo = i + 1
		} else {
			introSortRawLexPos(toks, arena, i+1, hi, depth)
			hi = i
		}
	}
	// Insertion sort for small subarrays.
	for i := lo + 1; i < hi; i++ {
		key := toks[i]
		j := i - 1
		for j >= lo && lessRawLexPos(key, toks[j], arena) {
			toks[j+1] = toks[j]
			j--
		}
		toks[j+1] = key
	}
}

func heapSortRawLexPos(toks []rawLexPos, arena []byte) {
	n := len(toks)
	for i := n/2 - 1; i >= 0; i-- {
		siftDownRawLexPos(toks, arena, i, n)
	}
	for i := n - 1; i > 0; i-- {
		toks[0], toks[i] = toks[i], toks[0]
		siftDownRawLexPos(toks, arena, 0, i)
	}
}

func siftDownRawLexPos(toks []rawLexPos, arena []byte, root, end int) {
	for {
		child := 2*root + 1
		if child >= end {
			return
		}
		if child+1 < end && lessRawLexPos(toks[child], toks[child+1], arena) {
			child++
		}
		if !lessRawLexPos(toks[root], toks[child], arena) {
			return
		}
		toks[root], toks[child] = toks[child], toks[root]
		root = child
	}
}

// --- TSVector Operations (SetWeight, Concat, Strip, Length, Lookup) ----------

// Length returns the number of distinct lexemes in v (PostgreSQL length(tsvector)).
func Length(v *TSVector) int {
	if v == nil {
		return 0
	}
	return len(v.Entries)
}

// SetWeightInto copies src into dst with every positional entry assigned weight w
// (PostgreSQL setweight(tsvector, weight)). Positionless (stripped) lexemes stay
// positionless. Safe when dst == src. Warm calls execute with 0 allocs/op.
func SetWeightInto(dst *TSVector, src *TSVector, w Weight) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	if src == nil || len(src.Entries) == 0 {
		dst.Reset()
		return dst
	}
	if dst == src {
		for i, p := range dst.Positions {
			dst.Positions[i] = MakePosEntry(p.Pos(), w)
		}
		return dst
	}
	dst.Entries = append(dst.Entries[:0], src.Entries...)
	dst.Arena = append(dst.Arena[:0], src.Arena...)
	dst.Positions = dst.Positions[:0]
	for _, p := range src.Positions {
		dst.Positions = append(dst.Positions, MakePosEntry(p.Pos(), w))
	}
	return dst
}

// StripInto copies src into dst removing all positional and weight information
// (PostgreSQL strip(tsvector)). Safe when dst == src. Warm calls execute with
// 0 allocs/op.
func StripInto(dst *TSVector, src *TSVector) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	if src == nil || len(src.Entries) == 0 {
		dst.Reset()
		return dst
	}
	if dst == src {
		dst.Positions = dst.Positions[:0]
		for i := range dst.Entries {
			dst.Entries[i].PosOff = 0
			dst.Entries[i].PosLen = 0
		}
		return dst
	}
	dst.Arena = append(dst.Arena[:0], src.Arena...)
	dst.Positions = dst.Positions[:0]
	dst.Entries = dst.Entries[:0]
	for _, e := range src.Entries {
		dst.Entries = append(dst.Entries, LexemeEntry{
			ArenaOff: e.ArenaOff,
			ArenaLen: e.ArenaLen,
		})
	}
	return dst
}

// copyTSVectorInto copies src into dst without allocating on warm dst.
func copyTSVectorInto(dst, src *TSVector) *TSVector {
	if dst == src {
		return dst
	}
	if src == nil || len(src.Entries) == 0 {
		dst.Reset()
		return dst
	}
	dst.Entries = append(dst.Entries[:0], src.Entries...)
	dst.Positions = append(dst.Positions[:0], src.Positions...)
	dst.Arena = append(dst.Arena[:0], src.Arena...)
	return dst
}

// maxPosOf returns the largest 1-based position in v, or 0 if v has no positions.
func maxPosOf(v *TSVector) uint16 {
	var m uint16
	for _, p := range v.Positions {
		if pos := p.Pos(); pos > m {
			m = pos
		}
	}
	return m
}

// ConcatInto concatenates a and b into dst (PostgreSQL a || b).
// Per PostgreSQL's tsvector_concat specification, b's 1-based positions are
// shifted by maxPos(a) so b's first position lands at maxPos(a)+1 (clamped to
// MaxPosition = 16383), and duplicate lexemes merge their sorted position lists.
// Safe when dst == a or dst == b. Warm calls execute with 0 B/op, 0 allocs/op.
func ConcatInto(dst *TSVector, a, b *TSVector) *TSVector {
	if dst == nil {
		dst = &TSVector{}
	}
	if a == nil || len(a.Entries) == 0 {
		return copyTSVectorInto(dst, b)
	}
	if b == nil || len(b.Entries) == 0 {
		return copyTSVectorInto(dst, a)
	}

	alias := dst == a || dst == b
	var outEntries []LexemeEntry
	var outPositions []PosEntry
	var outArena []byte
	if alias {
		outEntries = dst.tmpEntries[:0]
		outPositions = dst.tmpPositions[:0]
		outArena = dst.tmpArena[:0]
	} else {
		outEntries = dst.Entries[:0]
		outPositions = dst.Positions[:0]
		outArena = dst.Arena[:0]
	}

	shift := uint32(maxPosOf(a))

	appendShifted := func(dstPos []PosEntry, posOff int, srcPos []PosEntry) []PosEntry {
		for _, p := range srcPos {
			np := uint32(p.Pos()) + shift
			if np > uint32(MaxPosition) {
				np = uint32(MaxPosition)
			}
			pe := MakePosEntry(uint16(np), p.Weight())
			if len(dstPos) > posOff && dstPos[len(dstPos)-1].Pos() == pe.Pos() {
				if pe > dstPos[len(dstPos)-1] {
					dstPos[len(dstPos)-1] = pe
				}
			} else {
				dstPos = append(dstPos, pe)
			}
		}
		return dstPos
	}

	ia, ib := 0, 0
	na, nb := len(a.Entries), len(b.Entries)
	for ia < na && ib < nb {
		ea := a.Entries[ia]
		eb := b.Entries[ib]
		la := a.Arena[ea.ArenaOff : ea.ArenaOff+ea.ArenaLen]
		lb := b.Arena[eb.ArenaOff : eb.ArenaOff+eb.ArenaLen]
		cmp := bytes.Compare(la, lb)

		arenaOff := uint32(len(outArena))
		posOff := uint32(len(outPositions))

		switch {
		case cmp < 0:
			outArena = append(outArena, la...)
			outPositions = append(outPositions, a.Positions[ea.PosOff:ea.PosOff+ea.PosLen]...)
			outEntries = append(outEntries, LexemeEntry{
				ArenaOff: arenaOff,
				ArenaLen: ea.ArenaLen,
				PosOff:   posOff,
				PosLen:   ea.PosLen,
			})
			ia++
		case cmp > 0:
			outArena = append(outArena, lb...)
			outPositions = appendShifted(outPositions, int(posOff), b.Positions[eb.PosOff:eb.PosOff+eb.PosLen])
			outEntries = append(outEntries, LexemeEntry{
				ArenaOff: arenaOff,
				ArenaLen: eb.ArenaLen,
				PosOff:   posOff,
				PosLen:   uint32(len(outPositions)) - posOff,
			})
			ib++
		default:
			outArena = append(outArena, la...)
			outPositions = append(outPositions, a.Positions[ea.PosOff:ea.PosOff+ea.PosLen]...)
			outPositions = appendShifted(outPositions, int(posOff), b.Positions[eb.PosOff:eb.PosOff+eb.PosLen])
			outEntries = append(outEntries, LexemeEntry{
				ArenaOff: arenaOff,
				ArenaLen: ea.ArenaLen,
				PosOff:   posOff,
				PosLen:   uint32(len(outPositions)) - posOff,
			})
			ia++
			ib++
		}
	}
	for ; ia < na; ia++ {
		ea := a.Entries[ia]
		la := a.Arena[ea.ArenaOff : ea.ArenaOff+ea.ArenaLen]
		arenaOff := uint32(len(outArena))
		posOff := uint32(len(outPositions))
		outArena = append(outArena, la...)
		outPositions = append(outPositions, a.Positions[ea.PosOff:ea.PosOff+ea.PosLen]...)
		outEntries = append(outEntries, LexemeEntry{
			ArenaOff: arenaOff,
			ArenaLen: ea.ArenaLen,
			PosOff:   posOff,
			PosLen:   ea.PosLen,
		})
	}
	for ; ib < nb; ib++ {
		eb := b.Entries[ib]
		lb := b.Arena[eb.ArenaOff : eb.ArenaOff+eb.ArenaLen]
		arenaOff := uint32(len(outArena))
		posOff := uint32(len(outPositions))
		outArena = append(outArena, lb...)
		outPositions = appendShifted(outPositions, int(posOff), b.Positions[eb.PosOff:eb.PosOff+eb.PosLen])
		outEntries = append(outEntries, LexemeEntry{
			ArenaOff: arenaOff,
			ArenaLen: eb.ArenaLen,
			PosOff:   posOff,
			PosLen:   uint32(len(outPositions)) - posOff,
		})
	}

	if alias {
		dst.Entries, dst.tmpEntries = outEntries, dst.Entries[:0]
		dst.Positions, dst.tmpPositions = outPositions, dst.Positions[:0]
		dst.Arena, dst.tmpArena = outArena, dst.Arena[:0]
	} else {
		dst.Entries = outEntries
		dst.Positions = outPositions
		dst.Arena = outArena
	}
	return dst
}

// FindLexeme returns the index of lex in v.Entries, or -1 if absent.
func (v *TSVector) FindLexeme(lex []byte) int {
	if v == nil {
		return -1
	}
	lo, hi := 0, len(v.Entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		e := v.Entries[mid]
		cmp := bytes.Compare(v.Arena[e.ArenaOff:e.ArenaOff+e.ArenaLen], lex)
		if cmp == 0 {
			return mid
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return -1
}

// LowerBoundLexeme returns the smallest index i in [0, len(v.Entries)] whose
// lexeme is >= prefix lexicographically.
func (v *TSVector) LowerBoundLexeme(prefix []byte) int {
	if v == nil {
		return 0
	}
	lo, hi := 0, len(v.Entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		e := v.Entries[mid]
		if bytes.Compare(v.Arena[e.ArenaOff:e.ArenaOff+e.ArenaLen], prefix) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// --- PostgreSQL Text Input / Output (ParseTSVectorInto, FormatTSVectorAppend) ---

// ParseTSVectorInto parses a PostgreSQL tsvector literal (such as
// "'cat':1A,3B 'fat':2" or "a:1 b:2") into dst. Warm calls reusing dst
// execute with 0 B/op, 0 allocs/op.
func ParseTSVectorInto(dst *TSVector, pgText string) error {
	if dst == nil {
		return fmt.Errorf("pgfts: nil destination TSVector")
	}
	dst.Reset()
	dst.rawToks = dst.rawToks[:0]
	dst.rawArena = dst.rawArena[:0]

	i, n := 0, len(pgText)
	for i < n {
		for i < n && isASCIIWS(pgText[i]) {
			i++
		}
		if i >= n {
			break
		}

		lexOff := uint32(len(dst.rawArena))
		if pgText[i] == '\'' {
			i++ // opening quote
			closed := false
			for i < n {
				c := pgText[i]
				if c == '\'' {
					if i+1 < n && pgText[i+1] == '\'' {
						dst.rawArena = append(dst.rawArena, '\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				if c == '\\' {
					if i+1 >= n {
						return fmt.Errorf("pgfts: trailing backslash in tsvector at byte %d", i)
					}
					dst.rawArena = append(dst.rawArena, pgText[i+1])
					i += 2
					continue
				}
				dst.rawArena = append(dst.rawArena, c)
				i++
			}
			if !closed {
				return fmt.Errorf("pgfts: unclosed quote in tsvector")
			}
			if uint32(len(dst.rawArena)) == lexOff {
				return fmt.Errorf("pgfts: empty lexeme in tsvector")
			}
		} else {
			for i < n && !isASCIIWS(pgText[i]) && pgText[i] != ':' {
				c := pgText[i]
				if c == '\'' {
					return fmt.Errorf("pgfts: unexpected quote in tsvector at byte %d", i)
				}
				if c == '\\' {
					if i+1 >= n {
						return fmt.Errorf("pgfts: trailing backslash in tsvector at byte %d", i)
					}
					dst.rawArena = append(dst.rawArena, pgText[i+1])
					i += 2
					continue
				}
				dst.rawArena = append(dst.rawArena, c)
				i++
			}
			if uint32(len(dst.rawArena)) == lexOff {
				return fmt.Errorf("pgfts: syntax error in tsvector at byte %d", i)
			}
		}
		lexLen := uint32(len(dst.rawArena)) - lexOff

		if i < n && pgText[i] == ':' {
			i++ // ':'
			posCount := 0
			for {
				if i >= n || pgText[i] < '0' || pgText[i] > '9' {
					return fmt.Errorf("pgfts: expected integer position in tsvector at byte %d", i)
				}
				var val uint32
				for i < n && pgText[i] >= '0' && pgText[i] <= '9' {
					if val <= uint32(MaxPosition) {
						val = val*10 + uint32(pgText[i]-'0')
					}
					i++
				}
				if val == 0 {
					return fmt.Errorf("pgfts: position 0 is invalid in tsvector")
				}
				if val > uint32(MaxPosition) {
					val = uint32(MaxPosition)
				}
				w := WeightD
				if i < n && !isASCIIWS(pgText[i]) && pgText[i] != ',' {
					var err error
					w, err = ParseWeight(pgText[i])
					if err != nil {
						return fmt.Errorf("pgfts: invalid weight in tsvector at byte %d: %w", i, err)
					}
					i++
				}
				dst.rawToks = append(dst.rawToks, rawLexPos{
					off:    lexOff,
					length: lexLen,
					pos:    MakePosEntry(uint16(val), w),
				})
				posCount++
				if i < n && pgText[i] == ',' {
					i++
					continue
				}
				if i < n && !isASCIIWS(pgText[i]) {
					return fmt.Errorf("pgfts: unexpected byte %q in tsvector position list at byte %d", pgText[i], i)
				}
				break
			}
			if posCount == 0 {
				return fmt.Errorf("pgfts: empty position list in tsvector")
			}
		} else {
			dst.rawToks = append(dst.rawToks, rawLexPos{
				off:    lexOff,
				length: lexLen,
				pos:    0,
			})
		}
	}

	finalizeTSVector(dst)
	return nil
}

// FormatTSVectorAppend appends the canonical PostgreSQL text representation of v
// (e.g. "'cat':1A,3B 'fat':2") to dst and returns the extended slice.
// Warm calls with sufficient dst capacity execute with 0 B/op, 0 allocs/op.
func FormatTSVectorAppend(dst []byte, v *TSVector) []byte {
	if v == nil || len(v.Entries) == 0 {
		return dst
	}
	for i, e := range v.Entries {
		if i > 0 {
			dst = append(dst, ' ')
		}
		dst = appendPGQuotedLexeme(dst, v.Arena[e.ArenaOff:e.ArenaOff+e.ArenaLen])
		if e.PosLen > 0 {
			dst = append(dst, ':')
			positions := v.Positions[e.PosOff : e.PosOff+e.PosLen]
			for j, p := range positions {
				if j > 0 {
					dst = append(dst, ',')
				}
				dst = strconv.AppendUint(dst, uint64(p.Pos()), 10)
				if w := p.Weight(); w != WeightD {
					dst = append(dst, w.Byte())
				}
			}
		}
	}
	return dst
}

// String returns the canonical PostgreSQL text representation of v.
func (v *TSVector) String() string {
	return string(FormatTSVectorAppend(nil, v))
}

func appendPGQuotedLexeme(dst, lex []byte) []byte {
	dst = append(dst, '\'')
	for _, b := range lex {
		switch b {
		case '\'':
			dst = append(dst, '\'', '\'')
		case '\\':
			dst = append(dst, '\\', '\\')
		default:
			dst = append(dst, b)
		}
	}
	dst = append(dst, '\'')
	return dst
}
