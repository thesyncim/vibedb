package pgfts

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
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
		dst.portToks, dst.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeCachedInto(text, dst.portToks, dst.rawArena, &dst.portWords)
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
		dst.portToks, dst.rawArena = (tin.PortugueseAnalyzer{RemoveStopwords: true}).TokenizeBytesCachedInto(text, dst.portToks, dst.rawArena, &dst.portWords)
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
	rawArena := dst.rawArena
	rawToks := dst.rawToks
	var pos uint32
	isEN := cfg == ConfigEnglish
	tab := &scanTab
	wordStart := len(rawArena)

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
				runStart := i
				i++
				for i < n {
					ch := text[i]
					if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' {
						i++
						continue
					}
					break
				}
				rawArena = append(rawArena, text[runStart:i]...)
				continue
			}
			if b := tab[c]; b != 0 {
				rawArena = append(rawArena, b)
				i++
				continue
			}
			i++
		} else {
			r, size := utf8.DecodeRuneInString(text[i:])
			i += size
			if isCombiningMark(r) {
				continue
			}
			if f := foldRune(r); f != 0 {
				rawArena = append(rawArena, f)
				continue
			}
			if !(r == utf8.RuneError && size <= 1) {
				l := unicode.ToLower(r)
				if unicode.IsLetter(l) || unicode.IsDigit(l) {
					var enc [utf8.UTFMax]byte
					en := utf8.EncodeRune(enc[:], l)
					rawArena = append(rawArena, enc[:en]...)
					continue
				}
			}
		}
		if len(rawArena) > wordStart {
			pos++
			wLen := len(rawArena) - wordStart
			if isEN {
				w := rawArena[wordStart:]
				if IsEnglishStopword(w) {
					rawArena = rawArena[:wordStart]
					continue
				}
				w = stemEnglishInPlace(w)
				wLen = len(w)
				if wLen <= cap(rawArena)-wordStart {
					rawArena = rawArena[:wordStart+wLen]
				} else {
					rawArena = append(rawArena[:wordStart], w...)
				}
			}
			p := pos
			if p > uint32(MaxPosition) {
				p = uint32(MaxPosition)
			}
			rawToks = append(rawToks, rawLexPos{
				off:    uint32(wordStart),
				length: uint32(wLen),
				pos:    MakePosEntry(uint16(p), WeightD),
			})
			wordStart = len(rawArena)
		}
	}
	if len(rawArena) > wordStart {
		pos++
		wLen := len(rawArena) - wordStart
		keep := true
		if isEN {
			w := rawArena[wordStart:]
			if IsEnglishStopword(w) {
				rawArena = rawArena[:wordStart]
				keep = false
			} else {
				w = stemEnglishInPlace(w)
				wLen = len(w)
				if wLen <= cap(rawArena)-wordStart {
					rawArena = rawArena[:wordStart+wLen]
				} else {
					rawArena = append(rawArena[:wordStart], w...)
				}
			}
		}
		if keep {
			p := pos
			if p > uint32(MaxPosition) {
				p = uint32(MaxPosition)
			}
			rawToks = append(rawToks, rawLexPos{
				off:    uint32(wordStart),
				length: uint32(wLen),
				pos:    MakePosEntry(uint16(p), WeightD),
			})
		}
	}
	dst.rawArena = rawArena
	dst.rawToks = rawToks
}

func scanTSVectorBytes(dst *TSVector, cfg Config, text []byte) {
	rawArena := dst.rawArena
	rawToks := dst.rawToks
	var pos uint32
	isEN := cfg == ConfigEnglish
	tab := &scanTab
	wordStart := len(rawArena)

	for i, n := 0, len(text); i < n; {
		c := text[i]
		if c < utf8.RuneSelf {
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
				runStart := i
				i++
				for i < n {
					ch := text[i]
					if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' {
						i++
						continue
					}
					break
				}
				rawArena = append(rawArena, text[runStart:i]...)
				continue
			}
			if b := tab[c]; b != 0 {
				rawArena = append(rawArena, b)
				i++
				continue
			}
			i++
		} else {
			r, size := utf8.DecodeRune(text[i:])
			i += size
			if isCombiningMark(r) {
				continue
			}
			if f := foldRune(r); f != 0 {
				rawArena = append(rawArena, f)
				continue
			}
			if !(r == utf8.RuneError && size <= 1) {
				l := unicode.ToLower(r)
				if unicode.IsLetter(l) || unicode.IsDigit(l) {
					var enc [utf8.UTFMax]byte
					en := utf8.EncodeRune(enc[:], l)
					rawArena = append(rawArena, enc[:en]...)
					continue
				}
			}
		}
		if len(rawArena) > wordStart {
			pos++
			wLen := len(rawArena) - wordStart
			if isEN {
				w := rawArena[wordStart:]
				if IsEnglishStopword(w) {
					rawArena = rawArena[:wordStart]
					continue
				}
				w = stemEnglishInPlace(w)
				wLen = len(w)
				if wLen <= cap(rawArena)-wordStart {
					rawArena = rawArena[:wordStart+wLen]
				} else {
					rawArena = append(rawArena[:wordStart], w...)
				}
			}
			p := pos
			if p > uint32(MaxPosition) {
				p = uint32(MaxPosition)
			}
			rawToks = append(rawToks, rawLexPos{
				off:    uint32(wordStart),
				length: uint32(wLen),
				pos:    MakePosEntry(uint16(p), WeightD),
			})
			wordStart = len(rawArena)
		}
	}
	if len(rawArena) > wordStart {
		pos++
		wLen := len(rawArena) - wordStart
		keep := true
		if isEN {
			w := rawArena[wordStart:]
			if IsEnglishStopword(w) {
				rawArena = rawArena[:wordStart]
				keep = false
			} else {
				w = stemEnglishInPlace(w)
				wLen = len(w)
				if wLen <= cap(rawArena)-wordStart {
					rawArena = rawArena[:wordStart+wLen]
				} else {
					rawArena = append(rawArena[:wordStart], w...)
				}
			}
		}
		if keep {
			p := pos
			if p > uint32(MaxPosition) {
				p = uint32(MaxPosition)
			}
			rawToks = append(rawToks, rawLexPos{
				off:    uint32(wordStart),
				length: uint32(wLen),
				pos:    MakePosEntry(uint16(p), WeightD),
			})
		}
	}
	dst.rawArena = rawArena
	dst.rawToks = rawToks
}

// lexemeFastHash hashes a lexeme in ~3-6 instructions without invoking
// maphash/AES-128 runtime setup. Uses the already-loaded big-endian key when
// len(lex) <= 8 so short tokens hash in 2 instructions.
func lexemeFastHash(lex []byte, key uint64) uint64 {
	const m = uint64(0x9e3779b97f4a7c15)
	h := key ^ (uint64(len(lex)) * 0xbf58476d1ce4e5b9)
	if len(lex) > 8 {
		i := 8
		for ; i+8 <= len(lex); i += 8 {
			h ^= binary.LittleEndian.Uint64(lex[i:])
			h *= m
			h ^= h >> 31
		}
		if i < len(lex) {
			var tail uint64
			for j := i; j < len(lex); j++ {
				tail = (tail << 8) | uint64(lex[j])
			}
			h ^= tail
		}
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

// lexemeOrderKey returns the first eight bytes of lex as a big-endian integer,
// zero-padded. Two keys that differ order their lexemes exactly as
// bytes.Compare does; equal keys decide nothing.
func lexemeOrderKey(lex []byte) uint64 {
	n := len(lex)
	if n >= 8 {
		return binary.BigEndian.Uint64(lex)
	}
	var key uint64
	if n >= 4 {
		key = uint64(binary.BigEndian.Uint32(lex)) << 32
		if n >= 6 {
			key |= uint64(binary.BigEndian.Uint16(lex[4:])) << 16
			if n == 7 {
				key |= uint64(lex[6]) << 8
			}
		} else if n == 5 {
			key |= uint64(lex[4]) << 24
		}
		return key
	}
	switch n {
	case 3:
		return uint64(lex[0])<<56 | uint64(lex[1])<<48 | uint64(lex[2])<<40
	case 2:
		return uint64(lex[0])<<56 | uint64(lex[1])<<48
	case 1:
		return uint64(lex[0]) << 56
	default:
		return 0
	}
}

// finalizeTSVector turns the staged tokens in dst.rawToks into the vector:
// each distinct lexeme once, in byte order, with its positions ascending and
// deduplicated (of two entries at one position the higher weight is kept).
//
// A document repeats its vocabulary, so tokens are first grouped by lexeme in
// a hash table and only the distinct lexemes are sorted. Tokens of one lexeme
// are chained in staging order, which is ascending position order for every
// tokenizer; a chain that is not ascending (a parsed literal can list
// positions in any order) is sorted on its own.
func finalizeTSVector(dst *TSVector) {
	toks := dst.rawToks
	n := len(toks)
	if n == 0 {
		return
	}
	rawArena := dst.rawArena

	size := 16
	for size < 2*n {
		size <<= 1
	}
	if cap(dst.lexSlots) < size {
		dst.lexSlots = make([]uint32, size)
	}
	slots := dst.lexSlots[:size]
	clear(slots)
	if cap(dst.lexNext) < n {
		dst.lexNext = make([]uint32, n, max(n, 2*cap(dst.lexNext)))
	}
	next := dst.lexNext[:n]
	groups := dst.lexGroups[:0]
	mask := uint32(size - 1)

	for i := range toks {
		t := toks[i]
		lex := rawArena[t.off : t.off+t.length]
		key := lexemeOrderKey(lex)
		h := lexemeFastHash(lex, key)
		hi := uint32(h >> 32)
		self := uint32(i) + 1
		next[i] = 0
		for slot := uint32(h) & mask; ; slot = (slot + 1) & mask {
			gi := slots[slot]
			if gi == 0 {
				groups = append(groups, lexGroup{
					key: key, off: t.off, length: t.length,
					head: self, tail: self, hash: hi,
				})
				slots[slot] = uint32(len(groups))
				break
			}
			g := &groups[gi-1]
			if g.hash == hi && g.length == t.length && g.key == key && (t.length <= 8 || bytes.Equal(rawArena[g.off:g.off+g.length], lex)) {
				next[g.tail-1] = self
				g.tail = self
				break
			}
		}
	}
	dst.lexGroups = groups

	// Reuse dead hash table slots as a 256-bucket MSB-radix index array so we
	// sort 4-byte uint32 indices instead of swapping 32-byte lexGroup structs.
	gLen := len(groups)
	order := slots[:gLen]
	if gLen <= 32 {
		for i := range gLen {
			order[i] = uint32(i)
		}
		sortLexGroupIndices(order, groups, rawArena)
	} else {
		var counts [256]uint32
		for i := range gLen {
			counts[byte(groups[i].key>>56)]++
		}
		var offs [256]uint32
		var sum uint32
		for b := range 256 {
			offs[b] = sum
			sum += counts[b]
		}
		cur := offs
		for i := range gLen {
			b := byte(groups[i].key >> 56)
			order[cur[b]] = uint32(i)
			cur[b]++
		}
		for b := range 256 {
			c := counts[b]
			if c > 1 {
				s := offs[b]
				sortLexGroupIndices(order[s:s+c], groups, rawArena)
			}
		}
	}

	for _, gi := range order {
		g := &groups[gi]
		arenaOff := uint32(len(dst.Arena))
		dst.Arena = append(dst.Arena, rawArena[g.off:g.off+g.length]...)
		posOff := len(dst.Positions)

		ascending := true
		hasDupPos := false
		var last PosEntry
		for ti := g.head; ti != 0; ti = next[ti-1] {
			pos := toks[ti-1].pos
			if pos == 0 {
				continue
			}
			if pos < last {
				ascending = false
			} else if last != 0 && pos.Pos() == last.Pos() {
				hasDupPos = true
			}
			last = pos
			dst.Positions = append(dst.Positions, pos)
		}
		positions := dst.Positions[posOff:]
		kept := len(positions)
		if !ascending || hasDupPos {
			if !ascending {
				slices.Sort(positions)
			}
			// Entries at one position are adjacent and ascending by weight, so the
			// last of each run is the one to keep.
			kept = 0
			for _, pos := range positions {
				if kept > 0 && positions[kept-1].Pos() == pos.Pos() {
					positions[kept-1] = pos
					continue
				}
				positions[kept] = pos
				kept++
			}
			dst.Positions = dst.Positions[:posOff+kept]
		}

		dst.Entries = append(dst.Entries, LexemeEntry{
			ArenaOff: arenaOff,
			ArenaLen: g.length,
			PosOff:   uint32(posOff),
			PosLen:   uint32(kept),
		})
	}
}

func lexGroupLess(a, b *lexGroup, rawArena []byte) bool {
	if a.key != b.key {
		return a.key < b.key
	}
	return bytes.Compare(rawArena[a.off:a.off+a.length], rawArena[b.off:b.off+b.length]) < 0
}

func sortLexGroupIndices(order []uint32, groups []lexGroup, rawArena []byte) {
	if len(order) <= 24 {
		for i := 1; i < len(order); i++ {
			cur := order[i]
			cg := &groups[cur]
			j := i - 1
			for j >= 0 && lexGroupLess(cg, &groups[order[j]], rawArena) {
				order[j+1] = order[j]
				j--
			}
			order[j+1] = cur
		}
		return
	}
	slices.SortFunc(order, func(ai, bi uint32) int {
		a, b := &groups[ai], &groups[bi]
		if a.key != b.key {
			if a.key < b.key {
				return -1
			}
			return 1
		}
		return bytes.Compare(rawArena[a.off:a.off+a.length], rawArena[b.off:b.off+b.length])
	})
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
	var first byte
	hasFirst := len(lex) > 0
	if hasFirst {
		first = lex[0]
	}
	arena := v.Arena
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		e := v.Entries[mid]
		if hasFirst && e.ArenaLen > 0 {
			c := arena[e.ArenaOff]
			if c != first {
				if c < first {
					lo = mid + 1
				} else {
					hi = mid
				}
				continue
			}
		}
		cmp := bytes.Compare(arena[e.ArenaOff:e.ArenaOff+e.ArenaLen], lex)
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
	var first byte
	hasFirst := len(prefix) > 0
	if hasFirst {
		first = prefix[0]
	}
	arena := v.Arena
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		e := v.Entries[mid]
		if hasFirst && e.ArenaLen > 0 {
			c := arena[e.ArenaOff]
			if c != first {
				if c < first {
					lo = mid + 1
				} else {
					hi = mid
				}
				continue
			}
		}
		if bytes.Compare(arena[e.ArenaOff:e.ArenaOff+e.ArenaLen], prefix) < 0 {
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
	if v == nil || len(v.Entries) == 0 {
		return ""
	}
	buf := make([]byte, 0, len(v.Arena)+len(v.Entries)*4+len(v.Positions)*4)
	return string(FormatTSVectorAppend(buf, v))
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
	return append(dst, '\'')
}
