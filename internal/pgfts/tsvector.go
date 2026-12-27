package pgfts

import "bytes"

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
