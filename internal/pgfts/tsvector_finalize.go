package pgfts

import (
	"bytes"
	"encoding/binary"
	"slices"
)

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
