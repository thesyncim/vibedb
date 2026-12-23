package bitmap

import (
	"math/bits"
	"slices"
)

// Scratch holds reusable caller-owned working memory so chunk decoding and
// set algebra execute with 0 B/op, 0 allocs/op on warm calls.
type Scratch struct {
	ChunkBuf [ChunkWords]uint64
	HitBuf   []uint16
	RunBuf   []uint32
	IDsBuf   []uint32
}

// SetRunBits sets inclusive bit range [s, e] inside a 1,024-word chunk bitmap.
func SetRunBits(dst *[ChunkWords]uint64, s, e int) {
	w0, w1 := s>>6, e>>6
	if w0 == w1 {
		dst[w0] |= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
		return
	}
	dst[w0] |= ^uint64(0) << uint(s&63)
	for wi := w0 + 1; wi < w1; wi++ {
		dst[wi] = ^uint64(0)
	}
	dst[w1] |= ^uint64(0) >> uint(63-(e&63))
}

// ClearRunBits clears inclusive bit range [s, e] inside a 1,024-word chunk bitmap.
func ClearRunBits(dst *[ChunkWords]uint64, s, e int) {
	w0, w1 := s>>6, e>>6
	if w0 == w1 {
		dst[w0] &^= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
		return
	}
	dst[w0] &^= ^uint64(0) << uint(s&63)
	for wi := w0 + 1; wi < w1; wi++ {
		dst[wi] = 0
	}
	dst[w1] &^= ^uint64(0) >> uint(63-(e&63))
}

func setRunBitsSlice(dst []uint64, s, e int) {
	w0, w1 := s>>6, e>>6
	if w0 >= len(dst) {
		return
	}
	if w1 >= len(dst) {
		w1 = len(dst) - 1
		e = (w1 << 6) | 63
	}
	if w0 == w1 {
		dst[w0] |= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
		return
	}
	dst[w0] |= ^uint64(0) << uint(s&63)
	for wi := w0 + 1; wi < w1; wi++ {
		dst[wi] = ^uint64(0)
	}
	dst[w1] |= ^uint64(0) >> uint(63-(e&63))
}

// LoadChunkInto decodes container cIdx into dst.
func (b *Bitmap) LoadChunkInto(dst *[ChunkWords]uint64, cIdx int) {
	loadChunkInto(dst, b.Chunks[cIdx], b.Arrays, b.Bitmaps, b.Runs)
}

func loadChunkInto(dst *[ChunkWords]uint64, ch ChunkMeta, arrs []uint16, bmps []uint64, runs []uint32) {
	switch ch.Kind {
	case ChunkBitmap:
		copy(dst[:], bmps[ch.BmpOff:ch.BmpOff+ChunkWords])
	case ChunkArray:
		clear(dst[:])
		for _, lo := range arrs[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
			dst[lo>>6] |= uint64(1) << uint(lo&63)
		}
	case ChunkRun:
		clear(dst[:])
		for _, packed := range runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
			SetRunBits(dst, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
		}
	}
}

// AndChunkInto intersects dst in place with container cIdx, using hitBuf for
// array containers to avoid zeroing a second 8 KiB buffer. Returns the updated
// hitBuf and whether any bit remains set in dst.
func (b *Bitmap) AndChunkInto(dst *[ChunkWords]uint64, cIdx int, hitBuf []uint16) ([]uint16, bool) {
	ch := b.Chunks[cIdx]
	switch ch.Kind {
	case ChunkBitmap:
		src := b.Bitmaps[ch.BmpOff : ch.BmpOff+ChunkWords]
		var any uint64
		for i := range ChunkWords {
			w := dst[i] & src[i]
			dst[i] = w
			any |= w
		}
		return hitBuf, any != 0
	case ChunkArray:
		arr := b.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
		hits := hitBuf[:0]
		for _, lo := range arr {
			if dst[lo>>6]&(uint64(1)<<uint(lo&63)) != 0 {
				hits = append(hits, lo)
			}
		}
		if len(hits) == 0 {
			return hits, false
		}
		clear(dst[:])
		for _, lo := range hits {
			dst[lo>>6] |= uint64(1) << uint(lo&63)
		}
		return hits, true
	case ChunkRun:
		rs := b.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
		var any uint64
		prevWord := 0
		prevMask := uint64(0)
		for _, packed := range rs {
			s := int(uint16(packed))
			e := s + int(uint16(packed>>16))
			w0, w1 := s>>6, e>>6
			if prevWord < w0 {
				w := dst[prevWord] & prevMask
				dst[prevWord] = w
				any |= w
				clear(dst[prevWord+1 : w0])
				prevMask = 0
				prevWord = w0
			}
			if w0 == w1 {
				prevMask |= (^uint64(0) << uint(s&63)) & (^uint64(0) >> uint(63-(e&63)))
				continue
			}
			w := dst[w0] & (prevMask | (^uint64(0) << uint(s&63)))
			dst[w0] = w
			any |= w
			for wi := w0 + 1; wi < w1; wi++ {
				any |= dst[wi]
			}
			prevWord = w1
			prevMask = ^uint64(0) >> uint(63-(e&63))
		}
		if prevWord < ChunkWords {
			w := dst[prevWord] & prevMask
			dst[prevWord] = w
			any |= w
			clear(dst[prevWord+1:])
		}
		return hitBuf, any != 0
	default:
		return hitBuf, false
	}
}

// AndNotChunkInto clears bits set in container cIdx from dst.
func (b *Bitmap) AndNotChunkInto(dst *[ChunkWords]uint64, cIdx int) {
	ch := b.Chunks[cIdx]
	switch ch.Kind {
	case ChunkBitmap:
		src := b.Bitmaps[ch.BmpOff : ch.BmpOff+ChunkWords]
		for i := range ChunkWords {
			dst[i] &^= src[i]
		}
	case ChunkArray:
		for _, lo := range b.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
			dst[lo>>6] &^= uint64(1) << uint(lo&63)
		}
	case ChunkRun:
		for _, packed := range b.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
			ClearRunBits(dst, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
		}
	}
}

// OrSpanBitmap ORs all containers in sp into flat word slice dst (0 allocs).
func (a *Arena) OrSpanBitmap(sp Span, dst []uint64) {
	end := sp.Off + sp.Len
	for ci := sp.Off; ci < end; ci++ {
		ch := a.Chunks[ci]
		wordBase := int(ch.Key) * ChunkWords
		if wordBase >= len(dst) {
			break
		}
		switch ch.Kind {
		case ChunkArray:
			for _, lo := range a.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
				w := wordBase + int(lo>>6)
				if w < len(dst) {
					dst[w] |= uint64(1) << uint(lo&63)
				}
			}
		case ChunkBitmap:
			src := a.Bitmaps[ch.BmpOff : ch.BmpOff+ChunkWords]
			copyLen := len(dst) - wordBase
			if copyLen > ChunkWords {
				copyLen = ChunkWords
			}
			for w := range copyLen {
				dst[wordBase+w] |= src[w]
			}
		case ChunkRun:
			sub := dst[wordBase:]
			if len(sub) > ChunkWords {
				sub = sub[:ChunkWords]
			}
			for _, packed := range a.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
				setRunBitsSlice(sub, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
			}
		}
	}
}

// LoadSpanBitmap clears dst and loads all containers in sp into dst (0 allocs).
func (a *Arena) LoadSpanBitmap(sp Span, dst []uint64) {
	clear(dst)
	a.OrSpanBitmap(sp, dst)
}

// AndSpanBitmap intersects dst in place with sp using tmp as scratch (0 allocs).
func (a *Arena) AndSpanBitmap(sp Span, dst, tmp []uint64) {
	a.LoadSpanBitmap(sp, tmp)
	for w := range dst {
		dst[w] &= tmp[w]
	}
}

// OrderSpansByCard sorts spans in place ascending by estimated cardinality so
// multi-term AND evaluates the rarest posting list first.
func OrderSpansByCard(spans []Span) {
	if len(spans) <= 16 {
		for i := 1; i < len(spans); i++ {
			v := spans[i]
			j := i - 1
			for j >= 0 && spans[j].Card > v.Card {
				spans[j+1] = spans[j]
				j--
			}
			spans[j+1] = v
		}
		return
	}
	slices.SortFunc(spans, func(a, b Span) int {
		if a.Card < b.Card {
			return -1
		}
		if a.Card > b.Card {
			return 1
		}
		return 0
	})
}

// AndInto writes the rarest-first intersection of terms into dst (reusing sc).
func AndInto(dst *Bitmap, terms []*Bitmap, sc *Scratch) {
	if len(terms) == 0 {
		dst.SetSorted(nil, sc.RunBuf)
		return
	}
	for _, t := range terms {
		if t == nil || t.Card == 0 {
			dst.SetSorted(nil, sc.RunBuf)
			return
		}
	}
	// Pick rarest term as driver without mutating caller's slice.
	driver := 0
	for i := 1; i < len(terms); i++ {
		if terms[i].Card < terms[driver].Card {
			driver = i
		}
	}
	d := terms[driver]
	sc.IDsBuf = sc.IDsBuf[:0]
	for ci, ch := range d.Chunks {
		d.LoadChunkInto(&sc.ChunkBuf, ci)
		ok := true
		for ti, t := range terms {
			if ti == driver {
				continue
			}
			other := t.FindChunk(ch.Key)
			if other < 0 {
				ok = false
				break
			}
			sc.HitBuf, ok = t.AndChunkInto(&sc.ChunkBuf, other, sc.HitBuf)
			if !ok {
				break
			}
		}
		if !ok {
			continue
		}
		base := uint32(ch.Key) << ChunkBits
		for w, word := range sc.ChunkBuf {
			for word != 0 {
				tz := uint32(bits.TrailingZeros64(word))
				sc.IDsBuf = append(sc.IDsBuf, base+uint32(w<<6)+tz)
				word &= word - 1
			}
		}
	}
	sc.RunBuf = dst.SetSorted(sc.IDsBuf, sc.RunBuf)
}
