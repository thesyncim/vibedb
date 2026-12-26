package index

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

const (
	trgMagic0     = 'T'
	trgMagic1     = 'R'
	trgMagic2     = 'G'
	trgMagic3     = '1'
	trgVersion    = 1
	trgHdrLen     = 36
	trgEntryLen   = 16
	trgChunkLen   = 16
	trgCRCLen     = 4
	trgMaxGram    = 0x00FFFFFF
	trgSparseFast = 128
)

// ErrTrigramCorrupt reports any magic, version, CRC32C, bounds, or invariant
// violation while decoding a TRG1 trigram index.
var ErrTrigramCorrupt = errors.New("index: trg1 corrupt trigram index")

var trgCRCTable = crc32c.Table

func packTrigram(b0, b1, b2 byte) uint32 {
	return uint32(b0) | (uint32(b1) << 8) | (uint32(b2) << 16)
}

func trgMixHash(x uint32) uint64 {
	h := uint64(x) + 0x9e3779b97f4a7c15
	h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9
	h = (h ^ (h >> 27)) * 0x94d049bb133111eb
	return h ^ (h >> 31)
}

type trgEntry struct {
	gram uint32
	off  uint32
	len  uint32
	card uint32
}

// TrigramScratch holds reusable caller-owned working memory so warm TRG1
// substring queries execute with 0 B/op, 0 allocs/op.
type TrigramScratch struct {
	chunkBuf    [bitmap.ChunkWords]uint64
	hitBuf      []uint16
	grams       []uint32
	spans       []bitmap.Span
	otherChunks []int
}

// TrigramIndex (TRG1) maps packed 3-byte trigrams to roaring bitmaps stored in
// a flat pointer-free bitmap.Arena, indexed by an open-addressed uint32 table
// (zero Go maps on the query hot path, zero unsafe, zero goroutines).
//
// Read-only queries are safe for concurrent use with distinct TrigramScratch values.
type TrigramIndex struct {
	numDocs   uint32
	entries   []trgEntry
	table     []uint32 // 0 = empty, entryIndex+1 = occupied
	tableMask uint64
	arena     bitmap.Arena
}

// BuildTrigramIndex builds an immutable TRG1 roaring trigram index over docs.
// Document IDs correspond to slice indices [0..len(docs)).
func BuildTrigramIndex(docs [][]byte) *TrigramIndex {
	numDocs := len(docs)
	tmpMap := make(map[uint32][]uint32, min(max(numDocs*4, 64), 1<<16))
	var seen []uint32

	for docID, doc := range docs {
		if len(doc) < 3 {
			continue
		}
		seen = seen[:0]
		for i := 0; i+3 <= len(doc); i++ {
			g := packTrigram(doc[i], doc[i+1], doc[i+2])
			seen = append(seen, g)
		}
		slices.Sort(seen)
		prev := uint32(math.MaxUint32)
		id := uint32(docID)
		for _, g := range seen {
			if g == prev {
				continue
			}
			prev = g
			tmpMap[g] = append(tmpMap[g], id)
		}
	}

	grams := make([]uint32, 0, len(tmpMap))
	for g := range tmpMap {
		grams = append(grams, g)
	}
	slices.Sort(grams)

	idx := &TrigramIndex{
		numDocs: uint32(numDocs),
		entries: make([]trgEntry, len(grams)),
	}
	var runBuf []uint32
	for i, g := range grams {
		var sp bitmap.Span
		sp, runBuf = idx.arena.AppendSorted(tmpMap[g], runBuf)
		idx.entries[i] = trgEntry{
			gram: g,
			off:  sp.Off,
			len:  sp.Len,
			card: sp.Card,
		}
	}
	idx.buildTable()
	return idx
}

func (idx *TrigramIndex) buildTable() {
	n := len(idx.entries)
	if n == 0 {
		idx.table = nil
		idx.tableMask = 0
		return
	}
	size := 8
	for size < n*2 {
		size <<= 1
	}
	idx.table = make([]uint32, size)
	idx.tableMask = uint64(size - 1)
	for i, e := range idx.entries {
		pos := trgMixHash(e.gram) & idx.tableMask
		for idx.table[pos] != 0 {
			pos = (pos + 1) & idx.tableMask
		}
		idx.table[pos] = uint32(i + 1)
	}
}

func (idx *TrigramIndex) lookup(gram uint32) (trgEntry, bool) {
	if len(idx.table) == 0 {
		return trgEntry{}, false
	}
	pos := trgMixHash(gram) & idx.tableMask
	for {
		slot := idx.table[pos]
		if slot == 0 {
			return trgEntry{}, false
		}
		e := idx.entries[slot-1]
		if e.gram == gram {
			return e, true
		}
		pos = (pos + 1) & idx.tableMask
	}
}

// NumDocs returns the number of indexed documents.
func (idx *TrigramIndex) NumDocs() uint32 { return idx.numDocs }

// NumTrigrams returns the number of distinct indexed 3-byte trigrams.
func (idx *TrigramIndex) NumTrigrams() int { return len(idx.entries) }

// SerializedSize returns the exact byte length of the TRG1 binary encoding.
func (idx *TrigramIndex) SerializedSize() int {
	return trgHdrLen +
		len(idx.entries)*trgEntryLen +
		len(idx.arena.Chunks)*trgChunkLen +
		len(idx.arena.Arrays)*2 +
		len(idx.arena.Bitmaps)*8 +
		len(idx.arena.Runs)*4 +
		trgCRCLen
}

// QueryLikeCandidatesInto appends sorted candidate docIDs guaranteed to be a
// superset of all documents containing needle into dst[:0]. For len(needle) < 3,
// all docIDs [0..numDocs) are emitted so callers retain exact LIKE parity.
// Performs 0 B/op, 0 allocs/op warm with caller-owned dst and sc.
func (idx *TrigramIndex) QueryLikeCandidatesInto(needle []byte, dst []uint32, sc *TrigramScratch) []uint32 {
	out := dst[:0]
	if idx == nil || idx.numDocs == 0 {
		return out
	}
	if len(needle) < 3 {
		for id := uint32(0); id < idx.numDocs; id++ {
			out = append(out, id)
		}
		return out
	}

	// Collect unique trigrams from needle without allocating.
	sc.grams = sc.grams[:0]
	for i := 0; i+3 <= len(needle); i++ {
		g := packTrigram(needle[i], needle[i+1], needle[i+2])
		if len(sc.grams) <= 16 {
			dup := false
			for _, prev := range sc.grams {
				if prev == g {
					dup = true
					break
				}
			}
			if !dup {
				sc.grams = append(sc.grams, g)
			}
		} else {
			sc.grams = append(sc.grams, g)
		}
	}
	if len(sc.grams) > 16 {
		slices.Sort(sc.grams)
		sc.grams = slices.Compact(sc.grams)
	}

	sc.spans = sc.spans[:0]
	for _, g := range sc.grams {
		e, ok := idx.lookup(g)
		if !ok {
			return out // missing trigram guarantees zero matches
		}
		sc.spans = append(sc.spans, bitmap.Span{Off: e.off, Len: e.len, Card: e.card})
	}
	bitmap.OrderSpansByCard(sc.spans)

	driver := sc.spans[0]
	if len(sc.spans) == 1 {
		return idx.materializeSpan(driver, out)
	}
	others := sc.spans[1:]
	if cap(sc.otherChunks) < len(others) {
		sc.otherChunks = make([]int, len(others))
	} else {
		sc.otherChunks = sc.otherChunks[:len(others)]
	}
	otherChunks := sc.otherChunks
	end := driver.Off + driver.Len
	for ci := driver.Off; ci < end; ci++ {
		ch := idx.arena.Chunks[ci]
		// Resolve each other span's chunk index once per driver chunk so both
		// the rare-array probe loop and bitmap/run intersection avoid redundant
		// binary searches. Track the smallest ChunkArray across all spans so a
		// sparse non-driver chunk avoids clearing/loading an 8 KiB chunk buffer.
		allPresent := true
		driverCI := int(ci)
		driverChunk := ch
		swapIdx := -1
		for i, sp := range others {
			oi := idx.findChunk(sp, ch.Key)
			if oi < 0 {
				allPresent = false
				break
			}
			otherChunks[i] = oi
			oc := idx.arena.Chunks[oi]
			if oc.Kind == bitmap.ChunkArray && oc.ArrLen <= trgSparseFast && oc.Card < driverChunk.Card {
				driverChunk = oc
				swapIdx = i
			}
		}
		if !allPresent {
			continue
		}
		if swapIdx >= 0 {
			otherChunks[swapIdx] = driverCI
		}

		// Rare-array fast path: probe directly without zeroing an 8 KiB chunk buffer.
		if driverChunk.Kind == bitmap.ChunkArray && driverChunk.ArrLen <= trgSparseFast {
			arr := idx.arena.Arrays[driverChunk.ArrOff : driverChunk.ArrOff+uint32(driverChunk.ArrLen)]
			base := uint32(driverChunk.Key) << bitmap.ChunkBits
			for _, lo := range arr {
				matched := true
				for _, oi := range otherChunks {
					if !idx.chunkContains(oi, lo) {
						matched = false
						break
					}
				}
				if matched {
					out = append(out, base+uint32(lo))
				}
			}
			continue
		}

		idx.loadChunkInto(&sc.chunkBuf, driverChunk)
		alive := true
		for _, oi := range otherChunks {
			sc.hitBuf, alive = idx.andChunkInto(&sc.chunkBuf, idx.arena.Chunks[oi], sc.hitBuf)
			if !alive {
				break
			}
		}
		if !alive {
			continue
		}
		base := uint32(driverChunk.Key) << bitmap.ChunkBits
		for w, word := range sc.chunkBuf {
			for word != 0 {
				tz := uint32(bits.TrailingZeros64(word))
				out = append(out, base+uint32(w<<6)+tz)
				word &= word - 1
			}
		}
	}
	return out
}

// QueryLikeInto intersects trigram roaring bitmaps rarest-first and filters
// candidates through match (exact substring verification), returning exact
// zero-false-positive docIDs into dst[:0] at 0 B/op warm.
func (idx *TrigramIndex) QueryLikeInto(
	needle []byte,
	match func(docID uint32) bool,
	dst []uint32,
	sc *TrigramScratch,
) []uint32 {
	cands := idx.QueryLikeCandidatesInto(needle, dst, sc)
	if match == nil {
		return cands
	}
	w := 0
	for _, id := range cands {
		if match(id) {
			cands[w] = id
			w++
		}
	}
	return cands[:w]
}

func (idx *TrigramIndex) materializeSpan(sp bitmap.Span, dst []uint32) []uint32 {
	end := sp.Off + sp.Len
	for ci := sp.Off; ci < end; ci++ {
		ch := idx.arena.Chunks[ci]
		base := uint32(ch.Key) << bitmap.ChunkBits
		switch ch.Kind {
		case bitmap.ChunkArray:
			for _, lo := range idx.arena.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
				dst = append(dst, base+uint32(lo))
			}
		case bitmap.ChunkBitmap:
			words := idx.arena.Bitmaps[ch.BmpOff : ch.BmpOff+bitmap.ChunkWords]
			for w, word := range words {
				for word != 0 {
					tz := uint32(bits.TrailingZeros64(word))
					dst = append(dst, base+uint32(w<<6)+tz)
					word &= word - 1
				}
			}
		case bitmap.ChunkRun:
			for _, packed := range idx.arena.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
				s := uint32(uint16(packed))
				e := s + uint32(uint16(packed>>16))
				for lo := s; lo <= e; lo++ {
					dst = append(dst, base+lo)
				}
			}
		}
	}
	return dst
}

func (idx *TrigramIndex) findChunk(sp bitmap.Span, key uint16) int {
	lo, hi := int(sp.Off), int(sp.Off+sp.Len)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx.arena.Chunks[mid].Key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < int(sp.Off+sp.Len) && idx.arena.Chunks[lo].Key == key {
		return lo
	}
	return -1
}

func (idx *TrigramIndex) chunkContains(cIdx int, lo uint16) bool {
	ch := idx.arena.Chunks[cIdx]
	switch ch.Kind {
	case bitmap.ChunkArray:
		arr := idx.arena.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
		l, r := 0, len(arr)
		for l < r {
			m := int(uint(l+r) >> 1)
			if arr[m] < lo {
				l = m + 1
			} else {
				r = m
			}
		}
		return l < len(arr) && arr[l] == lo
	case bitmap.ChunkBitmap:
		return idx.arena.Bitmaps[ch.BmpOff+uint32(lo>>6)]&(uint64(1)<<uint(lo&63)) != 0
	case bitmap.ChunkRun:
		rs := idx.arena.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
		l, r := 0, len(rs)
		for l < r {
			m := int(uint(l+r) >> 1)
			if uint16(rs[m]) <= lo {
				l = m + 1
			} else {
				r = m
			}
		}
		if l == 0 {
			return false
		}
		packed := rs[l-1]
		s := uint16(packed)
		return lo <= s+uint16(packed>>16)
	default:
		return false
	}
}

func (idx *TrigramIndex) loadChunkInto(dst *[bitmap.ChunkWords]uint64, ch bitmap.ChunkMeta) {
	switch ch.Kind {
	case bitmap.ChunkBitmap:
		copy(dst[:], idx.arena.Bitmaps[ch.BmpOff:ch.BmpOff+bitmap.ChunkWords])
	case bitmap.ChunkArray:
		clear(dst[:])
		for _, lo := range idx.arena.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
			dst[lo>>6] |= uint64(1) << uint(lo&63)
		}
	case bitmap.ChunkRun:
		clear(dst[:])
		for _, packed := range idx.arena.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
			bitmap.SetRunBits(dst, int(uint16(packed)), int(uint16(packed)+uint16(packed>>16)))
		}
	}
}

func (idx *TrigramIndex) andChunkInto(dst *[bitmap.ChunkWords]uint64, ch bitmap.ChunkMeta, hitBuf []uint16) ([]uint16, bool) {
	switch ch.Kind {
	case bitmap.ChunkBitmap:
		src := idx.arena.Bitmaps[ch.BmpOff : ch.BmpOff+bitmap.ChunkWords]
		var any uint64
		for i := range bitmap.ChunkWords {
			w := dst[i] & src[i]
			dst[i] = w
			any |= w
		}
		return hitBuf, any != 0
	case bitmap.ChunkArray:
		hits := hitBuf[:0]
		for _, lo := range idx.arena.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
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
	case bitmap.ChunkRun:
		rs := idx.arena.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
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
		if prevWord < bitmap.ChunkWords {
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

// MarshalInto encodes idx into canonical TRG1 wire format with Castagnoli CRC32C.
func (idx *TrigramIndex) MarshalInto(dst []byte) ([]byte, error) {
	need := idx.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	clear(dst[:trgHdrLen])
	dst[0], dst[1], dst[2], dst[3] = trgMagic0, trgMagic1, trgMagic2, trgMagic3
	dst[4] = trgVersion
	binary.LittleEndian.PutUint32(dst[8:12], idx.numDocs)
	binary.LittleEndian.PutUint32(dst[12:16], uint32(len(idx.entries)))
	binary.LittleEndian.PutUint32(dst[16:20], uint32(len(idx.arena.Chunks)))
	binary.LittleEndian.PutUint32(dst[20:24], uint32(len(idx.arena.Arrays)))
	binary.LittleEndian.PutUint32(dst[24:28], uint32(len(idx.arena.Bitmaps)))
	binary.LittleEndian.PutUint32(dst[28:32], uint32(len(idx.arena.Runs)))

	p := trgHdrLen
	for _, e := range idx.entries {
		binary.LittleEndian.PutUint32(dst[p:p+4], e.gram)
		binary.LittleEndian.PutUint32(dst[p+4:p+8], e.off)
		binary.LittleEndian.PutUint32(dst[p+8:p+12], e.len)
		binary.LittleEndian.PutUint32(dst[p+12:p+16], e.card)
		p += trgEntryLen
	}
	for _, ch := range idx.arena.Chunks {
		binary.LittleEndian.PutUint16(dst[p:p+2], ch.Key)
		dst[p+2] = byte(ch.Kind)
		dst[p+3] = 0
		binary.LittleEndian.PutUint32(dst[p+4:p+8], ch.Card)
		switch ch.Kind {
		case bitmap.ChunkArray:
			binary.LittleEndian.PutUint32(dst[p+8:p+12], ch.ArrOff)
			binary.LittleEndian.PutUint32(dst[p+12:p+16], uint32(ch.ArrLen))
		case bitmap.ChunkBitmap:
			binary.LittleEndian.PutUint32(dst[p+8:p+12], ch.BmpOff)
			binary.LittleEndian.PutUint32(dst[p+12:p+16], bitmap.ChunkWords)
		case bitmap.ChunkRun:
			binary.LittleEndian.PutUint32(dst[p+8:p+12], ch.RunOff)
			binary.LittleEndian.PutUint32(dst[p+12:p+16], uint32(ch.RunLen))
		default:
			return nil, ErrTrigramCorrupt
		}
		p += trgChunkLen
	}
	for _, v := range idx.arena.Arrays {
		binary.LittleEndian.PutUint16(dst[p:p+2], v)
		p += 2
	}
	for _, v := range idx.arena.Bitmaps {
		binary.LittleEndian.PutUint64(dst[p:p+8], v)
		p += 8
	}
	for _, v := range idx.arena.Runs {
		binary.LittleEndian.PutUint32(dst[p:p+4], v)
		p += 4
	}
	binary.LittleEndian.PutUint32(dst[p:p+4], crc32.Checksum(dst[:p], trgCRCTable))
	return dst, nil
}

// OpenTRG1 decodes and strictly validates a TRG1 wire image, failing closed on
// any magic, version, CRC32C, bounds, ordering, or cardinality mismatch.
func OpenTRG1(raw []byte) (*TrigramIndex, error) {
	if len(raw) < trgHdrLen+trgCRCLen {
		return nil, ErrTrigramCorrupt
	}
	if raw[0] != trgMagic0 || raw[1] != trgMagic1 || raw[2] != trgMagic2 || raw[3] != trgMagic3 {
		return nil, ErrTrigramCorrupt
	}
	if raw[4] != trgVersion || raw[5] != 0 || raw[6] != 0 || raw[7] != 0 || binary.LittleEndian.Uint32(raw[32:36]) != 0 {
		return nil, ErrTrigramCorrupt
	}
	numDocs := binary.LittleEndian.Uint32(raw[8:12])
	nEnt := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	nChk := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	nArr := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	nBmp := uint64(binary.LittleEndian.Uint32(raw[24:28]))
	nRun := uint64(binary.LittleEndian.Uint32(raw[28:32]))

	need := uint64(trgHdrLen) + nEnt*trgEntryLen + nChk*trgChunkLen + nArr*2 + nBmp*8 + nRun*4 + uint64(trgCRCLen)
	if need != uint64(len(raw)) {
		return nil, ErrTrigramCorrupt
	}
	bodyEnd := len(raw) - trgCRCLen
	if crc32.Checksum(raw[:bodyEnd], trgCRCTable) != binary.LittleEndian.Uint32(raw[bodyEnd:]) {
		return nil, ErrTrigramCorrupt
	}

	entries := make([]trgEntry, nEnt)
	p := trgHdrLen
	for i := range int(nEnt) {
		e := trgEntry{
			gram: binary.LittleEndian.Uint32(raw[p : p+4]),
			off:  binary.LittleEndian.Uint32(raw[p+4 : p+8]),
			len:  binary.LittleEndian.Uint32(raw[p+8 : p+12]),
			card: binary.LittleEndian.Uint32(raw[p+12 : p+16]),
		}
		p += trgEntryLen
		if e.gram > trgMaxGram || e.len == 0 || e.card == 0 || uint64(e.off)+uint64(e.len) > nChk {
			return nil, ErrTrigramCorrupt
		}
		if i > 0 && e.gram <= entries[i-1].gram {
			return nil, ErrTrigramCorrupt
		}
		entries[i] = e
	}

	chunks := make([]bitmap.ChunkMeta, nChk)
	for i := range int(nChk) {
		key := binary.LittleEndian.Uint16(raw[p : p+2])
		kind := bitmap.ChunkKind(raw[p+2])
		rsv := raw[p+3]
		card := binary.LittleEndian.Uint32(raw[p+4 : p+8])
		off := binary.LittleEndian.Uint32(raw[p+8 : p+12])
		cnt := binary.LittleEndian.Uint32(raw[p+12 : p+16])
		p += trgChunkLen
		if rsv != 0 || card == 0 || card > bitmap.ChunkSize {
			return nil, ErrTrigramCorrupt
		}
		ch := bitmap.ChunkMeta{Key: key, Kind: kind, Card: card}
		switch kind {
		case bitmap.ChunkArray:
			if cnt == 0 || cnt > bitmap.MaxArrayCard || uint64(off)+uint64(cnt) > nArr {
				return nil, ErrTrigramCorrupt
			}
			ch.ArrOff = off
			ch.ArrLen = uint16(cnt)
		case bitmap.ChunkBitmap:
			if cnt != bitmap.ChunkWords || uint64(off)+bitmap.ChunkWords > nBmp {
				return nil, ErrTrigramCorrupt
			}
			ch.BmpOff = off
		case bitmap.ChunkRun:
			if cnt == 0 || cnt > math.MaxUint16 || uint64(off)+uint64(cnt) > nRun {
				return nil, ErrTrigramCorrupt
			}
			ch.RunOff = off
			ch.RunLen = uint16(cnt)
		default:
			return nil, ErrTrigramCorrupt
		}
		chunks[i] = ch
	}

	for _, e := range entries {
		var sum uint64
		for k := range e.len {
			ch := chunks[e.off+k]
			if k > 0 && ch.Key <= chunks[e.off+k-1].Key {
				return nil, ErrTrigramCorrupt
			}
			sum += uint64(ch.Card)
		}
		if sum != uint64(e.card) {
			return nil, ErrTrigramCorrupt
		}
	}

	arrs := make([]uint16, nArr)
	for i := range int(nArr) {
		arrs[i] = binary.LittleEndian.Uint16(raw[p : p+2])
		p += 2
	}
	bmps := make([]uint64, nBmp)
	for i := range int(nBmp) {
		bmps[i] = binary.LittleEndian.Uint64(raw[p : p+8])
		p += 8
	}
	runs := make([]uint32, nRun)
	for i := range int(nRun) {
		runs[i] = binary.LittleEndian.Uint32(raw[p : p+4])
		p += 4
	}

	// Validate per-chunk container invariants so queries can trust sortedness,
	// non-overlap, bounds, and cardinality without defensive checks on hot paths.
	for _, ch := range chunks {
		switch ch.Kind {
		case bitmap.ChunkArray:
			arr := arrs[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)]
			if uint32(len(arr)) != ch.Card {
				return nil, ErrTrigramCorrupt
			}
			for j := 1; j < len(arr); j++ {
				if arr[j] <= arr[j-1] {
					return nil, ErrTrigramCorrupt
				}
			}
		case bitmap.ChunkBitmap:
			words := bmps[ch.BmpOff : ch.BmpOff+bitmap.ChunkWords]
			var pop uint32
			for _, w := range words {
				pop += uint32(bits.OnesCount64(w))
			}
			if pop != ch.Card {
				return nil, ErrTrigramCorrupt
			}
		case bitmap.ChunkRun:
			rs := runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)]
			var pop uint32
			var prevEnd uint32
			for j, packed := range rs {
				s := uint32(uint16(packed))
				ln := uint32(uint16(packed >> 16))
				e := s + ln
				if e >= bitmap.ChunkSize || (j > 0 && s <= prevEnd) {
					return nil, ErrTrigramCorrupt
				}
				prevEnd = e
				pop += ln + 1
			}
			if pop != ch.Card {
				return nil, ErrTrigramCorrupt
			}
		}
	}

	idx := &TrigramIndex{
		numDocs: numDocs,
		entries: entries,
		arena: bitmap.Arena{
			Chunks:  chunks,
			Arrays:  arrs,
			Bitmaps: bmps,
			Runs:    runs,
		},
	}
	idx.buildTable()
	return idx, nil
}
