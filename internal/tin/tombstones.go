package tin

import "math/bits"

// Tombstones is a chunked copy-on-write set of dead base ordinals, shared by
// every index of one layered build (one ordinal space serves several
// indexes). A derived set shares its parent's chunks and copies a chunk the
// first time it sets a bit there, so a derivation costs one pointer per
// chunk and a mutation one chunk, never the whole set. Derivation chains may
// branch (a build derives from the nearest cached generation in either
// direction), which is why every set is its own copy-on-write view and never
// a shared append log; along any derivation edge the set only grows.
//
// A set is mutated only while its build is being derived and is immutable
// once published, so readers probe it without synchronization. The nil set
// is empty.
type Tombstones struct {
	chunks []*tombChunk
	count  int
}

const (
	// tombChunkShift sizes a chunk at 4096 ordinals (512 bytes): one
	// single-row write tombstones up to a leaf (256 rows) of neighbouring
	// ordinals, which a chunk this size copies once.
	tombChunkShift = 12
	tombChunkWords = 1 << (tombChunkShift - 6)
)

// tombChunk is one copy-on-write run of the bitset; owner is the only set
// allowed to mutate it in place.
type tombChunk struct {
	owner *Tombstones
	words [tombChunkWords]uint64
}

// Derive returns a new set sharing every chunk of t (nil t derives an empty
// set). t must not be mutated afterwards.
func (t *Tombstones) Derive() *Tombstones {
	d := &Tombstones{}
	if t != nil {
		d.chunks = append([]*tombChunk(nil), t.chunks...)
		d.count = t.count
	}
	return d
}

// Has reports whether ord is dead. It is the liveness probe every pruned
// kernel runs on an already decoded id: two bounds checks and one word.
func (t *Tombstones) Has(ord DocID) bool {
	if t == nil {
		return false
	}
	c := uint64(ord) >> tombChunkShift
	if c >= uint64(len(t.chunks)) {
		return false
	}
	ch := t.chunks[c]
	return ch != nil && ch.words[(uint64(ord)>>6)&(tombChunkWords-1)]&(1<<(uint64(ord)&63)) != 0
}

// Set marks ord dead, reporting whether it was live before. Only a newly
// set ordinal adjusts the layered statistics.
func (t *Tombstones) Set(ord DocID) bool {
	c := uint64(ord) >> tombChunkShift
	for uint64(len(t.chunks)) <= c {
		t.chunks = append(t.chunks, nil)
	}
	ch := t.chunks[c]
	w, bit := (uint64(ord)>>6)&(tombChunkWords-1), uint64(1)<<(uint64(ord)&63)
	if ch != nil && ch.words[w]&bit != 0 {
		return false
	}
	switch {
	case ch == nil:
		ch = &tombChunk{owner: t}
		t.chunks[c] = ch
	case ch.owner != t:
		cp := &tombChunk{owner: t, words: ch.words}
		t.chunks[c] = cp
		ch = cp
	}
	ch.words[w] |= bit
	t.count++
	return true
}

// Count returns the number of dead ordinals.
func (t *Tombstones) Count() int {
	if t == nil {
		return 0
	}
	return t.count
}

// appendRange appends the dead ordinals in [lo, hi), ascending.
func (t *Tombstones) appendRange(lo, hi DocID, out []DocID) []DocID {
	if t == nil || lo >= hi {
		return out
	}
	for c := uint64(lo) >> tombChunkShift; c < uint64(len(t.chunks)) && c<<tombChunkShift < uint64(hi); c++ {
		ch := t.chunks[c]
		if ch == nil {
			continue
		}
		for w, word := range ch.words {
			for word != 0 {
				ord := DocID(c<<tombChunkShift | uint64(w)<<6 | uint64(bits.TrailingZeros64(word)))
				word &= word - 1
				if ord >= hi {
					return out
				}
				if ord >= lo {
					out = append(out, ord)
				}
			}
		}
	}
	return out
}
