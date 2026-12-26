package vgraph

import "sync/atomic"

// nextTombstoneOwner mints unique monotonic ownership tokens for copy-on-write
// Tombstones sets so shared chunks never retain pointers to ancestor
// *Tombstones structs or superseded chunks.
var nextTombstoneOwner atomic.Uint64

// Tombstones is a self-contained, chunked copy-on-write bitset of dead base
// CSR edge ordinals (uint64).
//
// Each chunk spans 4096 ordinals (64 uint64 words = 512 bytes). Derived sets
// share all unchanged chunk pointers with their parent and copy a chunk only
// on the first mutation targeting that chunk. Once published inside an
// immutable DeltaOverlay, readers probe Has concurrently without locks and with
// zero heap allocations. A nil *Tombstones represents the empty set.
type Tombstones struct {
	ownerID uint64
	chunks  []*tombChunk
	count   uint64
}

const (
	tombChunkShift = 12
	tombChunkWords = 1 << (tombChunkShift - 6) // 64 uint64 words = 4096 bits
)

type tombChunk struct {
	owner uint64
	words [tombChunkWords]uint64
}

// Derive returns a new Tombstones sharing every chunk pointer of t with a
// fresh ownership token. t must not be mutated after Derive is called.
// A nil receiver derives an empty set.
func (t *Tombstones) Derive() *Tombstones {
	d := &Tombstones{
		ownerID: nextTombstoneOwner.Add(1),
	}
	if t != nil {
		if len(t.chunks) > 0 {
			d.chunks = make([]*tombChunk, len(t.chunks))
			copy(d.chunks, t.chunks)
		}
		d.count = t.count
	}
	return d
}

// Has reports whether ord is tombstoned. Safe for concurrent lock-free reads;
// performs two bounds checks and one word load with zero allocations.
func (t *Tombstones) Has(ord uint64) bool {
	if t == nil {
		return false
	}
	c := ord >> tombChunkShift
	if c >= uint64(len(t.chunks)) {
		return false
	}
	ch := t.chunks[c]
	return ch != nil && (ch.words[(ord>>6)&(tombChunkWords-1)]&(uint64(1)<<(ord&63))) != 0
}

// Set marks ord as tombstoned, reporting whether it transitioned from live to
// tombstoned. Mutates a chunk in place only if owned by t's token; otherwise
// clones that single 512-byte chunk (copy-on-write).
func (t *Tombstones) Set(ord uint64) bool {
	if t.ownerID == 0 {
		t.ownerID = nextTombstoneOwner.Add(1)
	}
	c := ord >> tombChunkShift
	if c >= uint64(len(t.chunks)) {
		const maxInt = uint64(^uint(0) >> 1)
		if c >= maxInt {
			panic("vgraph: tombstone chunk index overflows int")
		}
		needed := int(c) + 1
		newCap := max(needed, len(t.chunks)*2)
		if newCap < needed {
			newCap = needed
		}
		grown := make([]*tombChunk, needed, newCap)
		copy(grown, t.chunks)
		t.chunks = grown
	}
	ch := t.chunks[c]
	w := (ord >> 6) & (tombChunkWords - 1)
	bit := uint64(1) << (ord & 63)
	if ch != nil && (ch.words[w]&bit) != 0 {
		return false
	}
	switch {
	case ch == nil:
		ch = &tombChunk{owner: t.ownerID}
		t.chunks[c] = ch
	case ch.owner != t.ownerID:
		cp := &tombChunk{owner: t.ownerID, words: ch.words}
		t.chunks[c] = cp
		ch = cp
	}
	ch.words[w] |= bit
	t.count++
	return true
}

// Count returns the number of tombstoned ordinals.
func (t *Tombstones) Count() uint64 {
	if t == nil {
		return 0
	}
	return t.count
}

// sharedChunkCount reports how many non-nil chunk pointers are shared identically
// between t and other (used by CoW sharing tests).
func (t *Tombstones) sharedChunkCount(other *Tombstones) int {
	if t == nil || other == nil {
		return 0
	}
	limit := min(len(t.chunks), len(other.chunks))
	shared := 0
	for i := range limit {
		if t.chunks[i] != nil && t.chunks[i] == other.chunks[i] {
			shared++
		}
	}
	return shared
}
