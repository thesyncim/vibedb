package store

import (
	"github.com/thesyncim/vibejson/x/byteview"
)

// ValueInterner maps distinct raw value spans to dense uint32 identifiers
// backed by an append-only internArena, tracking per-id occurrence counts and
// total distinct bytes. Zero value is ready; not safe for concurrent use.
type ValueInterner struct {
	internArena
	counts []uint32 // id -> occurrences interned so far, saturating at max uint32
	bytes  int64    // total distinct value bytes held across all chunks
}

// Len returns the number of distinct interned values. Identifiers are dense:
// every id in [0, Len) is assigned. This is the dictionary's entry count, the
// numerator of its deduplication ratio against the occurrences it replaced.
func (in *ValueInterner) Len() int {
	return len(in.spans)
}

// Bytes returns the total distinct value bytes the dictionary holds — the sum
// of len(Value(id)) over every id, accumulated as values are interned so the
// accounting never rescans the arena.
func (in *ValueInterner) Bytes() int64 {
	return in.bytes
}

// Reset removes every interned value while retaining the table, span arrays,
// count arrays, and arena chunks for reuse. IDs assigned after Reset start
// again at zero. Byte slices returned before Reset become invalid and must not
// be read afterward.
func (in *ValueInterner) Reset() {
	in.reset()
	in.counts = in.counts[:0]
	in.bytes = 0
}

// Value returns the raw span of an interned value. The slice borrows the
// interner's arena: it remains valid for the interner's lifetime and must not be
// modified. An unassigned id panics like an out-of-range slice index.
func (in *ValueInterner) Value(id uint32) []byte {
	return in.spanBytes(id)
}

// Count returns how many times an interned value has been interned — its
// occurrence count across the corpus, saturating at the uint32 maximum.
func (in *ValueInterner) Count(id uint32) uint32 {
	return in.counts[id]
}

// Intern returns value's identifier, assigning the next dense one on first
// appearance and bumping the occurrence count on every appearance. The raw span
// is copied, so value may be reused or discarded after the call.
func (in *ValueInterner) Intern(value []byte) uint32 {
	return in.intern(hashKeyContent(value), byteview.String(value))
}

// InternString is Intern for a value already held as a string.
func (in *ValueInterner) InternString(value string) uint32 {
	return in.intern(hashKey(value), value)
}

// Lookup returns value's identifier without assigning one or bumping its count.
func (in *ValueInterner) Lookup(value []byte) (uint32, bool) {
	return in.lookup(hashKeyContent(value), byteview.String(value))
}

// intern is the shared byte/string implementation. It probes once and reuses
// the terminal empty slot on miss unless table growth requires rehashing.
func (in *ValueInterner) intern(hash uint32, value string) uint32 {
	id, slot, found, haveSlot := in.probe(hash, value)
	if found {
		if in.counts[id] != ^uint32(0) {
			in.counts[id]++
		}
		return id
	}
	id = in.insertAt(hash, value, slot, haveSlot, "vibedb: ValueInterner exceeds 32-bit identifiers")
	in.counts = append(in.counts, 1)
	in.bytes += int64(len(value))
	return id
}
