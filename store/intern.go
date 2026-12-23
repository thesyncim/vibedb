package store

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A KeyInterner maps object-key content to dense uint32 identifiers, assigning
// each distinct key the next identifier from zero in first-appearance order.
// Multi-document engines group fields across documents by comparing these
// identifiers instead of key bytes, so interning is always by decoded content:
// two spellings of one key — raw, escaped, or unicode-escaped — receive one
// identifier, exactly as two spellings match one query in Node.Get.
//
// The interner owns its storage. Key bytes are copied into append-only arena
// chunks that are never moved or reallocated in place, so slices returned by
// Key stay valid as the interner grows and interned keys outlive their source
// documents, until an explicit Reset reuses the arena:
//
//	retired chunks (full)             current chunk
//	+---------------+  +-----------+  +-----------+----------+
//	| key | key | k |  | key | key |  | key | key |  spare   |
//	+---------------+  +-----------+  +-----------+----------+
//	   ^ keys[id] views point into chunks; a chunk that cannot
//	     hold the next key is retired in place, never grown, so
//	     no view is ever invalidated.
//
// The zero KeyInterner is empty and ready to use. A KeyInterner is
// not safe for concurrent use.
// internSpan stores an interned entry's content hash and immutable arena span.
// It holds zero Go pointers (16 bytes vs 4-byte hash + 24-byte []byte = 28 bytes),
// keeping descriptor arrays invisible to the Go GC and co-locating hash and
// span in a single cache line.
type internSpan struct {
	hash   uint32
	chunk  uint32
	off    uint32
	length uint32
}

type KeyInterner struct {
	table   []uint32     // open-addressing slots holding id+1; zero marks empty
	spans   []internSpan // id -> hash + pointer-free span inside chunks
	chunk   []byte       // current arena chunk, appended to only within capacity
	chunks  [][]byte     // every arena chunk, retained so Reset can reuse it
	used    int          // chunks selected since construction or the last Reset
	scratch []byte       // decoded spelling of an escaped key, reused per key
	stack   []uint64     // open-object state for AppendKeyIDs, reused per call
}

// The arena grows geometrically between the chunk bounds so small interners
// stay small and large ones amortize allocation; a key longer than the maximum
// still gets a chunk of its own. The table starts small for the same reason
// and doubles at three-quarters load, keeping probe sequences short.
const (
	internMinChunk = 1 << 10
	internMaxChunk = 64 << 10
	internMinTable = 64
)

// Len returns the number of distinct interned keys. Identifiers are dense:
// every id in [0, Len) is assigned.
func (in *KeyInterner) Len() int {
	return len(in.spans)
}

// Key returns the content of an interned key. The slice borrows the
// interner's arena: it remains valid until Reset and must not be modified. An
// unassigned id panics like an out-of-range slice index.
func (in *KeyInterner) Key(id uint32) []byte {
	sp := in.spans[id]
	end := sp.off + sp.length
	return in.chunks[sp.chunk][sp.off:end:end]
}

// Reset removes every interned key while retaining the table, identifier
// arrays, decode scratch, and arena chunks for reuse. IDs assigned after Reset
// start again at zero. Keys and byte slices returned before Reset become
// invalid and must not be read afterward; this is the same destination-reuse
// boundary used by append-style APIs. Reset is allocation-free and makes a
// repeated same-sized interning pass allocation-free after warm-up.
func (in *KeyInterner) Reset() {
	clear(in.table)
	in.spans = in.spans[:0]
	in.chunk = nil
	in.used = 0
	in.scratch = in.scratch[:0]
	in.stack = in.stack[:0]
}

// Reserve pre-sizes the hash table and identifier slices for at least n
// distinct keys without disturbing already-interned entries.
func (in *KeyInterner) Reserve(n int) {
	if n <= 0 {
		return
	}
	if cap(in.spans) < n {
		next := make([]internSpan, len(in.spans), n)
		copy(next, in.spans)
		in.spans = next
	}
	need := uint64(internMinTable)
	const maxTable = uint64(1) << 32
	for need < maxTable && need*3 <= uint64(n)*4 {
		need <<= 1
	}
	if uint64(len(in.table)) < need {
		table := make([]uint32, int(need))
		mask := uint32(need - 1)
		for id, sp := range in.spans {
			slot := sp.hash & mask
			for table[slot] != 0 {
				slot = (slot + 1) & mask
			}
			table[slot] = uint32(id) + 1
		}
		in.table = table
	}
}

// Intern returns key's identifier, assigning the next dense one on first
// appearance. The content is copied, so key may be reused or discarded.
func (in *KeyInterner) Intern(key []byte) uint32 {
	return in.intern(hashKeyContent(key), byteview.String(key))
}

// InternString is Intern for a string key.
func (in *KeyInterner) InternString(key string) uint32 {
	return in.intern(hashKey(key), key)
}

// Lookup returns key's identifier without assigning one.
func (in *KeyInterner) Lookup(key []byte) (uint32, bool) {
	return in.lookup(hashKeyContent(key), byteview.String(key))
}

// LookupString is Lookup for a string key.
func (in *KeyInterner) LookupString(key string) (uint32, bool) {
	return in.lookup(hashKey(key), key)
}

// lookup probes the table for a key with the given content hash. Linear
// probing from the hash's home slot ends at the first empty slot, which an
// insertion never leaves between a key's home and its slot. A slot matches
// only after the stored hash and then the content bytes agree, so hash
// collisions cost a comparison but never mislead.
func (in *KeyInterner) lookup(hash uint32, key string) (uint32, bool) {
	table := in.table
	if len(table) == 0 {
		return 0, false
	}
	mask := uint32(len(table) - 1)
	spans := in.spans
	chunks := in.chunks
	for slot := hash & mask; ; slot = (slot + 1) & mask {
		stored := table[slot]
		if stored == 0 {
			return 0, false
		}
		id := stored - 1
		sp := spans[id]
		if sp.hash == hash && sp.length == uint32(len(key)) &&
			byteview.String(chunks[sp.chunk][sp.off:sp.off+sp.length]) == key {
			return id, true
		}
	}
}

// intern is the shared byte/string implementation: it probes once and reuses
// the empty slot on miss unless the table must grow.
func (in *KeyInterner) intern(hash uint32, key string) uint32 {
	table := in.table
	if len(table) != 0 {
		mask := uint32(len(table) - 1)
		spans := in.spans
		chunks := in.chunks
		for slot := hash & mask; ; slot = (slot + 1) & mask {
			stored := table[slot]
			if stored == 0 {
				return in.insertAt(hash, key, slot, true)
			}
			id := stored - 1
			sp := spans[id]
			if sp.hash == hash && sp.length == uint32(len(key)) &&
				byteview.String(chunks[sp.chunk][sp.off:sp.off+sp.length]) == key {
				return id
			}
		}
	}
	return in.insertAt(hash, key, 0, false)
}

// insertAt assigns the next identifier to a key intern just missed.
func (in *KeyInterner) insertAt(hash uint32, key string, slot uint32, haveSlot bool) uint32 {
	if uint64(len(in.spans)) >= 1<<32-1 {
		// Table slots store id+1 in a uint32; the arena alone makes this
		// unreachable in practice, so the guard only pins the invariant.
		panic("vibedb: KeyInterner exceeds 32-bit identifiers")
	}
	if (len(in.spans)+1)*4 >= len(in.table)*3 {
		in.grow()
		haveSlot = false
	}
	if in.used == 0 || len(in.chunk)+len(key) > cap(in.chunk) {
		in.nextChunk(len(key))
	}
	chunkIdx := uint32(in.used - 1)
	start := uint32(len(in.chunk))
	in.chunk = append(in.chunk, key...)
	in.chunks[chunkIdx] = in.chunk
	id := uint32(len(in.spans))
	in.spans = append(in.spans, internSpan{hash: hash, chunk: chunkIdx, off: start, length: uint32(len(key))})
	if !haveSlot {
		mask := uint32(len(in.table) - 1)
		slot = hash & mask
		for in.table[slot] != 0 {
			slot = (slot + 1) & mask
		}
	}
	in.table[slot] = id + 1
	return id
}

// nextChunk selects reusable arena capacity or allocates one geometrically.
// The scan runs only at chunk boundaries. Swapping an unused chunk forward is
// safe because Reset invalidated every old Key view before chunks are reused.
func (in *KeyInterner) nextChunk(need int) {
	best := -1
	for i := in.used; i < len(in.chunks); i++ {
		if cap(in.chunks[i]) >= need && (best < 0 || cap(in.chunks[i]) < cap(in.chunks[best])) {
			best = i
		}
	}
	if best >= 0 {
		in.chunks[in.used], in.chunks[best] = in.chunks[best], in.chunks[in.used]
		in.chunk = in.chunks[in.used][:0]
		in.used++
		return
	}

	size := max(2*cap(in.chunk), internMinChunk)
	if size > internMaxChunk {
		size = internMaxChunk
	}
	if size < need {
		size = need
	}
	in.chunk = make([]byte, 0, size)
	in.chunks = append(in.chunks, in.chunk)
	in.used++
}

// grow doubles the table and reinserts every id from its stored hash. Only
// slots move; key bytes and identifiers are untouched.
func (in *KeyInterner) grow() {
	size := max(2*len(in.table), internMinTable)
	table := make([]uint32, size)
	mask := uint32(size - 1)
	for id, sp := range in.spans {
		slot := sp.hash & mask
		for table[slot] != 0 {
			slot = (slot + 1) & mask
		}
		table[slot] = uint32(id) + 1
	}
	in.table = table
}

// AppendKeyIDs interns every object key in t and appends the identifiers to
// dst in tape order — the order ObjectIter yields members, outer keys before
// the keys nested under them. It returns the extended slice.
//
// Keys intern by decoded content. An unescaped key's content bytes are its
// decoded form and intern directly; an escaped key decodes into a reusable
// scratch buffer first, so both spellings of one key receive one identifier.
//
// When a key's parent object carries the keys-hashed marker (see
// document.IndexOptions.HashKeys), the key entry's next word already holds
// the content hash enrichment computed, and the walk reuses it: stored hash,
// table probe, one byte comparison, no rehash. Enrichment hashes an escaped
// key's raw spelling, so escaped keys always take the decode path, exactly as
// they always byte-compare in Node.Get. The walk tracks the marker per parent
// through a stack of open object extents because a key entry's own words
// cannot distinguish a stored hash from the default next of an unenriched
// build. Each stack word packs one open object:
//
//	| entry index one past the object's subtree (63 bits) | enriched (1 bit) |
//
// so popping is one shift-and-compare against the walk position, and the
// stack's top is always the current entry's innermost enclosing object.
func (in *KeyInterner) AppendKeyIDs(dst []uint32, t vibejson.Index) []uint32 {
	entries := t.Entries
	if len(entries) == 0 {
		return dst
	}
	src := t.Src
	stack := in.stack[:0]
	// Cache the top of stack in registers so the dominant case (keys inside an
	// open object) pays no slice indexing on every entry.
	var (
		hasTop      bool
		topEnd      uint64
		topEnriched bool
	)
	table := in.table
	spans := in.spans
	chunks := in.chunks
	mask := uint32(len(table) - 1)
	const (
		keyFlagBit     = uint32(document.TapeFlagKey) << document.InfoFlagsShift
		escapedFlagBit = uint32(document.TapeFlagEscaped) << document.InfoFlagsShift
		objectKindBits = uint32(document.Object) << document.InfoKindShift
	)
	for i := range entries {
		e := &entries[i]
		info := e.Info
		if info&keyFlagBit != 0 {
			if hasTop && topEnd <= uint64(i) {
				for len(stack) > 0 && stack[len(stack)-1]>>1 <= uint64(i) {
					stack = stack[:len(stack)-1]
				}
				if len(stack) > 0 {
					w := stack[len(stack)-1]
					topEnd = w >> 1
					topEnriched = w&1 != 0
					stack = stack[:len(stack)-1]
				} else {
					hasTop = false
					topEnriched = false
				}
			}
			content := src[e.Start+1 : e.End-1]
			var (
				hash uint32
				key  string
			)
			if info&escapedFlagBit != 0 {
				in.scratch = vibejson.AppendDecodedJSONString(in.scratch[:0], content)
				hash = hashKeyContent(in.scratch)
				key = byteview.String(in.scratch)
			} else if topEnriched {
				hash = e.Next
				key = byteview.String(content)
			} else {
				hash = hashKeyContent(content)
				key = byteview.String(content)
			}
			var id uint32
			if len(table) != 0 {
				for slot := hash & mask; ; slot = (slot + 1) & mask {
					stored := table[slot]
					if stored == 0 {
						id = in.insertAt(hash, key, slot, true)
						table = in.table
						spans = in.spans
						chunks = in.chunks
						mask = uint32(len(table) - 1)
						break
					}
					cand := stored - 1
					sp := spans[cand]
					if sp.hash == hash && sp.length == uint32(len(key)) &&
						byteview.String(chunks[sp.chunk][sp.off:sp.off+sp.length]) == key {
						id = cand
						break
					}
				}
			} else {
				id = in.insertAt(hash, key, 0, false)
				table = in.table
				spans = in.spans
				chunks = in.chunks
				mask = uint32(len(table) - 1)
			}
			dst = append(dst, id)
			continue
		}
		if info&document.InfoKindMask == objectKindBits {
			if hasTop {
				if topEnd > uint64(i) {
					word := topEnd << 1
					if topEnriched {
						word |= 1
					}
					stack = append(stack, word)
				} else {
					for len(stack) > 0 && stack[len(stack)-1]>>1 <= uint64(i) {
						stack = stack[:len(stack)-1]
					}
				}
			}
			hasTop = true
			topEnd = uint64(i) + uint64(e.Next)
			topEnriched = e.KeysHashed()
		}
	}
	in.stack = stack
	return dst
}
