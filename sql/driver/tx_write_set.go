package driver

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

// txKeySpan locates one key's bytes inside txWriteSet.keyArena.
type txKeySpan struct {
	off uint32
	len uint32
}

// Keep at most the table shell's key count and bounded key-arena capacity when
// reusing a write set across transactions.
const (
	maxReusableMutations = 256
	maxReusableKeyBytes  = 16 << 10
)

// txWriteSet is one table's pending writes in a transaction: at most one
// entry per primary key, enumerable in first-write order.
//
// Heap entries live in a contiguous value slice paired with a pointer-free
// key arena/span slab and a byte-keyed bytemap index (zero per-row *txMutation
// heap allocations and zero duplicate []string order slice).
//
// Every read goes through get, has, count, and at, and every write through
// insert/insertBytes/appendBulk, truncate, and reset. Entries returned by get
// and at are copies; entry returns an addressable pointer valid only until
// the next insert/append that may reallocate entries. A returned document and
// key stay valid until the transaction finishes or the entry is truncated;
// callers must not modify them.
type txWriteSet struct {
	index    *bytemap.Table[uint32]
	entries  []txMutation
	keyArena []byte
	keySpans []txKeySpan
	// spill, when set, holds every entry and the heap slab fields are empty.
	spill *txSpillSet
	// delta is the spilled set's live-row delta (LenDelta).
	delta int64
	// unique finds the rows that hold a unique value, by position, among the
	// first listed entries.
	unique *uniqueDirectory
	listed int
}

// Len implements txnclock.BinaryKeys for the heap write set.
func (w *txWriteSet) Len() int { return len(w.entries) }

// Key implements txnclock.BinaryKeys for the heap write set without allocation.
func (w *txWriteSet) Key(i int) []byte { return w.keyBytes(i) }

// keyBytes returns a read-only, capacity-capped view of the i-th key in
// first-write order.
func (w *txWriteSet) keyBytes(i int) []byte {
	sp := w.keySpans[i]
	return w.keyArena[sp.off : sp.off+sp.len : sp.off+sp.len]
}

// openUnique returns the directory of the set's unique values.
func (w *txWriteSet) openUnique(ctx context.Context, metas []indexMeta) (*uniqueDirectory, error) {
	n := w.count()
	if w.unique == nil || !w.unique.serves(metas) {
		u, err := newUniqueDirectory(metas, n)
		if err != nil {
			return nil, err
		}
		w.unique, w.listed = u, 0
	}
	for ; w.listed < n; w.listed++ {
		if w.listed&1023 == 1023 {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
		}
		if _, m := w.at(w.listed); !m.remove {
			if err := w.unique.add(w.listed, m.document()); err != nil {
				w.unique = nil
				return nil, err
			}
		}
	}
	return w.unique, nil
}

// replace tells the directory that the entry at position at, now old, becomes
// document. It drops a directory that cannot follow.
func (w *txWriteSet) replace(at int, old *txMutation, document []byte, remove bool) {
	if w.unique == nil || at >= w.listed {
		return
	}
	var err error
	if !old.remove {
		err = w.unique.drop(at, old.document())
	}
	if err == nil && !remove {
		err = w.unique.add(at, document)
	}
	if err != nil {
		w.unique = nil
	}
}

// holds reports whether an entry holds tuple under index x of the directory.
func (w *txWriteSet) holds(x int, tuple []byte) (bool, error) {
	u := w.unique
	t := &u.tables[x]
	if t.count == 0 {
		return false, nil
	}
	hash := u.hash(tuple)
	mask := uint32(len(t.slots) - 1)
	for at := hash & mask; t.slots[at] != 0; at = (at + 1) & mask {
		if uint32(t.slots[at]>>32) != hash {
			continue
		}
		_, m := w.at(int(uint32(t.slots[at])) - 1)
		other, ok, err := appendUniqueTupleKey(u.other[:0], m.document(), u.indexes[x])
		u.other = other
		if err != nil {
			return false, err
		}
		if ok && bytes.Equal(other, tuple) {
			return true, nil
		}
	}
	return false, nil
}

// count reports the number of distinct keys written.
func (w *txWriteSet) count() int {
	if w.spill != nil {
		return int(w.spill.count)
	}
	return len(w.entries)
}

// findIndex returns key's 0-based slot in the heap value slab.
func (w *txWriteSet) findIndex(key string) (int, bool) {
	if w.index == nil {
		return 0, false
	}
	idx, ok := w.index.GetString(key)
	return int(idx), ok
}

// get returns key's pending entry.
func (w *txWriteSet) get(key string) (txMutation, bool) {
	if w.spill != nil {
		return w.spill.get(key)
	}
	if w.index == nil {
		return txMutation{}, false
	}
	if idx, ok := w.index.GetString(key); ok {
		return w.entries[idx], true
	}
	return txMutation{}, false
}

// getAt returns key's first-write position and pending entry in one lookup.
func (w *txWriteSet) getAt(key string) (int, txMutation, bool) {
	if w.spill != nil {
		i, _, ok := w.spill.find(key, w.spill.hash(key))
		if !ok {
			return 0, txMutation{}, false
		}
		return int(i), w.spill.mutationOf(w.spill.entry(i)), true
	}
	if w.index == nil {
		return 0, txMutation{}, false
	}
	if idx, ok := w.index.GetString(key); ok {
		return int(idx), w.entries[idx], true
	}
	return 0, txMutation{}, false
}

// position returns key's place in first-write order.
func (w *txWriteSet) position(key string) (int, bool) {
	if w.spill != nil {
		i, _, ok := w.spill.find(key, w.spill.hash(key))
		return int(i), ok
	}
	if w.index == nil {
		return 0, false
	}
	if idx, ok := w.index.GetString(key); ok {
		return int(idx), true
	}
	return 0, false
}

// has reports whether key has a pending entry.
func (w *txWriteSet) has(key string) bool {
	if w.spill != nil {
		_, ok := w.spill.get(key)
		return ok
	}
	return w.index != nil && w.index.HasString(key)
}

// hasBytes reports whether key has a pending entry without allocating a string.
func (w *txWriteSet) hasBytes(key []byte) bool {
	if w.spill != nil {
		_, ok := w.spill.get(byteview.String(key))
		return ok
	}
	return w.index != nil && w.index.Has(key)
}

// at returns the i-th distinct key in first-write order and its entry.
func (w *txWriteSet) at(i int) (string, txMutation) {
	if w.spill != nil {
		return w.spill.at(i)
	}
	return byteview.String(w.keyBytes(i)), w.entries[i]
}

// entry returns key's mutable entry for the heap set's own writers. The
// returned pointer is valid only until the next insert/append that may
// reallocate entries. A spilled set has no addressable entries.
func (w *txWriteSet) entry(key string) (*txMutation, bool) {
	if w.index == nil {
		return nil, false
	}
	if idx, ok := w.index.GetString(key); ok {
		return &w.entries[idx], true
	}
	return nil, false
}

// reserve pre-sizes the heap slab for n additional entries.
func (w *txWriteSet) reserve(n int) {
	if n <= 0 {
		return
	}
	if w.index == nil {
		w.index = bytemap.NewTable[uint32](n)
	} else {
		w.index.Reserve(len(w.entries) + n)
	}
	w.entries = slices.Grow(w.entries, n)
	w.keySpans = slices.Grow(w.keySpans, n)
}

// growReusable makes room for one more element. append rounds a capacity up,
// and past maxReusableMutations a full batch would lose its storage each time.
func growReusable[T any](s []T) []T {
	if len(s) < cap(s) || len(s) >= maxReusableMutations {
		return s
	}
	grown := make([]T, len(s), min(max(2*len(s), 8), maxReusableMutations))
	copy(grown, s)
	return grown
}

// insertValue appends a new key and entry by value, returning its slot index.
// The caller guarantees key is not already present. Key bytes are copied into
// keyArena and the index arena so callers need not keep key alive.
func (w *txWriteSet) insertValue(key string, entry txMutation) int {
	if w.index == nil {
		w.index = bytemap.NewTable[uint32](0)
	}
	idx := len(w.entries)
	off := uint32(len(w.keyArena))
	w.keyArena = append(w.keyArena, key...)
	w.keySpans = append(growReusable(w.keySpans), txKeySpan{off: off, len: uint32(len(key))})
	w.entries = append(growReusable(w.entries), entry)
	w.index.PutString(key, uint32(idx))
	return idx
}

// insertBytes appends a new binary key and entry by value without allocating a
// string. The caller guarantees key is not already present.
func (w *txWriteSet) insertBytes(key []byte, entry txMutation) int {
	if w.index == nil {
		w.index = bytemap.NewTable[uint32](0)
	}
	idx := len(w.entries)
	off := uint32(len(w.keyArena))
	w.keyArena = append(w.keyArena, key...)
	w.keySpans = append(growReusable(w.keySpans), txKeySpan{off: off, len: uint32(len(key))})
	w.entries = append(growReusable(w.entries), entry)
	w.index.Put(key, uint32(idx))
	return idx
}

// insert adds a new key with entry copied by value. The caller guarantees key
// is not present.
func (w *txWriteSet) insert(key string, entry *txMutation) {
	w.insertValue(key, *entry)
}

// appendBulk appends rows encoded in keyArena/docArena directly into the heap
// value slab without creating a string copy of keyArena or a separate
// []txMutation allocation.
func (w *txWriteSet) appendBulk(
	keyArena []byte,
	keyOffs []uint32,
	docArena []byte,
	docOffs []uint32,
	rows int,
	rev uint64,
) {
	if rows <= 0 {
		return
	}
	baseIdx := len(w.entries)
	baseKeyOff := uint32(len(w.keyArena))
	if w.index == nil {
		w.index = bytemap.NewTable[uint32](max(rows, 4096))
	} else {
		w.index.Reserve(baseIdx + rows)
	}
	w.keyArena = append(w.keyArena, keyArena...)
	w.keySpans = slices.Grow(w.keySpans, rows)[:baseIdx+rows]
	w.entries = slices.Grow(w.entries, rows)[:baseIdx+rows]
	spans := w.keySpans[baseIdx : baseIdx+rows]
	entries := w.entries[baseIdx : baseIdx+rows]
	for r := range rows {
		kStart, kEnd := keyOffs[r], keyOffs[r+1]
		dStart, dEnd := docOffs[r], docOffs[r+1]
		spans[r] = txKeySpan{off: baseKeyOff + kStart, len: kEnd - kStart}
		entries[r] = txMutation{
			bytes:            docArena[dStart:dEnd:dEnd],
			conflictRevision: rev,
		}
		w.index.Put(keyArena[kStart:kEnd], uint32(baseIdx+r))
	}
}

// appendSortedPerm fills dst with slot indices [0..len(entries)) ordered by
// key bytes ascending.
func (w *txWriteSet) appendSortedPerm(dst []uint32) []uint32 {
	n := len(w.entries)
	dst = slices.Grow(dst[:0], n)[:n]
	for i := range n {
		dst[i] = uint32(i)
	}
	slices.SortFunc(dst, func(a, b uint32) int {
		return bytes.Compare(w.keyBytes(int(a)), w.keyBytes(int(b)))
	})
	return dst
}

// truncate drops every key first written at or after position n.
func (w *txWriteSet) truncate(n int) error {
	w.unique = nil
	if w.spill != nil {
		for i := w.count() - 1; i >= n; i-- {
			_, m := w.spill.at(i)
			w.delta -= rowDelta(m)
		}
		return w.spill.truncate(uint64(n))
	}
	if n >= len(w.entries) {
		return nil
	}
	if n == 0 {
		w.clear()
		return nil
	}
	if w.index != nil {
		for i := n; i < len(w.entries); i++ {
			w.index.Delete(w.keyBytes(i))
		}
	}
	w.keyArena = w.keyArena[:w.keySpans[n].off]
	clear(w.entries[n:])
	w.entries = w.entries[:n]
	w.keySpans = w.keySpans[:n]
	return nil
}

// rowDelta is m's contribution to the table's live-row count.
func rowDelta(m txMutation) int64 {
	switch {
	case m.existed && m.remove:
		return -1
	case !m.existed && !m.remove:
		return 1
	}
	return 0
}

// lenDelta reports the live-row delta of the whole set.
func (w *txWriteSet) lenDelta() int64 {
	if w.spill != nil {
		return w.delta
	}
	var delta int64
	for i := range w.entries {
		delta += rowDelta(w.entries[i])
	}
	return delta
}

func (w *txWriteSet) releaseOversized() {
	if cap(w.entries) > maxReusableMutations {
		w.entries = nil
	}
	if cap(w.keySpans) > maxReusableMutations {
		w.keySpans = nil
	}
	if cap(w.keyArena) > maxReusableKeyBytes {
		w.keyArena = nil
	}
	if w.index != nil && w.index.SlotCount() > maxReusableMutations*2 {
		w.index = nil
	}
}

// reset empties the set for a new transaction, keeping bounded storage. A set
// that will not be written drops its index instead.
func (w *txWriteSet) reset(allocate bool) {
	w.spill, w.delta, w.unique, w.listed = nil, 0, nil, 0
	clear(w.entries)
	w.entries = w.entries[:0]
	w.keySpans = w.keySpans[:0]
	w.keyArena = w.keyArena[:0]
	w.releaseOversized()
	if !allocate {
		w.index = nil
		return
	}
	if w.index != nil {
		w.index.Reset()
	}
}

// clear drops every entry and keeps bounded allocated storage.
func (w *txWriteSet) clear() {
	// A spilled set's file regions stay allocated until the transaction
	// ends; the next writes start a fresh heap set.
	w.spill, w.delta, w.unique, w.listed = nil, 0, nil, 0
	clear(w.entries)
	w.entries = w.entries[:0]
	w.keySpans = w.keySpans[:0]
	w.keyArena = w.keyArena[:0]
	if w.index != nil {
		w.index.Reset()
	}
	w.releaseOversized()
}

// errSpilledWriteSetClone reports DDL inside a savepoint after a table's
// write set moved to disk; the pre-DDL backup would copy the whole set.
var errSpilledWriteSetClone = fmt.Errorf("%w: DDL inside a savepoint after a table's pending writes spilled to disk", ErrTransactionTooLarge)

// cloneHeap returns a deep copy whose entries and documents share nothing with
// w. The caller has checked that w is not spilled (ddlSavepointBackupAllowed).
func (w *txWriteSet) cloneHeap() txWriteSet {
	n := len(w.entries)
	if n == 0 {
		return txWriteSet{}
	}
	out := txWriteSet{
		index:    bytemap.NewTable[uint32](n),
		entries:  make([]txMutation, n),
		keyArena: append([]byte(nil), w.keyArena...),
		keySpans: append([]txKeySpan(nil), w.keySpans...),
	}
	for i := range n {
		src := &w.entries[i]
		dst := txMutation{
			remove:           src.remove,
			existed:          src.existed,
			conflictRevision: src.conflictRevision,
		}
		if len(src.document()) != 0 {
			dst.bytes = append([]byte(nil), src.document()...)
		}
		out.entries[i] = dst
		sp := out.keySpans[i]
		out.index.Put(out.keyArena[sp.off:sp.off+sp.len], uint32(i))
	}
	return out
}
