package driver

import (
	"bytes"
	"context"
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"
)

// txWriteSet is one table's pending writes in a transaction: at most one
// entry per primary key, enumerable in first-write order.
//
// Every read goes through get, has, count, and at, and every write through
// put, truncate, and reset, so the representation behind them can change
// without touching callers. Entries are returned by value: a caller never
// holds a pointer into the set, and a later write can never be observed
// through an earlier read. A returned document and key stay valid until the
// transaction finishes; callers must not modify them.
type txWriteSet struct {
	pending map[string]*txMutation
	order   []string
	// spill, when set, holds every entry and pending and order are empty.
	spill *txSpillSet
	// delta is the spilled set's live-row delta (LenDelta).
	delta int64
	// unique finds the rows that hold a unique value, by position, among the
	// first listed entries.
	unique *uniqueDirectory
	listed int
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
	return len(w.order)
}

// get returns key's pending entry.
func (w *txWriteSet) get(key string) (txMutation, bool) {
	if w.spill != nil {
		return w.spill.get(key)
	}
	if m, ok := w.pending[key]; ok {
		return *m, true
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
	if m, ok := w.pending[key]; ok {
		return m.at, *m, true
	}
	return 0, txMutation{}, false
}

// position returns key's place in first-write order.
func (w *txWriteSet) position(key string) (int, bool) {
	if w.spill != nil {
		i, _, ok := w.spill.find(key, w.spill.hash(key))
		return int(i), ok
	}
	if m, ok := w.pending[key]; ok {
		return m.at, true
	}
	return 0, false
}

// has reports whether key has a pending entry.
func (w *txWriteSet) has(key string) bool {
	if w.spill != nil {
		_, ok := w.spill.get(key)
		return ok
	}
	_, ok := w.pending[key]
	return ok
}

// hasBytes reports whether key has a pending entry without allocating a string.
func (w *txWriteSet) hasBytes(key []byte) bool {
	return w.has(byteview.String(key))
}

// at returns the i-th distinct key in first-write order and its entry.
func (w *txWriteSet) at(i int) (string, txMutation) {
	if w.spill != nil {
		return w.spill.at(i)
	}
	key := w.order[i]
	return key, *w.pending[key]
}

// entry returns key's mutable entry for the heap set's own writers. A spilled
// set has no addressable entries; its writers use put and restore.
func (w *txWriteSet) entry(key string) (*txMutation, bool) {
	m, ok := w.pending[key]
	return m, ok
}

// insert adds a new key with entry. The caller owns key's storage for the
// life of the transaction and guarantees key is not present.
func (w *txWriteSet) insert(key string, entry *txMutation) {
	if w.pending == nil {
		w.pending = make(map[string]*txMutation)
	}
	entry.at = len(w.order)
	w.pending[key] = entry
	w.order = append(w.order, key)
}

// truncate drops every key first written at or after position n, returning
// each dropped entry to recycle.
func (w *txWriteSet) truncate(n int, recycle func(*txMutation)) error {
	w.unique = nil
	if w.spill != nil {
		for i := w.count() - 1; i >= n; i-- {
			_, m := w.spill.at(i)
			w.delta -= rowDelta(m)
		}
		return w.spill.truncate(uint64(n))
	}
	for i := n; i < len(w.order); i++ {
		if recycle != nil {
			recycle(w.pending[w.order[i]])
		}
		delete(w.pending, w.order[i])
		w.order[i] = ""
	}
	if n < len(w.order) {
		w.order = w.order[:n]
	}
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
	for _, m := range w.pending {
		delta += rowDelta(*m)
	}
	return delta
}

// Keep at most the table shell's key count and 64 KiB of row buffers.
// Charge capacity so a short overwrite cannot hide a large allocation.
const (
	maxReusableMutations = 256
	maxReusableRowBytes  = 64 << 10
)

type mutationPool struct {
	entries  []*txMutation
	retained int
}

func (p *mutationPool) put(m *txMutation) {
	if m == nil || len(p.entries) >= maxReusableMutations || cap(m.bytes) > 2048 ||
		cap(m.bytes) > maxReusableRowBytes-p.retained {
		return
	}
	p.retained += cap(m.bytes)
	p.entries = append(p.entries, m)
}

func (p *mutationPool) take() *txMutation {
	n := len(p.entries)
	if n == 0 {
		return new(txMutation)
	}
	m := p.entries[n-1]
	p.entries[n-1] = nil
	p.entries = p.entries[:n-1]
	p.retained -= cap(m.bytes)
	return m
}

// Reverse insertion order pairs repeated batches with their original buffers.
func (w *txWriteSet) recycle(pool mutationPool) mutationPool {
	if len(w.order) <= maxReusableMutations {
		for i := len(w.order) - 1; i >= 0; i-- {
			pool.put(w.pending[w.order[i]])
		}
	}
	return pool
}

// reset empties the set for a new transaction, keeping its storage. A set
// that will not be written drops its map instead.
func (w *txWriteSet) reset(allocate bool) {
	w.spill, w.delta, w.unique = nil, 0, nil
	clear(w.order)
	w.order = w.order[:0]
	switch {
	case !allocate:
		w.pending = nil
	case w.pending == nil:
		w.pending = make(map[string]*txMutation)
	default:
		clear(w.pending)
	}
}

// clear drops every entry and keeps the allocated storage.
func (w *txWriteSet) clear() {
	// A spilled set's file regions stay allocated until the transaction
	// ends; the next writes start a fresh heap set.
	w.spill, w.delta, w.unique = nil, 0, nil
	clear(w.pending)
	clear(w.order)
	w.order = w.order[:0]
}

// errSpilledWriteSetClone reports DDL inside a savepoint after a table's
// write set moved to disk; the pre-DDL backup would copy the whole set.
var errSpilledWriteSetClone = fmt.Errorf("%w: DDL inside a savepoint after a table's pending writes spilled to disk", ErrTransactionTooLarge)

// cloneHeap returns a deep copy whose entries and documents share nothing with
// w. The caller has checked that w is not spilled (ddlSavepointBackupAllowed).
func (w *txWriteSet) cloneHeap() txWriteSet {
	out := txWriteSet{
		pending: make(map[string]*txMutation, len(w.pending)),
		order:   append([]string(nil), w.order...),
	}
	for k, m := range w.pending {
		out.pending[k] = cloneTxMutation(m)
	}
	return out
}
