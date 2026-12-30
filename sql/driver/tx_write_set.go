package driver

import (
	"bytes"
	"context"

	"github.com/thesyncim/vibedb-ext/txspill"
)

type txKeySpan = txspill.KeySpan

const (
	maxReusableMutations = txspill.MaxReusableMutations
	maxReusableKeyBytes  = txspill.MaxReusableKeyBytes
)

var rowDelta = txspill.RowDelta

// txWriteSet wraps txspill.WriteSet with the driver's unique-value directory.
type txWriteSet struct {
	txspill.WriteSet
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
		if _, m := w.at(w.listed); !m.Remove {
			if err := w.unique.add(w.listed, m.Document()); err != nil {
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
	if !old.Remove {
		err = w.unique.drop(at, old.Document())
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
		other, ok, err := appendUniqueTupleKey(u.other[:0], m.Document(), u.indexes[x])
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

func (w *txWriteSet) keyBytes(i int) []byte            { return w.KeyBytes(i) }
func (w *txWriteSet) count() int                       { return w.Count() }
func (w *txWriteSet) findIndex(key string) (int, bool) { return w.FindIndex(key) }
func (w *txWriteSet) get(key string) (txMutation, bool) {
	return w.Get(key)
}
func (w *txWriteSet) getAt(key string) (int, txMutation, bool) {
	return w.GetAt(key)
}
func (w *txWriteSet) position(key string) (int, bool) { return w.Position(key) }
func (w *txWriteSet) has(key string) bool             { return w.Has(key) }
func (w *txWriteSet) hasBytes(key []byte) bool        { return w.HasBytes(key) }
func (w *txWriteSet) at(i int) (string, txMutation)   { return w.At(i) }
func (w *txWriteSet) entry(key string) (*txMutation, bool) {
	return w.Entry(key)
}
func (w *txWriteSet) reserve(n int)                                { w.Reserve(n) }
func (w *txWriteSet) insertValue(key string, entry txMutation) int { return w.InsertValue(key, entry) }
func (w *txWriteSet) insertBytes(key []byte, entry txMutation) int { return w.InsertBytes(key, entry) }
func (w *txWriteSet) insert(key string, entry *txMutation)         { w.Insert(key, entry) }
func (w *txWriteSet) appendBulk(keyArena []byte, keyOffs []uint32, docArena []byte, docOffs []uint32, rows int, rev uint64) {
	w.AppendBulk(keyArena, keyOffs, docArena, docOffs, rows, rev)
}
func (w *txWriteSet) appendSortedPerm(dst []uint32) []uint32 { return w.AppendSortedPerm(dst) }
func (w *txWriteSet) truncate(n int) error {
	w.unique = nil
	return w.Truncate(n)
}
func (w *txWriteSet) lenDelta() int64   { return w.LenDelta() }
func (w *txWriteSet) releaseOversized() { w.ReleaseOversized() }
func (w *txWriteSet) reset(allocate bool) {
	w.unique, w.listed = nil, 0
	w.Reset(allocate)
}
func (w *txWriteSet) clear() {
	w.unique, w.listed = nil, 0
	w.Clear()
}
func (w *txWriteSet) cloneHeap() txWriteSet {
	return txWriteSet{WriteSet: w.CloneHeap()}
}
