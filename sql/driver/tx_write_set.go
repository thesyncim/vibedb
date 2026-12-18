package driver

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
}

// count reports the number of distinct keys written.
func (w *txWriteSet) count() int { return len(w.order) }

// get returns key's pending entry.
func (w *txWriteSet) get(key string) (txMutation, bool) {
	if m, ok := w.pending[key]; ok {
		return *m, true
	}
	return txMutation{}, false
}

// has reports whether key has a pending entry.
func (w *txWriteSet) has(key string) bool {
	_, ok := w.pending[key]
	return ok
}

// at returns the i-th distinct key in first-write order and its entry.
func (w *txWriteSet) at(i int) (string, txMutation) {
	key := w.order[i]
	return key, *w.pending[key]
}

// keys returns the written keys in first-write order. The slice is owned by
// the set and valid until its next write.
func (w *txWriteSet) keys() []string { return w.order }

// entry returns key's mutable entry for the set's own writers.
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
	w.pending[key] = entry
	w.order = append(w.order, key)
}

// truncate drops every key first written at or after position n, returning
// each dropped entry to recycle.
func (w *txWriteSet) truncate(n int, recycle func(*txMutation)) {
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
}

// recycle appends up to 32 small entries of a finished set to reusable. A
// large set recycles nothing: walking it would cost more than it saves.
func (w *txWriteSet) recycle(reusable []*txMutation) []*txMutation {
	if len(w.pending) > 32 {
		return reusable
	}
	for _, m := range w.pending {
		if m.reusableMutation() && len(reusable) < 32 {
			reusable = append(reusable, m)
		}
	}
	return reusable
}

// reset empties the set for a new transaction, keeping its storage. A set
// that will not be written drops its map instead.
func (w *txWriteSet) reset(allocate bool) {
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
	clear(w.pending)
	clear(w.order)
	w.order = w.order[:0]
}

// clone returns a deep copy whose entries and documents share nothing with w.
func (w *txWriteSet) clone() txWriteSet {
	out := txWriteSet{
		pending: make(map[string]*txMutation, len(w.pending)),
		order:   append([]string(nil), w.order...),
	}
	for k, m := range w.pending {
		out.pending[k] = cloneTxMutation(m)
	}
	return out
}
