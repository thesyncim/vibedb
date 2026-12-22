package tableaccess

import (
	"context"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Publisher applies one table's staged write set as a single atomic
// publication.
type Publisher interface {
	Publish(ctx context.Context, writes *WriteSet) error
}

// DurablePublisher publishes a write set as one durable Update batch: one
// journal record and one generation, all rows or none.
type DurablePublisher struct{ Table *durable.Table }

func (p DurablePublisher) Publish(_ context.Context, ws *WriteSet) error {
	return p.Table.Update(func(batch *durable.WriteBatch) error {
		for _, key := range ws.order {
			e := ws.entries[key]
			if e.deleted {
				if err := batch.Delete(byteview.Bytes(key)); err != nil {
					return err
				}
				continue
			}
			if err := batch.Put(byteview.Bytes(key), ws.doc(e)); err != nil {
				return err
			}
		}
		return nil
	})
}

// HeapPublisher applies a write set to an in-memory table row by row. The
// heap store is single-writer per session, so no reader observes a partial
// set within that session; it has no crash to be atomic against.
type HeapPublisher struct{ Table *store.Table }

func (p HeapPublisher) Publish(_ context.Context, ws *WriteSet) error {
	for _, key := range ws.order {
		e := ws.entries[key]
		var err error
		if e.deleted {
			_, err = p.Table.Delete(key)
		} else {
			_, err = p.Table.Put(key, ws.doc(e))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// WriteSet is one table's staged mutations: the last write per key wins.
// Documents live in one arena, so staging a row copies it once.
type WriteSet struct {
	entries map[string]writeEntry
	order   []string // first-staged order, for deterministic publication
	arena   []byte
}

type writeEntry struct {
	start, end uint32
	deleted    bool
}

func (ws *WriteSet) doc(e writeEntry) []byte { return ws.arena[e.start:e.end:e.end] }

// Len reports the number of keys staged.
func (ws *WriteSet) Len() int { return len(ws.order) }

func (ws *WriteSet) stage(key, doc []byte, deleted bool) {
	if ws.entries == nil {
		ws.entries = make(map[string]writeEntry, 8)
	}
	start := uint32(len(ws.arena))
	ws.arena = append(ws.arena, doc...)
	e := writeEntry{start: start, end: uint32(len(ws.arena)), deleted: deleted}
	if _, seen := ws.entries[byteview.String(key)]; seen {
		ws.entries[byteview.String(key)] = e
		return
	}
	k := string(key)
	ws.entries[k] = e
	ws.order = append(ws.order, k)
}

func (ws *WriteSet) lookup(key []byte) (writeEntry, bool) {
	e, ok := ws.entries[byteview.String(key)]
	return e, ok
}

// LocalTable binds one table of a LocalTxn: a Reader at the transaction's
// read point and the Publisher that commits its writes.
type LocalTable struct {
	Reader    Reader
	Publisher Publisher
}

// LocalTxn is a transaction over local tables: writes are staged in memory,
// readers see them, and Commit publishes each table's write set atomically.
// Atomicity across tables is the owner's job (the SQL driver's transaction
// log); within one table it is the backend's.
type LocalTxn struct {
	tables   map[string]LocalTable
	views    map[string]*overlayReader
	writes   map[string]*WriteSet
	names    []string
	readOnly bool
	done     bool
}

// NewLocalTxn opens a transaction over tables.
func NewLocalTxn(tables map[string]LocalTable, readOnly bool) *LocalTxn {
	return &LocalTxn{tables: tables, readOnly: readOnly}
}

func (t *LocalTxn) Reader(table string) (Reader, error) {
	if t.done {
		return nil, ErrTxnDone
	}
	if v := t.views[table]; v != nil {
		return v, nil
	}
	lt, ok := t.tables[table]
	if !ok {
		return nil, ErrUnknownTable
	}
	if t.views == nil {
		t.views = make(map[string]*overlayReader, 2)
	}
	v := &overlayReader{base: lt.Reader, writes: t.writeSet(table)}
	t.views[table] = v
	return v, nil
}

func (t *LocalTxn) Writer(table string) (Writer, error) {
	if t.done {
		return nil, ErrTxnDone
	}
	if t.readOnly {
		return nil, ErrReadOnly
	}
	if _, ok := t.tables[table]; !ok {
		return nil, ErrUnknownTable
	}
	return &localWriter{txn: t, writes: t.writeSet(table)}, nil
}

func (t *LocalTxn) writeSet(table string) *WriteSet {
	if ws := t.writes[table]; ws != nil {
		return ws
	}
	if t.writes == nil {
		t.writes = make(map[string]*WriteSet, 2)
	}
	ws := &WriteSet{}
	t.writes[table] = ws
	t.names = append(t.names, table)
	return ws
}

// Commit publishes every table's writes in the order the tables were first
// touched.
func (t *LocalTxn) Commit(ctx context.Context) error {
	if t.done {
		return ErrTxnDone
	}
	t.done = true
	for _, name := range t.names {
		ws := t.writes[name]
		if ws.Len() == 0 {
			continue
		}
		if err := t.tables[name].Publisher.Publish(ctx, ws); err != nil {
			return err
		}
	}
	return nil
}

func (t *LocalTxn) Rollback() error {
	if t.done {
		return ErrTxnDone
	}
	t.done = true
	return nil
}

type localWriter struct {
	txn    *LocalTxn
	writes *WriteSet
}

func (w *localWriter) Put(_ context.Context, key, doc []byte) error {
	if w.txn.done {
		return ErrTxnDone
	}
	w.writes.stage(key, doc, false)
	return nil
}

func (w *localWriter) Delete(_ context.Context, key []byte) error {
	if w.txn.done {
		return ErrTxnDone
	}
	w.writes.stage(key, nil, true)
	return nil
}

// overlayReader shows a base reader with the transaction's writes applied.
// With no writes it forwards every call, so an untouched table costs one
// extra indirect call per batch.
type overlayReader struct {
	base   Reader
	writes *WriteSet

	one   [1][]byte
	found [1]bool
	merge mergeState
}

func (r *overlayReader) Ordered() bool { return r.base.Ordered() }

func (r *overlayReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	if r.writes.Len() == 0 {
		return r.base.Get(ctx, keys, dst, found)
	}
	_, lending := r.base.(interface{ lends() bool })
	for i, key := range keys {
		if e, ok := r.writes.lookup(key); ok {
			found[i] = !e.deleted
			if !e.deleted {
				// Match the base's batch mode: a lending base fills dst with
				// views, so staged rows are lent too (valid until the next
				// write through this transaction).
				if lending {
					dst.appendBorrowed(key, r.writes.doc(e))
				} else {
					dst.Append(key, r.writes.doc(e))
				}
			}
			continue
		}
		r.one[0] = key
		if err := r.base.Get(ctx, r.one[:], dst, r.found[:]); err != nil {
			r.one[0] = nil
			return err
		}
		found[i] = r.found[0]
	}
	r.one[0] = nil
	return nil
}

// mergeState is the scan-time merge of base rows and staged puts.
type mergeState struct {
	staged    []string // staged puts inside the span, sorted
	next      int
	out       RowBatch
	batchRows int
	sink      Sink
	ordered   bool
	merge     Sink
	push      *Pushdown
	one       RowBatch // a staged row on its way through push
	eval      PushEval
}

func (r *overlayReader) Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error {
	if r.writes.Len() == 0 {
		return r.base.Scan(ctx, span, push, batchRows, sink)
	}
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	m := &r.merge
	m.staged = m.staged[:0]
	for _, key := range r.writes.order {
		if e := r.writes.entries[key]; !e.deleted && span.Contains(byteview.Bytes(key)) {
			m.staged = append(m.staged, key)
		}
	}
	sort.Strings(m.staged)
	m.next, m.batchRows, m.sink, m.ordered, m.push = 0, batchRows, sink, r.base.Ordered(), push
	m.out.Reset()
	if m.merge == nil {
		m.merge = r.mergeBatch
	}
	// The base applies push to its own rows; staged rows pass through it in
	// emit. A base row a staged write shadows is skipped whether or not the
	// base kept it.
	err := r.base.Scan(ctx, span, push, batchRows, m.merge)
	if err == nil {
		// Staged puts after the last base row (or every staged put when the
		// base is unordered).
		for ; m.next < len(m.staged) && err == nil; m.next++ {
			err = r.emit(byteview.Bytes(m.staged[m.next]), nil, true)
		}
	}
	if err == nil && m.out.Len() > 0 {
		err = sink(&m.out)
	}
	m.sink, m.push = nil, nil
	m.out.Reset()
	m.staged = slices.Clip(m.staged[:0])
	if err == ErrStop {
		return nil
	}
	return err
}

func (r *overlayReader) mergeBatch(b *RowBatch) error {
	m := &r.merge
	for i := 0; i < b.Len(); i++ {
		key := b.Key(i)
		if m.ordered {
			for m.next < len(m.staged) && m.staged[m.next] < byteview.String(key) {
				if err := r.emit(byteview.Bytes(m.staged[m.next]), nil, true); err != nil {
					return err
				}
				m.next++
			}
		}
		if _, staged := r.writes.lookup(key); staged {
			// The staged row (or its deletion) replaces the base row; an
			// ordered merge emits it in place, an unordered one at the end.
			if m.ordered && m.next < len(m.staged) && m.staged[m.next] == byteview.String(key) {
				if err := r.emit(key, nil, true); err != nil {
					return err
				}
				m.next++
			}
			continue
		}
		if err := r.emit(key, b.Doc(i), false); err != nil {
			return err
		}
	}
	return nil
}

func (r *overlayReader) emit(key, doc []byte, fromWrites bool) error {
	m := &r.merge
	if fromWrites {
		e, _ := r.writes.lookup(key)
		doc = r.writes.doc(e)
		if m.push != nil {
			m.one.Reset()
			m.one.Append(key, doc)
			if err := m.eval.Apply(m.push, &m.one, 0); err != nil {
				return err
			}
			if m.one.Len() == 0 {
				return nil
			}
			key, doc = m.one.Key(0), m.one.Doc(0)
		}
	}
	m.out.Append(key, doc)
	if m.out.Len() < m.batchRows {
		return nil
	}
	if err := m.sink(&m.out); err != nil {
		return err
	}
	m.out.Reset()
	return nil
}
