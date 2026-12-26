package tableaccess

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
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
		for i := range ws.order.Len() {
			key := ws.order.Get(i)
			e, _ := ws.lookup(key)
			if e.deleted {
				if err := batch.Delete(key); err != nil {
					return err
				}
				continue
			}
			if err := batch.Put(key, ws.doc(e)); err != nil {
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
	for i := range ws.order.Len() {
		key := ws.order.Get(i)
		e, _ := ws.lookup(key)
		var err error
		if e.deleted {
			_, err = p.Table.Delete(byteview.String(key))
		} else {
			_, err = p.Table.Put(byteview.String(key), ws.doc(e))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// writeLog is a transaction's staged writes in the order they were made, over
// all its tables. A row written twice has two versions, linked newest first,
// so a scan reads the version of its start and a rollback to a mark drops the
// versions made since.
type writeLog struct {
	txn      *LocalTxn
	versions []writeVersion
}

type writeVersion struct {
	table      *WriteSet // nil when owned by LocalTxn (use tableIdx)
	tableIdx   uint32
	orderIdx   uint32 // index into table.order
	start, end uint32 // document in the table's arena
	prior      int32  // the row's version before this one, or -1
	deleted    bool
}

// WriteSet is one table's staged writes. Documents and keys live in contiguous
// pointer-free arenas, so staging a row copies each once with zero GC key
// pointers.
type WriteSet struct {
	log      *writeLog
	tableIdx uint32
	latest   bytemap.Table[int32] // newest version of each row written
	order    bytemap.OrderedSlab  // first-staged order, for deterministic publication
	arena    []byte
}

func (ws *WriteSet) doc(v writeVersion) []byte { return ws.arena[v.start:v.end:v.end] }

// Len reports the number of rows staged.
func (ws *WriteSet) Len() int { return ws.order.Len() }

func (ws *WriteSet) stage(key, doc []byte, deleted bool) {
	if ws.latest.SlotCount() == 0 {
		ws.latest.Reserve(8)
	}
	v := writeVersion{tableIdx: ws.tableIdx, start: uint32(len(ws.arena)), prior: -1, deleted: deleted}
	if ws.log.txn == nil {
		v.table = ws
	}
	ws.arena = append(ws.arena, doc...)
	v.end = uint32(len(ws.arena))
	nextIdx := int32(len(ws.log.versions))
	if at, seen := ws.latest.Put(key, nextIdx); seen {
		v.prior = at
		v.orderIdx = ws.log.versions[at].orderIdx
	} else {
		v.orderIdx = uint32(ws.order.Len())
		ws.order.Append(key)
	}
	ws.log.versions = append(ws.log.versions, v)
}

// at returns the version of key among the first upTo writes of the log.
func (ws *WriteSet) at(key []byte, upTo int) (writeVersion, bool) {
	i, ok := ws.latest.Get(key)
	for ok && int(i) >= upTo {
		i = ws.log.versions[i].prior
		ok = i >= 0
	}
	if !ok {
		return writeVersion{}, false
	}
	return ws.log.versions[i], true
}

func (ws *WriteSet) lookup(key []byte) (writeVersion, bool) {
	return ws.at(key, len(ws.log.versions))
}

// rollback drops every version from mark on.
func (l *writeLog) rollback(mark int) {
	for i := len(l.versions) - 1; i >= mark; i-- {
		v := &l.versions[i]
		ws := v.table
		if ws == nil {
			ws = &l.txn.entries[v.tableIdx].writes
		}
		key := ws.order.Get(int(v.orderIdx))
		if v.prior >= 0 {
			ws.latest.Put(key, v.prior)
		} else {
			ws.latest.Delete(key)
			ws.order.Truncate(int(v.orderIdx))
		}
	}
	clear(l.versions[mark:])
	l.versions = l.versions[:mark]
}

// LocalTable binds one table of a LocalTxn: a Reader at the transaction's
// read point and the Publisher that commits its writes.
type LocalTable struct {
	Reader    Reader
	Publisher Publisher
}

type localTxnTable struct {
	name   string
	view   *overlayReader
	writes WriteSet
}

// LocalTxn is a transaction over local tables: writes are staged in memory,
// readers see them, and Commit publishes each table's write set atomically.
// Atomicity across tables is the owner's job (the SQL driver's transaction
// log); within one table it is the backend's.
type LocalTxn struct {
	tables   map[string]LocalTable
	idx      bytemap.Table[uint32] // lazy: table name -> index into entries
	entries  []localTxnTable
	log      writeLog
	readOnly bool
	done     bool
}

// NewLocalTxn opens a transaction over tables.
func NewLocalTxn(tables map[string]LocalTable, readOnly bool) *LocalTxn {
	t := &LocalTxn{tables: tables, readOnly: readOnly}
	t.log.txn = t
	return t
}

func (t *LocalTxn) ensureTable(table string) (uint32, error) {
	if idx, ok := t.idx.GetString(table); ok {
		return idx, nil
	}
	lt, ok := t.tables[table]
	if !ok {
		return 0, ErrUnknownTable
	}
	if t.log.txn == nil {
		t.log.txn = t
	}
	idx := uint32(len(t.entries))
	t.entries = append(t.entries, localTxnTable{
		name:   table,
		writes: WriteSet{log: &t.log, tableIdx: idx},
	})
	t.entries[idx].view = &overlayReader{base: lt.Reader, txn: t, tableIdx: idx}
	t.idx.PutString(table, idx)
	return idx, nil
}

func (t *LocalTxn) Reader(table string) (Reader, error) {
	if t.done {
		return nil, ErrTxnDone
	}
	idx, err := t.ensureTable(table)
	if err != nil {
		return nil, err
	}
	return t.entries[idx].view, nil
}

func (t *LocalTxn) Writer(table string) (Writer, error) {
	if t.done {
		return nil, ErrTxnDone
	}
	if t.readOnly {
		return nil, ErrReadOnly
	}
	idx, err := t.ensureTable(table)
	if err != nil {
		return nil, err
	}
	return &localWriter{txn: t, view: t.entries[idx].view, tableIdx: idx}, nil
}

// Commit publishes every table's writes in the order the tables were first
// touched.
func (t *LocalTxn) Commit(ctx context.Context) error {
	if t.done {
		return ErrTxnDone
	}
	t.done = true
	for i := range t.entries {
		e := &t.entries[i]
		if e.writes.Len() == 0 {
			continue
		}
		if err := t.tables[e.name].Publisher.Publish(ctx, &e.writes); err != nil {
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

// Mark returns the point the transaction's writes have reached.
func (t *LocalTxn) Mark(context.Context) (Mark, error) {
	if t.done {
		return Mark{}, ErrTxnDone
	}
	return Mark{At: uint64(len(t.log.versions))}, nil
}

// RollbackTo undoes every write made since mark.
func (t *LocalTxn) RollbackTo(_ context.Context, mark Mark) error {
	if t.done {
		return ErrTxnDone
	}
	if mark.At > uint64(len(t.log.versions)) {
		return ErrMarkGone
	}
	t.log.rollback(int(mark.At))
	return nil
}

// Release does nothing: a mark is a position and holds nothing.
func (t *LocalTxn) Release(context.Context, Mark) error { return nil }

type localWriter struct {
	txn      *LocalTxn
	view     Reader
	tableIdx uint32
	claims   Claims
}

func (w *localWriter) ws() *WriteSet { return &w.txn.entries[w.tableIdx].writes }

func (w *localWriter) Apply(ctx context.Context, c *Changes) (int, error) {
	if w.txn.done {
		return 0, ErrTxnDone
	}
	if err := w.claims.Read(ctx, w.view, c); err != nil {
		return 0, err
	}
	ws := w.ws()
	for i := range c.Len() {
		if !w.claims.Take(c, i) {
			return i, ErrKeyExists
		}
		if c.Kind(i) == Delete || c.Moves(i) {
			key, _ := c.Old(i)
			ws.stage(key, nil, true)
		}
		if c.Kind(i) != Delete {
			key, doc := c.New(i)
			ws.stage(key, doc, false)
		}
	}
	return c.Len(), nil
}

func (w *localWriter) Touched(_ context.Context, since Mark, keys [][]byte, touched []bool) error {
	if w.txn.done {
		return ErrTxnDone
	}
	ws := w.ws()
	for i, key := range keys {
		at, ok := ws.latest.Get(key)
		touched[i] = ok && uint64(at) >= since.At
	}
	return nil
}

// overlayReader shows a base reader with the transaction's writes applied.
// With no writes it forwards every call, so an untouched table costs one
// extra indirect call per batch.
type overlayReader struct {
	base     Reader
	txn      *LocalTxn
	tableIdx uint32

	one   [1][]byte
	found [1]bool
	merge mergeState
}

func (r *overlayReader) ws() *WriteSet { return &r.txn.entries[r.tableIdx].writes }

func (r *overlayReader) Ordered() bool { return r.base.Ordered() }

func (r *overlayReader) Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error {
	ws := r.ws()
	if ws.Len() == 0 {
		return r.base.Get(ctx, keys, dst, found)
	}
	_, lending := r.base.(interface{ lends() bool })
	i := 0
	for i < len(keys) {
		if e, ok := ws.lookup(keys[i]); ok {
			found[i] = !e.deleted
			if !e.deleted {
				// Match the base's batch mode: a lending base fills dst with
				// views, so staged rows are lent too (valid until the next
				// write through this transaction).
				if lending {
					dst.appendBorrowed(keys[i], ws.doc(e))
				} else {
					dst.Append(keys[i], ws.doc(e))
				}
			}
			i++
			continue
		}
		j := i + 1
		for j < len(keys) {
			if _, ok := ws.lookup(keys[j]); ok {
				break
			}
			j++
		}
		if err := r.base.Get(ctx, keys[i:j], dst, found[i:j]); err != nil {
			return err
		}
		i = j
	}
	return nil
}

// mergeState is the scan-time merge of base rows and staged puts.
type mergeState struct {
	upTo      int      // the log's length when the scan started
	staged    []uint32 // indices into writes.order inside the span, sorted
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
	ws := r.ws()
	if ws.Len() == 0 {
		return r.base.Scan(ctx, span, push, batchRows, sink)
	}
	if batchRows <= 0 {
		batchRows = DefaultBatchRows
	}
	m := &r.merge
	m.upTo = len(ws.log.versions)
	m.staged = m.staged[:0]
	for i := range ws.order.Len() {
		key := ws.order.Get(i)
		if e, _ := ws.lookup(key); !e.deleted && span.Contains(key) {
			m.staged = append(m.staged, uint32(i))
		}
	}
	slices.SortFunc(m.staged, func(a, b uint32) int {
		return bytes.Compare(ws.order.Get(int(a)), ws.order.Get(int(b)))
	})
	if push != nil && push.blocks != nil {
		push = nil
	}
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
			err = r.emit(ws, ws.order.Get(int(m.staged[m.next])), nil, true)
		}
	}
	if err == nil && m.out.Len() > 0 {
		err = sink(&m.out)
	}
	m.sink, m.push = nil, nil
	m.out.Reset()
	m.staged = m.staged[:0]
	if err == ErrStop {
		return nil
	}
	return err
}

func (r *overlayReader) mergeBatch(b *RowBatch) error {
	ws := r.ws()
	m := &r.merge
	for i := 0; i < b.Len(); i++ {
		key := b.Key(i)
		if m.ordered {
			for m.next < len(m.staged) {
				skey := ws.order.Get(int(m.staged[m.next]))
				if bytes.Compare(skey, key) >= 0 {
					break
				}
				if err := r.emit(ws, skey, nil, true); err != nil {
					return err
				}
				m.next++
			}
		}
		if _, staged := ws.at(key, m.upTo); staged {
			// The staged row (or its deletion) replaces the base row; an
			// ordered merge emits it in place, an unordered one at the end.
			if m.ordered && m.next < len(m.staged) && bytes.Equal(ws.order.Get(int(m.staged[m.next])), key) {
				if err := r.emit(ws, key, nil, true); err != nil {
					return err
				}
				m.next++
			}
			continue
		}
		if err := r.emit(ws, key, b.Doc(i), false); err != nil {
			return err
		}
	}
	return nil
}

func (r *overlayReader) emit(ws *WriteSet, key, doc []byte, fromWrites bool) error {
	m := &r.merge
	if fromWrites {
		e, _ := ws.at(key, m.upTo)
		doc = ws.doc(e)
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
