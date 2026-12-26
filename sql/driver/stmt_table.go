package driver

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// txAccess is a file transaction as statements see it. Its marks are
// savepoints without a name, so no SQL statement can reach one.
type txAccess tx

func (a *txAccess) Reader(table string) (tableaccess.Reader, error) {
	w, err := a.table(table)
	if err != nil {
		return nil, err
	}
	return w, nil
}

func (a *txAccess) Writer(table string) (tableaccess.Writer, error) {
	w, err := a.table(table)
	if err != nil {
		return nil, err
	}
	return w, nil
}

func (a *txAccess) table(name string) (*txTableAccess, error) {
	state := a.tables[name]
	if state == nil {
		return nil, tableaccess.ErrUnknownTable
	}
	return state.accessFor((*tx)(a)), nil
}

// Mark's position is the depth of its savepoint, so that zero stands for the
// start of the transaction.
func (a *txAccess) Mark(context.Context) (tableaccess.Mark, error) {
	t := (*tx)(a)
	if t.done {
		return tableaccess.Mark{}, tableaccess.ErrTxnDone
	}
	t.pushMark("")
	return tableaccess.Mark{At: uint64(len(t.savepoints))}, nil
}

func (a *txAccess) RollbackTo(_ context.Context, mark tableaccess.Mark) error {
	if a.done {
		return tableaccess.ErrTxnDone
	}
	if mark.At == 0 || mark.At > uint64(len(a.savepoints)) {
		return tableaccess.ErrMarkGone
	}
	return (*tx)(a).restoreMark(int(mark.At - 1))
}

func (a *txAccess) Release(_ context.Context, mark tableaccess.Mark) error {
	if mark.At == 0 || mark.At > uint64(len(a.savepoints)) {
		return tableaccess.ErrMarkGone
	}
	clear(a.savepoints[mark.At-1:])
	a.savepoints = a.savepoints[:mark.At-1]
	return nil
}

func (a *txAccess) Commit(context.Context) error { return (*tx)(a).Commit() }
func (a *txAccess) Rollback() error              { return (*tx)(a).Rollback() }

// txTableAccess reads and writes one table of a file transaction.
type txTableAccess struct {
	t          *tx
	state      *txTable
	claims     tableaccess.Claims
	staged     []stagedTxMutation
	raw        []byte
	probe      uniqueProbe // open during INSERT ... ON CONFLICT
	base       *tableaccess.DurableReader
	merge      tableaccess.MergeReader
	stagedView txTableMarkView
	colReader  columnarSnapshotReader
	eval       tableaccess.PushEval
	pointBatch tableaccess.RowBatch
	shares     []rowShare
}

// txTableMarkView exposes a table's staged writes as of a savepointTableMark
// to tableaccess.MergeReader so writes made while scanning stay invisible.
type txTableMarkView struct {
	state *txTable
	mark  *savepointTableMark
}

func (s *txTableMarkView) reset(state *txTable, mark *savepointTableMark) {
	s.state, s.mark = state, mark
}

func (s *txTableMarkView) Lookup(key []byte) ([]byte, bool, bool) {
	if s.state.readCut != nil && !s.state.Keep(key) {
		return nil, false, true
	}
	if s.mark == nil {
		return nil, false, false
	}
	k := byteview.String(key)
	at, m, ok := s.state.writes.getAt(k)
	if !ok || at >= s.mark.orderLen {
		return nil, false, false
	}
	if s.mark.undo != nil {
		if prev, overwritten := s.mark.undo.GetString(k); overwritten {
			m = prev
		}
	}
	if m.remove {
		return nil, false, true
	}
	return m.document(), true, true
}

func (s *txTableMarkView) RangePresent(visit func(key, doc []byte) error) error {
	if s.mark == nil {
		return nil
	}
	for i := range s.mark.orderLen {
		key, m := s.state.writes.at(i)
		if s.mark.undo != nil {
			if prev, overwritten := s.mark.undo.GetString(key); overwritten {
				m = prev
			}
		}
		if m.remove {
			continue
		}
		if err := visit(byteview.Bytes(key), m.document()); err != nil {
			return err
		}
	}
	return nil
}

// emptyTableReader supplies no base rows when a txTable has no durable snapshot.
type emptyTableReader struct{}

func (emptyTableReader) Get(_ context.Context, _ [][]byte, _ *tableaccess.RowBatch, found []bool) error {
	clear(found)
	return nil
}

func (emptyTableReader) Scan(ctx context.Context, _ tableaccess.Span, _ *tableaccess.Pushdown, _ int, _ tableaccess.Sink) error {
	return ctx.Err()
}

func (emptyTableReader) Ordered() bool { return true }

// columnarSnapshotReader adapts a columnar durable snapshot to tableaccess.Reader.
type columnarSnapshotReader struct {
	state      *txTable
	ctx        context.Context
	span       tableaccess.Span
	bounded    bool
	push       *tableaccess.Pushdown
	batchRows  int
	sink       tableaccess.Sink
	seen       int
	visit      func(doc []byte) error
	keyScratch []byte
	batch      tableaccess.RowBatch
	eval       tableaccess.PushEval
}

func (r *columnarSnapshotReader) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	var raw []byte
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var err error
		if raw, found[i], err = getColumnarRowJSONFromSnapshot(raw[:0], r.state.snapshot, key); err != nil {
			return err
		}
		if found[i] {
			dst.Append(key, raw)
		}
	}
	return nil
}

func (r *columnarSnapshotReader) Ordered() bool { return true }

func (r *columnarSnapshotReader) appendKey(dst, doc []byte) ([]byte, error) {
	t, maxKeyBytes := r.state.incarnation, r.state.limits.MaxKeyBytes
	if len(t.primaries) <= 1 {
		dst, _, err := appendDocumentKey(dst, doc, t.meta.PrimaryKey, t.primary, maxKeyBytes)
		return dst, err
	}
	for i, cp := range t.primaries {
		var err error
		dst, _, err = appendDocumentKey(dst, doc, t.meta.PrimaryKeys[i], cp, maxKeyBytes-len(dst))
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func (r *columnarSnapshotReader) visitDoc(doc []byte) error {
	if r.seen++; r.seen&63 == 0 {
		if err := contextCheckpoint(r.ctx); err != nil {
			return err
		}
	}
	key, err := r.appendKey(r.keyScratch[:0], doc)
	if err != nil {
		return err
	}
	r.keyScratch = key
	if r.bounded && !r.span.Contains(key) {
		return nil
	}
	r.batch.Append(key, doc)
	if r.batch.Len() < r.batchRows {
		return nil
	}
	if err := contextCheckpoint(r.ctx); err != nil {
		return err
	}
	if err := r.eval.Apply(r.push, &r.batch, 0); err != nil {
		return err
	}
	if r.batch.Len() > 0 {
		if err := r.sink(&r.batch); err != nil {
			return err
		}
	}
	r.batch.Reset()
	return nil
}

func (r *columnarSnapshotReader) Scan(ctx context.Context, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int, sink tableaccess.Sink) error {
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	if r.visit == nil {
		r.visit = r.visitDoc
	}
	r.ctx, r.span, r.bounded, r.push, r.batchRows, r.sink, r.seen = ctx, span, span.Lower != nil || span.Upper != nil, push, batchRows, sink, 0
	r.batch.Reset()
	defer func() {
		r.batch.Reset()
		r.ctx, r.push, r.sink = nil, nil, nil
	}()
	err := scanColumnarSnapshotDocs(r.state.snapshot, r.visit)
	if err == nil && r.batch.Len() > 0 {
		if err = r.eval.Apply(r.push, &r.batch, 0); err == nil && r.batch.Len() > 0 {
			err = r.sink(&r.batch)
		}
	}
	if err == tableaccess.ErrStop {
		return nil
	}
	return err
}

// maxRetainedAccessBytes bounds the scratch a table keeps between statements.
const maxRetainedAccessBytes = 64 << 10

func (s *txTable) accessFor(t *tx) *txTableAccess {
	if s.access == nil {
		s.access = &txTableAccess{state: s}
	}
	s.access.t = t
	return s.access
}

func (w *txTableAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	if took, err := w.getSplit(ctx, keys, dst, found); took {
		return err
	}
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		name := byteview.String(key)
		w.t.trackSerializablePointRead(w.state, name)
		var err error
		if w.raw, found[i], err = w.state.appendRaw(w.raw[:0], name); err != nil {
			return err
		}
		if found[i] {
			dst.Append(key, w.raw)
		}
	}
	return nil
}

func (w *txTableAccess) Ordered() bool { return false }

// Scan reads the table as it stood when Scan started through MergeReader, so
// writes staged while Scan runs stay invisible.
func (w *txTableAccess) Scan(ctx context.Context, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int, sink tableaccess.Sink) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	if err := w.t.spillFailure(); err != nil {
		return err
	}
	state := w.state
	if state.pointBacked {
		w.t.trackSerializablePointRead(state, state.pointKey)
		if !state.pointFound || !state.Keep(byteview.Bytes(state.pointKey)) || !span.Contains(byteview.Bytes(state.pointKey)) {
			return nil
		}
		w.pointBatch.Reset()
		defer w.pointBatch.Reset()
		w.pointBatch.AppendString(state.pointKey, state.pointDocument)
		if err := w.eval.Apply(push, &w.pointBatch, 0); err != nil {
			return err
		}
		if w.pointBatch.Len() == 0 {
			return nil
		}
		if err := sink(&w.pointBatch); err != nil && err != tableaccess.ErrStop {
			return err
		}
		return nil
	}
	if state.livePointCut {
		if err := state.ensureMaterializedSnapshot(); err != nil {
			return err
		}
	}
	w.t.promoteSerializableRead(state)
	hasBase := state.snapshot != nil && !state.truncated
	columnar := hasBase && state.incarnation != nil && state.incarnation.isColumnar()
	hasWrites := state.writes.count() > 0
	if hasBase && !columnar && !hasWrites && state.readCut == nil {
		if w.base == nil {
			w.base = tableaccess.NewDurableReader(nil)
		}
		w.base.Reset(state.snapshot)
		defer w.base.Reset(nil)
		return w.base.Scan(ctx, span, push, batchRows, sink)
	}
	var mark *savepointTableMark
	if hasWrites {
		depth := len(w.t.savepoints)
		w.t.pushMark("")
		mark = w.t.savepoints[depth].tableMark(state.name)
		defer func() {
			if len(w.t.savepoints) > depth {
				clear(w.t.savepoints[depth:])
				w.t.savepoints = w.t.savepoints[:depth]
			}
		}()
	}
	var base tableaccess.Reader
	switch {
	case !hasBase:
		base = emptyTableReader{}
	case columnar:
		w.colReader.state = state
		defer func() { w.colReader.state = nil }()
		base = &w.colReader
	default:
		if w.base == nil {
			w.base = tableaccess.NewDurableReader(nil)
		}
		w.base.Reset(state.snapshot)
		defer w.base.Reset(nil)
		base = w.base
	}
	w.stagedView.reset(state, mark)
	w.merge.Reset(base, &w.stagedView)
	defer func() {
		w.merge.Reset(nil, nil)
		w.stagedView.reset(nil, nil)
	}()
	return w.merge.Scan(ctx, span, push, batchRows, sink)
}

// Exists answers whether keys exist and reads no row.
func (w *txTableAccess) Exists(ctx context.Context, keys [][]byte, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		name := byteview.String(key)
		w.t.trackSerializablePointRead(w.state, name)
		if !w.state.Keep(key) {
			found[i] = false
			continue
		}
		var err error
		if found[i], err = w.state.contains(name); err != nil {
			return err
		}
	}
	return nil
}

// rowShare is what one goroutine of getSplit reads.
type rowShare struct {
	reader durable.SortedReader
	docs   []byte
	ends   []int
	err    error
}

const (
	// getSortedRows is the least number of rows worth a cursor.
	getSortedRows = 8
	// getSplitRows is the least number of rows worth a goroutine.
	getSplitRows  = 64
	maxGetWorkers = 16
)

// getSplit is Get for ascending keys of rows that the transaction hasn't
// written, on several processors when there are enough of them. took is false
// when the batch is too small for that or a row isn't simply in the snapshot.
func (w *txTableAccess) getSplit(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) (took bool, _ error) {
	s := w.state
	if len(keys) < getSortedRows || s.pointBacked || s.copySlab != nil || s.truncated || s.livePointCut ||
		s.snapshot == nil || s.readCut != nil || s.incarnation.isColumnar() {
		return false, nil
	}
	written := s.writes.count() != 0
	for i, key := range keys {
		if i != 0 && bytes.Compare(keys[i-1], key) >= 0 {
			return false, nil
		}
		if written {
			if _, ok := s.writes.get(byteview.String(key)); ok {
				return false, nil
			}
		}
	}
	workers := max(1, min(len(keys)/getSplitRows, cores.Count(), maxGetWorkers))
	if err := contextCheckpoint(ctx); err != nil {
		return true, err
	}
	for len(w.shares) < workers {
		w.shares = append(w.shares, rowShare{})
	}
	read := func(i int) {
		share := &w.shares[i]
		share.docs, share.ends, share.err = share.docs[:0], share.ends[:0], nil
		share.reader.Reset(s.snapshot)
		defer share.reader.Reset(nil)
		for k := len(keys) * i / workers; k < len(keys)*(i+1)/workers; k++ {
			if share.docs, found[k], share.err = share.reader.AppendDocument(share.docs, keys[k]); share.err != nil {
				return
			}
			share.ends = append(share.ends, len(share.docs))
		}
	}
	var wait sync.WaitGroup
	for i := 1; i < workers; i++ {
		wait.Go(func() { read(i) })
	}
	read(0)
	wait.Wait()
	for i := range workers {
		share, first, start := &w.shares[i], len(keys)*i/workers, 0
		for k, end := range share.ends {
			key := keys[first+k]
			w.t.trackSerializablePointRead(s, byteview.String(key))
			if found[first+k] {
				dst.Append(key, share.docs[start:end])
			}
			start = end
		}
		if share.err != nil {
			return true, share.err
		}
	}
	return true, nil
}

// Apply stages the changes. It checks the whole batch first, so a batch that
// fails changes nothing.
func (w *txTableAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	t, state := w.t, w.state
	if err := t.spillFailure(); err != nil {
		return 0, err
	}
	if err := w.claims.ReadKeys(ctx, w, c); err != nil {
		return 0, err
	}
	defer w.release()
	rows, taken := c.Len(), error(nil)
	for i := range c.Len() {
		oldKey, _ := c.Old(i)
		key, document := c.New(i)
		if !w.claims.Take(c, i) {
			rows, taken = i, t.conn.duplicateKey(byteview.String(key))
			break
		}
		switch kind := c.Kind(i); {
		case kind == tableaccess.Insert:
			w.stage(key, document, false, false)
		case kind == tableaccess.Delete:
			w.stage(oldKey, nil, true, true)
		case c.Moves(i):
			w.stage(oldKey, nil, true, true)
			w.stage(key, document, false, false)
		default:
			w.stage(key, document, false, true)
		}
	}
	// A unique value an earlier row lacks decides the error before a primary
	// key a later row lacks.
	if err := checkTransactionUnique(ctx, state, w.staged); err != nil {
		return 0, err
	}
	if taken != nil {
		return rows, taken
	}
	if err := t.conn.db.validateTxExcludeLocked(state.name, state, w.staged); err != nil {
		return 0, err
	}
	if err := t.admitStagedMutations(state.name, state, w.staged); err != nil {
		return 0, err
	}
	return rows, t.applyResolvedMutations(state, w.staged)
}

// stage adds one row to the batch. stored says a row from before the
// transaction has this key, unless the transaction has written the key and so
// knows better.
func (w *txTableAccess) stage(key, document []byte, remove, stored bool) {
	name := byteview.String(key)
	if entry, written := w.state.writes.get(name); written {
		stored = entry.existed
	}
	w.staged = append(w.staged, stagedTxMutation{key: name, document: document, remove: remove, existed: stored})
}

func (w *txTableAccess) release() {
	clear(w.staged)
	w.staged = w.staged[:0]
	w.claims.Release(maxRetainedAccessBytes)
	if cap(w.raw) > maxRetainedAccessBytes {
		w.raw = nil
	}
}

// trim drops large buffers after a statement.
func (w *txTableAccess) trim() {
	if 48*cap(w.staged) > maxRetainedAccessBytes {
		w.staged = nil
	}
	for i := range w.shares {
		if cap(w.shares[i].docs) > maxRetainedAccessBytes {
			w.shares[i].docs = nil
		}
	}
}

func (w *txTableAccess) Touched(_ context.Context, since tableaccess.Mark, keys [][]byte, touched []bool) error {
	var mark *savepointTableMark
	if since.At != 0 {
		if since.At > uint64(len(w.t.savepoints)) {
			return tableaccess.ErrMarkGone
		}
		mark = w.t.savepoints[since.At-1].tableMark(w.state.name)
	}
	for i, key := range keys {
		at, written := w.state.writes.position(byteview.String(key))
		touched[i] = written
		if written && mark != nil && at < mark.orderLen {
			touched[i] = mark.undo != nil && mark.undo.HasString(byteview.String(key))
		}
	}
	return nil
}

// fileAccess is a file table to a statement outside a transaction. The caller
// holds the database lock, so there is one writer. The statement makes its
// changes in one batch: Apply checks them against the store, and commit
// writes them as one atomic batch. A statement that needs a second batch runs
// in a transaction instead.
type fileAccess struct {
	c      *conn
	table  *table
	name   string
	limits durable.Options
	claims tableaccess.Claims
	rows   []seedDocument // the connection's, until commit
	// removed holds the keys of deleted rows and the old keys of moved ones.
	removed []string
	moved   bool
	// keys commits through the foreign keys when the table has any, and
	// writes the rows that move.
	keys *changedForeignKeys
	raw  []byte
	// values checks a row's column types when the store has yet to.
	values *valuesInsert
	// pgftsUnchanged is true when every row in this single-statement UPDATE
	// batch kept every pgfts-indexed column byte-identical to its before-image.
	pgftsUnchanged bool
}

func (a *fileAccess) Reader(string) (tableaccess.Reader, error) {
	return nil, tableaccess.ErrUnsupported
}
func (a *fileAccess) Writer(string) (tableaccess.Writer, error) { return a, nil }

func (a *fileAccess) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (a *fileAccess) Release(context.Context, tableaccess.Mark) error { return nil }

func (a *fileAccess) RollbackTo(context.Context, tableaccess.Mark) error {
	clear(a.rows)
	clear(a.removed)
	a.rows, a.removed, a.moved, a.pgftsUnchanged = a.rows[:0], a.removed[:0], false, false
	return nil
}

func (a *fileAccess) Rollback() error { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *fileAccess) Ordered() bool { return true }

// Scan is not implemented yet.
func (a *fileAccess) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
}

// Get reads rows as they were before the statement.
func (a *fileAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	t, c := a.table, a.c
	if t.collection == nil {
		clear(found)
		return nil
	}
	// A single row needs no consistent cut.
	single := len(keys) == 1 && !t.collection.SnapshotLagExceeded()
	if !single {
		if err := t.collection.SnapshotLatestInto(&c.insertSnapshot); err != nil {
			return err
		}
		defer c.insertSnapshot.Close()
	}
	cancellable, columnar := contextCanCancel(ctx), t.isColumnar()
	for i, key := range keys {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var err error
		switch {
		case !single:
			a.raw, found[i], err = snapshotAppendRawForTable(t, &c.insertSnapshot, a.raw[:0], key)
		case columnar:
			a.raw, found[i], err = getColumnarRowJSONFromTable(a.raw[:0], t.collection, key)
		default:
			a.raw, found[i], err = t.collection.LatestAppendDocument(a.raw[:0], key)
		}
		if err != nil {
			return err
		}
		if found[i] {
			dst.Append(key, a.raw)
		}
	}
	return nil
}

func (a *fileAccess) Exists(ctx context.Context, keys [][]byte, found []bool) error {
	collection := a.table.collection
	if collection == nil {
		clear(found)
		return nil
	}
	cancellable, columnar := contextCanCancel(ctx), a.table.isColumnar()
	for i, key := range keys {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		var err error
		if columnar {
			found[i], err = hasColumnarKeyInTable(collection, key)
		} else {
			found[i], err = collection.LatestContainsKey(key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Apply takes the statement's one batch. It keeps the keys and rows the batch
// lends until commit.
func (a *fileAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if len(a.rows)+len(a.removed) != 0 {
		return 0, tableaccess.ErrUnsupported
	}
	if err := a.claims.ReadKeys(ctx, a, c); err != nil {
		return 0, err
	}
	defer a.claims.Release(maxRetainedAccessBytes)
	n, bytes, taken := 0, 0, error(nil)
	pgftsEntries := a.c.db.pgftsIdx.tableEntries(a.name)
	pgftsUnchanged := len(pgftsEntries) != 0 && c.Len() != 0
	for ; n < c.Len(); n++ {
		oldKey, oldDoc := c.Old(n)
		key, document := c.New(n)
		if !a.claims.Take(c, n) {
			taken = a.c.duplicateKey(byteview.String(key))
			break
		}
		kind, moves := c.Kind(n), c.Moves(n)
		if kind == tableaccess.Delete || moves {
			a.removed = append(a.removed, byteview.String(oldKey))
			a.moved = a.moved || moves
		}
		if kind == tableaccess.Delete {
			pgftsUnchanged = false
			continue
		}
		if pgftsUnchanged && (kind != tableaccess.Update || moves || len(oldDoc) == 0 || !pgftsAllColumnsUnchanged(pgftsEntries, oldDoc, document)) {
			pgftsUnchanged = false
		}
		if bytes += len(key) + len(document); bytes > a.limits.MaxBatchBytes {
			return 0, a.tooLarge(kind)
		}
		a.rows = append(a.rows, seedDocument{key: byteview.String(key), document: document})
	}
	a.pgftsUnchanged = pgftsUnchanged
	if n > a.limits.MaxBatchDocuments && c.Kind(0) != tableaccess.Insert {
		return 0, fmt.Errorf(
			"vibedb: statement matches more than %d documents in table %q: %w",
			a.limits.MaxBatchDocuments, a.name, durable.ErrBatchTooLarge,
		)
	}
	// A unique value an earlier row lacks decides the error before a primary
	// key a later row lacks.
	if err := checkTableChanges(ctx, a.table, c, n); err != nil {
		return 0, a.refuse(c, n, err)
	}
	if taken != nil {
		return n, a.refuse(c, n, taken)
	}
	return n, a.c.db.validateExcludeConstraintsLocked(a.name, a.rows, a.removed, c.Kind(0) != tableaccess.Insert)
}

func (a *fileAccess) tooLarge(kind tableaccess.ChangeKind) error {
	if kind == tableaccess.Insert {
		return fmt.Errorf(
			"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
			a.limits.MaxBatchBytes, durable.ErrBatchTooLarge,
		)
	}
	return fmt.Errorf(
		"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
		a.limits.MaxBatchBytes, a.name, durable.ErrBatchTooLarge,
	)
}

// refuse returns the error of a batch in which row at breaks a key. A value
// that is not of its column's type comes first wherever it is, and a missing
// one if it is no later than that row.
func (a *fileAccess) refuse(c *tableaccess.Changes, at int, err error) error {
	if a.values == nil {
		return err
	}
	r := &a.values.rows
	for i := range c.Len() {
		_, document := c.New(i)
		if typeErr := validateDocument(r.schema, document, r.maxBytes, r.tape); typeErr != nil && (i <= at || !store.IsNotNullViolation(typeErr)) {
			return typeErr
		}
	}
	return err
}

func (a *fileAccess) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}

// Commit makes the changes and tells everything that follows the table.
func (a *fileAccess) Commit(ctx context.Context) error {
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	d, t := a.c.db, a.table
	if a.keys != nil && (a.keys.foreign || a.moved) {
		return a.keys.commit(ctx)
	}
	var err error
	if len(a.removed) != 0 {
		before := t.collection.LatestGeneration()
		_, err = deleteKeysAtomicForTable(t, a.removed)
		if collectionMutationPublished(t.collection, before, err) {
			t.conflicts.recordKeys(a.removed)
			d.hnswOnDeleteKeysLocked(a.name, t, a.removed)
			d.sidecarsOnDeleteKeysLocked(a.name, t, a.removed)
		}
		return err
	}
	if t.collection == nil {
		// A table whose file was published but not acknowledged stays live, so
		// its rows still count as written.
		if _, err = d.materializeLocked(a.name, a.rows); t.collection == nil {
			return err
		}
	} else {
		before := t.collection.LatestGeneration()
		err = a.put()
		if !collectionMutationPublished(t.collection, before, err) {
			return err
		}
	}
	t.conflicts.recordSeeds(a.rows)
	d.hnswOnPutSeedsLocked(a.name, t, a.rows)
	d.sidecarsOnPutSeedsMaybeSkipPGFTSLocked(a.name, t, a.rows, a.pgftsUnchanged)
	return err
}

// storeRowsLocked writes rows as one atomic batch and tells everything that
// follows the table.
func (d *database) storeRowsLocked(name string, t *table, rows []seedDocument) error {
	var err error
	if t.collection == nil {
		if _, err = d.materializeLocked(name, rows); t.collection == nil {
			return err
		}
	} else {
		before := t.collection.LatestGeneration()
		err = putSeedsAtomicForTable(t, rows)
		if !collectionMutationPublished(t.collection, before, err) {
			return err
		}
	}
	t.conflicts.recordSeeds(rows)
	d.hnswOnPutSeedsLocked(name, t, rows)
	d.sidecarsOnPutSeedsLocked(name, t, rows)
	return err
}

func (a *fileAccess) put() error {
	t, c := a.table, a.c
	if !t.isColumnar() {
		return putSeedsAtomic(t.collection, a.rows)
	}
	defer c.resetColScratch()
	for i := range a.rows {
		c.colKeys, c.colDocs = append(c.colKeys, byteview.Bytes(a.rows[i].key)), append(c.colDocs, a.rows[i].document)
	}
	return putColumnarDocs(t, c.colKeys, c.colDocs)
}

// memoryAccess is a memory table to a statement. Rows change in place, and an
// undo log of what the statement changed takes them back.
type memoryAccess struct {
	c     *conn
	table *tempTable
	undo  []memoryUndo
	// updated holds the old and new images of the rows changed in a table
	// that foreign keys refer to.
	updated []fkRowUpdate
	before  *memoryRows // the rows before the statement, when they had columns
	marked  bool
	// touched holds the keys of the first n undo entries. Only Touched
	// builds it.
	touched   *bytemap.Set
	n         int
	doc       []byte // scratch for Holders when reading columnar rows
	scanDepth int
	scanSnap  *memoryRows
	scanCur   memoryScanCursor
}

var _ tableaccess.CursorReader = (*memoryAccess)(nil)

// memoryUndo is one changed key: its row before the change, or nil when there
// was none. A row that moves to another key makes two. The table never
// overwrites the bytes these refer to.
type memoryUndo struct {
	key string
	old []byte
}

func (a *memoryAccess) Reader(string) (tableaccess.Reader, error) { return a, nil }
func (a *memoryAccess) Writer(string) (tableaccess.Writer, error) { return a, nil }

// Mark starts the statement. Its changes are the whole undo log, so there is
// one mark at a time; triggers and exceptions use the catalog's savepoints.
func (a *memoryAccess) Mark(context.Context) (tableaccess.Mark, error) {
	if a.marked {
		return tableaccess.Mark{}, tableaccess.ErrUnsupported
	}
	a.marked = true
	if a.table.rows.columns != nil {
		// The first row written builds a directory of its own and leaves
		// the columns as they were.
		before := a.table.rows
		before.unique = nil // it follows the rows that change
		a.before = &before
	}
	return tableaccess.Mark{At: 1}, nil
}

func (a *memoryAccess) Release(context.Context, tableaccess.Mark) error {
	a.marked, a.before = false, nil
	return nil
}

func (a *memoryAccess) RollbackTo(context.Context, tableaccess.Mark) error {
	a.snapshotForWrite()
	// A later step that failed may have put a copy of the table back.
	t := a.c.temps.tables[a.table.name]
	for i := len(a.undo) - 1; i >= 0; i-- {
		u := &a.undo[i]
		for j := range t.fks {
			t.fks[j].unlink(u.key)
		}
		if u.old == nil {
			if a.before == nil {
				t.rows.remove(u.key)
			}
			continue
		}
		key := u.key
		if a.before == nil {
			key, _ = t.rows.put(u.key, u.old)
		}
		for j := range t.fks {
			f := &t.fks[j]
			if err := f.encode(u.old); err != nil {
				return err
			}
			f.link(key, f.scratch)
		}
	}
	if a.before != nil {
		t.rows = *a.before
	}
	a.forget()
	return nil
}

// forget drops what the statement kept.
func (a *memoryAccess) forget() {
	clear(a.undo)
	if a.undo = a.undo[:0]; 40*cap(a.undo) > maxRetainedAccessBytes {
		a.undo = nil
	}
	clear(a.updated)
	if a.updated = a.updated[:0]; 48*cap(a.updated) > maxRetainedAccessBytes {
		a.updated = nil
	}
	if a.touched != nil {
		if a.n*32 > maxRetainedAccessBytes {
			_ = a.touched.Close()
			a.touched = nil
		} else {
			a.touched.Reset()
		}
	}
	a.n = 0
	if cap(a.doc) > maxRetainedAccessBytes {
		a.doc = nil
	}
}

// The caller commits: a memory table has no writes to publish.
func (a *memoryAccess) Commit(context.Context) error { return nil }
func (a *memoryAccess) Rollback() error              { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *memoryAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		_, document := a.table.rows.readKey(byteview.String(key), nil)
		if found[i] = document != nil; found[i] {
			dst.Append(key, document)
		}
	}
	return nil
}

func (a *memoryAccess) Ordered() bool { return false }

func (a *memoryAccess) snapshotForWrite() {
	if a.scanDepth > 0 && a.scanSnap == nil && a.table != nil {
		snap := a.table.rows.clone()
		a.scanSnap = &snap
	}
}

func (a *memoryAccess) endScan() {
	if a.scanDepth == 0 {
		return
	}
	a.scanDepth--
	if a.scanDepth == 0 {
		a.scanSnap = nil
	}
}

// memoryScanCursor pauses, resumes, and cheaply rewinds a scan over a memory
// table at a single read cut.
type memoryScanCursor struct {
	a          *memoryAccess
	snap       *memoryRows // own snapshot when opened after another cursor saw a write
	span       tableaccess.Span
	bounded    bool
	push       *tableaccess.Pushdown
	pos        int
	columnar   bool
	done       bool
	batch      tableaccess.RowBatch
	eval       tableaccess.PushEval
	keyScratch []byte
	docScratch []byte
}

func (c *memoryScanCursor) rows() *memoryRows {
	if c.snap != nil {
		return c.snap
	}
	if c.a.scanSnap != nil {
		return c.a.scanSnap
	}
	return &c.a.table.rows
}

func (c *memoryScanCursor) reset(a *memoryAccess, span tableaccess.Span, push *tableaccess.Pushdown) {
	var snap *memoryRows
	if a.scanSnap != nil && a.table != nil {
		cp := a.table.rows.clone()
		snap = &cp
	}
	c.a = a
	c.snap = snap
	c.span = span
	c.bounded = span.Lower != nil || span.Upper != nil
	c.push = push
	c.pos = 0
	c.columnar = a.table != nil && c.rows().columns != nil
	c.done = a.table == nil || c.rows().count == 0
	c.batch.Reset()
	a.scanDepth++
}

func (c *memoryScanCursor) nextBatch(ctx context.Context, batchRows int, sink tableaccess.Sink) (more, paused bool, err error) {
	if err = contextCheckpoint(ctx); err != nil {
		return false, false, err
	}
	if c.done || c.a == nil {
		return false, false, nil
	}
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	b := &c.batch
	b.Reset()
	seen := 0
	for {
		rows := c.rows()
		if c.columnar {
			cols, first, count := rows.columns, rows.first, rows.count
			for ; c.pos < count; c.pos++ {
				if seen++; seen&63 == 0 {
					if err = contextCheckpoint(ctx); err != nil {
						b.Reset()
						return false, false, err
					}
				}
				c.keyScratch = cols.orderedKey(c.keyScratch[:0], c.pos, first)
				if c.bounded && !c.span.Contains(c.keyScratch) {
					continue
				}
				c.docScratch = cols.appendDocument(c.docScratch[:0], c.pos, first)
				b.Append(c.keyScratch, c.docScratch)
				if b.Len() >= batchRows {
					c.pos++
					break
				}
			}
			if c.pos >= count {
				c.done = true
			}
		} else {
			order := rows.order
			for ; c.pos < len(order); c.pos++ {
				if seen++; seen&63 == 0 {
					if err = contextCheckpoint(ctx); err != nil {
						b.Reset()
						return false, false, err
					}
				}
				r := order[c.pos]
				if r.page == 0 {
					continue
				}
				key := byteview.Bytes(rows.key(r))
				if c.bounded && !c.span.Contains(key) {
					continue
				}
				tableaccess.AppendBorrowed(b, key, rows.value(r))
				if b.Len() >= batchRows {
					c.pos++
					break
				}
			}
			if c.pos >= len(order) {
				c.done = true
			}
		}
		if b.Len() == 0 {
			if c.done {
				return false, false, nil
			}
			continue
		}
		if err = contextCheckpoint(ctx); err != nil {
			b.Reset()
			return false, false, err
		}
		if err = c.eval.Apply(c.push, b, 0); err != nil {
			b.Reset()
			return false, false, err
		}
		if b.Len() == 0 {
			if c.done {
				return false, false, nil
			}
			continue
		}
		err = sink(b)
		b.Reset()
		if err == tableaccess.ErrStop {
			return true, true, nil
		}
		if err != nil {
			return false, false, err
		}
		return !c.done, false, nil
	}
}

func (c *memoryScanCursor) Next(ctx context.Context, batchRows int, sink tableaccess.Sink) (bool, error) {
	more, _, err := c.nextBatch(ctx, batchRows, sink)
	return more, err
}

func (c *memoryScanCursor) Rewind() bool {
	if c.a == nil {
		return false
	}
	c.pos = 0
	c.done = c.a.table == nil || c.rows().count == 0
	c.batch.Reset()
	return true
}

func (c *memoryScanCursor) Close() {
	if c.a == nil {
		return
	}
	c.batch.Reset()
	if c.batch.Cap() > maxRetainedAccessBytes {
		c.batch.Scrub()
	}
	if cap(c.keyScratch) > maxRetainedAccessBytes {
		c.keyScratch = nil
	}
	if cap(c.docScratch) > maxRetainedAccessBytes {
		c.docScratch = nil
	}
	c.a.endScan()
	c.a, c.snap, c.push, c.done = nil, nil, nil, true
}

// OpenScan returns a pausable, cheaply rewindable cursor over span and push.
func (a *memoryAccess) OpenScan(span tableaccess.Span, push *tableaccess.Pushdown) (tableaccess.ScanCursor, error) {
	c := new(memoryScanCursor)
	c.reset(a, span, push)
	return c, nil
}

// Scan reads every row inside span matching push as of when Scan started.
func (a *memoryAccess) Scan(ctx context.Context, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int, sink tableaccess.Sink) error {
	c := &a.scanCur
	c.reset(a, span, push)
	defer c.Close()
	for {
		more, paused, err := c.nextBatch(ctx, batchRows, sink)
		if err != nil {
			return err
		}
		if paused || !more {
			return nil
		}
	}
}

func (a *memoryAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	t := a.table
	unique := hasUniqueIndex(t.meta.Indexes)
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		if err := a.apply(ctx, c, i, unique); err != nil {
			return i, err
		}
	}
	return c.Len(), nil
}

func (a *memoryAccess) apply(ctx context.Context, c *tableaccess.Changes, i int, unique bool) error {
	t, kind := a.table, c.Kind(i)
	raw, document := c.New(i)
	key := byteview.String(raw)
	var old []byte
	row := -1
	if kind != tableaccess.Insert {
		oldRaw, _ := c.Old(i)
		if row, old = t.rows.readKey(byteview.String(oldRaw), nil); old == nil {
			return ErrTransactionConflict
		}
		if kind == tableaccess.Delete || c.Moves(i) {
			var oldKey string
			if t.rows.columns == nil {
				// Page bytes are immutable (remove passes private=false).
				oldKey = t.rows.key(t.rows.order[row])
			} else {
				oldKey = string(oldRaw)
			}
			a.snapshotForWrite()
			// The undo log keeps the key.
			t.rows.remove(oldKey)
			a.undo = append(a.undo, memoryUndo{key: oldKey, old: old})
			if kind == tableaccess.Delete {
				return nil
			}
			row = -1
		}
	}
	fresh := kind == tableaccess.Insert || c.Moves(i)
	if fresh && !unique {
		var ok bool
		if key, document, ok = t.rows.insertIfAbsent(key, document); !ok {
			return a.c.duplicateKey(byteview.String(raw))
		}
		a.undo = append(a.undo, memoryUndo{key: key})
		if old != nil && t.incoming != 0 {
			a.updated = append(a.updated, fkRowUpdate{oldDoc: old, newDoc: document})
		}
		return nil
	}
	if fresh && t.rows.contains(key) {
		return a.c.duplicateKey(key)
	}
	var directory *uniqueDirectory
	if unique {
		var err error
		if directory, err = t.rows.openUnique(ctx, t.meta.Indexes); err != nil {
			return err
		}
		if err := directory.check(&t.rows, key, document, row); err != nil {
			return err
		}
		directory.keep = true // the write below stores this document
	}
	a.snapshotForWrite()
	if fresh {
		key, document = t.rows.insert(key, document)
		a.undo = append(a.undo, memoryUndo{key: key})
	} else {
		if t.rows.columns == nil {
			t.rows.replace(row, document, false)
			r := t.rows.order[row]
			key, document = t.rows.key(r), t.rows.value(r)
		} else {
			key, document = t.rows.put(key, document)
		}
		a.undo = append(a.undo, memoryUndo{key: key, old: old})
	}
	if directory != nil {
		directory.keep = false
	}
	if old != nil && t.incoming != 0 {
		a.updated = append(a.updated, fkRowUpdate{oldDoc: old, newDoc: document})
	}
	return nil
}

func (a *memoryAccess) Touched(_ context.Context, _ tableaccess.Mark, keys [][]byte, touched []bool) error {
	if len(a.undo) == 0 {
		clear(touched)
		return nil
	}
	if a.touched == nil {
		a.touched = bytemap.NewSet(len(a.undo))
	}
	for ; a.n < len(a.undo); a.n++ {
		a.touched.Add(byteview.Bytes(a.undo[a.n].key))
	}
	for i, key := range keys {
		touched[i] = a.touched.Has(key)
	}
	return nil
}
