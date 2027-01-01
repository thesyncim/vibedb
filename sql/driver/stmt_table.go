package driver

import (
	"bytes"
	"context"
	"sync"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/cores"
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
	state := a.tables.get(name)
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
	for _, state := range t.tables.all {
		if state == nil {
			continue
		}
		if state.bulkStream != nil {
			if err := state.materializeBulkStream(t); err != nil {
				return tableaccess.Mark{}, err
			}
		}
		if state.copySlab != nil {
			if err := state.materializeCopyBulkSlab(); err != nil {
				return tableaccess.Mark{}, err
			}
		}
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
	if a.mutCTECutActive && int(mark.At-1) <= a.mutCTEMarkIdx {
		(*tx)(a).clearMutCTECut()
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
	if m.Remove {
		return nil, false, true
	}
	return m.Document(), true, true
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
		if m.Remove {
			continue
		}
		if err := visit(byteview.Bytes(key), m.Document()); err != nil {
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
	t := r.state.incarnation
	return appendPrimaryKey(dst, doc, t.meta.PrimaryKey, t.primary, t.meta.PrimaryKeys, t.primaries, r.state.limits.MaxKeyBytes)
}

func (r *columnarSnapshotReader) flushBatch() error {
	if err := r.eval.Apply(r.push, &r.batch, 0); err != nil {
		return err
	}
	if r.batch.Len() > 0 {
		return r.sink(&r.batch)
	}
	return nil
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
	if err := r.flushBatch(); err != nil {
		return err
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
		err = r.flushBatch()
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

func (w *txTableAccess) durableReader(snapshot *durable.Snapshot) *tableaccess.DurableReader {
	if w.base == nil {
		w.base = tableaccess.NewDurableReader(nil)
	}
	w.base.Reset(snapshot)
	return w.base
}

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
	if state.bulkStream != nil {
		if err := state.materializeBulkStream(w.t); err != nil {
			return err
		}
	}
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	hasBase := state.snapshot != nil && !state.truncated
	columnar := hasBase && state.incarnation != nil && state.incarnation.isColumnar()
	cutMark := state.mutCTEMark()
	hasWrites := state.writes.count() > 0
	if cutMark == nil && hasBase && !columnar && !hasWrites && state.readCut == nil {
		base := w.durableReader(state.snapshot)
		defer base.Reset(nil)
		return base.Scan(ctx, span, push, batchRows, sink)
	}
	var mark *savepointTableMark
	if cutMark != nil {
		mark = cutMark
	} else if hasWrites {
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
		r := w.durableReader(state.snapshot)
		defer r.Reset(nil)
		base = r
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
	if len(keys) < getSortedRows || s.pointBacked || s.copySlab != nil || s.bulkStream != nil || s.truncated || s.livePointCut ||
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
	if err := state.checkUnique(ctx, w.staged); err != nil {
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
		stored = entry.Existed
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
