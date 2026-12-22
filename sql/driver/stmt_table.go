package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/tableaccess"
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
	t      *tx
	state  *txTable
	claims tableaccess.Claims
	staged []stagedTxMutation
	raw    []byte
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

func (w *txTableAccess) Ordered() bool { return true }

// Scan is not implemented yet.
func (w *txTableAccess) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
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
	if err := validateTransactionUniqueStatement(ctx, state, w.staged); err != nil {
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
	if 48*cap(w.staged) > maxRetainedAccessBytes {
		w.staged = nil
	}
	if cap(w.raw) > maxRetainedAccessBytes {
		w.raw = nil
	}
}

func (w *txTableAccess) Touched(_ context.Context, since tableaccess.Mark, keys [][]byte, touched []bool) error {
	var mark *savepointTableMark
	if since.At != 0 {
		if since.At > uint64(len(w.t.savepoints)) {
			return tableaccess.ErrMarkGone
		}
		mark = w.t.savepoints[since.At-1].tables[w.state.name]
	}
	for i, key := range keys {
		at, written := w.state.writes.position(byteview.String(key))
		touched[i] = written
		if written && mark != nil && at < mark.orderLen {
			_, touched[i] = mark.undo[byteview.String(key)]
		}
	}
	return nil
}
