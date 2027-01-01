package driver

import (
	"context"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// tryExecColumnarCountDistinctLocked intercepts single-table
// SELECT COUNT(DISTINCT text_col) [WHERE ...] FROM tbl on USING columnar
// tables and executes directly via query.ColumnarCountDistinctBytesCursor.
//
// Caller holds s.conn.db.mu.RLock(). When handled == true, the lock has been
// released. When handled == false and relocked == true, the lock was released
// and re-acquired, so callers must re-resolve table t from the catalog.
func (s *stmt) tryExecColumnarCountDistinctLocked(ctx context.Context, t *table, args []any) (res *rows, handled, relocked bool, err error) {
	if s == nil || s.conn == nil || s.conn.tx != nil || t == nil || !t.isColumnar() ||
		t.collection == nil || t.columnarSchema == nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect {
		return nil, false, false, nil
	}
	sel := s.tree.Select
	if sel == nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.GroupBy) != 0 || len(sel.OrderBy) != 0 || len(sel.From) != 1 ||
		sel.From[0].Kind != sqlast.RelationTable || len(sel.Columns) != 1 {
		return nil, false, false, nil
	}
	if sel.Offset != nil {
		v, vok := parseOperandInt64(*sel.Offset, args)
		if !vok || v != 0 {
			return nil, false, false, nil
		}
	}
	if sel.Limit != nil {
		if sel.FetchWithTies() {
			return nil, false, false, nil
		}
		v, vok := parseOperandInt64(*sel.Limit, args)
		if !vok || v < 1 {
			return nil, false, false, nil
		}
	}
	col := &sel.Columns[0]
	if col.Agg != sqlast.AggCount || !col.AggDistinct || col.AggFilter != nil ||
		len(col.AggOrder) != 0 || col.Window != nil || col.Scalar != nil || col.Path == nil || col.Path.Source != 0 {
		return nil, false, false, nil
	}
	colIdx, ok := t.resolveTopLevelColumnIndex(col.Path)
	if !ok || colIdx < 0 || colIdx >= len(t.columnarSchema.Types) ||
		t.columnarSchema.Types[colIdx] != columnbatch.TypeBytes {
		return nil, false, false, nil
	}
	headers := s.query.Columns()
	if len(headers) != 1 {
		return nil, false, false, nil
	}

	var preds []query.CompressedPredicate
	var sc *columnarJoinScratch
	if sel.Where != nil {
		sc = s.conn.ensureColJoin()
		sc.reset()
		if !extractJoinCompressedPreds(sel.Where, [2]*table{t, nil}, args, sc, &sc.tmpPreds) || len(sc.tmpPreds[1]) != 0 {
			return nil, false, false, nil
		}
		preds = sc.tmpPreds[0]
	}
	if err := t.collection.SnapshotInto(&s.conn.columnarSnap); err != nil {
		if preds != nil {
			clear(preds)
		}
		s.conn.db.mu.RUnlock()
		return nil, true, false, err
	}
	s.conn.db.mu.RUnlock()

	if sc == nil {
		sc = s.conn.ensureColJoin()
	}
	snaps := append(sc.factSnaps[:0], &s.conn.columnarSnap)
	sc.factSnaps = snaps
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, s.conn.columnarSnap.Len(), false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
	}
	cur, okRun, err := query.ColumnarCountDistinctBytesCursor(&s.conn.exec, snaps, colIdx, preds, headers[0])
	s.conn.exec.Options.Workers = prevWorkers
	snaps[0] = nil
	if preds != nil {
		clear(preds)
	}
	closeErr := s.conn.columnarSnap.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, true, false, err
	}
	if !okRun {
		if lerr := rlockContext(ctx, &s.conn.db.mu); lerr != nil {
			return nil, true, false, lerr
		}
		return nil, false, true, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, false, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), true, false, nil
}
