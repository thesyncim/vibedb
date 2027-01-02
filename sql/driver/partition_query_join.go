package driver

import (
	"context"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// --- Zero-Decompression Columnar Equi-JOIN Pushdown -------------------------

func (s *stmt) snapshotTableOrPartitionsIntoLocked(
	t *table,
	where *sqlast.Expr,
	srcIdx int,
	args []any,
	single *durable.Snapshot,
	partPool *[]*durable.Snapshot,
	dst *[]*durable.Snapshot,
) (bool, error) {
	*dst = (*dst)[:0]
	if t == nil {
		return false, nil
	}
	if !t.meta.Partitioning.isParent() {
		if !t.isColumnar() {
			return false, nil
		}
		if t.collection == nil {
			return true, nil
		}
		if err := t.collection.SnapshotInto(single); err != nil {
			return false, err
		}
		*dst = append(*dst, single)
		return true, nil
	}
	pm := t.meta.Partitioning
	rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)
	for _, chName := range matched {
		ch := s.conn.db.tables.get(chName)
		if ch == nil || ch.collection == nil {
			continue
		}
		if !ch.isColumnar() {
			closeDurableSnapshots(*dst)
			*dst = (*dst)[:0]
			return false, nil
		}
		idx := len(*dst)
		if idx == len(*partPool) {
			*partPool = append(*partPool, new(durable.Snapshot))
		}
		snap := (*partPool)[idx]
		if err := ch.collection.SnapshotInto(snap); err != nil {
			closeDurableSnapshots(*dst)
			*dst = (*dst)[:0]
			return false, err
		}
		*dst = append(*dst, snap)
	}
	return true, nil
}

func closeDurableSnapshots(snaps []*durable.Snapshot) {
	for _, sn := range snaps {
		_ = sn.Close()
	}
}

func resolveJoinSideCol(tbls [2]*table, path *sqlast.PathExpr) (uint8, int, bool) {
	if path == nil || (path.Source != 0 && path.Source != 1) {
		return 0, -1, false
	}
	ci, ok := tbls[path.Source].resolveTopLevelColumnIndex(path)
	return uint8(path.Source), ci, ok
}

type columnarEquiJoinPlan struct {
	tbls        [2]*table
	factJoinCol int
	dimJoinCol  int
	grouped     bool
	groupSide   uint8
	groupCol    int
}

func (s *stmt) resolveColumnarEquiJoinLocked(sel *sqlast.SelectStmt) (columnarEquiJoinPlan, bool) {
	var plan columnarEquiJoinPlan
	if sel == nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 {
		return plan, false
	}
	if len(sel.From) != 2 || len(sel.GroupBy) > 1 {
		return plan, false
	}
	f0, f1 := &sel.From[0], &sel.From[1]
	if f0.Kind != sqlast.RelationTable || f1.Kind != sqlast.RelationTable {
		return plan, false
	}
	if f1.Join != sqlast.JoinInner || f1.On == nil || len(f1.On.Keys) != 1 {
		return plan, false
	}
	t0 := s.conn.db.tables.get(f0.Name)
	t1 := s.conn.db.tables.get(f1.Name)
	if t0 == nil || t1 == nil || !t0.isColumnar() || !t1.isColumnar() {
		return plan, false
	}
	if len(t0.columnarCols) == 0 || len(t1.columnarCols) == 0 {
		return plan, false
	}
	key := f1.On.Keys[0]
	if key.Left == nil || key.Right == nil {
		return plan, false
	}
	var okL, okR bool
	if key.Left.Source == 0 && key.Right.Source == 1 {
		plan.factJoinCol, okL = t0.resolveTopLevelColumnIndex(key.Left)
		plan.dimJoinCol, okR = t1.resolveTopLevelColumnIndex(key.Right)
	} else if key.Left.Source == 1 && key.Right.Source == 0 {
		plan.dimJoinCol, okL = t1.resolveTopLevelColumnIndex(key.Left)
		plan.factJoinCol, okR = t0.resolveTopLevelColumnIndex(key.Right)
	} else {
		return plan, false
	}
	if !okL || !okR || t0.columnarCols[plan.factJoinCol].Type != t1.columnarCols[plan.dimJoinCol].Type {
		return plan, false
	}
	plan.tbls = [2]*table{t0, t1}
	plan.groupCol = -1
	if len(sel.GroupBy) == 1 {
		var gok bool
		plan.groupSide, plan.groupCol, gok = resolveJoinSideCol(plan.tbls, sel.GroupBy[0])
		if !gok {
			return plan, false
		}
		plan.grouped = true
	}
	return plan, true
}

func parseColumnarJoinLimitOffset(sel *sqlast.SelectStmt, args []any) (hasLimit bool, limit, offset int, ok bool) {
	if sel.Limit != nil {
		if sel.FetchWithTies() {
			return false, 0, 0, false
		}
		v, vok := parseOperandInt64(*sel.Limit, args)
		if !vok || v < 0 {
			return false, 0, 0, false
		}
		hasLimit = true
		limit = int(v)
	}
	if sel.Offset != nil {
		v, vok := parseOperandInt64(*sel.Offset, args)
		if !vok || v < 0 {
			return false, 0, 0, false
		}
		offset = int(v)
	}
	return hasLimit, limit, offset, true
}

// tryExecColumnarEquiJoinLocked intercepts eligible 2-table INNER equi-JOINs
// over single- or multi-partition USING columnar tables and executes them via
// query.CompressedDictEquiJoinInto (BuildEncodedDictCodeMap +
// JoinEncodedDictStripes, zero string decompression, WSK1/VTT1 block skipping).
//
// Caller holds s.conn.db.mu.RLock(). When handled == true, this method has
// released s.conn.db.mu.RUnlock(); when handled == false, the lock remains held
// so the caller seamlessly falls back to the general SQL join executor.
func (s *stmt) tryExecColumnarEquiJoinLocked(ctx context.Context, args []any) (*rows, bool, error) {
	if s == nil || s.conn == nil || s.conn.tx != nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect {
		return nil, false, nil
	}
	sel := s.tree.Select
	plan, ok := s.resolveColumnarEquiJoinLocked(sel)
	if !ok {
		return nil, false, nil
	}
	sc := s.conn.ensureColJoin()
	sc.reset()
	if !extractJoinCompressedPreds(sel.Where, plan.tbls, args, sc, &sc.preds) {
		return nil, false, nil
	}
	if !extractJoinOnFilterPreds(sel.From[1].On.Expr, plan.tbls, plan.factJoinCol, plan.dimJoinCol, args, sc, &sc.preds) {
		return nil, false, nil
	}
	outputs, ok := s.buildColumnarOutputsInto(sel, plan.tbls, plan.grouped, plan.groupSide, plan.groupCol, sc.outputs)
	if !ok {
		return nil, false, nil
	}
	sc.outputs = outputs
	orders, ordersOK := buildColumnarOrdersInto(sel, plan.tbls, outputs, s.query.Columns(), sc.orders)
	if !ordersOK {
		return nil, false, nil
	}
	sc.orders = orders
	hasLimit, limit, offset, limOK := parseColumnarJoinLimitOffset(sel, args)
	if !limOK {
		return nil, false, nil
	}

	fOK, fErr := s.snapshotTableOrPartitionsIntoLocked(plan.tbls[0], sel.Where, 0, args, &sc.factSnap, &sc.factPartPool, &sc.factSnaps)
	if fErr != nil {
		s.conn.db.mu.RUnlock()
		return nil, true, fErr
	}
	if !fOK {
		return nil, false, nil
	}
	dOK, dErr := s.snapshotTableOrPartitionsIntoLocked(plan.tbls[1], sel.Where, 1, args, &sc.dimSnap, &sc.dimPartPool, &sc.dimSnaps)
	if dErr != nil {
		closeDurableSnapshots(sc.factSnaps)
		s.conn.db.mu.RUnlock()
		return nil, true, dErr
	}
	if !dOK {
		closeDurableSnapshots(sc.factSnaps)
		return nil, false, nil
	}
	s.conn.db.mu.RUnlock()

	factSnaps, dimSnaps := sc.factSnaps, sc.dimSnaps
	totalRows0 := orientColumnarJoinSides(
		&factSnaps, &dimSnaps, &plan.factJoinCol, &plan.dimJoinCol,
		&sc.preds, plan.grouped, &plan.groupSide, plan.groupCol, outputs,
	)
	cur, handled, err := query.CompressedDictEquiJoinInto(&s.conn.exec, query.CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   plan.factJoinCol,
		FactPreds: sc.preds[0],
		DimSnaps:  dimSnaps,
		DimCol:    plan.dimJoinCol,
		DimPreds:  sc.preds[1],
		Grouped:   plan.grouped,
		GroupSide: plan.groupSide,
		GroupCol:  plan.groupCol,
		Outputs:   outputs,
		Order:     orders,
		HasLimit:  hasLimit,
		Limit:     limit,
		Offset:    offset,
		Workers:   driverDynamicWorkers(s.conn.exec.Options.Workers, totalRows0, false),
	})
	closeDurableSnapshots(factSnaps)
	closeDurableSnapshots(dimSnaps)
	if err != nil {
		return nil, true, err
	}
	if !handled {
		if lerr := rlockContext(ctx, &s.conn.db.mu); lerr != nil {
			return nil, true, lerr
		}
		return nil, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), true, nil
}

func orientColumnarJoinSides(
	factSnaps, dimSnaps *[]*durable.Snapshot,
	factJoinCol, dimJoinCol *int,
	preds *[2][]query.CompressedPredicate,
	grouped bool,
	groupSide *uint8,
	groupCol int,
	outputs []query.CompressedJoinOutput,
) uint64 {
	var totalRows0, totalRows1 uint64
	for _, sn := range *factSnaps {
		totalRows0 += sn.Len()
	}
	for _, sn := range *dimSnaps {
		totalRows1 += sn.Len()
	}
	var needsNonKey [2]bool
	joinCols := [2]int{*factJoinCol, *dimJoinCol}
	if grouped && groupCol != joinCols[*groupSide] {
		needsNonKey[*groupSide] = true
	}
	for i := range outputs {
		out := &outputs[i]
		if out.Kind == query.JoinOutputCountStar {
			continue
		}
		if out.Col != joinCols[out.Side] {
			needsNonKey[out.Side] = true
		}
	}
	swapSides := (!needsNonKey[0] && needsNonKey[1]) ||
		(!needsNonKey[0] && !needsNonKey[1] && totalRows0 < totalRows1)
	if swapSides {
		*factSnaps, *dimSnaps = *dimSnaps, *factSnaps
		*factJoinCol, *dimJoinCol = *dimJoinCol, *factJoinCol
		preds[0], preds[1] = preds[1], preds[0]
		if grouped {
			*groupSide ^= 1
		}
		for i := range outputs {
			if outputs[i].Kind != query.JoinOutputCountStar {
				outputs[i].Side ^= 1
			}
		}
		return totalRows1
	}
	return totalRows0
}
