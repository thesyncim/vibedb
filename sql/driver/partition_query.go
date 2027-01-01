package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// --- Query Pruning & Multi-Partition Execution ------------------------------

type partitionOverlayPart struct {
	tbl  *table
	snap *durable.Snapshot
}

// partitionOverlay presents parts as an append-only overlay over a separate
// base snapshot so query.FromFileOverlay executes the full query plan across
// multiple pruned partitions without touching query/.
type partitionOverlay struct {
	parts    []partitionOverlayPart
	maxKey   int
	lenDelta int64
}

func (o *partitionOverlay) Lookup(_ []byte) ([]byte, bool, bool) {
	return nil, false, false
}

func (o *partitionOverlay) RangePresent(visit func(key, value []byte) error) error {
	for i := range o.parts {
		if err := o.parts[i].tbl.rangeSnapshotRaw(o.parts[i].snap, o.maxKey, visit); err != nil {
			return err
		}
	}
	return nil
}

func (o *partitionOverlay) LenDelta() int64 {
	return o.lenDelta
}

func buildPartitionOverlaySource(pinned []partitionOverlayPart, baseIdx int) query.Source {
	parts := make([]partitionOverlayPart, 0, len(pinned)-1)
	var delta int64
	for i := range pinned {
		if i == baseIdx {
			continue
		}
		parts = append(parts, pinned[i])
		delta += int64(pinned[i].snap.Len())
	}
	maxKey := 4096
	if limits, lerr := pinned[baseIdx].tbl.mutationLimits(); lerr == nil && limits.MaxKeyBytes > 0 {
		maxKey = limits.MaxKeyBytes
	}
	holder := query.NewFileOverlaySource(&partitionOverlay{
		parts:    parts,
		maxKey:   maxKey,
		lenDelta: delta,
	})
	return query.FromFileOverlay(pinned[baseIdx].snap, &holder)
}

func buildPartitionQuerySource(pinned []partitionOverlayPart, hasColumnar bool) query.Source {
	if len(pinned) == 0 {
		return query.FromSnapshot(store.Snapshot{})
	}
	if len(pinned) == 1 {
		if pinned[0].tbl.isColumnar() {
			return query.FromFileColumnar(pinned[0].snap, pinned[0].tbl.columnarSchema)
		}
		return query.FromFile(pinned[0].snap)
	}
	if !hasColumnar {
		return buildPartitionOverlaySource(pinned, 0)
	}
	for i := range pinned {
		if !pinned[i].tbl.isColumnar() {
			// Mixed row + columnar partitions: use the first row partition as the
			// FromFileOverlay base without allocating any transient store.Table.
			return buildPartitionOverlaySource(pinned, i)
		}
	}
	snaps := make([]*durable.Snapshot, len(pinned))
	for i := range pinned {
		snaps[i] = pinned[i].snap
	}
	return query.FromMultiFileColumnar(snaps, pinned[0].tbl.columnarSchema)
}

func collectSetExprPartitionMatches(expr *sqlast.SetExpr, tableName string, pm *tablePartitionMeta, args []any, seen *bytemap.Set, matched *[]string) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr:
		return collectSelectPartitionMatches(expr.Select, tableName, pm, args, seen, matched)
	case sqlast.SetBinaryExpr:
		if collectSetExprPartitionMatches(expr.Left, tableName, pm, args, seen, matched) {
			return true
		}
		return collectSetExprPartitionMatches(expr.Right, tableName, pm, args, seen, matched)
	case sqlast.SetGroupExpr:
		return collectSetExprPartitionMatches(expr.Child, tableName, pm, args, seen, matched)
	case sqlast.SetTableExpr:
		if expr.Table != nil && expr.Table.Ref.Name == tableName {
			return true
		}
		return false
	case sqlast.SetValuesExpr:
		return false
	default:
		return true
	}
}

func collectSelectPartitionMatches(sel *sqlast.SelectStmt, tableName string, pm *tablePartitionMeta, args []any, seen *bytemap.Set, matched *[]string) bool {
	if sel == nil {
		return true
	}
	if sel.Set != nil {
		return collectSetExprPartitionMatches(sel.Set.Root, tableName, pm, args, seen, matched)
	}
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Name != tableName {
		// Branch references a different relation or join/subquery: if it
		// mentions tableName at all, conservatively scan all partitions.
		for _, ref := range sel.From {
			if ref.Name == tableName {
				return true
			}
		}
		return false
	}
	rng := extractPartitionRange(sel.Where, pm.KeyColumn, pm.KeyType, args)
	partMatched, _, _ := pm.prune(rng)
	for _, name := range partMatched {
		if seen.AddString(name) {
			*matched = append(*matched, name)
		}
	}
	return false
}

func prunePartitionSelect(sel *sqlast.SelectStmt, tableName string, pm *tablePartitionMeta, args []any) (matched []string, pruned, total int) {
	if pm == nil {
		return nil, 0, 0
	}
	total = len(pm.Children)
	if pm.DefaultChild != "" {
		total++
	}
	if sel == nil || sel.Set == nil {
		var where *sqlast.Expr
		if sel != nil {
			where = sel.Where
		}
		rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
		return pm.prune(rng)
	}
	var seen bytemap.Set
	if collectSetExprPartitionMatches(sel.Set.Root, tableName, pm, args, &seen, &matched) {
		all := allPartitionChildren(pm)
		return all, 0, total
	}
	return matched, total - len(matched), total
}

func (s *stmt) prunePartitionMeta(pm *tablePartitionMeta, args []any) (matched []string, pruned, total int) {
	var sel *sqlast.SelectStmt
	if s.tree != nil {
		sel = s.tree.Select
	}
	tableName := ""
	if s.query != nil {
		tableName = s.query.Table()
	}
	return prunePartitionSelect(sel, tableName, pm, args)
}

func (s *stmt) queryPartitionedRows(ctx context.Context, parent *table, args []any) (*rows, error) {
	matched, _, _ := s.prunePartitionMeta(parent.meta.Partitioning, args)

	pinned := make([]partitionOverlayPart, 0, len(matched))
	releaseAll := func() {
		for i := range pinned {
			_ = pinned[i].snap.Close()
		}
	}
	hasColumnar := false
	for _, childName := range matched {
		ch := s.conn.db.tables.get(childName)
		if ch == nil || ch.collection == nil {
			continue
		}
		snap, err := ch.collection.Snapshot()
		if err != nil {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, err
		}
		if ch.isColumnar() {
			hasColumnar = true
		}
		pinned = append(pinned, partitionOverlayPart{tbl: ch, snap: snap})
	}
	s.conn.db.mu.RUnlock()
	defer releaseAll()

	if len(pinned) == 0 {
		return s.runQuerySource(ctx, args, query.FromSnapshot(store.Snapshot{}))
	}
	return s.runQuerySource(ctx, args, buildPartitionQuerySource(pinned, hasColumnar))
}

// tryQueryPartitionedInTx routes a single-table SELECT on a partitioned parent
// inside an explicit transaction to the pruned child partitions' transaction
// views (committed snapshot + uncommitted overlay), never the empty parent.
func (s *stmt) tryQueryPartitionedInTx(ctx context.Context, args []any) (bool, *rows, error) {
	if s.conn.tx == nil || s.conn.db == nil || s.query == nil {
		return false, nil, nil
	}
	tableName := s.query.Table()
	if tableName == "" {
		return false, nil, nil
	}
	var views []viewDependency
	if s.views != nil {
		views = s.views.dependencies
	}
	var sel *sqlast.SelectStmt
	if s.tree != nil {
		sel = s.tree.Select
	}
	handled, source, err := s.conn.buildPartitionedTxSourceSelect(ctx, tableName, sel, nil, args, views)
	if !handled {
		return false, nil, nil
	}
	if err != nil {
		return true, nil, err
	}
	if err := s.validateTransactionViewDependencies(); err != nil {
		return true, nil, err
	}
	r, err := s.runQuerySource(ctx, args, source)
	return true, r, err
}

func (c *conn) buildPartitionedTxSource(
	ctx context.Context,
	tableName string,
	where *sqlast.Expr,
	args []any,
	views []viewDependency,
) (bool, query.Source, error) {
	return c.buildPartitionedTxSourceSelect(ctx, tableName, nil, where, args, views)
}

func (c *conn) buildPartitionedTxSourceSelect(
	ctx context.Context,
	tableName string,
	sel *sqlast.SelectStmt,
	where *sqlast.Expr,
	args []any,
	views []viewDependency,
) (bool, query.Source, error) {
	t := c.tx
	if t == nil || c.db == nil || tableName == "" {
		return false, query.Source{}, nil
	}
	// Fast path: non-partitioned table already loaded in this transaction.
	if st := t.tables.get(tableName); st != nil && st.incarnation != nil && st.incarnation.meta != nil && st.incarnation.meta.Partitioning == nil {
		return false, query.Source{}, nil
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return true, query.Source{}, err
	}
	parent := c.db.tables.get(tableName)
	if parent == nil || parent.meta == nil || !parent.meta.Partitioning.isParent() {
		c.db.mu.RUnlock()
		return false, query.Source{}, nil
	}
	pm := parent.meta.Partitioning.clone()
	c.db.mu.RUnlock()

	var matched []string
	if sel != nil {
		matched, _, _ = prunePartitionSelect(sel, tableName, pm, args)
	} else {
		rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
		matched, _, _ = pm.prune(rng)
	}
	if len(matched) == 0 {
		return true, query.FromSnapshot(store.Snapshot{}), nil
	}

	deps := make([]physicalDependency, len(matched))
	for i, chName := range matched {
		deps[i] = physicalDependency{name: chName}
	}
	if err := t.refreshStatementCutMode(ctx, matched[0], deps, views, false, false); err != nil {
		return true, query.Source{}, err
	}
	if t.isolation == IsolationSerializable {
		for _, chName := range matched {
			t.markSerializableRead(chName)
		}
	}
	if len(matched) == 1 {
		src, err := t.querySource(matched[0])
		return true, src, err
	}

	states := make([]*txTable, 0, len(matched))
	hasWrites := false
	hasColumnar := false
	for _, chName := range matched {
		st, ok := t.tables.find(chName)
		if !ok {
			continue
		}
		if err := st.ensureMaterializedSnapshot(); err != nil {
			return true, query.Source{}, err
		}
		if st.bulkStream != nil {
			if err := st.materializeBulkStream(t); err != nil {
				return true, query.Source{}, err
			}
		}
		if st.copySlab != nil {
			if err := st.materializeCopyBulkSlab(); err != nil {
				return true, query.Source{}, err
			}
		}
		if st.writes.count() > 0 || st.truncated || st.pointBacked {
			hasWrites = true
		}
		if st.incarnation != nil && st.incarnation.isColumnar() {
			hasColumnar = true
		}
		states = append(states, st)
	}
	if len(states) == 0 {
		return true, query.FromSnapshot(store.Snapshot{}), nil
	}
	if len(states) == 1 {
		src, err := t.querySource(states[0].name)
		return true, src, err
	}
	if !hasWrites {
		pinned := make([]partitionOverlayPart, 0, len(states))
		for _, st := range states {
			if st.snapshot == nil {
				continue
			}
			pinned = append(pinned, partitionOverlayPart{tbl: st.incarnation, snap: st.snapshot})
		}
		return true, buildPartitionQuerySource(pinned, hasColumnar), nil
	}

	// Merge live rows (snapshot minus shadowed/deleted keys plus uncommitted writes)
	// across all matched child partitions into the first child's reusable Segment,
	// which remains valid for the lifetime of the open cursor.
	seg := &states[0].emptyDocs
	seg.Reset()
	for _, st := range states {
		if st.pointBacked {
			if st.pointFound {
				if _, err := seg.Append(st.pointDocument); err != nil {
					return true, query.Source{}, err
				}
			}
			continue
		}
		if st.snapshot != nil && !st.truncated && st.snapshot.Len() > 0 {
			appendLive := func(key, doc []byte) error {
				val, present, shadowed := st.Lookup(key)
				if shadowed {
					if !present {
						return nil
					}
					_, err := seg.Append(val)
					return err
				}
				_, err := seg.Append(doc)
				return err
			}
			if st.incarnation.isColumnar() {
				if err := scanColumnarSnapshotDocs(st.snapshot, func(doc []byte) error {
					key, keyErr := st.incarnation.documentKey(doc, st.limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					return appendLive(byteview.Bytes(key), doc)
				}); err != nil {
					return true, query.Source{}, err
				}
			} else {
				maxKey := st.limits.MaxKeyBytes
				if maxKey <= 0 {
					maxKey = 4096
				}
				if err := st.incarnation.rangeSnapshotRaw(st.snapshot, maxKey, appendLive); err != nil {
					return true, query.Source{}, err
				}
			}
			if err := st.RangeInserts(func(doc []byte) error {
				_, err := seg.Append(doc)
				return err
			}); err != nil {
				return true, query.Source{}, err
			}
		} else {
			for wi := range st.writes.count() {
				_, mutation := st.writes.at(wi)
				if mutation.Remove {
					continue
				}
				if _, err := seg.Append(mutation.Document()); err != nil {
					return true, query.Source{}, err
				}
			}
		}
	}
	return true, query.FromSegment(seg), nil
}

func (s *stmt) explainPartitionPruning(ctx context.Context, args []any) (string, error) {
	if s.conn.db == nil || s.query == nil {
		return "", nil
	}
	collection := s.query.Table()
	if collection == "" {
		return "", nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return "", err
	}
	t := s.conn.db.tables.get(collection)
	if t == nil || t.meta == nil || !t.meta.Partitioning.isParent() {
		s.conn.db.mu.RUnlock()
		return "", nil
	}
	matched, pruned, total := s.prunePartitionMeta(t.meta.Partitioning, args)
	s.conn.db.mu.RUnlock()
	return fmt.Sprintf("\n  Partitions Pruned: %d/%d (scanned: %d)", pruned, total, len(matched)), nil
}

// --- Zero-Decompression Columnar Equi-JOIN Pushdown & Partitioned JOIN Fallback ---

func (t *table) resolveTopLevelColumnIndex(p *sqlast.PathExpr) (int, bool) {
	if t == nil || p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return -1, false
	}
	idx := findColumnarColIndex(t.columnarCols, p.Segments[0].Key)
	return idx, idx >= 0
}

func derefParamArg(op sqlast.Operand, args []any) (any, bool) {
	if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
		return nil, false
	}
	switch v := args[op.Ordinal].(type) {
	case *int64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *int:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *int32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *uint32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *float64:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *float32:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *query.Number:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *string:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *bool:
		if v == nil {
			return nil, false
		}
		return *v, true
	case *[]byte:
		if v == nil {
			return nil, false
		}
		return *v, true
	default:
		return args[op.Ordinal], true
	}
}

func parseOperandInt64(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(strings.TrimSpace(op.Text), 10, 64)
		return v, err == nil
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return 0, false
		}
		switch v := raw.(type) {
		case int64:
			return v, true
		case int:
			return int64(v), true
		case int32:
			return int64(v), true
		case uint32:
			return int64(v), true
		case query.Number:
			n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func parseOperandFloat64(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(strings.TrimSpace(op.Text), 64)
		return f, err == nil && !math.IsNaN(f)
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return 0, false
		}
		switch v := raw.(type) {
		case float64:
			return v, !math.IsNaN(v)
		case float32:
			f := float64(v)
			return f, !math.IsNaN(f)
		case int64:
			return float64(v), true
		case int:
			return float64(v), true
		case int32:
			return float64(v), true
		case uint32:
			return float64(v), true
		case query.Number:
			f, err := strconv.ParseFloat(strings.TrimSpace(string(v)), 64)
			return f, err == nil && !math.IsNaN(f)
		}
	}
	return 0, false
}

func parseOperandString(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return op.Text, true
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return "", false
		}
		switch v := raw.(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		}
	}
	return "", false
}

func parseOperandBool(op sqlast.Operand, args []any) (bool, bool) {
	switch op.Kind {
	case sqlast.OperandBool:
		return op.Bool, true
	case sqlast.OperandParam:
		raw, ok := derefParamArg(op, args)
		if !ok {
			return false, false
		}
		switch v := raw.(type) {
		case bool:
			return v, true
		}
	}
	return false, false
}

type columnarJoinScratch struct {
	factSnap     durable.Snapshot
	dimSnap      durable.Snapshot
	factPartPool []*durable.Snapshot
	dimPartPool  []*durable.Snapshot
	factSnaps    []*durable.Snapshot
	dimSnaps     []*durable.Snapshot
	preds        [2][]query.CompressedPredicate
	tmpPreds     [2][]query.CompressedPredicate
	outputs      []query.CompressedJoinOutput
	orders       []query.CompressedJoinOrder
	bytesBuf     []byte
	bytesSlices  [][]byte
	i64Slices    []int64
}

func (c *conn) ensureColJoin() *columnarJoinScratch {
	if c.colJoin == nil {
		c.colJoin = new(columnarJoinScratch)
	}
	return c.colJoin
}

func (sc *columnarJoinScratch) reset() {
	sc.factSnaps = sc.factSnaps[:0]
	sc.dimSnaps = sc.dimSnaps[:0]
	sc.preds[0] = sc.preds[0][:0]
	sc.preds[1] = sc.preds[1][:0]
	sc.tmpPreds[0] = sc.tmpPreds[0][:0]
	sc.tmpPreds[1] = sc.tmpPreds[1][:0]
	sc.outputs = sc.outputs[:0]
	sc.orders = sc.orders[:0]
	sc.bytesBuf = sc.bytesBuf[:0]
	sc.bytesSlices = sc.bytesSlices[:0]
	sc.i64Slices = sc.i64Slices[:0]
}

func (sc *columnarJoinScratch) closeSnapshots() error {
	var err error
	err = errors.Join(err, sc.factSnap.Close(), sc.dimSnap.Close())
	for _, sn := range sc.factPartPool {
		err = errors.Join(err, sn.Close())
	}
	for _, sn := range sc.dimPartPool {
		err = errors.Join(err, sn.Close())
	}
	return err
}

func (sc *columnarJoinScratch) copyString(s string) []byte {
	start := len(sc.bytesBuf)
	sc.bytesBuf = append(sc.bytesBuf, s...)
	return sc.bytesBuf[start:len(sc.bytesBuf)]
}

func (sc *columnarJoinScratch) singleBytes(b []byte) [][]byte {
	start := len(sc.bytesSlices)
	sc.bytesSlices = append(sc.bytesSlices, b)
	return sc.bytesSlices[start:len(sc.bytesSlices)]
}

func (sc *columnarJoinScratch) singleI64(v int64) []int64 {
	start := len(sc.i64Slices)
	sc.i64Slices = append(sc.i64Slices, v)
	return sc.i64Slices[start:len(sc.i64Slices)]
}

func extractJoinCompressedPreds(
	where *sqlast.Expr,
	tbls [2]*table,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if where == nil {
		return true
	}
	saved0, saved1 := len(preds[0]), len(preds[1])
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				if !walk(kid) {
					return false
				}
			}
			return true
		}
		if e.RightPath != nil || e.Subquery != nil || e.Path == nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return false
		}
		if e.Negated && e.Kind != sqlast.ExprIsNull && e.Kind != sqlast.ExprIn {
			return false
		}
		src := e.Path.Source
		if src != 0 && src != 1 {
			return false
		}
		t := tbls[src]
		ci, cok := t.resolveTopLevelColumnIndex(e.Path)
		if !cok {
			return false
		}
		ct := t.columnarCols[ci].Type
		isIntLike := ct == columnbatch.TypeInt64 || (ct == columnbatch.TypeDecimal && t.columnarCols[ci].Scale == 0)
		switch e.Kind {
		case sqlast.ExprIsNull:
			if e.Negated {
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredIsNotNull, Col: ci})
			} else {
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredIsNull, Col: ci})
			}
			return true
		case sqlast.ExprCompare:
			switch {
			case isIntLike:
				v, vok := parseOperandInt64(e.Value, args)
				if !vok {
					return false
				}
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
				case sqlast.OpNe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64NotIn, Col: ci, I64In: sc.singleI64(v)})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HasLo: true})
				case sqlast.OpGt:
					if v == math.MaxInt64 {
						return false
					}
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v + 1, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v, HasHi: true})
				case sqlast.OpLt:
					if v == math.MinInt64 {
						return false
					}
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, HiI64: v - 1, HasHi: true})
				default:
					return false
				}
				return true
			case ct == columnbatch.TypeFloat64:
				f, fok := parseOperandFloat64(e.Value, args)
				if !fok {
					return false
				}
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HiF64: f, HasLo: true, HasHi: true})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: f, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, HiF64: f, HasHi: true})
				default:
					return false
				}
				return true
			case ct == columnbatch.TypeBool:
				if e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
					return false
				}
				bv, bok := parseOperandBool(e.Value, args)
				if !bok {
					return false
				}
				if e.Op == sqlast.OpNe {
					bv = !bv
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBoolEq, Col: ci, BoolVal: bv})
				return true
			case ct == columnbatch.TypeBytes:
				sv, sok := parseOperandString(e.Value, args)
				if !sok {
					return false
				}
				b := sc.copyString(sv)
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: b})
				case sqlast.OpNe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesNotIn, Col: ci, BytesIn: sc.singleBytes(b)})
				case sqlast.OpGe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: b, HasLo: true})
				case sqlast.OpLe:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, HiBytes: b, HasHi: true})
				default:
					return false
				}
				return true
			default:
				return false
			}
		case sqlast.ExprBetween:
			if len(e.List) != 2 {
				return false
			}
			switch {
			case isIntLike:
				lo, okLo := parseOperandInt64(e.List[0], args)
				hi, okHi := parseOperandInt64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
				return true
			case ct == columnbatch.TypeFloat64:
				lo, okLo := parseOperandFloat64(e.List[0], args)
				hi, okHi := parseOperandFloat64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
				return true
			case ct == columnbatch.TypeBytes:
				lo, okLo := parseOperandString(e.List[0], args)
				hi, okHi := parseOperandString(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: sc.copyString(lo), HiBytes: sc.copyString(hi), HasLo: true, HasHi: true})
				return true
			default:
				return false
			}
		case sqlast.ExprLike:
			if ct != columnbatch.TypeBytes {
				return false
			}
			pat, pok := parseOperandString(e.Value, args)
			if !pok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{
				Kind:            query.PredBytesLike,
				Col:             ci,
				Pattern:         pat,
				PatternBytes:    sc.copyString(pat),
				CaseInsensitive: e.Insensitive,
			})
			return true
		case sqlast.ExprIn:
			return extractJoinInPred(e, ct, isIntLike, ci, src, args, sc, preds)
		default:
			return false
		}
	}
	if !walk(where) {
		preds[0] = preds[0][:saved0]
		preds[1] = preds[1][:saved1]
		return false
	}
	return true
}

func extractJoinInPred(
	e *sqlast.Expr,
	ct columnbatch.ColType,
	isIntLike bool,
	ci int,
	src int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if len(e.List) == 0 || len(e.List) > 64 {
		return false
	}
	if e.Negated {
		// Decline NULL in NOT IN list to preserve SQL 3VL via fallback executor.
		switch {
		case ct == columnbatch.TypeBytes:
			start := len(sc.bytesSlices)
			for _, op := range e.List {
				sv, sok := parseOperandString(op, args)
				if !sok {
					return false
				}
				sc.bytesSlices = append(sc.bytesSlices, sc.copyString(sv))
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesNotIn, Col: ci, BytesIn: sc.bytesSlices[start:]})
			return true
		case isIntLike:
			start := len(sc.i64Slices)
			for _, op := range e.List {
				v, vok := parseOperandInt64(op, args)
				if !vok {
					return false
				}
				sc.i64Slices = append(sc.i64Slices, v)
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64NotIn, Col: ci, I64In: sc.i64Slices[start:]})
			return true
		default:
			return false
		}
	}
	switch {
	case ct == columnbatch.TypeBytes:
		if len(e.List) == 1 {
			sv, sok := parseOperandString(e.List[0], args)
			if !sok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: sc.copyString(sv)})
			return true
		}
		start := len(sc.bytesSlices)
		for _, op := range e.List {
			sv, sok := parseOperandString(op, args)
			if !sok {
				return false
			}
			sc.bytesSlices = append(sc.bytesSlices, sc.copyString(sv))
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesIn, Col: ci, BytesIn: sc.bytesSlices[start:]})
		return true
	case isIntLike:
		if len(e.List) == 1 {
			v, vok := parseOperandInt64(e.List[0], args)
			if !vok {
				return false
			}
			preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
			return true
		}
		start := len(sc.i64Slices)
		for _, op := range e.List {
			v, vok := parseOperandInt64(op, args)
			if !vok {
				return false
			}
			sc.i64Slices = append(sc.i64Slices, v)
		}
		preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64In, Col: ci, I64In: sc.i64Slices[start:]})
		return true
	default:
		return false
	}
}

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
	if sel == nil || sel.With != nil || sel.Distinct || sel.Having != nil || len(sel.Windows) != 0 {
		return nil, false, nil
	}
	if len(sel.From) != 2 {
		return nil, false, nil
	}
	f0, f1 := &sel.From[0], &sel.From[1]
	if f0.Kind != sqlast.RelationTable || f1.Kind != sqlast.RelationTable {
		return nil, false, nil
	}
	if f1.Join != sqlast.JoinInner || f1.On == nil || len(f1.On.Keys) != 1 {
		return nil, false, nil
	}
	if len(sel.GroupBy) > 1 {
		return nil, false, nil
	}

	t0 := s.conn.db.tables.get(f0.Name)
	t1 := s.conn.db.tables.get(f1.Name)
	if t0 == nil || t1 == nil || !t0.isColumnar() || !t1.isColumnar() {
		return nil, false, nil
	}
	if len(t0.columnarCols) == 0 || len(t1.columnarCols) == 0 {
		return nil, false, nil
	}

	key := f1.On.Keys[0]
	if key.Left == nil || key.Right == nil {
		return nil, false, nil
	}
	var factJoinCol, dimJoinCol int
	var okL, okR bool
	if key.Left.Source == 0 && key.Right.Source == 1 {
		factJoinCol, okL = t0.resolveTopLevelColumnIndex(key.Left)
		dimJoinCol, okR = t1.resolveTopLevelColumnIndex(key.Right)
	} else if key.Left.Source == 1 && key.Right.Source == 0 {
		dimJoinCol, okL = t1.resolveTopLevelColumnIndex(key.Left)
		factJoinCol, okR = t0.resolveTopLevelColumnIndex(key.Right)
	} else {
		return nil, false, nil
	}
	if !okL || !okR {
		return nil, false, nil
	}
	if t0.columnarCols[factJoinCol].Type != t1.columnarCols[dimJoinCol].Type {
		return nil, false, nil
	}

	sc := s.conn.ensureColJoin()
	sc.reset()
	tbls := [2]*table{t0, t1}
	if !extractJoinCompressedPreds(sel.Where, tbls, args, sc, &sc.preds) {
		return nil, false, nil
	}
	if !extractJoinOnFilterPreds(f1.On.Expr, tbls, factJoinCol, dimJoinCol, args, sc, &sc.preds) {
		return nil, false, nil
	}

	grouped := len(sel.GroupBy) == 1
	var groupSide uint8
	groupCol := -1
	if grouped {
		var gok bool
		groupSide, groupCol, gok = resolveJoinSideCol(tbls, sel.GroupBy[0])
		if !gok {
			return nil, false, nil
		}
	}

	outputs, ok := s.buildColumnarOutputsInto(sel, tbls, grouped, groupSide, groupCol, sc.outputs)
	if !ok {
		return nil, false, nil
	}
	sc.outputs = outputs

	headers := s.query.Columns()
	orders, ordersOK := buildColumnarOrdersInto(sel, tbls, outputs, headers, sc.orders)
	if !ordersOK {
		return nil, false, nil
	}
	sc.orders = orders

	hasLimit := false
	limit := 0
	if sel.Limit != nil {
		if sel.FetchWithTies() {
			return nil, false, nil
		}
		v, vok := parseOperandInt64(*sel.Limit, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		hasLimit = true
		limit = int(v)
	}
	offset := 0
	if sel.Offset != nil {
		v, vok := parseOperandInt64(*sel.Offset, args)
		if !vok || v < 0 {
			return nil, false, nil
		}
		offset = int(v)
	}

	fOK, fErr := s.snapshotTableOrPartitionsIntoLocked(t0, sel.Where, 0, args, &sc.factSnap, &sc.factPartPool, &sc.factSnaps)
	if fErr != nil {
		s.conn.db.mu.RUnlock()
		return nil, true, fErr
	}
	if !fOK {
		return nil, false, nil
	}
	dOK, dErr := s.snapshotTableOrPartitionsIntoLocked(t1, sel.Where, 1, args, &sc.dimSnap, &sc.dimPartPool, &sc.dimSnaps)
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
	totalRows0 := orientColumnarJoinSides(&factSnaps, &dimSnaps, &factJoinCol, &dimJoinCol, &sc.preds, grouped, &groupSide, groupCol, outputs)

	workers := driverDynamicWorkers(s.conn.exec.Options.Workers, totalRows0, false)
	cur, handled, err := query.CompressedDictEquiJoinInto(&s.conn.exec, query.CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   factJoinCol,
		FactPreds: sc.preds[0],
		DimSnaps:  dimSnaps,
		DimCol:    dimJoinCol,
		DimPreds:  sc.preds[1],
		Grouped:   grouped,
		GroupSide: groupSide,
		GroupCol:  groupCol,
		Outputs:   outputs,
		Order:     orders,
		HasLimit:  hasLimit,
		Limit:     limit,
		Offset:    offset,
		Workers:   workers,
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

func extractJoinOnFilterPreds(
	onExpr *sqlast.Expr,
	tbls [2]*table,
	factJoinCol, dimJoinCol int,
	args []any,
	sc *columnarJoinScratch,
	preds *[2][]query.CompressedPredicate,
) bool {
	if onExpr == nil {
		return true
	}
	var onTermsBuf [16]*sqlast.Expr
	onTerms := flattenAndExprs(onExpr, onTermsBuf[:0])
	for _, term := range onTerms {
		if term.Kind == sqlast.ExprCompare && term.Op == sqlast.OpEq && !term.Negated && term.RightPath != nil && term.Subquery == nil {
			ls, lc, lok := resolveJoinSideCol(tbls, term.Path)
			rs, rc, rok := resolveJoinSideCol(tbls, term.RightPath)
			if !lok || !rok || ls == rs {
				return false
			}
			fc, dc := lc, rc
			if ls == 1 {
				fc, dc = rc, lc
			}
			if fc != factJoinCol || dc != dimJoinCol {
				return false
			}
			continue
		}
		if !extractJoinCompressedPreds(term, tbls, args, sc, preds) {
			return false
		}
	}
	return true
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

// queryPartitionedJoinRowsLocked executes any general SQL JOIN referencing at
// least one partitioned parent table (LEFT/RIGHT/FULL/CROSS/non-dict/OR/etc.)
// by capturing consistent snapshots of all dependencies and pruned child
// partitions under db.mu.RLock() and passing them to query.FromNamedSnapshots.
//
// Caller holds s.conn.db.mu.RLock() and this method releases it.
func (s *stmt) queryPartitionedJoinRowsLocked(ctx context.Context, args []any) (*rows, error) {
	type pinnedDep struct {
		logicalName string
		tbl         *table
		snap        *durable.Snapshot
		maxKey      int
	}
	var pinned []pinnedDep
	releaseAll := func() {
		for i := range pinned {
			_ = pinned[i].snap.Close()
		}
	}

	var where *sqlast.Expr
	var from []sqlast.TableRef
	if s.tree != nil && s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil {
		where = s.tree.Select.Where
		from = s.tree.Select.From
	}
	findFromIdx := func(name string) int {
		for i := range from {
			if from[i].Kind == sqlast.RelationTable && from[i].Name == name {
				return i
			}
		}
		return -1
	}

	pinOne := func(logicalName string, t *table) error {
		if t == nil || t.collection == nil {
			return nil
		}
		snap, err := t.collection.Snapshot()
		if err != nil {
			return err
		}
		maxKey := 4096
		if limits, lerr := t.mutationLimits(); lerr == nil && limits.MaxKeyBytes > 0 {
			maxKey = limits.MaxKeyBytes
		}
		pinned = append(pinned, pinnedDep{logicalName: logicalName, tbl: t, snap: snap, maxKey: maxKey})
		return nil
	}

	for _, dep := range s.dependencies {
		t, ok := s.conn.db.tables.find(dep.name)
		if !ok {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, missingTableDependency(dep.name, dep.pos, false)
		}
		if t.meta.isUnpopulatedMatView() {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
		}
		if !t.meta.Partitioning.isParent() {
			if err := pinOne(dep.name, t); err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
			continue
		}
		pm := t.meta.Partitioning
		var matched []string
		if srcIdx := findFromIdx(dep.name); srcIdx >= 0 && where != nil {
			rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
			matched, _, _ = pm.prune(rng)
		} else {
			for i := range pm.Children {
				matched = append(matched, pm.Children[i].Name)
			}
			if pm.DefaultChild != "" {
				matched = append(matched, pm.DefaultChild)
			}
		}
		for _, chName := range matched {
			if err := pinOne(dep.name, s.conn.db.tables.get(chName)); err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
		}
	}
	s.conn.db.mu.RUnlock()
	defer releaseAll()

	type partJoinDep struct {
		name    string
		builder *store.Builder
		seq     uint64
	}
	var depIdx bytemap.Table[uint32]
	depIdx.Reserve(len(s.dependencies))
	deps := make([]partJoinDep, 0, len(s.dependencies))
	for _, dep := range s.dependencies {
		if !depIdx.HasString(dep.name) {
			b, berr := store.NewBuilder(store.Options{})
			if berr != nil {
				return nil, berr
			}
			depIdx.PutString(dep.name, uint32(len(deps)))
			deps = append(deps, partJoinDep{name: dep.name, builder: b})
		}
	}
	var keyBuf [20]byte
	for i := range pinned {
		p := &pinned[i]
		slot, ok := depIdx.GetString(p.logicalName)
		if !ok {
			continue
		}
		d := &deps[slot]
		err := p.tbl.rangeSnapshotRaw(p.snap, p.maxKey, func(_, doc []byte) error {
			d.seq++
			key := strconv.AppendUint(keyBuf[:0], d.seq, 10)
			return d.builder.Append(key, doc)
		})
		if err != nil {
			return nil, err
		}
	}

	named := make([]query.NamedSnapshot, 0, len(deps))
	for i := range deps {
		tbl, err := deps[i].builder.Build()
		if err != nil {
			return nil, err
		}
		sn, err := tbl.Snapshot()
		if err != nil {
			return nil, err
		}
		named = append(named, query.NamedSnapshot{Name: deps[i].name, Snapshot: sn})
	}
	source := query.FromNamedSnapshots(named, s.query.Table())
	cursor, err := s.query.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}
