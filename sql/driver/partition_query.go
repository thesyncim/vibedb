package driver

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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

func (s *stmt) queryPartitionedRows(ctx context.Context, parent *table, args []any) (*rows, error) {
	pm := parent.meta.Partitioning
	var where *sqlast.Expr
	if s.tree != nil && s.tree.Select != nil {
		where = s.tree.Select.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)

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
		cursor, err := s.query.RunInto(&s.conn.exec, query.FromSnapshot(store.Snapshot{}), args)
		if err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}

	var source query.Source
	if len(pinned) == 1 {
		if pinned[0].tbl.isColumnar() {
			source = query.FromFileColumnar(pinned[0].snap, pinned[0].tbl.columnarSchema)
		} else {
			source = query.FromFile(pinned[0].snap)
		}
	} else if !hasColumnar {
		source = buildPartitionOverlaySource(pinned, 0)
	} else {
		baseIdx := -1
		for i := range pinned {
			if !pinned[i].tbl.isColumnar() {
				baseIdx = i
				break
			}
		}
		if baseIdx < 0 {
			snaps := make([]*durable.Snapshot, len(pinned))
			for i := range pinned {
				snaps[i] = pinned[i].snap
			}
			source = query.FromMultiFileColumnar(snaps, pinned[0].tbl.columnarSchema)
		} else {
			// Mixed row + columnar partitions (e.g., manual ATTACH PARTITION):
			// use the first row partition as the FromFileOverlay base without
			// allocating any transient store.Table.
			source = buildPartitionOverlaySource(pinned, baseIdx)
		}
	}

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
	var where *sqlast.Expr
	if s.tree != nil && s.tree.Select != nil {
		where = s.tree.Select.Where
	}
	handled, source, err := s.conn.buildPartitionedTxSource(ctx, tableName, where, args, views)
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

	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)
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
		if len(pinned) == 0 {
			return true, query.FromSnapshot(store.Snapshot{}), nil
		}
		if len(pinned) == 1 {
			if pinned[0].tbl.isColumnar() {
				return true, query.FromFileColumnar(pinned[0].snap, pinned[0].tbl.columnarSchema), nil
			}
			return true, query.FromFile(pinned[0].snap), nil
		}
		if hasColumnar {
			baseIdx := -1
			for i := range pinned {
				if !pinned[i].tbl.isColumnar() {
					baseIdx = i
					break
				}
			}
			if baseIdx < 0 {
				snaps := make([]*durable.Snapshot, len(pinned))
				for i := range pinned {
					snaps[i] = pinned[i].snap
				}
				return true, query.FromMultiFileColumnar(snaps, pinned[0].tbl.columnarSchema), nil
			}
			return true, buildPartitionOverlaySource(pinned, baseIdx), nil
		}
		return true, buildPartitionOverlaySource(pinned, 0), nil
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
			if st.incarnation.isColumnar() {
				err := scanColumnarSnapshotDocs(st.snapshot, func(doc []byte) error {
					key, keyErr := st.incarnation.documentKey(doc, st.limits.MaxKeyBytes)
					if keyErr != nil {
						return keyErr
					}
					val, present, shadowed := st.Lookup(byteview.Bytes(key))
					if shadowed {
						if !present {
							return nil
						}
						_, err := seg.Append(val)
						return err
					}
					_, err := seg.Append(doc)
					return err
				})
				if err != nil {
					return true, query.Source{}, err
				}
			} else {
				maxKey := st.limits.MaxKeyBytes
				if maxKey <= 0 {
					maxKey = 4096
				}
				err := st.incarnation.rangeSnapshotRaw(st.snapshot, maxKey, func(key, doc []byte) error {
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
				})
				if err != nil {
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
				if mutation.remove {
					continue
				}
				if _, err := seg.Append(mutation.document()); err != nil {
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
	pm := t.meta.Partitioning
	var where *sqlast.Expr
	if s.tree != nil && s.tree.Select != nil {
		where = s.tree.Select.Where
	}
	rng := extractPartitionRange(where, pm.KeyColumn, pm.KeyType, args)
	matched, pruned, total := pm.prune(rng)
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

func parseOperandInt64(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(strings.TrimSpace(op.Text), 10, 64)
		return v, err == nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true
		case *int64:
			if v == nil {
				return 0, false
			}
			return *v, true
		case int:
			return int64(v), true
		case *int:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case int32:
			return int64(v), true
		case *int32:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case uint32:
			return int64(v), true
		case *uint32:
			if v == nil {
				return 0, false
			}
			return int64(*v), true
		case query.Number:
			n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
			return n, err == nil
		case *query.Number:
			if v == nil {
				return 0, false
			}
			n, err := strconv.ParseInt(strings.TrimSpace(string(*v)), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func parseOperandFloat64(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(strings.TrimSpace(op.Text), 64)
		if err != nil || math.IsNaN(f) {
			return 0, false
		}
		return f, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case float64:
			return v, !math.IsNaN(v)
		case *float64:
			if v == nil || math.IsNaN(*v) {
				return 0, false
			}
			return *v, true
		case float32:
			f := float64(v)
			return f, !math.IsNaN(f)
		case *float32:
			if v == nil {
				return 0, false
			}
			f := float64(*v)
			return f, !math.IsNaN(f)
		case int64:
			return float64(v), true
		case *int64:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case int:
			return float64(v), true
		case *int:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case int32:
			return float64(v), true
		case *int32:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case uint32:
			return float64(v), true
		case *uint32:
			if v == nil {
				return 0, false
			}
			return float64(*v), true
		case query.Number:
			f, err := strconv.ParseFloat(strings.TrimSpace(string(v)), 64)
			return f, err == nil && !math.IsNaN(f)
		case *query.Number:
			if v == nil {
				return 0, false
			}
			f, err := strconv.ParseFloat(strings.TrimSpace(string(*v)), 64)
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
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return v, true
		case *string:
			if v == nil {
				return "", false
			}
			return *v, true
		case []byte:
			return string(v), true
		case *[]byte:
			if v == nil {
				return "", false
			}
			return string(*v), true
		}
	}
	return "", false
}

func extractJoinCompressedPreds(
	where *sqlast.Expr,
	tbls [2]*table,
	args []any,
) (preds [2][]query.CompressedPredicate, ok bool) {
	if where == nil {
		return preds, true
	}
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
		if e.Negated || e.RightPath != nil || e.Subquery != nil || e.Path == nil || e.ScalarLeft != nil || e.ScalarRight != nil {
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
		switch e.Kind {
		case sqlast.ExprCompare:
			switch ct {
			case columnbatch.TypeInt64:
				v, vok := parseOperandInt64(e.Value, args)
				if !vok {
					return false
				}
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: v, HiI64: v, HasLo: true, HasHi: true})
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
			case columnbatch.TypeFloat64:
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
			case columnbatch.TypeBytes:
				sv, sok := parseOperandString(e.Value, args)
				if !sok {
					return false
				}
				b := []byte(sv)
				switch e.Op {
				case sqlast.OpEq:
					preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesEq, Col: ci, BytesVal: b})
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
			switch ct {
			case columnbatch.TypeInt64:
				lo, okLo := parseOperandInt64(e.List[0], args)
				hi, okHi := parseOperandInt64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredInt64Range, Col: ci, LoI64: lo, HiI64: hi, HasLo: true, HasHi: true})
				return true
			case columnbatch.TypeFloat64:
				lo, okLo := parseOperandFloat64(e.List[0], args)
				hi, okHi := parseOperandFloat64(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredFloat64Range, Col: ci, LoF64: lo, HiF64: hi, HasLo: true, HasHi: true})
				return true
			case columnbatch.TypeBytes:
				lo, okLo := parseOperandString(e.List[0], args)
				hi, okHi := parseOperandString(e.List[1], args)
				if !okLo || !okHi {
					return false
				}
				preds[src] = append(preds[src], query.CompressedPredicate{Kind: query.PredBytesRange, Col: ci, LoBytes: []byte(lo), HiBytes: []byte(hi), HasLo: true, HasHi: true})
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
				PatternBytes:    []byte(pat),
				CaseInsensitive: e.Insensitive,
			})
			return true
		default:
			return false
		}
	}
	if !walk(where) {
		return [2][]query.CompressedPredicate{}, false
	}
	return preds, true
}

func (s *stmt) snapshotTableOrPartitionsLocked(t *table, where *sqlast.Expr, srcIdx int, args []any) ([]*durable.Snapshot, bool, error) {
	if t == nil {
		return nil, false, nil
	}
	if !t.meta.Partitioning.isParent() {
		if !t.isColumnar() {
			return nil, false, nil
		}
		if t.collection == nil {
			return nil, true, nil
		}
		snap, err := t.collection.Snapshot()
		if err != nil {
			return nil, false, err
		}
		return []*durable.Snapshot{snap}, true, nil
	}
	pm := t.meta.Partitioning
	rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
	matched, _, _ := pm.prune(rng)
	snaps := make([]*durable.Snapshot, 0, len(matched))
	for _, chName := range matched {
		ch := s.conn.db.tables.get(chName)
		if ch == nil || ch.collection == nil {
			continue
		}
		if !ch.isColumnar() {
			for _, sn := range snaps {
				_ = sn.Close()
			}
			return nil, false, nil
		}
		snap, err := ch.collection.Snapshot()
		if err != nil {
			for _, sn := range snaps {
				_ = sn.Close()
			}
			return nil, false, err
		}
		snaps = append(snaps, snap)
	}
	return snaps, true, nil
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
	if f1.On.Expr != nil && (f1.On.Expr.Kind != sqlast.ExprCompare || f1.On.Expr.Op != sqlast.OpEq || f1.On.Expr.Negated) {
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

	tbls := [2]*table{t0, t1}
	preds, predsOK := extractJoinCompressedPreds(sel.Where, tbls, args)
	if !predsOK {
		return nil, false, nil
	}

	grouped := len(sel.GroupBy) == 1
	var groupSide uint8
	groupCol := -1
	if grouped {
		gp := sel.GroupBy[0]
		if gp == nil || (gp.Source != 0 && gp.Source != 1) {
			return nil, false, nil
		}
		var gok bool
		groupCol, gok = tbls[gp.Source].resolveTopLevelColumnIndex(gp)
		if !gok {
			return nil, false, nil
		}
		groupSide = uint8(gp.Source)
	}

	headers := s.query.Columns()
	if len(headers) != len(sel.Columns) {
		return nil, false, nil
	}
	outputs := make([]query.CompressedJoinOutput, len(sel.Columns))
	for i := range sel.Columns {
		rc := &sel.Columns[i]
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return nil, false, nil
		}
		out := query.CompressedJoinOutput{Header: headers[i]}
		switch rc.Agg {
		case sqlast.AggNone:
			if rc.Path == nil || (rc.Path.Source != 0 && rc.Path.Source != 1) {
				return nil, false, nil
			}
			ci, cok := tbls[rc.Path.Source].resolveTopLevelColumnIndex(rc.Path)
			if !cok {
				return nil, false, nil
			}
			out.Kind = query.JoinOutputGroupKey
			out.Side = uint8(rc.Path.Source)
			out.Col = ci
			if grouped && (out.Side != groupSide || out.Col != groupCol) {
				return nil, false, nil
			}
		case sqlast.AggCount:
			if rc.Path == nil || len(rc.Path.Segments) == 0 {
				out.Kind = query.JoinOutputCountStar
			} else {
				if rc.Path.Source != 0 && rc.Path.Source != 1 {
					return nil, false, nil
				}
				ci, cok := tbls[rc.Path.Source].resolveTopLevelColumnIndex(rc.Path)
				if !cok {
					return nil, false, nil
				}
				out.Kind = query.JoinOutputCountCol
				out.Side = uint8(rc.Path.Source)
				out.Col = ci
			}
		case sqlast.AggSum, sqlast.AggAvg, sqlast.AggMin, sqlast.AggMax:
			if rc.Path == nil || (rc.Path.Source != 0 && rc.Path.Source != 1) {
				return nil, false, nil
			}
			ci, cok := tbls[rc.Path.Source].resolveTopLevelColumnIndex(rc.Path)
			if !cok {
				return nil, false, nil
			}
			ct := tbls[rc.Path.Source].columnarCols[ci].Type
			if ct != columnbatch.TypeInt64 && ct != columnbatch.TypeFloat64 {
				return nil, false, nil
			}
			out.Side = uint8(rc.Path.Source)
			out.Col = ci
			switch rc.Agg {
			case sqlast.AggSum:
				out.Kind = query.JoinOutputSum
			case sqlast.AggAvg:
				out.Kind = query.JoinOutputAvg
			case sqlast.AggMin:
				out.Kind = query.JoinOutputMin
			case sqlast.AggMax:
				out.Kind = query.JoinOutputMax
			}
		default:
			return nil, false, nil
		}
		outputs[i] = out
	}

	var orders []query.CompressedJoinOrder
	for i := range sel.OrderBy {
		ot := &sel.OrderBy[i]
		if ot.Nulls != 0 || ot.Scalar != nil {
			return nil, false, nil
		}
		outIdx := -1
		if ot.Output > 0 {
			if ot.Output <= len(outputs) {
				outIdx = ot.Output - 1
			}
		} else if ot.Path != nil && len(ot.Path.Segments) == 1 && !ot.Path.Segments[0].IsIndex {
			if ot.Path.Source == 0 || ot.Path.Source == 1 {
				ci, cok := tbls[ot.Path.Source].resolveTopLevelColumnIndex(ot.Path)
				if cok {
					for oi := range outputs {
						if outputs[oi].Kind == query.JoinOutputGroupKey && outputs[oi].Side == uint8(ot.Path.Source) && outputs[oi].Col == ci {
							outIdx = oi
							break
						}
					}
				}
			}
			if outIdx < 0 {
				name := ot.Path.Segments[0].Key
				for oi := range headers {
					if headers[oi] == name {
						outIdx = oi
						break
					}
				}
			}
		}
		if outIdx < 0 {
			return nil, false, nil
		}
		orders = append(orders, query.CompressedJoinOrder{OutCol: outIdx, Desc: ot.Desc})
	}

	hasLimit := false
	limit := 0
	if sel.Limit != nil {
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

	factSnaps, fOK, fErr := s.snapshotTableOrPartitionsLocked(t0, sel.Where, 0, args)
	if fErr != nil {
		s.conn.db.mu.RUnlock()
		return nil, true, fErr
	}
	if !fOK {
		return nil, false, nil
	}
	dimSnaps, dOK, dErr := s.snapshotTableOrPartitionsLocked(t1, sel.Where, 1, args)
	if dErr != nil {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		s.conn.db.mu.RUnlock()
		return nil, true, dErr
	}
	if !dOK {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		return nil, false, nil
	}

	s.conn.db.mu.RUnlock()
	releaseAll := func() {
		for _, sn := range factSnaps {
			_ = sn.Close()
		}
		for _, sn := range dimSnaps {
			_ = sn.Close()
		}
	}

	var totalFactRows uint64
	for _, sn := range factSnaps {
		totalFactRows += sn.Len()
	}
	workers := driverDynamicWorkers(s.conn.exec.Options.Workers, totalFactRows, false)
	cur, handled, err := query.CompressedDictEquiJoinInto(&s.conn.exec, query.CompressedJoinSpec{
		FactSnaps: factSnaps,
		FactCol:   factJoinCol,
		FactPreds: preds[0],
		DimSnaps:  dimSnaps,
		DimCol:    dimJoinCol,
		DimPreds:  preds[1],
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
	releaseAll()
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
			if t.collection == nil {
				continue
			}
			snap, err := t.collection.Snapshot()
			if err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
			maxKey := 4096
			if limits, lerr := t.mutationLimits(); lerr == nil && limits.MaxKeyBytes > 0 {
				maxKey = limits.MaxKeyBytes
			}
			pinned = append(pinned, pinnedDep{logicalName: dep.name, tbl: t, snap: snap, maxKey: maxKey})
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
			ch := s.conn.db.tables.get(chName)
			if ch == nil || ch.collection == nil {
				continue
			}
			snap, err := ch.collection.Snapshot()
			if err != nil {
				s.conn.db.mu.RUnlock()
				releaseAll()
				return nil, err
			}
			maxKey := 4096
			if limits, lerr := ch.mutationLimits(); lerr == nil && limits.MaxKeyBytes > 0 {
				maxKey = limits.MaxKeyBytes
			}
			pinned = append(pinned, pinnedDep{logicalName: dep.name, tbl: ch, snap: snap, maxKey: maxKey})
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
