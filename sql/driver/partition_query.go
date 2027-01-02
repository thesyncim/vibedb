package driver

import (
	"context"
	"fmt"
	"strconv"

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

	states, hasWrites, hasColumnar, err := preparePartitionedTxStates(t, matched)
	if err != nil {
		return true, query.Source{}, err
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

	src, err := mergePartitionedTxStates(states)
	return true, src, err
}

func preparePartitionedTxStates(t *tx, matched []string) (states []*txTable, hasWrites, hasColumnar bool, err error) {
	states = make([]*txTable, 0, len(matched))
	for _, chName := range matched {
		st, ok := t.tables.find(chName)
		if !ok {
			continue
		}
		if err := st.ensureMaterializedSnapshot(); err != nil {
			return nil, false, false, err
		}
		if st.bulkStream != nil {
			if err := st.materializeBulkStream(t); err != nil {
				return nil, false, false, err
			}
		}
		if st.copySlab != nil {
			if err := st.materializeCopyBulkSlab(); err != nil {
				return nil, false, false, err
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
	return states, hasWrites, hasColumnar, nil
}

// mergePartitionedTxStates merges live rows (snapshot minus shadowed/deleted keys
// plus uncommitted writes) across all matched child partitions into the first
// child's reusable Segment, which remains valid for the lifetime of the cursor.
func mergePartitionedTxStates(states []*txTable) (query.Source, error) {
	seg := &states[0].emptyDocs
	seg.Reset()
	for _, st := range states {
		if st.pointBacked {
			if st.pointFound {
				if _, err := seg.Append(st.pointDocument); err != nil {
					return query.Source{}, err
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
					return query.Source{}, err
				}
			} else {
				maxKey := st.limits.MaxKeyBytes
				if maxKey <= 0 {
					maxKey = 4096
				}
				if err := st.incarnation.rangeSnapshotRaw(st.snapshot, maxKey, appendLive); err != nil {
					return query.Source{}, err
				}
			}
			if err := st.RangeInserts(func(doc []byte) error {
				_, err := seg.Append(doc)
				return err
			}); err != nil {
				return query.Source{}, err
			}
		} else {
			for wi := range st.writes.count() {
				_, mutation := st.writes.at(wi)
				if mutation.Remove {
					continue
				}
				if _, err := seg.Append(mutation.Document()); err != nil {
					return query.Source{}, err
				}
			}
		}
	}
	return query.FromSegment(seg), nil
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

// --- Partitioned General JOIN Fallback --------------------------------------

type partitionedJoinDep struct {
	logicalName string
	tbl         *table
	snap        *durable.Snapshot
	maxKey      int
}

func closePartitionedJoinDeps(pinned []partitionedJoinDep) {
	for i := range pinned {
		_ = pinned[i].snap.Close()
	}
}

func (s *stmt) pinPartitionedJoinDepsLocked(args []any) ([]partitionedJoinDep, error) {
	var pinned []partitionedJoinDep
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
		pinned = append(pinned, partitionedJoinDep{logicalName: logicalName, tbl: t, snap: snap, maxKey: maxKey})
		return nil
	}

	for _, dep := range s.dependencies {
		t, ok := s.conn.db.tables.find(dep.name)
		if !ok {
			return pinned, missingTableDependency(dep.name, dep.pos, false)
		}
		if t.meta.isUnpopulatedMatView() {
			return pinned, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
		}
		if !t.meta.Partitioning.isParent() {
			if err := pinOne(dep.name, t); err != nil {
				return pinned, err
			}
			continue
		}
		pm := t.meta.Partitioning
		var matched []string
		if srcIdx := findFromIdx(dep.name); srcIdx >= 0 && where != nil {
			rng := extractPartitionRangeForSource(where, srcIdx, pm.KeyColumn, pm.KeyType, args)
			matched, _, _ = pm.prune(rng)
		} else {
			matched = allPartitionChildren(pm)
		}
		for _, chName := range matched {
			if err := pinOne(dep.name, s.conn.db.tables.get(chName)); err != nil {
				return pinned, err
			}
		}
	}
	return pinned, nil
}

func buildNamedSnapshotsForJoin(dependencies []physicalDependency, pinned []partitionedJoinDep) ([]query.NamedSnapshot, error) {
	type partJoinDep struct {
		name    string
		builder *store.Builder
		seq     uint64
	}
	var depIdx bytemap.Table[uint32]
	depIdx.Reserve(len(dependencies))
	deps := make([]partJoinDep, 0, len(dependencies))
	for _, dep := range dependencies {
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
	return named, nil
}

// queryPartitionedJoinRowsLocked executes any general SQL JOIN referencing at
// least one partitioned parent table (LEFT/RIGHT/FULL/CROSS/non-dict/OR/etc.)
// by capturing consistent snapshots of all dependencies and pruned child
// partitions under db.mu.RLock() and passing them to query.FromNamedSnapshots.
//
// Caller holds s.conn.db.mu.RLock() and this method releases it.
func (s *stmt) queryPartitionedJoinRowsLocked(ctx context.Context, args []any) (*rows, error) {
	pinned, err := s.pinPartitionedJoinDepsLocked(args)
	s.conn.db.mu.RUnlock()
	defer closePartitionedJoinDeps(pinned)
	if err != nil {
		return nil, err
	}

	named, err := buildNamedSnapshotsForJoin(s.dependencies, pinned)
	if err != nil {
		return nil, err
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
