package driver

import (
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (t *tx) beginQueryStatement(ctx context.Context, statement *stmt) error {
	var (
		root  string
		views []viewDependency
	)
	if statement != nil {
		if statement.query != nil {
			root = statement.query.Table()
		}
		if statement.views != nil {
			views = statement.views.dependencies
		}
	}
	rowReads := len(views) == 0 && statement != nil &&
		(statement.serialPointSafe || statement.indexLookup) &&
		!statement.query.UsesFullText()
	if err := t.refreshStatementCutMode(
		ctx, root, statement.physicalDependencies(), views, false, rowReads,
	); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable || statement == nil {
		return nil
	}
	_, exactDriving := t.serializablePointQuery(statement)
	driving := ""
	if statement.query != nil {
		driving = statement.query.Table()
	}
	for i := range statement.dependencies {
		if exactDriving && statement.dependencies[i].name == driving {
			continue
		}
		t.markSerializableRead(statement.dependencies[i].name)
	}
	if driving != "" && !exactDriving {
		t.markSerializableRead(driving)
	}
	return nil
}

func (t *tx) beginVirtualCatalogQueryStatement(ctx context.Context, statement *stmt, physicalDeps []physicalDependency) error {
	if len(physicalDeps) == 0 {
		return nil
	}
	var views []viewDependency
	if statement != nil && statement.views != nil {
		views = statement.views.dependencies
	}
	if err := t.refreshStatementCut(ctx, physicalDeps[0].name, physicalDeps, views); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable {
		return nil
	}
	for i := range physicalDeps {
		t.markSerializableRead(physicalDeps[i].name)
	}
	return nil
}

func (t *tx) beginMutationStatement(
	ctx context.Context,
	statement *query.DMLStatement,
	prepared *stmt,
) error {
	var dependencies []physicalDependency
	if prepared != nil {
		dependencies = t.conn.durableDependencies(prepared.dependencies)
	} else if statement != nil {
		dependencies = dmlExecutablePhysicalDependencies(statement.Tree())
	}
	return t.beginMutationStatementOver(ctx, statement, prepared, dependencies)
}

// beginMutationStatementOver begins a mutation that reads dependencies from
// the transaction view. A statement that also reads temporary tables names
// only its durable dependencies.
func (t *tx) beginMutationStatementOver(
	ctx context.Context,
	statement *query.DMLStatement,
	prepared *stmt,
	durable []physicalDependency,
) error {
	var (
		root         string
		dependencies []physicalDependency
		views        []viewDependency
	)
	if statement != nil && !isTxDDLKind(statement.Kind()) {
		root = statement.Table()
		dependencies = durable
	}
	if prepared != nil && prepared.views != nil {
		views = prepared.views.dependencies
	}
	pointOnly := t.canUseLivePointCut(root, statement, prepared, dependencies, views)
	rowReads := len(views) == 0 && statement != nil && !statement.UsesFullText() &&
		(prepared != nil && prepared.serialMutationSafe ||
			prepared == nil && serializableDirectMutationShape(statement.Tree()))
	if err := t.refreshStatementCutMode(
		ctx, root, dependencies, views, pointOnly, rowReads,
	); err != nil {
		return err
	}
	if t.isolation != IsolationSerializable || statement == nil {
		return nil
	}
	target := statement.Table()
	exactTarget := t.serializablePointMutation(statement, prepared)
	if !exactTarget {
		t.markSerializableRead(target)
	}
	for i := range dependencies {
		if prepared == nil {
			break
		}
		if exactTarget && dependencies[i].name == target {
			continue
		}
		t.markSerializableRead(dependencies[i].name)
	}
	if prepared != nil && prepared.insertSource != nil {
		for i := range prepared.insertSource.dependencies {
			t.markSerializableRead(prepared.insertSource.dependencies[i].name)
		}
		if prepared.insertSource.statement != nil {
			t.markSerializableRead(prepared.insertSource.statement.Table())
		}
	}
	return nil
}

func (t *tx) canUseLivePointCut(
	root string,
	statement *query.DMLStatement,
	prepared *stmt,
	dependencies []physicalDependency,
	views []viewDependency,
) bool {
	if t.isolation != IsolationReadCommitted || t.mutCTECutActive || statement == nil || root == "" || len(views) != 0 {
		return false
	}
	if statement.JoinFilter() != nil {
		return false
	}
	if t.isShadowManagedTable(root) || t.isDroppedTable(root) {
		return false
	}
	for i := range dependencies {
		if dependencies[i].name != "" && dependencies[i].name != root {
			return false
		}
	}
	tree := statement.Tree()
	if tree == nil {
		return false
	}
	switch statement.Kind() {
	case query.DMLInsert:
		ins := tree.Insert
		if ins == nil || ins.Source != nil || len(ins.Rows) != 1 ||
			ins.HasConflictAction() || ins.Returning != nil {
			return false
		}
		for _, expr := range ins.Rows[0].Exprs {
			if serializableScalarHasSubquery(expr) {
				return false
			}
		}
		return true
	case query.DMLUpdate:
		upd := tree.Update
		if upd == nil || t.conn.updateAssignsPrimaryKey(statement) {
			return false
		}
		return t.canUseLivePointMutationCut(root, upd.Filter, upd.Returning, len(upd.OrderBy), upd.Limit != nil, prepared)
	case query.DMLDelete:
		del := tree.Delete
		if del == nil || del.All {
			return false
		}
		return t.canUseLivePointMutationCut(root, del.Filter, del.Returning, len(del.OrderBy), del.Limit != nil, prepared)
	default:
		return false
	}
}

func (t *tx) canUseLivePointMutationCut(
	root string,
	filter, returning *sqlast.SelectStmt,
	orderByLen int,
	hasLimit bool,
	prepared *stmt,
) bool {
	if filter == nil || returning != nil || orderByLen != 0 || hasLimit {
		return false
	}
	if prepared != nil && !prepared.serialMutationSafe {
		return false
	}
	layout, exists := t.tableLayoutAtBegin(root)
	if !exists || layout.incarnation == nil {
		return false
	}
	if pk := layout.incarnation.rowKeyPath(); pk != "" {
		if prepared == nil || !prepared.pointCandidate || prepared.pointPath != pk {
			return false
		}
		return isSinglePKEqPredicate(filter.Where, pk)
	}
	return layout.incarnation.meta != nil &&
		isCompositePKEqPredicate(filter.Where, layout.incarnation.meta.PrimaryKeys)
}

// isCompositePKEqPredicate reports whether where is a pure AND conjunction
// binding every column of primaryKeys exactly once with a literal/parameter
// equality predicate (no extra conjuncts, subqueries, or path comparisons).
func isCompositePKEqPredicate(where *sqlast.Expr, primaryKeys []string) bool {
	const maxCols = 16
	n := len(primaryKeys)
	if where == nil || n <= 1 || n > maxCols || containsRuntimeSQLPathComparison(where) {
		return false
	}
	var seen [maxCols]bool
	var matched int
	var scratch [128]byte
	var walk func(*sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if e.Kind == sqlast.ExprAnd {
			if len(e.Kids) == 0 {
				return false
			}
			for i := range e.Kids {
				if !walk(e.Kids[i]) {
					return false
				}
			}
			return true
		}
		if e.Kind != sqlast.ExprCompare || e.Op != sqlast.OpEq ||
			e.Subquery != nil || e.Path == nil || e.RightPath != nil || e.Agg != sqlast.AggNone {
			return false
		}
		ptr := byteview.String(e.Path.AppendPointer(scratch[:0]))
		for i, pk := range primaryKeys {
			if pk == ptr {
				if seen[i] {
					return false
				}
				seen[i] = true
				matched++
				return true
			}
		}
		return false
	}
	return walk(where) && matched == n
}

func isSinglePKEqPredicate(where *sqlast.Expr, primaryKey string) bool {
	if primaryKey == "" || where == nil || where.Kind != sqlast.ExprCompare ||
		where.Op != sqlast.OpEq || where.Subquery != nil ||
		where.Path == nil || where.RightPath != nil {
		return false
	}
	var scratch [128]byte
	return byteview.String(where.Path.AppendPointer(scratch[:0])) == primaryKey
}

func (statement *stmt) physicalDependencies() []physicalDependency {
	if statement == nil {
		return nil
	}
	return statement.dependencies
}

// serializablePointMutation recognizes target reads whose complete logical
// dependency is a bounded set of primary keys. INSERT SELECT and every scan,
// secondary/range predicate, join, or subquery remain relation-coarse.
func (t *tx) serializablePointMutation(
	statement *query.DMLStatement,
	prepared *stmt,
) bool {
	if statement == nil {
		return false
	}
	state := t.tables.get(statement.Table())
	if state == nil {
		return false
	}
	if prepared != nil {
		if !prepared.serialMutationSafe {
			return false
		}
		return statement.Kind() == query.DMLInsert ||
			((statement.Kind() == query.DMLUpdate || statement.Kind() == query.DMLDelete) &&
				prepared.pointCandidate && prepared.pointPath == state.rowKeyPath())
	}
	tree := statement.Tree()
	if !serializableDirectMutationShape(tree) {
		return false
	}
	switch statement.Kind() {
	case query.DMLInsert:
		return true
	case query.DMLUpdate:
		return isPrimaryPredicate(tree.Update.Filter.Where, state.rowKeyPath())
	case query.DMLDelete:
		return isPrimaryPredicate(tree.Delete.Filter.Where, state.rowKeyPath())
	default:
		return false
	}
}

func directTableSelectsOK(table string, filter, returning *sqlast.SelectStmt) bool {
	return filter != nil &&
		serializableDirectRelationSelect(filter, table) &&
		(returning == nil || serializableDirectRelationSelect(returning, table))
}

func serializableDirectMutationShape(statement *sqlast.Statement) bool {
	if statement == nil {
		return false
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		return statement.Insert != nil && statement.Insert.Source == nil &&
			(statement.Insert.Returning == nil || serializableDirectRelationSelect(
				statement.Insert.Returning, statement.Insert.Table,
			))
	case sqlast.KindUpdate:
		return statement.Update != nil &&
			directTableSelectsOK(statement.Update.Table, statement.Update.Filter, statement.Update.Returning)
	case sqlast.KindDelete:
		return statement.Delete != nil &&
			directTableSelectsOK(statement.Delete.Table, statement.Delete.Filter, statement.Delete.Returning)
	default:
		return false
	}
}

func (s *txTable) ensureMaterializedSnapshot() error {
	if !s.livePointCut || s.snapshot != nil || s.incarnation == nil || s.incarnation.collection == nil {
		return nil
	}
	snap := s.takeIdleSnapshot()
	if err := s.incarnation.collection.SnapshotInto(snap); err != nil {
		s.idleSnapshot = snap
		return err
	}
	s.snapshot = snap
	s.livePointCut = false
	return nil
}

func (s *txTable) takeIdleSnapshot() *durable.Snapshot {
	if snap := s.idleSnapshot; snap != nil {
		s.idleSnapshot = nil
		return snap
	}
	return new(durable.Snapshot)
}

func (t *tx) querySource(tableName string) (query.Source, error) {
	if t.done {
		return query.Source{}, errors.New("vibedb: transaction is finished")
	}
	state, ok := t.tables.find(tableName)
	if !ok {
		return query.Source{}, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName)
	}
	if err := state.ensureMaterializedSnapshot(); err != nil {
		return query.Source{}, err
	}
	if err := t.spillFailure(); err != nil {
		return query.Source{}, err
	}
	if state.bulkStream != nil {
		if err := state.materializeBulkStream(t); err != nil {
			return query.Source{}, err
		}
	}
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return query.Source{}, err
		}
	}
	if state.snapshot != nil && !state.truncated {
		if state.readCut != nil && !state.readCut.FullOwnership() {
			if state.readWriteCount() == 0 {
				return query.FromFileFiltered(state.snapshot, &state.filterSource), nil
			}
			if err := materializeFilteredOverlayInto(&state.emptyDocs, state, primaryRangeBinding{}); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.incarnation.isColumnar() {
			if state.readWriteCount() == 0 {
				return query.FromFileColumnar(state.snapshot, state.incarnation.columnarSchema), nil
			}
			if err := materializeColumnarOverlayInto(&state.emptyDocs, state); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.readWriteCount() == 0 {
			return query.FromFile(state.snapshot), nil
		}
		return query.FromFileOverlay(state.snapshot, &state.overlaySource), nil
	}
	if state.pointBacked {
		// A point session has no durable snapshot. Preserve its exact source for
		// callers that use QueryInto directly; QueryCandidateKeysInto reaches the
		// same document through appendRaw and therefore retains identical
		// predicate, projection, aggregate, order, and limit semantics.
		state.emptyDocs.Reset()
		if state.pointFound {
			if _, err := state.emptyDocs.Append(state.pointDocument); err != nil {
				return query.Source{}, err
			}
		}
		return query.FromSegment(&state.emptyDocs), nil
	}

	// A table without a durable file was empty at the selected isolation cut.
	// Its transaction view therefore consists only of the bounded pending set.
	// Refill one retained Segment rather than allocate a heap Table on
	// every read.
	state.emptyDocs.Reset()
	for wi := range state.readWriteCount() {
		_, mutation := state.readWriteAt(wi)
		if mutation.Remove {
			continue
		}
		if _, err := state.emptyDocs.Append(mutation.Document()); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromSegment(&state.emptyDocs), nil
}

func (s *txTable) mutCTEMark() *savepointTableMark {
	if s == nil || s.owner == nil || !s.owner.mutCTECutActive {
		return nil
	}
	t := s.owner
	if t.mutCTEMarkIdx < 0 || t.mutCTEMarkIdx >= len(t.savepoints) {
		return nil
	}
	return t.savepoints[t.mutCTEMarkIdx].tableMark(s.name)
}

func (s *txTable) readWriteGet(key string) (txMutation, bool) {
	mark := s.mutCTEMark()
	if mark == nil {
		return s.writes.get(key)
	}
	at, m, ok := s.writes.getAt(key)
	if !ok || at >= mark.orderLen {
		return txMutation{}, false
	}
	if mark.undo != nil {
		if prev, overwritten := mark.undo.GetString(key); overwritten {
			return prev, true
		}
	}
	return m, true
}

func (s *txTable) readWriteHas(key string) bool {
	mark := s.mutCTEMark()
	if mark == nil {
		return s.writes.has(key)
	}
	at, ok := s.writes.position(key)
	return ok && at < mark.orderLen
}

func (s *txTable) readWriteHasBytes(key []byte) bool {
	return s.readWriteHas(byteview.String(key))
}

func (s *txTable) readWriteCount() int {
	if mark := s.mutCTEMark(); mark != nil {
		return mark.orderLen
	}
	return s.writes.count()
}

func (s *txTable) readWriteAt(i int) (string, txMutation) {
	key, m := s.writes.at(i)
	if mark := s.mutCTEMark(); mark != nil && mark.undo != nil {
		if prev, overwritten := mark.undo.GetString(key); overwritten {
			return key, prev
		}
	}
	return key, m
}

func (s *txTable) readLenDelta() int64 {
	if mark := s.mutCTEMark(); mark != nil {
		return mark.lenDelta
	}
	return s.writes.lenDelta()
}

func (s *txTable) keyModifiedSinceMark(key string) bool {
	mark := s.mutCTEMark()
	if mark == nil {
		return false
	}
	at, ok := s.writes.position(key)
	if !ok {
		return false
	}
	if at >= mark.orderLen {
		return true
	}
	return mark.undo != nil && mark.undo.HasString(key)
}

func (s *txTable) filterUnmodifiedSinceMark(keys []string) []string {
	if len(keys) == 0 || s.mutCTEMark() == nil {
		return keys
	}
	kept := keys[:0]
	for _, key := range keys {
		if !s.keyModifiedSinceMark(key) {
			kept = append(kept, key)
		}
	}
	clear(keys[len(kept):])
	return kept
}

// Lookup, RangePresent, and LenDelta implement query.FileOverlay
// directly over the transaction's bounded pending map. Documents remain stable
// for the execution: the connection refuses another statement while rows are
// open.
func (s *txTable) Lookup(key []byte) (value []byte, present, shadowed bool) {
	if s.bulkStream != nil {
		_ = s.materializeBulkStream(nil)
	}
	if s.copySlab != nil {
		_ = s.materializeCopyBulkSlab()
	}
	mutation, ok := s.readWriteGet(string(key))
	if !ok {
		return nil, false, false
	}
	if mutation.Remove {
		return nil, false, true
	}
	return mutation.Document(), true, true
}

func (s *txTable) RangeInserts(visit func(value []byte) error) error {
	if s.bulkStream != nil {
		if err := s.materializeBulkStream(nil); err != nil {
			return err
		}
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	for wi := range s.readWriteCount() {
		_, mutation := s.readWriteAt(wi)
		if mutation.Existed || mutation.Remove {
			continue
		}
		if err := visit(mutation.Document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) RangePresent(visit func(key, value []byte) error) error {
	if s.bulkStream != nil {
		if err := s.materializeBulkStream(nil); err != nil {
			return err
		}
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	for wi := range s.readWriteCount() {
		key, mutation := s.readWriteAt(wi)
		if mutation.Remove {
			continue
		}
		if err := visit(byteview.Bytes(key), mutation.Document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) LenDelta() int64 {
	if s.bulkStream != nil {
		return s.readLenDelta() + int64(s.bulkStream.rows)
	}
	if s.copySlab != nil {
		return s.readLenDelta() + int64(s.copySlab.rows)
	}
	return s.readLenDelta()
}

// appendRawRead appends the read-view document for key into dst, honoring any
// active mutation-CTE pre-statement snapshot cut.
func (s *txTable) appendRawRead(dst []byte, key string) ([]byte, bool, error) {
	return s.appendRawWith(dst, key, true)
}

// appendRaw appends the live transaction-visible document for key into dst.
func (s *txTable) appendRaw(dst []byte, key string) ([]byte, bool, error) {
	return s.appendRawWith(dst, key, false)
}

func (s *txTable) appendRawWith(dst []byte, key string, readView bool) ([]byte, bool, error) {
	if !s.Keep(byteview.Bytes(key)) {
		return dst, false, nil
	}
	if s.pointBacked {
		if !s.pointFound || key != s.pointKey {
			return dst, false, nil
		}
		return append(dst, s.pointDocument...), true, nil
	}
	if s.bulkStream != nil {
		if s.bulkStream.stream.IsKeyAboveLast(byteview.Bytes(key)) {
			return dst, false, nil
		}
		if err := s.materializeBulkStream(nil); err != nil {
			return dst, false, err
		}
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return dst, false, err
		}
	}
	var mutation txMutation
	var ok bool
	if readView {
		mutation, ok = s.readWriteGet(key)
	} else {
		mutation, ok = s.writes.get(key)
	}
	if ok {
		if mutation.Remove {
			return dst, false, nil
		}
		return append(dst, mutation.Document()...), true, nil
	}
	if s.truncated {
		return dst, false, nil
	}
	if s.livePointCut {
		return s.incarnation.collection.AppendDocument(dst, byteview.Bytes(key))
	}
	if s.snapshot == nil {
		return dst, false, nil
	}
	if s.incarnation.isColumnar() {
		return getColumnarRowJSONFromSnapshot(dst, s.snapshot, byteview.Bytes(key))
	}
	return s.snapshot.AppendDocument(dst, byteview.Bytes(key))
}

// containsRead reports whether key exists in the read view, honoring any
// active mutation-CTE pre-statement snapshot cut.
func (s *txTable) containsRead(key string) (bool, error) {
	return s.containsWith(key, true)
}

func (s *txTable) contains(key string) (bool, error) {
	return s.containsWith(key, false)
}

func (s *txTable) containsWith(key string, readView bool) (bool, error) {
	if s.pointBacked {
		return s.pointFound && key == s.pointKey, nil
	}
	if s.bulkStream != nil {
		if s.bulkStream.stream.IsKeyAboveLast(byteview.Bytes(key)) {
			return false, nil
		}
		if err := s.materializeBulkStream(nil); err != nil {
			return false, err
		}
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return false, err
		}
	}
	var mutation txMutation
	var ok bool
	if readView {
		mutation, ok = s.readWriteGet(key)
	} else {
		mutation, ok = s.writes.get(key)
	}
	if ok {
		return !mutation.Remove, nil
	}
	if s.truncated {
		return false, nil
	}
	if s.livePointCut {
		return s.incarnation.collection.ContainsKey(byteview.Bytes(key))
	}
	if s.snapshot == nil {
		return false, nil
	}
	if s.incarnation.isColumnar() {
		return hasColumnarKeyInSnapshot(s.snapshot, byteview.Bytes(key))
	}
	return s.snapshot.ContainsKey(byteview.Bytes(key))
}
