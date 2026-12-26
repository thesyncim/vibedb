package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (t *tx) markSerializableRead(name string) {
	if t.isolation != IsolationSerializable || t.readOnly {
		return
	}
	if state := t.tables[name]; state != nil {
		t.promoteSerializableRead(state)
	}
}

// trackSerializablePointReads retains exact primary-key dependencies until the
// transaction-wide key or owned-byte bound is reached. Promotion is monotonic:
// a coarse dependency supersedes and releases the table's exact set, and a
// later savepoint rollback can never narrow it again.
func (t *tx) trackSerializablePointReads(state *txTable, keys []string) {
	if t.isolation != IsolationSerializable || t.readOnly || state == nil ||
		state.serialReadCoarse {
		return
	}
	for _, key := range keys {
		if state.serialReadSet != nil && state.serialReadSet.Has(byteview.Bytes(key)) {
			continue
		}
		if t.serialReadKeys >= txSerializableReadKeys ||
			len(key) > txSerializableReadBytes-t.serialReadBytes {
			t.promoteSerializableRead(state)
			return
		}
		owned, ok := t.ownSerializableReadKey(state, key)
		if !ok {
			t.promoteSerializableRead(state)
			return
		}
		if state.serialReadSet == nil {
			state.serialReadSet = bytemap.NewSet(16)
		}
		state.serialReadSet.Add(byteview.Bytes(owned))
		state.serialReadOrder = append(state.serialReadOrder, owned)
		state.serialReadBytes += len(owned)
		t.serialReadKeys++
		t.serialReadBytes += len(owned)
	}
}

func (t *tx) trackSerializablePointRead(state *txTable, key string) {
	keys := [...]string{key}
	t.trackSerializablePointReads(state, keys[:])
}

func (t *tx) ownSerializableReadKey(
	state *txTable,
	key string,
) (string, bool) {
	if len(key) == 0 {
		return "", true
	}
	if cap(state.serialReadArena)-len(state.serialReadArena) < len(key) {
		remaining := txSerializableReadBytes - t.serialReadRetained
		if remaining < len(key) {
			return "", false
		}
		if cap(state.serialReadArena) != 0 {
			state.serialReadChunks = append(
				state.serialReadChunks, state.serialReadArena,
			)
		}
		next := cap(state.serialReadArena) * 2
		if next < 64 {
			next = 64
		}
		if next < len(key) {
			next = len(key)
		}
		if next > remaining {
			next = remaining
		}
		state.serialReadArena = make([]byte, 0, next)
		state.serialReadRetained += next
		t.serialReadRetained += next
	}
	start := len(state.serialReadArena)
	state.serialReadArena = append(state.serialReadArena, key...)
	return byteview.String(
		state.serialReadArena[start:len(state.serialReadArena):len(state.serialReadArena)],
	), true
}

func (t *tx) promoteSerializableRead(state *txTable) {
	if state == nil || state.serialReadCoarse {
		return
	}
	state.serialReadCoarse = true
	if t.serialReadKeys >= len(state.serialReadOrder) {
		t.serialReadKeys -= len(state.serialReadOrder)
	} else {
		t.serialReadKeys = 0
	}
	if t.serialReadBytes >= state.serialReadBytes {
		t.serialReadBytes -= state.serialReadBytes
	} else {
		t.serialReadBytes = 0
	}
	if t.serialReadRetained >= state.serialReadRetained {
		t.serialReadRetained -= state.serialReadRetained
	} else {
		t.serialReadRetained = 0
	}
	state.serialReadSet = nil
	state.serialReadOrder = nil
	state.serialReadBytes = 0
	state.serialReadArena = nil
	state.serialReadChunks = nil
	state.serialReadRetained = 0
}

func (t *tx) serializablePointQuery(statement *stmt) (*txTable, bool) {
	if t.isolation != IsolationSerializable || statement == nil ||
		statement.query == nil || !statement.serialPointSafe {
		return nil, false
	}
	state := t.tables[statement.query.Table()]
	return state, state != nil && statement.pointCandidate &&
		statement.pointPath == state.rowKeyPath()
}

// serializableDirectRelationSelect proves that one SELECT has exactly one
// physical root and no nested execution that could read another row (including
// another reference to the same table, whose dependency name is deduplicated).
// It is intentionally narrower than the executor's single-source fast path.
func serializableDirectRelationSelect(
	statement *sqlast.SelectStmt,
	collection string,
) bool {
	if statement == nil || statement.With != nil || statement.Set != nil ||
		len(statement.From) != 1 {
		return false
	}
	relation := &statement.From[0]
	if relation.Kind != sqlast.RelationTable ||
		relation.Name != collection || relation.Query != nil ||
		relation.Lateral != nil || relation.On != nil {
		return false
	}
	if serializableExprHasSubquery(statement.Where) ||
		serializableExprHasSubquery(statement.Having) {
		return false
	}
	for i := range statement.Columns {
		if serializableScalarHasSubquery(statement.Columns[i].Scalar) {
			return false
		}
	}
	for i := range statement.OrderBy {
		if serializableScalarHasSubquery(statement.OrderBy[i].Scalar) {
			return false
		}
	}
	return true
}

func serializableExprHasSubquery(expression *sqlast.Expr) bool {
	if expression == nil {
		return false
	}
	if expression.Subquery != nil ||
		serializableScalarHasSubquery(expression.ScalarLeft) ||
		serializableScalarHasSubquery(expression.ScalarRight) {
		return true
	}
	for _, child := range expression.Kids {
		if serializableExprHasSubquery(child) {
			return true
		}
	}
	return false
}

func serializableScalarHasSubquery(expression *sqlast.ScalarExpr) bool {
	if expression == nil {
		return false
	}
	if serializableScalarHasSubquery(expression.Left) ||
		serializableScalarHasSubquery(expression.Right) ||
		serializableScalarHasSubquery(expression.Else) {
		return true
	}
	for i := range expression.Whens {
		when := &expression.Whens[i]
		if serializableExprHasSubquery(when.Predicate) ||
			serializableScalarHasSubquery(when.Match) ||
			serializableScalarHasSubquery(when.Result) {
			return true
		}
	}
	return false
}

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
		ctx, root, statementDependencies(statement), views, false, rowReads,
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
	if statement != nil {
		switch statement.Kind() {
		case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
			query.DDLTruncate, query.DDLDropIndex:
		default:
			root = statement.Table()
			dependencies = durable
		}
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
	if t.isolation != IsolationReadCommitted || statement == nil || root == "" || len(views) != 0 {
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
		if upd == nil || upd.Filter == nil || upd.Returning != nil ||
			len(upd.OrderBy) != 0 || upd.Limit != nil ||
			t.conn.updateAssignsPrimaryKey(statement) {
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
			return isSinglePKEqPredicate(upd.Filter.Where, pk)
		}
		return layout.incarnation.meta != nil &&
			isCompositePKEqPredicate(upd.Filter.Where, layout.incarnation.meta.PrimaryKeys)
	case query.DMLDelete:
		del := tree.Delete
		if del == nil || del.All || del.Filter == nil || del.Returning != nil ||
			len(del.OrderBy) != 0 || del.Limit != nil {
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
			return isSinglePKEqPredicate(del.Filter.Where, pk)
		}
		return layout.incarnation.meta != nil &&
			isCompositePKEqPredicate(del.Filter.Where, layout.incarnation.meta.PrimaryKeys)
	default:
		return false
	}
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

func statementDependencies(statement *stmt) []physicalDependency {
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
	state := t.tables[statement.Table()]
	if state == nil {
		return false
	}
	if prepared != nil {
		if !prepared.serialMutationSafe {
			return false
		}
		switch statement.Kind() {
		case query.DMLInsert:
			return true
		case query.DMLUpdate, query.DMLDelete:
			return prepared.pointCandidate &&
				prepared.pointPath == state.rowKeyPath()
		default:
			return false
		}
	}
	tree := statement.Tree()
	if tree == nil {
		return false
	}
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
		return statement.Update != nil && statement.Update.Filter != nil &&
			serializableDirectRelationSelect(
				statement.Update.Filter, statement.Update.Table,
			) && (statement.Update.Returning == nil ||
			serializableDirectRelationSelect(
				statement.Update.Returning, statement.Update.Table,
			))
	case sqlast.KindDelete:
		return statement.Delete != nil && statement.Delete.Filter != nil &&
			serializableDirectRelationSelect(
				statement.Delete.Filter, statement.Delete.Table,
			) && (statement.Delete.Returning == nil ||
			serializableDirectRelationSelect(
				statement.Delete.Returning, statement.Delete.Table,
			))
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
	state, ok := t.tables[tableName]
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
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return query.Source{}, err
		}
	}
	if state.snapshot != nil && !state.truncated {
		if state.readCut != nil && !state.readCut.FullOwnership() {
			if state.writes.count() == 0 {
				return query.FromFileFiltered(state.snapshot, &state.filterSource), nil
			}
			if err := materializeFilteredOverlayInto(&state.emptyDocs, state, primaryRangeBinding{}); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.incarnation.isColumnar() {
			if state.writes.count() == 0 {
				return query.FromFileColumnar(state.snapshot, state.incarnation.columnarSchema), nil
			}
			if err := materializeColumnarOverlayInto(&state.emptyDocs, state); err != nil {
				return query.Source{}, err
			}
			return query.FromSegment(&state.emptyDocs), nil
		}
		if state.writes.count() == 0 {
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
	for wi := range state.writes.count() {
		_, mutation := state.writes.at(wi)
		if mutation.remove {
			continue
		}
		if _, err := state.emptyDocs.Append(mutation.document()); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromSegment(&state.emptyDocs), nil
}

// Lookup, RangePresent, and LenDelta implement query.FileOverlay
// directly over the transaction's bounded pending map. Documents remain stable
// for the execution: the connection refuses another statement while rows are
// open.
func (s *txTable) Lookup(key []byte) (value []byte, present, shadowed bool) {
	if s.copySlab != nil {
		_ = s.materializeCopyBulkSlab()
	}
	mutation, ok := s.writes.get(string(key))
	if !ok {
		return nil, false, false
	}
	if mutation.remove {
		return nil, false, true
	}
	return mutation.document(), true, true
}

func (s *txTable) RangeInserts(visit func(value []byte) error) error {
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	for wi := range s.writes.count() {
		_, mutation := s.writes.at(wi)
		if mutation.existed || mutation.remove {
			continue
		}
		if err := visit(mutation.document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) RangePresent(visit func(key, value []byte) error) error {
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	for wi := range s.writes.count() {
		key, mutation := s.writes.at(wi)
		if mutation.remove {
			continue
		}
		if err := visit(byteview.Bytes(key), mutation.document()); err != nil {
			return err
		}
	}
	return nil
}

func (s *txTable) LenDelta() int64 {
	if s.copySlab != nil {
		return s.writes.lenDelta() + int64(s.copySlab.rows)
	}
	return s.writes.lenDelta()
}

// appendRaw appends the transaction-visible document for key into dst.
func (s *txTable) appendRaw(dst []byte, key string) ([]byte, bool, error) {
	if !s.Keep(byteview.Bytes(key)) {
		return dst, false, nil
	}
	if s.pointBacked {
		if !s.pointFound || key != s.pointKey {
			return dst, false, nil
		}
		return append(dst, s.pointDocument...), true, nil
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return dst, false, err
		}
	}
	if mutation, ok := s.writes.get(key); ok {
		if mutation.remove {
			return dst, false, nil
		}
		return append(dst, mutation.document()...), true, nil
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

func (s *txTable) contains(key string) (bool, error) {
	if s.pointBacked {
		return s.pointFound && key == s.pointKey, nil
	}
	if s.copySlab != nil {
		if err := s.materializeCopyBulkSlab(); err != nil {
			return false, err
		}
	}
	if mutation, ok := s.writes.get(key); ok {
		return !mutation.remove, nil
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

func (t *tx) execMutation(statement *query.DMLStatement, args []any) (sqldriver.Result, error) {
	return t.execMutationContext(backgroundContext, statement, args)
}

func (t *tx) execMutationContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
) (sqldriver.Result, error) {
	return t.execMutationCore(ctx, statement, args, nil, nil, nil)
}

func (t *tx) execPreparedMutationContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (sqldriver.Result, error) {
	if prepared == nil {
		return nil, errors.New("vibedb: internal prepared transaction mutation is nil")
	}
	return t.execMutationCore(
		ctx, prepared.mutation, args, nil, nil, prepared,
	)
}

func (t *tx) execPreparedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (query.Cursor, error) {
	if prepared == nil {
		return query.Cursor{}, errors.New(
			"vibedb: internal prepared transaction mutation is nil",
		)
	}
	var cursor query.Cursor
	_, err := t.execMutationCore(
		ctx, prepared.mutation, args, prepared.query, &cursor, prepared,
	)
	return cursor, err
}

// txStatement is one key-selected mutation on its way to the write set.
type txStatement struct {
	statement *query.DMLStatement
	prepared  *stmt
	tableName string
	state     *txTable
	limits    durable.Options
	event     sqlast.TriggerEvent
	// actionMeta is set when the table's triggers fire for this statement.
	actionMeta *tableMeta
	triggers   dmlTriggers
	work       *txDMLWork
	staged     []stagedTxMutation
	// prior holds what AFTER triggers need beyond the BEFORE pass. It keeps
	// stagedTxMutation small for tables without triggers.
	prior  txTriggerImages
	source insertSelectStageAccount
}

func (t *tx) execMutationCore(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	prepared *stmt,
) (sqldriver.Result, error) {
	return t.execMutationOver(ctx, statement, args, returning, returned, prepared, nil)
}

// execMutationOver is execMutationCore for a join-selected UPDATE or DELETE
// whose join reads relations outside the transaction view, such as temporary
// tables. joined runs that join; nil reads the transaction view.
func (t *tx) execMutationOver(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	prepared *stmt,
	joined joinedRows,
) (res sqldriver.Result, resultErr error) {
	// Nested trigger writes already borrow the outer cancellation context.
	if flag := t.conn.exec.Options.Cancel; flag != nil && ctx != &t.mutationCtx {
		if t.mutationCtx.Context == nil {
			t.mutationCtx = cooperativeContext{ctx, flag}
			defer func() { t.mutationCtx = cooperativeContext{} }()
			ctx = &t.mutationCtx
		} else {
			ctx = withCooperativeCancellation(ctx, flag)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	// Replicated mode takes precedence over read-only and DDL classification so
	// every direct DML/DDL/RETURNING attempt has one typed refusal.
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if prepared != nil {
		if err := prepared.validateTransactionViewDependencies(); err != nil {
			return nil, err
		}
	}
	switch statement.Kind() {
	case query.DDLCreateTable, query.DDLCreateIndex, query.DDLAlterTable, query.DDLDropTable,
		query.DDLTruncate, query.DDLDropIndex:
		return t.execDDLStatement(ctx, statement)
	}
	// Object-kind and prepared view-rebind errors are more specific than a
	// missing physical table in a lazily captured Read Committed cut. Run this
	// immutable catalog preflight first; it also rechecks the live catalog, so a
	// mutation can never proceed using a stale table-as-view interpretation.
	if err := t.validateViewTableTarget(statement.Tree()); err != nil {
		return nil, err
	}
	if err := t.beginMutationStatement(ctx, statement, prepared); err != nil {
		return nil, err
	}
	tableName := statement.Table()
	state, ok := t.tables[tableName]
	if !ok {
		return nil, fmt.Errorf(
			"%w: %q was not present when the transaction began",
			ErrTableNotFound, tableName)
	}
	if !t.shadowTableExists(tableName) {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	limits := state.limits
	var actionMeta *tableMeta
	event := sqlast.TriggerInsert
	switch statement.Kind() {
	case query.DMLUpdate:
		event = sqlast.TriggerUpdate
	case query.DMLDelete:
		event = sqlast.TriggerDelete
	}
	var triggers dmlTriggers
	if state.incarnation != nil && hasTriggerActions(state.incarnation.meta) && (event != sqlast.TriggerDelete || hasDeleteTriggers(state.incarnation.meta)) {
		if prepared == nil {
			// Trigger actions run as statements prepared on the owner.
			return nil, errTriggerShape
		}
		actionMeta = state.incarnation.meta
		upsert := event == sqlast.TriggerInsert && statement.Tree().Insert.OnConflictUpdate != nil
		triggers = newDMLTriggers(prepared, actionMeta, event, upsert)
	}

	// A BEFORE statement program may have already written to other tables
	// when row selection, constraint checking or a later action fails. The
	// outermost statement owns the undo boundary for its whole trigger tree.
	beforeStatement, afterStatement, after := triggers.beforeStatement, triggers.afterStatement, triggers.afterRows
	if beforeStatement {
		if t.conn.triggerDepth == 0 {
			if err := t.savepoint(triggerMark); err != nil {
				return nil, err
			}
			defer func() { resultErr = finishTriggerMark(t, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
	}
	// Park this table's scratch during nested trigger execution. A
	// recursive write to the same table must get a separate backing slice.
	work := state.work
	state.work = nil
	if work == nil {
		work = new(txDMLWork)
	}
	m := txStatement{
		statement: statement, prepared: prepared, tableName: tableName, state: state, limits: limits,
		event: event, actionMeta: actionMeta, triggers: triggers, work: work, staged: work.staged[:0],
	}
	defer func() {
		clear(m.staged)
		work.staged = m.staged[:0]
		work.recycle()
		state.work = work
	}()
	switch statement.Kind() {
	case query.DMLInsert:
		if done, err := t.stageInsert(ctx, &m, args, returning, returned); err != nil || done != nil {
			return done, err
		}
	case query.DMLUpdate, query.DMLDelete:
		return t.changeRows(ctx, &m, args, returning, returned, joined)
	default:
		return nil, fmt.Errorf("vibedb: unsupported transaction statement %s", statement.Kind())
	}

	staged := m.staged
	limit := limits.MaxBatchDocuments
	distinct := state.highWaterKeys
	if distinct < state.writes.count() {
		distinct = state.writes.count()
	}
	for _, mutation := range staged {
		if _, present := state.writes.get(mutation.key); !present {
			distinct++
		}
	}
	if distinct > limit {
		return nil, fmt.Errorf(
			"%w: statement would bring table %q to %d distinct keys, limit %d: %w",
			ErrTransactionTooLarge, tableName, distinct, limit, durable.ErrBatchTooLarge)
	}
	stagedBytes := state.highWaterBytes
	if stagedBytes < state.stagedBytes {
		stagedBytes = state.stagedBytes
	}
	probeBytes := state.stagedBytes
	for _, mutation := range staged {
		if previous, ok := state.writes.get(mutation.key); ok {
			probeBytes -= len(mutation.key) + len(previous.document())
		}
		probeBytes += len(mutation.key) + len(mutation.document)
		if probeBytes > stagedBytes {
			stagedBytes = probeBytes
		}
		if stagedBytes > limits.MaxBatchBytes {
			return nil, fmt.Errorf(
				"%w: statement would stage %d key/document bytes for table %q, limit %d: %w",
				ErrTransactionTooLarge, stagedBytes, tableName,
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
	}
	if err := t.resolveStagedMutationsContext(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := checkTransactionUnique(ctx, state, staged); err != nil {
		return nil, err
	}
	if err := t.conn.db.validateTxExcludeLocked(tableName, state, staged); err != nil {
		return nil, err
	}
	after = after && len(staged) > 0
	applyBeforeReturning := after || afterStatement
	if applyBeforeReturning && !beforeStatement && t.conn.triggerDepth == 0 {
		if err := t.savepoint(triggerMark); err != nil {
			return nil, err
		}
		defer func() { resultErr = finishTriggerMark(t, resultErr) }()
	}
	if applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, staged); err != nil {
				return nil, err
			}
		}

		if after {
			for i, row := range staged {
				if err := triggers.fireRow(ctx, row.document, m.prior.get(i), event); err != nil {
					return nil, err
				}
			}
		}
		// AFTER STATEMENT follows all AFTER ROW actions and runs once even
		// when the predicate selected no rows.
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New(
				"vibedb: internal RETURNING cursor is nil",
			)
		}
		insertSource := statement.Kind() == query.DMLInsert &&
			prepared != nil && prepared.insertSource != nil
		// Trigger statements have reused the point documents that held
		// the INSERT ... SELECT rows; rebuild them from the detached rows.
		rebuild := !insertSource || applyBeforeReturning
		if rebuild {
			t.conn.pointDocs.Reset()
		}
		for i := range staged {
			if !rebuild {
				break
			}
			if _, err := t.conn.pointDocs.Append(staged[i].document); err != nil {
				return nil, err
			}
		}
		var cursor query.Cursor
		var err error
		if insertSource {
			if !m.source.active {
				return nil, errors.New(
					"vibedb: internal transaction INSERT SELECT account is inactive",
				)
			}
			cursor, err = runInsertSelectReturning(
				returning, &t.conn.exec,
				query.FromSegment(&t.conn.pointDocs),
				&m.source.budget,
				m.source.sourceRootBytes,
			)
		} else {
			cursor, err = returning.RunInto(
				&t.conn.exec, query.FromSegment(&t.conn.pointDocs), nil,
			)
		}
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if !applyBeforeReturning {
		if handled, err := t.commitTxStagedWithFK(ctx, tableName, state, staged, nil, prepared); err != nil {
			return nil, err
		} else if !handled {
			if err := t.applyResolvedMutations(state, staged); err != nil {
				return nil, err
			}
		}
	}
	return result{affected: int64(len(staged))}, nil
}

func (t *tx) consumePrimaryMutationGuard(relation string, selected []string) error {
	guard := t.primaryMutationGuard
	if guard == nil {
		return nil
	}
	t.primaryMutationGuard = nil
	if guard.relation != relation || len(guard.keys) != len(selected) {
		return ErrDistributedTransactionConflict
	}
	ordered := slices.Clone(selected)
	slices.Sort(ordered)
	for i := range ordered {
		if ordered[i] != guard.keys[i] {
			return ErrDistributedTransactionConflict
		}
	}
	return nil
}

func (t *tx) stage(state *txTable, key string, document []byte, remove bool) error {
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	existed := false
	if entry, present := state.writes.get(key); present {
		existed = entry.existed
	} else {
		t.trackSerializablePointRead(state, key)
		if !state.truncated && state.livePointCut {
			found, err := state.incarnation.collection.ContainsKey(byteview.Bytes(key))
			if err != nil {
				return err
			}
			existed = found
		} else if state.snapshot != nil && !state.truncated {
			var found bool
			var err error
			if state.incarnation.isColumnar() {
				found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(key))
			} else {
				var raw []byte
				raw, found, err = state.snapshot.AppendRaw(
					state.existenceScratch[:0], byteview.Bytes(key),
				)
				state.existenceScratch = raw[:0]
			}
			if err != nil {
				return err
			}
			existed = found
		}
	}
	return t.stageKnown(state, key, document, remove, existed)
}

// applyStagedMutations is the transaction statement's two-phase publication.
// Resolve every potentially fallible snapshot lookup before changing pending;
// once that pass succeeds, stageKnown only updates transaction-owned memory.
func (t *tx) applyStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	if err := t.resolveStagedMutations(state, staged); err != nil {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}

func (t *tx) resolveStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	return t.resolveStagedMutationsContext(
		backgroundContext, state, staged,
	)
}

func (t *tx) resolveStagedMutationsContext(
	ctx context.Context,
	state *txTable,
	staged []stagedTxMutation,
) error {
	if state.copySlab != nil {
		if err := state.materializeCopyBulkSlab(); err != nil {
			return err
		}
	}
	cancellable := ctx.Done() != nil
	for i := range staged {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		mutation := &staged[i]
		if entry, present := state.writes.get(mutation.key); present {
			mutation.existed = entry.existed
			continue
		}
		t.trackSerializablePointRead(state, mutation.key)
		if state.truncated {
			continue
		}
		if state.livePointCut {
			found, err := state.incarnation.collection.ContainsKey(byteview.Bytes(mutation.key))
			if err != nil {
				return err
			}
			mutation.existed = found
			continue
		}
		if state.snapshot == nil {
			continue
		}
		var found bool
		var err error
		if state.incarnation.isColumnar() {
			found, err = hasColumnarKeyInSnapshot(state.snapshot, byteview.Bytes(mutation.key))
		} else {
			var raw []byte
			raw, found, err = state.snapshot.AppendRaw(
				state.existenceScratch[:0], byteview.Bytes(mutation.key),
			)
			state.existenceScratch = raw[:0]
		}
		if err != nil {
			return err
		}
		mutation.existed = found
	}
	return nil
}

// applyResolvedMutations publishes one resolved statement into state. Only a
// spill I/O failure can fail it, and that poisons the whole transaction, so a
// partly applied statement is never observable by a statement that runs.
func (t *tx) applyResolvedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	for i := range staged {
		mutation := &staged[i]
		if err := t.stageKnown(
			state, mutation.key, mutation.document,
			mutation.remove, mutation.existed,
		); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) stageKnown(
	state *txTable,
	key string,
	document []byte,
	remove, existed bool,
) error {
	if err := t.spillFailure(); err != nil {
		return err
	}
	if err := t.maybeSpill(state, len(key)+len(document)); err != nil {
		return err
	}
	if spill := state.writes.spill; spill != nil {
		previous, present := spill.get(key)
		if present {
			t.recordSavepointOverwrite(state, key, 0, &previous)
			if state.writes.unique != nil {
				if at, ok := state.writes.position(key); ok {
					state.writes.replace(at, &previous, document, remove)
				}
			}
			state.stagedBytes -= len(key) + len(previous.document())
			state.writes.delta -= rowDelta(previous)
		}
		if _, _, err := spill.put(key, document, remove, existed, state.statementRevision); err != nil {
			return err
		}
		next := txMutation{remove: remove, existed: existed}
		if present {
			next.existed = previous.existed
		}
		state.writes.delta += rowDelta(next)
		if !remove {
			state.stagedBytes += len(document)
		}
		state.stagedBytes += len(key)
		t.trackHighWater(state)
		return nil
	}
	idx, present := state.writes.findIndex(key)
	if !present {
		idx = state.writes.insertValue(key, txMutation{
			existed:          existed,
			conflictRevision: state.statementRevision,
		})
	} else {
		entry := &state.writes.entries[idx]
		t.recordSavepointOverwrite(state, key, idx, entry)
		state.writes.replace(idx, entry, document, remove)
		state.stagedBytes -= len(key) + len(entry.document())
	}
	entry := &state.writes.entries[idx]
	state.setMutationDocument(entry, document, remove)
	state.stagedBytes += len(key) + len(entry.document())
	t.trackHighWater(state)
	return nil
}

func (t *tx) trackHighWater(state *txTable) {
	if state.writes.count() > state.highWaterKeys {
		state.highWaterKeys = state.writes.count()
	}
	if state.stagedBytes > state.highWaterBytes {
		state.highWaterBytes = state.stagedBytes
	}
}

// spillFailure reports the I/O failure that poisoned this transaction's spill
// file, if any. A poisoned transaction runs no further statement and cannot
// commit.
func (t *tx) spillFailure() error {
	if t.stagingErr != nil {
		return t.stagingErr
	}
	if t.spill != nil {
		return t.spill.err
	}
	return nil
}

// txSpillPastBatch lets tests pin the heap staging-file commit, which
// still serves targets whose write set cannot spill.
var txSpillPastBatch = true

// maybeSpill moves state's write set to disk once its estimated heap
// footprint, including the incoming bytes, passes txSpillThreshold. Only tables
// that commit through a staging file spill: every other target keeps its
// native single-publication bound, which already caps the heap set.
func (t *tx) maybeSpill(state *txTable, incoming int) error {
	w := &state.writes
	if w.spill != nil || !txSpillSupported || t.conn == nil || t.conn.db == nil ||
		state.readCut != nil || state.pointBacked || !stagedCommitEligible(state.incarnation) {
		return nil
	}
	// A set larger than one durable batch would commit through chunked
	// batch updates; spilled, it commits through sorted ingest.
	overBatch := txSpillPastBatch && state.batchDocuments > 0 &&
		(w.count() >= state.batchDocuments || state.stagedBytes > state.batchBytes-incoming)
	if !overBatch && state.stagedBytes+incoming+txSpillHeapBytesPerKey*(w.count()+1) <= txSpillThreshold {
		return nil
	}
	return t.spillWrites(state)
}

// spillWrites moves state's heap write set into the transaction's spill
// file. The caller has checked that the set can spill.
func (t *tx) spillWrites(state *txTable) error {
	w := &state.writes
	if t.spill == nil {
		spill, err := openTxSpill(t.conn.db.path)
		if err != nil {
			return err
		}
		t.spill = spill
	}
	set, err := newTxSpillSet(t.spill)
	if err != nil {
		return err
	}
	var delta int64
	for i := range w.count() {
		key, m := w.at(i)
		if _, _, err := set.put(key, m.bytes, m.remove, m.existed, m.conflictRevision); err != nil {
			return err
		}
		delta += rowDelta(m)
	}
	w.index, w.entries, w.keyArena, w.keySpans, w.spill, w.delta = nil, nil, nil, nil, set, delta
	return nil
}

// setMutationDocument replaces entry's row image with a copy of document, or
// clears it for a delete. A replacement that fits the existing buffer reuses
// it in place; otherwise bytes are appended into the table's geometric
// transaction arena to avoid one heap allocation per staged row.
func (s *txTable) setMutationDocument(entry *txMutation, document []byte, remove bool) {
	entry.remove = remove
	if remove {
		entry.bytes = nil
		return
	}
	if len(document) == 0 {
		entry.bytes = entry.bytes[:0]
		return
	}
	if cap(entry.bytes) >= len(document) {
		entry.bytes = append(entry.bytes[:0], document...)
		return
	}
	if cap(s.docChunk)-len(s.docChunk) < len(document) {
		if cap(s.docChunk) != 0 {
			s.docChunks = append(s.docChunks, s.docChunk)
		}
		next := cap(s.docChunk) * 2
		if next < 4096 {
			next = 4096
		}
		if next < len(document) {
			next = len(document)
		}
		remaining := s.limits.MaxBatchBytes - s.stagedBytes
		if remaining > 0 && next > remaining {
			next = remaining
		}
		if next < len(document) {
			next = len(document)
		}
		s.docChunk = make([]byte, 0, next)
	}
	start := len(s.docChunk)
	s.docChunk = append(s.docChunk, document...)
	entry.bytes = s.docChunk[start:len(s.docChunk):len(s.docChunk)]
}

// ownMutationKey moves an ephemeral statement key into append-only
// transaction storage before it becomes a map key or an order entry. Chunks
// are never overwritten while the transaction is live, satisfying Go's map
// key immutability rule; geometric chunks amortize ownership to a bounded
// number of allocations rather than one allocation per inserted key.
func (s *txTable) ownMutationKey(key string) string {
	if len(key) == 0 {
		return ""
	}
	if cap(s.keyChunk)-len(s.keyChunk) < len(key) {
		if cap(s.keyChunk) != 0 {
			s.keyChunks = append(s.keyChunks, s.keyChunk)
		}
		next := cap(s.keyChunk) * 2
		if next < 4096 {
			next = 4096
		}
		if next < len(key) {
			next = len(key)
		}
		remaining := s.limits.MaxBatchBytes - s.stagedBytes
		if remaining > 0 && next > remaining {
			next = remaining
		}
		if next < len(key) {
			next = len(key)
		}
		s.keyChunk = make([]byte, 0, next)
	}
	start := len(s.keyChunk)
	s.keyChunk = append(s.keyChunk, key...)
	return byteview.String(s.keyChunk[start:len(s.keyChunk):len(s.keyChunk)])
}

// Keep implements visibility filtering for the RF3 read cut. Ordinary local
// transactions have no cut and preserve their existing source fast paths.
func (s *txTable) Keep(key []byte) bool {
	return s.readCut == nil || s.readCut.OwnsKey(s.readRelation, key)
}

// span bounds the keys to read, unless it is empty. Rows the transaction
// inserted come from any key.
func materializeFilteredOverlayInto(seg *store.Segment, state *txTable, span primaryRangeBinding) error {
	seg.Reset()
	if state.snapshot != nil && state.snapshot.Len() > 0 {
		vrt := state.snapshot.TypedTupleSchema()
		var vrtBuf []byte
		err := state.snapshot.RangeBoundsRaw(span.lower, span.upper, span.lowerExclusive, func(key, doc []byte) error {
			if !state.Keep(key) {
				return nil
			}
			val, present, shadowed := state.Lookup(key)
			if shadowed {
				if !present {
					return nil
				}
				_, err := seg.Append(val)
				return err
			}
			if vrt != nil && durable.IsTypedTuple(doc) {
				var derr error
				vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, doc)
				if derr != nil {
					return derr
				}
				doc = vrtBuf
			}
			_, err := seg.Append(doc)
			return err
		})
		if err != nil {
			return err
		}
	}
	return state.RangeInserts(func(doc []byte) error {
		_, err := seg.Append(doc)
		return err
	})
}
