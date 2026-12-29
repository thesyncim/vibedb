package driver

import (
	"context"

	"github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// physicalDependency is one distinct catalog table and the position of
// its first physical reference. Definitions are walked in stable source order;
// repeated references do not multiply snapshots or validation work.
type physicalDependency struct {
	name string
	pos  int
}

func selectPhysicalDependencies(statement *sqlast.SelectStmt) []physicalDependency {
	walk := physicalDependencyWalk{includeDefinitions: true}
	if statement != nil {
		walk.dependencies = make([]physicalDependency, 0, len(statement.From))
	}
	walk.appendSelect(statement)
	return walk.dependencies
}

// selectExecutablePhysicalDependencies excludes dormant WITH definitions. It
// is the source-routing twin of selectPhysicalDependencies, whose lexical walk
// is retained for PostgreSQL-style name validation and durable view metadata.
func selectExecutablePhysicalDependencies(
	statement *sqlast.SelectStmt,
) []physicalDependency {
	walk := physicalDependencyWalk{}
	if statement != nil {
		walk.dependencies = make([]physicalDependency, 0, len(statement.From))
	}
	walk.appendSelect(statement)
	return appendSelectScalarSubqueryDependencies(walk.dependencies, statement)
}

func dmlExecutablePhysicalDependencies(
	statement *sqlast.Statement,
) []physicalDependency {
	if statement == nil {
		return nil
	}
	var trees [2]*sqlast.SelectStmt
	switch statement.Kind {
	case sqlast.KindInsert:
		trees[0] = statement.Insert.Source
	case sqlast.KindUpdate:
		trees[0], trees[1] = statement.Update.Filter, statement.Update.Returning
	case sqlast.KindDelete:
		trees[0], trees[1] = statement.Delete.Filter, statement.Delete.Returning
	default:
		return nil
	}
	var dependencies []physicalDependency
	for _, tree := range trees {
		for _, dependency := range selectExecutablePhysicalDependencies(tree) {
			if !hasPhysicalDependency(dependencies, dependency.name) {
				dependencies = append(dependencies, dependency)
			}
		}
	}
	return dependencies
}

// physicalDependencyWalk follows relation edges with an optional lexical WITH
// walk. visited closes recursive-CTE self edges and prevents a referenced
// definition from being expanded again after its lexical validation pass.
type physicalDependencyWalk struct {
	dependencies       []physicalDependency
	visited            []*sqlast.SelectStmt
	includeDefinitions bool
}

func (w *physicalDependencyWalk) appendSelect(statement *sqlast.SelectStmt) {
	if statement == nil || w.saw(statement) {
		return
	}
	w.visited = append(w.visited, statement)
	if w.includeDefinitions && statement.With != nil {
		for i := range statement.With.CTEs {
			w.appendSelect(statement.With.CTEs[i].Query)
		}
	}
	if statement.Set != nil {
		w.appendSet(statement.Set.Root)
		return
	}
	for i := range statement.From {
		relation := &statement.From[i]
		switch relation.Kind {
		case sqlast.RelationTable:
			if relation.Name == "" {
				continue
			}
			if hasPhysicalDependency(w.dependencies, relation.Name) {
				continue
			}
			w.dependencies = append(w.dependencies, physicalDependency{
				name: relation.Name,
				pos:  relation.Pos,
			})
		case sqlast.RelationDerived, sqlast.RelationCTE:
			w.appendSelect(relation.Query)
		}
		if relation.On != nil {
			w.appendExpr(relation.On.Expr)
		}
	}
	w.appendExpr(statement.Where)
	w.appendExpr(statement.Having)
}

func (w *physicalDependencyWalk) appendSet(expression *sqlast.SetExpr) {
	if expression == nil {
		return
	}
	switch expression.Kind {
	case sqlast.SetSelectExpr:
		w.appendSelect(expression.Select)
	case sqlast.SetValuesExpr:
		return
	case sqlast.SetTableExpr:
		w.appendSelect(expression.Select)
	case sqlast.SetBinaryExpr:
		w.appendSet(expression.Left)
		w.appendSet(expression.Right)
	case sqlast.SetGroupExpr:
		w.appendSet(expression.Child)
	}
}

func (w *physicalDependencyWalk) appendExpr(e *sqlast.Expr) {
	if e == nil {
		return
	}
	if e.Subquery != nil {
		w.appendSelect(e.Subquery)
	}
	for _, kid := range e.Kids {
		w.appendExpr(kid)
	}
}

func (w *physicalDependencyWalk) saw(statement *sqlast.SelectStmt) bool {
	for i := range w.visited {
		if w.visited[i] == statement {
			return true
		}
	}
	return false
}

func hasPhysicalDependency(dependencies []physicalDependency, name string) bool {
	for i := range dependencies {
		if dependencies[i].name == name {
			return true
		}
	}
	return false
}

func selectContainsJoin(statement *sqlast.SelectStmt) bool {
	if statement == nil {
		return false
	}
	if statement.Set != nil {
		return setContainsJoin(statement.Set.Root)
	}
	if len(statement.From) > 1 {
		return true
	}
	if statement.With != nil {
		for i := range statement.With.CTEs {
			definition := &statement.With.CTEs[i]
			if definition.Query != nil && selectContainsJoin(definition.Query) {
				return true
			}
		}
	}
	for i := range statement.From {
		relation := &statement.From[i]
		if relation.Kind == sqlast.RelationDerived &&
			relation.Query != nil && selectContainsJoin(relation.Query) {
			return true
		}
	}
	return exprContainsJoin(statement.Where) || exprContainsJoin(statement.Having)
}

func setContainsJoin(expression *sqlast.SetExpr) bool {
	if expression == nil {
		return false
	}
	switch expression.Kind {
	case sqlast.SetSelectExpr:
		return selectContainsJoin(expression.Select)
	case sqlast.SetValuesExpr:
		return false
	case sqlast.SetTableExpr:
		return selectContainsJoin(expression.Select)
	case sqlast.SetBinaryExpr:
		return setContainsJoin(expression.Left) || setContainsJoin(expression.Right)
	case sqlast.SetGroupExpr:
		return setContainsJoin(expression.Child)
	default:
		return false
	}
}

func exprContainsJoin(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil && selectContainsJoin(e.Subquery) {
		return true
	}
	for _, kid := range e.Kids {
		if exprContainsJoin(kid) {
			return true
		}
	}
	return false
}

// joinTableNames remains as a test/debug compatibility helper. Execution uses
// physicalDependency directly so positions are never discarded.
func joinTableNames(statement *sqlast.SelectStmt) []string {
	dependencies := selectPhysicalDependencies(statement)
	names := make([]string, len(dependencies))
	for i := range dependencies {
		names[i] = dependencies[i].name
	}
	return names
}

// Memory tables have exact row counts even without ANALYZE. Supplying
// them lets the planner promote WHERE equalities in a comma join to hash
// keys before any intermediate rows are built.
func (c *conn) tempJoinStats(name string) (planner.JoinTableStats, bool) {
	t := c.lookupTempTable(name)
	if t == nil {
		return planner.JoinTableStats{}, false
	}
	return planner.JoinTableStats{RowCount: uint64(t.rows.count)}, true
}

// optimizeMutationJoins plans the joins that select a mutation's rows like
// those of a SELECT. Without it, UPDATE ... FROM compares every pair of rows.
func (c *conn) optimizeMutationJoins(ctx context.Context, mutation *query.DMLStatement) error {
	for _, s := range [...]*query.Statement{mutation.JoinFilter(), mutation.InsertSource()} {
		if s == nil || !s.RequiresCatalog() {
			continue
		}
		var err error
		if c.db != nil {
			err = c.optimizePreparedJoins(ctx, s)
		} else {
			err = s.OptimizeJoins(c.tempJoinStats)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// optimizePreparedJoins wires persisted ANALYZE HLL/min-max statistics (or
// exact table row-count fallbacks when ANALYZE has not run) into
// statement's cost-based join order and build-side selection.
func (c *conn) optimizePreparedJoins(
	ctx context.Context,
	statement *query.Statement,
) error {
	if c == nil || c.db == nil || statement == nil {
		return nil
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.RUnlock()
	if c.db.closed {
		return nil
	}
	if err := statement.OptimizeJoins(func(tableName string) (planner.JoinTableStats, bool) {
		var t *table
		if c.tx != nil {
			if layout, exists := c.tx.tableLayoutAtBegin(tableName); exists {
				t = layout.incarnation
			}
		}
		if t == nil {
			t = c.db.tables.get(tableName)
		}
		return t.joinTableStats()
	}); err != nil {
		return err
	}
	return statement.ConfigureJoinIndexes(func(tableName string) (query.JoinTableIndexMeta, bool) {
		var t *table
		if c.tx != nil {
			if layout, exists := c.tx.tableLayoutAtBegin(tableName); exists {
				t = layout.incarnation
			}
		}
		if t == nil {
			t = c.db.tables.get(tableName)
		}
		if t == nil || t.isColumnar() || t.meta == nil {
			return query.JoinTableIndexMeta{}, false
		}
		var rows uint64
		if t.collection != nil {
			rows = t.collection.Len()
		} else if t.meta.Stats != nil {
			rows = t.meta.Stats.RowCount
		}
		indexes := make([]query.JoinIndexInfo, 0, 1+len(t.meta.Indexes))
		pkCols := t.meta.primaryKeyPointers()
		if len(pkCols) > 0 && len(pkCols) <= store.MaxIndexColumns {
			var info query.JoinIndexInfo
			info.Primary = true
			info.Unique = true
			info.ColumnCount = uint8(len(pkCols))
			for i, col := range pkCols {
				info.Columns[i] = col
			}
			indexes = append(indexes, info)
		}
		for i := range t.meta.Indexes {
			idx := &t.meta.Indexes[i]
			if idx.Method != "" || len(idx.Paths) == 0 || len(idx.Paths) > store.MaxIndexColumns {
				continue
			}
			var info query.JoinIndexInfo
			info.Name = idx.Name
			info.Unique = idx.Unique
			info.ColumnCount = uint8(len(idx.Paths))
			info.Prefixable = true
			for k, p := range idx.Paths {
				info.Columns[k] = p
			}
			indexes = append(indexes, info)
		}
		stats, _ := t.joinTableStats()
		return query.JoinTableIndexMeta{
			Indexes:        indexes,
			RowCount:       rows,
			EstimatedBytes: t.estimateMaterializedBytes(rows),
			Stats:          stats,
		}, true
	})
}

func (t *table) joinTableStats() (planner.JoinTableStats, bool) {
	if t == nil {
		return planner.JoinTableStats{}, false
	}
	if t.meta != nil && t.meta.Stats != nil {
		st := t.meta.Stats
		rows := st.RowCount
		if rows == 0 && t.collection != nil {
			rows = t.collection.Len()
		}
		out := planner.JoinTableStats{RowCount: rows, Analyzed: true}
		if len(st.Columns) != 0 {
			out.Columns = make([]planner.JoinColumnStats, len(st.Columns))
			for i := range st.Columns {
				cs := st.Columns[i]
				out.Columns[i] = planner.JoinColumnStats{
					Name:             cs.Name,
					NullCount:        cs.NullCount,
					NonNullCount:     cs.NonNullCount,
					DistinctEstimate: cs.DistinctEstimate,
					MinJSON:          cs.MinJSON,
					MaxJSON:          cs.MaxJSON,
				}
			}
		}
		return out, true
	}
	if t.collection != nil {
		return planner.JoinTableStats{RowCount: t.collection.Len()}, true
	}
	return planner.JoinTableStats{}, false
}

func (t *table) estimateMaterializedBytes(rows uint64) int64 {
	estBytes := int64(rows) * joinMaterializationRowBytes
	if t != nil && t.collection != nil && rows >= 256 {
		// Use the O(1) PhysicalHighWaterBytes read instead of Table.Stats()
		// which acquires the exclusive writer lock and walks PageCache.Stats().
		hw := t.collection.PhysicalHighWaterBytes()
		const fixedOverhead = uint64(2 << 20)
		if hw > fixedOverhead {
			if dataEst := int64(hw-fixedOverhead) * 8; dataEst > estBytes {
				estBytes = dataEst
			}
		}
	}
	return estBytes
}

func (meta *tableMeta) copyPrimaryKeyPointers(dst *[store.MaxIndexColumns]string) uint8 {
	if meta == nil {
		return 0
	}
	if len(meta.PrimaryKeys) > 1 {
		if len(meta.PrimaryKeys) > store.MaxIndexColumns {
			return 0
		}
		for i, col := range meta.PrimaryKeys {
			dst[i] = col
		}
		return uint8(len(meta.PrimaryKeys))
	}
	if meta.PrimaryKey != "" {
		dst[0] = meta.PrimaryKey
		return 1
	}
	return 0
}

// primarySelfScan retains the original statement for metadata, transactions
// and schema changes. An inner join of two aliases on the same unique,
// non-null primary key has exactly one match per input row.
type primarySelfScan struct {
	query  *query.Statement
	bounds *primaryRangeProgram
}

func compilePrimarySelfScan(src string, sel *sqlast.SelectStmt, types []query.ParameterType) *primarySelfScan {
	if sel == nil || len(sel.From) != 2 || sel.With != nil || sel.Set != nil || sel.Extensions != nil ||
		sel.Correlation != nil || sel.Where == nil || len(sel.GroupBy) != 0 || sel.Having != nil || len(sel.Windows) != 0 ||
		sel.Distinct || sel.LockMode != sqlast.RowLockNone || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil {
		return nil
	}
	a, b := sel.From[0], sel.From[1]
	if a.Name == "" || a.Name != b.Name || a.Kind != sqlast.RelationTable || b.Kind != sqlast.RelationTable ||
		b.Join != sqlast.JoinInner || b.On == nil || len(b.On.Keys) != 1 {
		return nil
	}
	on := b.On.Expr
	if on == nil || on.Kind != sqlast.ExprCompare || on.Op != sqlast.OpEq || on.Negated || on.Path == nil || on.RightPath == nil ||
		on.Path.Source == on.RightPath.Source || on.Path.MergedUsing != 0 || on.RightPath.MergedUsing != 0 {
		return nil
	}
	path := string(on.Path.AppendPointer(nil))
	if path != string(on.RightPath.AppendPointer(nil)) {
		return nil
	}
	bounds := compilePrimaryRangeProgram(sel.Where, path)
	if bounds == nil || !bounds.coversPredicate {
		return nil
	}
	flat := *sel
	flat.From = sel.From[:1:1]
	flat.Columns = append([]sqlast.ResultColumn(nil), sel.Columns...)
	for i := range flat.Columns {
		c := &flat.Columns[i]
		if c.Path == nil || c.Path.MergedUsing != 0 || c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
			return nil
		}
		p := *c.Path
		p.Source = 0
		c.Path = &p
	}
	flat.Where = singleSourceRange(sel.Where)
	if flat.Where == nil {
		return nil
	}
	plan, err := query.PrepareParsedStatementWithParameterTypes(src, &flat, types)
	if err != nil {
		return nil
	}
	if plan.RequiresCatalog() || plan.Table() != a.Name {
		plan.Release()
		return nil
	}
	return &primarySelfScan{query: plan, bounds: bounds}
}

func singleSourceRange(expr *sqlast.Expr) *sqlast.Expr {
	e := *expr
	if expr.Kind == sqlast.ExprAnd {
		e.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i, kid := range expr.Kids {
			e.Kids[i] = singleSourceRange(kid)
			if e.Kids[i] == nil {
				return nil
			}
		}
	} else {
		if e.Path == nil || e.Path.MergedUsing != 0 || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Negated {
			return nil
		}
		path := *e.Path
		path.Source = 0
		e.Path = &path
	}
	return &e
}
