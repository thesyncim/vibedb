package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// classifyTempStatement inspects tree to determine whether it is a temp-target
// operation (tempOp) and/or depends on at least one temp table (hasTempDep).
func (c *conn) classifyTempStatement(tree *sqlast.Statement) (tempOp bool, hasTempDep bool) {
	if tree == nil {
		return false, false
	}
	checkDeps := func(deps []physicalDependency) bool {
		for _, dep := range deps {
			if c.isTempName(dep.name) {
				return true
			}
		}
		return false
	}
	switch tree.Kind {
	case sqlast.KindCreateTable:
		if tree.CreateTable != nil && tree.CreateTable.Temporary {
			return true, true
		}
		if tree.CreateTable != nil && tree.CreateTable.AsQuery != nil {
			if checkDeps(selectExecutablePhysicalDependencies(tree.CreateTable.AsQuery)) {
				return false, true
			}
		}
		return false, false
	case sqlast.KindDropTable:
		if tree.DropTable != nil && c.isTempName(tree.DropTable.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindTruncate:
		if tree.Truncate != nil {
			tables := tree.Truncate.Tables
			if len(tables) == 0 && tree.Truncate.Table != "" {
				tables = []string{tree.Truncate.Table}
			}
			for _, name := range tables {
				if c.isTempName(name) {
					return true, true
				}
			}
		}
		return false, false
	case sqlast.KindAlterTable:
		if tree.AlterTable != nil && c.isTempName(tree.AlterTable.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindCreateIndex:
		if tree.CreateIndex != nil && c.isTempName(tree.CreateIndex.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindDropIndex:
		if tree.DropIndex != nil && c.isTempIndex(tree.DropIndex.Name, tree.DropIndex.Table) {
			return true, true
		}
		return false, false
	case sqlast.KindInsert:
		if tree.Insert == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Insert.Table)
		sourceTemp := false
		if tree.Insert.Source != nil {
			sourceTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Insert.Source))
		}
		return targetTemp, targetTemp || sourceTemp
	case sqlast.KindUpdate:
		if tree.Update == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Update.Table)
		filterTemp := false
		if tree.Update.Filter != nil {
			filterTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Update.Filter))
		}
		return targetTemp, targetTemp || filterTemp
	case sqlast.KindDelete:
		if tree.Delete == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Delete.Table)
		filterTemp := false
		if tree.Delete.Filter != nil {
			filterTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Delete.Filter))
		}
		return targetTemp, targetTemp || filterTemp
	case sqlast.KindMerge:
		if tree.Merge == nil {
			return false, false
		}
		targetTemp := c.isTempName(tree.Merge.TargetTable)
		srcTemp := tree.Merge.SourceTable != "" && c.isTempName(tree.Merge.SourceTable)
		if !srcTemp && tree.Merge.SourceQuery != nil {
			srcTemp = checkDeps(selectExecutablePhysicalDependencies(tree.Merge.SourceQuery))
		}
		return targetTemp, targetTemp || srcTemp
	case sqlast.KindSelect:
		if tree.Select != nil && selectReferencesTemp(c, tree.Select) {
			return false, true
		}
		return false, false
	}
	return false, false
}

func selectReferencesTemp(c *conn, sel *sqlast.SelectStmt) bool {
	if sel == nil {
		return false
	}
	if plainTableRead(sel) {
		return c.isTempName(sel.From[0].Name)
	}
	for _, dep := range selectExecutablePhysicalDependencies(sel) {
		if c.isTempName(dep.name) {
			return true
		}
	}
	// Also walk lexical CTE bodies and FROM/subqueries in case an unreferenced CTE names pg_temp.
	var visitedBuf [8]*sqlast.SelectStmt
	visited := visitedBuf[:0]
	var walkSel func(*sqlast.SelectStmt) bool
	var walkExpr func(*sqlast.Expr) bool
	var walkSet func(*sqlast.SetExpr) bool
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		if e.Subquery != nil && walkSel(e.Subquery) {
			return true
		}
		for _, k := range e.Kids {
			if walkExpr(k) {
				return true
			}
		}
		return false
	}
	walkSet = func(se *sqlast.SetExpr) bool {
		if se == nil {
			return false
		}
		switch se.Kind {
		case sqlast.SetSelectExpr, sqlast.SetTableExpr:
			return walkSel(se.Select)
		case sqlast.SetBinaryExpr:
			return walkSet(se.Left) || walkSet(se.Right)
		case sqlast.SetGroupExpr:
			return walkSet(se.Child)
		}
		return false
	}
	walkSel = func(q *sqlast.SelectStmt) bool {
		if q == nil {
			return false
		}
		for _, v := range visited {
			if v == q {
				return false
			}
		}
		visited = append(visited, q)
		if q.With != nil {
			for i := range q.With.CTEs {
				if walkSel(q.With.CTEs[i].Query) {
					return true
				}
			}
		}
		if q.Set != nil && walkSet(q.Set.Root) {
			return true
		}
		for i := range q.From {
			rel := &q.From[i]
			switch rel.Kind {
			case sqlast.RelationTable:
				if c.isTempName(rel.Name) {
					return true
				}
			case sqlast.RelationDerived, sqlast.RelationCTE:
				if walkSel(rel.Query) {
					return true
				}
			}
			if rel.On != nil && walkExpr(rel.On.Expr) {
				return true
			}
		}
		return walkExpr(q.Where) || walkExpr(q.Having)
	}
	return walkSel(sel)
}

// --- Execution Entry Points --------------------------------------------------

func (s *stmt) execTemp(ctx context.Context, args []any) (sqldriver.Result, error) {
	if s == nil || s.tree == nil {
		return nil, errors.New("vibedb: internal temp statement is nil")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.tree.Kind != sqlast.KindRefreshMaterializedView {
		s.conn.ensureTemps().readSet = nil
	}
	if s.conn.isReadOnlyTx() {
		return nil, ErrReadOnlyTransaction
	}
	if s.conn.memory != nil {
		s.conn.exec.Options.Extensions = s.conn.temps.extensions
		if err := s.validateMemoryViews(ctx); err != nil {
			return nil, err
		}
	}
	switch s.tree.Kind {
	case sqlast.KindCreateExtension, sqlast.KindDropExtension:
		return s.conn.temps.execMemoryExtension(s.extDDL)
	case sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView, sqlast.KindAnalyze:
		return s.conn.execMemoryView(ctx, s.views.ddl)
	case sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence:
		return s.conn.execMemorySequence(s.seqDDL)
	case sqlast.KindCreateTable:
		if s.tree.CreateTable != nil && s.tree.CreateTable.Temporary {
			if s.tree.CreateTable.AsQuery != nil {
				return s.conn.execCreateTempTableAsSelect(ctx, s.tree.CreateTable, args)
			}
			return s.conn.execCreateTempTable(ctx, s)
		}
		// Permanent CTAS reading from temp table(s):
		return s.conn.execCreateTableAsSelect(ctx, s.tree.CreateTable, args)
	case sqlast.KindDropTable:
		return s.conn.execDropTempTable(ctx, s.tree.DropTable)
	case sqlast.KindTruncate:
		return s.conn.execTruncateTempTables(ctx, s.tree.Truncate)
	case sqlast.KindAlterTable:
		return s.conn.execAlterTempTable(ctx, s)
	case sqlast.KindCreateIndex:
		return s.conn.execCreateTempIndex(ctx, s)
	case sqlast.KindDropIndex:
		return s.conn.execDropTempIndex(ctx, s.tree.DropIndex)
	case sqlast.KindInsert:
		if s.tempOp {
			return s.conn.execInsertTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execInsertPermFromTemp(ctx, s, args, nil, nil)
	case sqlast.KindUpdate:
		if s.tempOp {
			return s.conn.execUpdateTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execPermUpdateWithTempDep(ctx, s, args, nil, nil)
	case sqlast.KindDelete:
		if s.tempOp {
			return s.conn.execDeleteTemp(ctx, s, args, nil, nil)
		}
		return s.conn.execPermDeleteWithTempDep(ctx, s, args, nil, nil)
	case sqlast.KindMerge:
		return s.conn.execMergeContext(ctx, s.tree.Merge, args)
	default:
		return nil, fmt.Errorf("vibedb: unsupported temporary table statement %s", s.tree.Kind)
	}
}

func (s *stmt) queryTempRows(ctx context.Context, args []any, open pagedReader) (*rows, error) {
	if s == nil || s.tree == nil {
		return nil, errors.New("vibedb: internal temp query is nil")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.conn.memory != nil {
		s.conn.exec.Options.Extensions = s.conn.temps.extensions
		if err := s.validateMemoryViews(ctx); err != nil {
			return nil, err
		}
	}
	if s.tree.Kind != sqlast.KindSelect {
		s.conn.ensureTemps().readSet = nil
	}
	if s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil && s.tree.Merge.Returning != nil {
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		cursor, err := s.conn.queryMergeReturningCursor(ctx, s.tree.Merge, args, s.query.Columns())
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	// Mutation RETURNING on a temp table or permanent table with temp source:
	if s.mutation != nil && s.tree.Kind != sqlast.KindSelect {
		if s.conn.isReadOnlyTx() {
			return nil, ErrReadOnlyTransaction
		}
		var cursor query.Cursor
		var err error
		switch s.tree.Kind {
		case sqlast.KindInsert:
			if s.tempOp {
				_, err = s.conn.execInsertTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execInsertPermFromTemp(ctx, s, args, s.query, &cursor)
			}
		case sqlast.KindUpdate:
			if s.tempOp {
				_, err = s.conn.execUpdateTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execPermUpdateWithTempDep(ctx, s, args, s.query, &cursor)
			}
		case sqlast.KindDelete:
			if s.tempOp {
				_, err = s.conn.execDeleteTemp(ctx, s, args, s.query, &cursor)
			} else {
				_, err = s.conn.execPermDeleteWithTempDep(ctx, s, args, s.query, &cursor)
			}
		default:
			return nil, fmt.Errorf("vibedb: unsupported temporary RETURNING statement %s", s.tree.Kind)
		}
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}

	// Revalidate the primary key against the current table. A prepared
	// statement can outlive DROP/CREATE or transaction rollback.
	if s.pointCandidate && s.conn.memory != nil {
		if tbl, _, _ := s.conn.temps.lookup(s.query.Table()); tbl != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 && tbl.meta.PrimaryKey == s.pointPath {
			if tbl.rows.columns != nil {
				if cur, used, err := s.queryColumns(tbl, args); used {
					if err != nil {
						return nil, err
					}
					if err := contextCheckpoint(ctx); err != nil {
						return nil, err
					}
					s.conn.open = true
					return s.conn.resetRows(s, cur, nil), nil
				}
			}
			keys, err := s.conn.bindPointPredicateKeys(s.pointPredicate, args, tempMutationLimits().MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			if len(keys) <= 1 {
				source := query.FromSnapshot(store.Snapshot{})
				if len(keys) == 1 {
					if _, doc := tbl.rows.readKey(keys[0], &s.conn.pointRaw); doc != nil {
						s.conn.pointSource.Bind(doc)
						source = query.FromValidatedRaw(&s.conn.pointSource)
					}
				}
				cursor, err := s.query.RunInto(&s.conn.exec, source, args)
				s.conn.pointSource.Bind(nil)
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
		}
	}

	// SELECT / EXPLAIN / EXPLAIN ANALYZE involving temp tables:
	deps := s.dependencies
	// Memory plans always compute dependencies during preparation. An
	// empty set is final for a scalar SELECT such as nextval().
	if s.conn.memory == nil && len(deps) == 0 && s.tree.Select != nil {
		deps = selectExecutablePhysicalDependencies(s.tree.Select)
	}
	driving := s.query.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}

	if s.explain && !s.analyze {
		// Validate all referenced tables exist before explaining.
		if err := s.validateTempSelectDependencies(ctx, deps); err != nil {
			return nil, err
		}
		plan, err := s.query.ExplainBoundWith(args, query.ExplainOptions{})
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
	}

	if open != nil && s.pageJoinEligible(true) {
		return nil, open.openPaged(ctx, s, args, nil, nil)
	}
	if open != nil && s.pageCursorEligible() {
		if tbl, _, _ := s.conn.temps.lookup(driving); tbl != nil && !tbl.meta.isUnpopulatedMatView() {
			if call, ok := open.(*procedureCall); ok {
				if used, err := s.openColumns(ctx, call, &tbl.rows); used {
					return nil, err
				}
			}
			if tbl.rows.count <= cursorPageRows {
				return s.openSmallPage(ctx, args, &tbl.rows, open)
			}
			return nil, open.openPaged(ctx, s, args, &tbl.rows, nil)
		}
	}
	started := time.Now()
	tables, err := s.conn.readTables(ctx, deps)
	if err != nil {
		return nil, err
	}
	cursor, err := s.query.RunInto(&s.conn.exec, query.FromNamedSnapshots(tables, driving), args)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.explain && s.analyze {
		returned := 0
		for cursor.Next() {
			returned++
		}
		stats := s.conn.exec.Stats
		plan, planErr := s.query.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: time.Since(started).Nanoseconds(),
			Rows:               returned,
			ActualAccessPath:   "temp-scan",
			Stats:              stats,
		})
		if planErr != nil {
			return nil, planErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func (s *stmt) validateTempSelectDependencies(ctx context.Context, deps []physicalDependency) error {
	for _, dep := range deps {
		tbl, _, explicitTemp := s.conn.temps.lookup(dep.name)
		if tbl != nil {
			continue
		}
		if explicitTemp {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
		if isVirtualCatalogTable(dep.name) {
			continue
		}
		if s.conn.db == nil {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
		if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
			return err
		}
		_, exists := s.conn.db.tables[dep.name]
		s.conn.db.mu.RUnlock()
		if !exists {
			return missingTableDependency(dep.name, dep.pos, s.conn.inActiveTx())
		}
	}
	return nil
}

// A small OPEN can execute directly against the connection's transient
// segment. Avoid building a database snapshot or opening merge runs for
// a single input page. The portal copies its rows before the next query.
func (s *stmt) openSmallPage(ctx context.Context, args []any, m *memoryRows, open pagedReader) (*rows, error) {
	c := s.conn
	docs := &c.pointDocs
	docs.Reset()
	docs.Reserve(m.count, m.count*64, m.count*12)
	size := 0
	appendDoc := func(doc []byte) error {
		size += len(doc)
		if size > 64<<10 {
			return errEndCursorPages
		}
		_, err := docs.Append(doc)
		return err
	}
	var err error
	if m.columns != nil {
		for i := 0; i < m.count; i++ {
			c.pointRaw = m.columns.appendDocument(c.pointRaw[:0], i, m.first)
			err = appendDoc(c.pointRaw)
			if err != nil {
				break
			}
		}
		if cap(c.pointRaw) > 64<<10 {
			c.pointRaw = nil
		}
	} else {
		for _, doc := range m.all {
			if err = appendDoc(doc); err != nil {
				break
			}
		}
	}
	if err == errEndCursorPages {
		docs.Reset()
		return nil, open.openPaged(ctx, s, args, m, nil)
	}
	if err != nil {
		return nil, err
	}
	cur, err := s.query.RunInto(&c.exec, query.FromSegment(docs), args)
	if err != nil {
		return nil, err
	}
	if err = contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	c.open = true
	return c.resetRows(s, cur, nil), nil
}
