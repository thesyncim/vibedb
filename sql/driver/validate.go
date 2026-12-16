package driver

import (
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func (c *conn) validateSurfaceContext(
	ctx context.Context,
	source string,
	statement *sqlast.Statement,
) error {
	switch statement.Kind {
	case sqlast.KindCreateTable:
		if statement.CreateTable.AsQuery != nil {
			return nil
		}
		if statement.CreateTable.Temporary {
			if len(statement.CreateTable.PrimaryKey) > maxPrimaryKeyColumns {
				return fmt.Errorf("vibedb: CREATE TEMP TABLE supports at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
			}
		} else if len(statement.CreateTable.PrimaryKey) > maxPrimaryKeyColumns {
			return fmt.Errorf("vibedb: CREATE TABLE requires at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
		}
		for i := range statement.CreateTable.Columns {
			if pseudoDocumentPath(statement.CreateTable.Columns[i].Path) {
				return reservedDocumentPathError(
					statement.CreateTable.Columns[i].Path)
			}
		}
		for i := range statement.CreateTable.PrimaryKey {
			if pseudoDocumentPath(statement.CreateTable.PrimaryKey[i]) {
				return reservedDocumentPathError(
					statement.CreateTable.PrimaryKey[i])
			}
		}
		return nil
	case sqlast.KindInsert:
		if statement.Insert.ConflictTarget != nil || len(statement.Insert.ConflictTargets) != 0 {
			if c.db != nil {
				if err := rlockContext(ctx, &c.db.mu); err != nil {
					return err
				}
			}
			t, exists := c.mutationValidationTableLocked(statement.Insert.Table)
			if !exists {
				if c.db != nil {
					c.db.mu.RUnlock()
				}
				return fmt.Errorf("%w: %q", ErrTableNotFound, statement.Insert.Table)
			}
			var err error
			if c.lookupTempTable(statement.Insert.Table) != nil {
				err = validateInsertConflictTarget(source, statement.Insert, t.meta)
			} else {
				_, err = resolveInsertConflictTarget(source, statement.Insert, t.meta)
			}
			if c.db != nil {
				c.db.mu.RUnlock()
			}
			if err != nil {
				return err
			}
		}
		for i := range statement.Insert.Columns {
			if pseudoDocumentPath(statement.Insert.Columns[i]) {
				return reservedDocumentPathError(statement.Insert.Columns[i])
			}
		}
		if update := statement.Insert.OnConflictUpdate; update != nil {
			if c.db != nil {
				if err := rlockContext(ctx, &c.db.mu); err != nil {
					return err
				}
			}
			t, exists := c.mutationValidationTableLocked(statement.Insert.Table)
			if !exists {
				if c.db != nil {
					c.db.mu.RUnlock()
				}
				return fmt.Errorf(
					"%w: %q", ErrTableNotFound, statement.Insert.Table,
				)
			}
			err := validateUpsertConflictAction(
				statement.Insert.Table,
				mutationTargetRelation(
					statement.Insert.Table, statement.Insert.Alias,
				),
				t.meta, update,
			)
			if c.db != nil {
				c.db.mu.RUnlock()
			}
			if err != nil {
				return err
			}
		}
		if statement.Insert.Source != nil {
			if c.db != nil {
				if err := rlockContext(ctx, &c.db.mu); err != nil {
					return err
				}
			}
			err := c.validateSelectTables(statement.Insert.Source)
			if c.db != nil {
				c.db.mu.RUnlock()
			}
			if err != nil {
				return err
			}
		}
	case sqlast.KindUpdate:
		if len(statement.Update.Assignments) != 0 {
			if c.db != nil {
				if err := rlockContext(ctx, &c.db.mu); err != nil {
					return err
				}
			}
			t, exists := c.mutationValidationTableLocked(statement.Update.Table)
			if !exists {
				if c.db != nil {
					c.db.mu.RUnlock()
				}
				return fmt.Errorf(
					"%w: %q", ErrTableNotFound, statement.Update.Table,
				)
			}
			err := validateDeclaredColumnAssignments(
				statement.Update.Table, t.meta, statement.Update.Assignments,
			)
			if c.db != nil {
				c.db.mu.RUnlock()
			}
			return err
		}
	case sqlast.KindCreateIndex:
		for i := range statement.CreateIndex.Paths {
			if pseudoDocumentPath(statement.CreateIndex.Paths[i]) {
				return reservedDocumentPathError(
					statement.CreateIndex.Paths[i])
			}
		}
	case sqlast.KindAlterTable:
		if pseudoDocumentPath(statement.AlterTable.Column.Path) {
			return reservedDocumentPathError(statement.AlterTable.Column.Path)
		}
	}
	if statement.Kind == sqlast.KindDropTable && statement.DropTable.IfExists {
		// DROP TABLE IF EXISTS is intentionally preparable before the table is
		// present. Execution rechecks the catalog under its exclusive lock.
		return nil
	}
	if statement.Kind == sqlast.KindAlterTable && statement.AlterTable.IfExists {
		return nil
	}
	if statement.Kind == sqlast.KindDropIndex {
		if c.isTempIndex(statement.DropIndex.Name, statement.DropIndex.Table) {
			return nil
		}
		if c.db == nil {
			if statement.DropIndex.IfExists {
				return nil
			}
			return fmt.Errorf("%w: %q", ErrIndexNotFound, statement.DropIndex.Name)
		}
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
		if c.tx != nil && c.tx.ddl != nil {
			_, _, err := c.tx.resolveShadowDropIndexLocked(statement.DropIndex)
			return err
		}
		if ok, err := c.db.validateDropHNSWIndexLocked(statement.DropIndex); ok {
			return err
		}
		_, _, err := c.db.resolveDropIndexLocked(statement.DropIndex)
		return err
	}
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	if statement.Kind == sqlast.KindSelect {
		return c.validateSelectTables(statement.Select)
	}
	if c.lookupTempTable(statement.Table()) != nil {
		return nil
	}
	if _, explicit := stripPGTempPrefix(statement.Table()); explicit {
		return fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	if c.db == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	if c.tx != nil && c.tx.ddl != nil {
		if _, exists := c.tx.shadowTableLocked(statement.Table()); !exists {
			return fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
		}
		return nil
	}
	if _, exists := c.db.tables[statement.Table()]; !exists {
		return fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	return nil
}

func validateInsertConflictTarget(source string, insert *sqlast.InsertStmt, meta *tableMeta) error {
	if insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 {
		return nil
	}
	if meta == nil {
		pos := 0
		if insert.ConflictTarget != nil {
			pos = insert.ConflictTarget.Pos
		}
		return sqlast.NewFeatureNotSupportedError(source, pos,
			"ON CONFLICT target must match the table's declared primary key; secondary unique-index conflict arbitration is not supported")
	}
	targets := insert.ConflictTargets
	if len(targets) == 0 && insert.ConflictTarget != nil {
		targets = []*sqlast.PathExpr{insert.ConflictTarget}
	}
	pkList := meta.PrimaryKeys
	if len(pkList) == 0 {
		pkList = []string{meta.PrimaryKey}
	}
	if len(targets) != len(pkList) {
		return sqlast.NewFeatureNotSupportedError(source, targets[0].Pos,
			"ON CONFLICT target must match the table's declared primary key; secondary unique-index conflict arbitration is not supported")
	}
	for _, tgt := range targets {
		ptr := string(tgt.AppendPointer(nil))
		found := false
		for _, pk := range pkList {
			if pk == ptr {
				found = true
				break
			}
		}
		if !found {
			return sqlast.NewFeatureNotSupportedError(source, tgt.Pos,
				"ON CONFLICT target must match the table's declared primary key; secondary unique-index conflict arbitration is not supported")
		}
	}
	return nil
}

// mutationValidationTableLocked returns the catalog incarnation against which
// SQL analysis for one mutation must bind. The database read lock must be held.
// A transaction parses against the fixed layout it began with; consulting the
// replacement live table after a concurrent DROP/CREATE would classify the
// same authored column differently from the incarnation execution can read.
func (c *conn) mutationValidationTableLocked(name string) (*table, bool) {
	if c != nil {
		if tbl := c.lookupTempTable(name); tbl != nil {
			return tbl.asTableWrapper(), true
		}
		if _, explicit := stripPGTempPrefix(name); explicit {
			return nil, false
		}
	}
	if c != nil && c.tx != nil {
		if c.tx.isDroppedTable(name) {
			return nil, false
		}
		if layout, exists := c.tx.tableLayoutAtBegin(name); exists &&
			layout.incarnation != nil {
			return layout.incarnation, true
		}
	}
	if c == nil || c.db == nil {
		return nil, false
	}
	relation, exists := c.db.tables[name]
	return relation, exists
}

func (c *conn) validateSelectTables(selectStmt *sqlast.SelectStmt) error {
	walk := selectTableValidation{conn: c}
	return walk.selectStmt(selectStmt)
}

type selectTableValidation struct {
	root    *sqlast.SelectStmt
	conn    *conn
	visited []*sqlast.SelectStmt
}

func (w *selectTableValidation) selectStmt(selectStmt *sqlast.SelectStmt) error {
	if selectStmt == nil {
		return errors.New("vibedb: SELECT has no query")
	}
	if w.root == selectStmt {
		return nil
	}
	for i := range w.visited {
		if w.visited[i] == selectStmt {
			return nil
		}
	}
	if w.root == nil {
		w.root = selectStmt
	} else {
		w.visited = append(w.visited, selectStmt)
	}
	// PostgreSQL resolves every lexical WITH body even when the optimizer can
	// prove that the definition is dormant. Preserve that prepare-time contract
	// independently from executable dependency/source routing.
	if selectStmt.With != nil {
		for i := range selectStmt.With.CTEs {
			definition := &selectStmt.With.CTEs[i]
			if definition.Query == nil {
				return errors.New("vibedb: CTE definition has no query")
			}
			if err := w.selectStmt(definition.Query); err != nil {
				return err
			}
		}
	}
	if selectStmt.Set != nil {
		return w.setExpr(selectStmt.Set.Root)
	}
	for i := range selectStmt.From {
		relation := &selectStmt.From[i]
		switch relation.Kind {
		case sqlast.RelationTable:
			if !w.conn.selectTableExists(relation.Name) {
				return missingTableDependency(
					relation.Name, relation.Pos, false,
				)
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			// Derived and CTE relations have no physical Name. The visited set
			// makes a lexical CTE definition cheap when its reference reaches it
			// again and also closes recursive self edges.
			if relation.Query == nil {
				return errors.New("vibedb: derived or CTE relation has no query")
			}
			if err := w.selectStmt(relation.Query); err != nil {
				return err
			}
		case sqlast.RelationFunction:
			// A FROM function reads no table; its argument paths name earlier
			// FROM items, which this loop validates on their own.
		default:
			return fmt.Errorf("vibedb: unsupported relation kind %d", relation.Kind)
		}
		if relation.On != nil {
			if err := validateExprSubqueries(relation.On.Expr, w.selectStmt); err != nil {
				return err
			}
		}
	}
	validate := func(query *sqlast.SelectStmt) error {
		return w.selectStmt(query)
	}
	for i := range selectStmt.Columns {
		if err := validateScalarSubqueries(selectStmt.Columns[i].Scalar, validate); err != nil {
			return err
		}
		if err := validateExprSubqueries(selectStmt.Columns[i].AggFilter, validate); err != nil {
			return err
		}
	}
	if err := validateExprSubqueries(selectStmt.Where, validate); err != nil {
		return err
	}
	if err := validateExprSubqueries(selectStmt.Having, validate); err != nil {
		return err
	}
	for i := range selectStmt.OrderBy {
		if err := validateScalarSubqueries(selectStmt.OrderBy[i].Scalar, validate); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectTableValidation) setExpr(expression *sqlast.SetExpr) error {
	if expression == nil {
		return errors.New("vibedb: set expression has no root")
	}
	switch expression.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		return w.selectStmt(expression.Select)
	case sqlast.SetValuesExpr:
		return nil
	case sqlast.SetBinaryExpr:
		if err := w.setExpr(expression.Left); err != nil {
			return err
		}
		return w.setExpr(expression.Right)
	case sqlast.SetGroupExpr:
		return w.setExpr(expression.Child)
	default:
		return fmt.Errorf("vibedb: unsupported set expression kind %d", expression.Kind)
	}
}

func (c *conn) selectTableExists(name string) bool {
	if c.lookupTempTable(name) != nil {
		return true
	}
	if _, explicit := stripPGTempPrefix(name); explicit {
		return false
	}
	if c.tx != nil {
		if c.tx.isDroppedTable(name) {
			return isVirtualCatalogTable(name)
		}
		if _, exists := c.tx.tableLayoutAtBegin(name); exists {
			return true
		}
	}
	if c.db != nil {
		if _, exists := c.db.tables[name]; exists {
			return true
		}
	}
	return isVirtualCatalogTable(name)
}

func validateExprSubqueries(
	e *sqlast.Expr,
	validate func(*sqlast.SelectStmt) error,
) error {
	if e == nil {
		return nil
	}
	if e.Subquery != nil {
		if err := validate(e.Subquery); err != nil {
			return err
		}
	}
	if err := validateScalarSubqueries(e.ScalarLeft, validate); err != nil {
		return err
	}
	if err := validateScalarSubqueries(e.ScalarRight, validate); err != nil {
		return err
	}
	for _, kid := range e.Kids {
		if err := validateExprSubqueries(kid, validate); err != nil {
			return err
		}
	}
	return nil
}

func validateScalarSubqueries(
	sc *sqlast.ScalarExpr,
	validate func(*sqlast.SelectStmt) error,
) error {
	if sc == nil {
		return nil
	}
	if sc.Kind == sqlast.ScalarSubquery {
		if sub := sc.Subquery(); sub != nil {
			return validate(sub)
		}
		return nil
	}
	if err := validateScalarSubqueries(sc.Left, validate); err != nil {
		return err
	}
	if err := validateScalarSubqueries(sc.Right, validate); err != nil {
		return err
	}
	if err := validateScalarSubqueries(sc.Else, validate); err != nil {
		return err
	}
	for i := range sc.Whens {
		if err := validateExprSubqueries(sc.Whens[i].Predicate, validate); err != nil {
			return err
		}
		if err := validateScalarSubqueries(sc.Whens[i].Match, validate); err != nil {
			return err
		}
		if err := validateScalarSubqueries(sc.Whens[i].Result, validate); err != nil {
			return err
		}
	}
	return nil
}

func pseudoDocumentPath(path *sqlast.PathExpr) bool {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return false
	}
	return path.Segments[0].Key == sqlast.DocumentColumn
}

func reservedDocumentPathError(path *sqlast.PathExpr) error {
	return fmt.Errorf(
		"vibedb: JSON field %q is reserved by the SQL adapter; "+
			"use an ordinary document field name",
		path.Spec(),
	)
}
