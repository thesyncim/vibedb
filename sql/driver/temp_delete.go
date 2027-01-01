package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
)

func (c *conn) execDeleteTemp(ctx context.Context, s *stmt, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Delete
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	actions := tbl.meta.hasDeleteTriggers()
	// Unconditional deletes have no key selection, predicates or row effects.
	// Keep at most one private page for the next small batch.
	if tree.All && c.temps.mutCTEReadTables == nil && !actions && returning == nil && tree.Limit == nil && len(tree.OrderBy) == 0 && s.mutation.JoinFilter() == nil && tbl.incoming == 0 && len(tbl.fks) == 0 && c.memory != nil && tbl.rows.columns == nil && !c.inActiveTx() && !c.exec.Options.Cancel.Canceled() {
		n := tbl.rows.count
		tbl.rows.clearPrivate()
		c.temps.applyOnCommit()
		return result{affected: int64(n)}, nil
	}
	return c.changeRowsMemory(ctx, s, tbl, args, returning, returned)
}

func (c *conn) finishEmptyTempReturning(returning *query.Statement, returned *query.Cursor) error {
	if returning == nil || returned == nil {
		return nil
	}
	c.pointDocs.Reset()
	return c.runReturningFromPointDocs(returning, returned)
}

func (c *conn) runReturningFromPointDocs(returning *query.Statement, returned *query.Cursor) error {
	rc, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
	if err != nil {
		return err
	}
	*returned = rc
	return nil
}

func (c *conn) execOptionalTxMutation(ctx context.Context, s *stmt, args []any) (sqldriver.Result, error) {
	if c.tx != nil {
		return c.tx.execPreparedMutationContext(ctx, s, args)
	}
	return c.execPreparedMutationContext(ctx, s, args)
}

func (c *conn) runReturningDocs(docs [][]byte, joined *joinedReturning, returning *query.Statement, returned *query.Cursor) error {
	if returning == nil {
		return nil
	}
	c.pointDocs.Reset()
	for i, d := range docs {
		if _, err := c.pointDocs.Append(joined.document(i, d)); err != nil {
			return err
		}
	}
	return c.runReturningFromPointDocs(returning, returned)
}

func (c *conn) prepareTempDepMutation(ctx context.Context, tableName, stmtKind string, jf *query.Statement, deleteOnly bool) (*table, string, bool, error) {
	if c.db == nil {
		return nil, "", false, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, "", false, err
	}
	if jf == nil {
		return nil, "", false, fmt.Errorf("vibedb: expected join/subquery filter for permanent %s referencing temp table", stmtKind)
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, "", false, err
	}
	permTbl, ok := c.db.tables.find(tableName)
	var pkPath string
	triggered := false
	if ok && permTbl != nil && permTbl.meta != nil {
		pkPath = permTbl.meta.PrimaryKey
		if deleteOnly {
			triggered = permTbl.meta.hasDeleteTriggers()
		} else {
			triggered = permTbl.meta.hasTriggerActions()
		}
	}
	c.db.mu.RUnlock()
	if !ok || pkPath == "" {
		return nil, "", false, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	return permTbl, pkPath, triggered, nil
}

func (c *conn) runTempDepJoin(ctx context.Context, tableName, stmtKind string, filter *sqlast.SelectStmt, jf *query.Statement, args []any, deleteOnly bool) (*table, string, bool, query.Cursor, error) {
	permTbl, pkPath, triggered, err := c.prepareTempDepMutation(ctx, tableName, stmtKind, jf, deleteOnly)
	if err != nil || triggered {
		return permTbl, pkPath, triggered, query.Cursor{}, err
	}
	deps := selectExecutablePhysicalDependencies(filter)
	tables, err := c.snapshotTables(ctx, deps, "")
	if err != nil {
		return nil, "", false, query.Cursor{}, err
	}
	driving := jf.Table()
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}
	cur, err := jf.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
	return permTbl, pkPath, false, cur, err
}

func (c *conn) nextTempDepMatch(cur *query.Cursor, permTbl *table, pkPtr vibejson.CompiledPointer, maxKeyBytes int, seen *inlineSeenStrings) (oldDoc []byte, pkVal any, keep bool, err error) {
	oldDoc = cur.Cell(0).Payload()
	key, err := permTbl.documentKey(oldDoc, maxKeyBytes)
	if err != nil {
		return nil, nil, false, err
	}
	if !seen.add(key) {
		return nil, nil, false, nil
	}
	pkRaw, found, pErr := pkPtr.GetRaw(oldDoc)
	if pErr != nil || !found {
		return nil, nil, false, errors.New("vibedb: matched permanent row missing primary key")
	}
	pkVal, err = rawValueToGoScalar(pkRaw)
	if err != nil {
		return nil, nil, false, err
	}
	return oldDoc, pkVal, true, nil
}

func (c *conn) execPermDeleteWithTempDep(ctx context.Context, s *stmt, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	tree := s.tree.Delete
	permTbl, pkPath, triggered, cur, err := c.runTempDepJoin(ctx, tree.Table, "DELETE", tree.Filter, s.mutation.JoinFilter(), args, true)
	if err != nil {
		return nil, err
	}
	if triggered {
		return c.execTriggeredTempDependentMutation(ctx, s, args, returning, returned, tree.Filter)
	}
	limits := tempMutationLimits()
	pkCol := strings.TrimPrefix(pkPath, "/")
	pkPtr, err := vibejson.CompilePointer(pkPath)
	if err != nil {
		return nil, err
	}
	var pkVals []any
	var retDocs [][]byte
	var joined joinedReturning
	var seen inlineSeenStrings
	for cur.Next() {
		oldDoc, pkScalar, keep, mErr := c.nextTempDepMatch(&cur, permTbl, pkPtr, limits.MaxKeyBytes, &seen)
		if mErr != nil {
			return nil, mErr
		}
		if !keep {
			continue
		}
		pkVals = append(pkVals, pkScalar)
		if returning != nil {
			joined.capture(&cur, 1, tree.ReturningSources)
			retDocs = append(retDocs, append([]byte(nil), oldDoc...))
		}
	}
	if len(pkVals) == 0 {
		if err := c.finishEmptyTempReturning(returning, returned); err != nil {
			return nil, err
		}
		return result{affected: 0}, nil
	}
	var sb strings.Builder
	qTable := quoteSQLIdent(tree.Table)
	qPK := quoteSQLIdent(pkCol)
	sb.Grow(len("DELETE FROM  WHERE  IN ()") + len(qTable) + len(qPK) + len(pkVals)*3)
	sb.WriteString("DELETE FROM ")
	sb.WriteString(qTable)
	sb.WriteString(" WHERE ")
	sb.WriteString(qPK)
	sb.WriteString(" IN (")
	for i := range pkVals {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('?')
	}
	sb.WriteByte(')')
	delStmt, err := c.prepareContext(ctx, sb.String())
	if err != nil {
		return nil, err
	}
	defer delStmt.Close()
	res, err := c.execOptionalTxMutation(ctx, delStmt, pkVals)
	if err != nil {
		return nil, err
	}
	if err := c.runReturningDocs(retDocs, &joined, returning, returned); err != nil {
		return nil, err
	}
	return res, nil
}
