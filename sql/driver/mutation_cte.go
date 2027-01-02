package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	vibejson "github.com/thesyncim/vibejson"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// mutationCTEGate owns the implicit durable transaction, internal savepoint,
// or memory CoW staging window wrapping one data-modifying CTE statement until
// its result stream completes cleanly, fails, or closes.
type mutationCTEGate struct {
	conn          *conn
	tx            sqldriver.Tx
	spName        string
	startedTx     bool
	memory        bool
	memoryOuterTx bool
	memoryBefore  *nameTable[*tempTable]
	done          bool
}

func (g *mutationCTEGate) clearCut() {
	if g == nil || g.conn == nil {
		return
	}
	if g.memory {
		if tc := g.conn.temps; tc != nil {
			tc.mutCTEReadTables = nil
			tc.mutCTEModified = nil
			tc.inTx = g.memoryOuterTx
		}
		return
	}
	if g.conn.tx != nil {
		g.conn.tx.clearMutCTECut()
	}
}

func (g *mutationCTEGate) rollback() error {
	if g == nil || g.done {
		return nil
	}
	g.done = true
	g.clearCut()
	c, tx, spName, startedTx, isMem, memBefore := g.conn, g.tx, g.spName, g.startedTx, g.memory, g.memoryBefore
	g.conn, g.tx, g.memoryBefore = nil, nil, nil
	if isMem {
		if c != nil && c.temps != nil {
			if memBefore != nil {
				c.temps.tables = memBefore
			}
			c.temps.readSet = nil
		}
		return nil
	}
	if startedTx {
		if tx != nil {
			return tx.Rollback()
		}
		return nil
	}
	if c != nil && spName != "" {
		return errors.Join(
			c.execSavepointTree(&sqlast.Statement{
				Kind:                sqlast.KindRollbackToSavepoint,
				RollbackToSavepoint: &sqlast.SavepointStmt{Name: spName},
			}),
			c.execSavepointTree(&sqlast.Statement{
				Kind:             sqlast.KindReleaseSavepoint,
				ReleaseSavepoint: &sqlast.SavepointStmt{Name: spName},
			}),
		)
	}
	return nil
}

func (g *mutationCTEGate) commitOrRelease() error {
	if g == nil || g.done {
		return nil
	}
	g.done = true
	g.clearCut()
	c, tx, spName, startedTx, isMem, outerTx := g.conn, g.tx, g.spName, g.startedTx, g.memory, g.memoryOuterTx
	g.conn, g.tx, g.memoryBefore = nil, nil, nil
	if isMem {
		if c != nil && c.temps != nil {
			c.temps.readSet = nil
			if !outerTx {
				c.temps.applyOnCommit()
			}
		}
		return nil
	}
	if startedTx {
		if tx != nil {
			return tx.Commit()
		}
		return nil
	}
	if c != nil && spName != "" {
		return c.execSavepointTree(&sqlast.Statement{
			Kind:             sqlast.KindReleaseSavepoint,
			ReleaseSavepoint: &sqlast.SavepointStmt{Name: spName},
		})
	}
	return nil
}

func hasMutationCTE(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With == nil {
		return false
	}
	for i := range sel.With.CTEs {
		if sel.With.CTEs[i].MutationSQL != "" {
			return true
		}
	}
	return false
}

// mutationCTEParamKindsAndPositions builds parameter kinds and document
// positions in exact lexical '?' occurrence order across all mutation CTEs,
// non-mutation CTEs, and the outer SELECT body.
func mutationCTEParamKindsAndPositions(
	tree *sqlast.Statement,
	subTrees []*sqlast.Statement,
	totalParams int,
) ([]ParamKind, []int) {
	if totalParams <= 0 || tree == nil || tree.Select == nil || tree.Select.With == nil {
		return nil, nil
	}
	kinds := make([]ParamKind, totalParams)
	for i := range kinds {
		kinds[i] = ParamScalar
	}
	var positions []int
	cursor := 0
	for i := range tree.Select.With.CTEs {
		cte := &tree.Select.With.CTEs[i]
		if cte.MutationSQL == "" {
			if cte.Query != nil && cte.Query.Params > 0 {
				cursor += cte.Query.Params
			}
			continue
		}
		sub := subTrees[i]
		if sub == nil {
			continue
		}
		subN := sub.Params()
		subKinds := statementParamKinds(sub)
		subPos := statementDocumentParamPositions(sub, subKinds)
		for j := 0; j < subN && cursor+j < totalParams; j++ {
			if j < len(subKinds) {
				kinds[cursor+j] = subKinds[j]
			}
			if j < len(subPos) && subPos[j] != 0 {
				if positions == nil {
					positions = make([]int, totalParams)
				}
				positions[cursor+j] = cte.MutationStart + subPos[j]
			}
		}
		cursor += subN
	}
	return kinds, positions
}

// populateMutationCTEPreparedSchema derives output column names and schema for
// a data-modifying CTE statement at Prepare time (without executing any
// mutation) by substituting each mutation CTE body with a zero-row SELECT stub.
// This enables driver.Prepared.Columns/AppendSchema and pgwire Describe, and
// surfaces outer-SELECT prepare errors before any mutation CTE executes.
func (c *conn) populateMutationCTEPreparedSchema(ctx context.Context, s *stmt) error {
	if c == nil || s == nil || s.tree == nil || s.tree.Select == nil || s.tree.Select.With == nil {
		return nil
	}
	sel := s.tree.Select
	type stubRep struct {
		start int
		end   int
		sql   string
	}
	var reps []stubRep
	canProbe := true
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.MutationSQL == "" {
			continue
		}
		subStmt, err := c.prepareContext(ctx, cte.MutationSQL)
		if err != nil {
			return err
		}
		var stub strings.Builder
		if subStmt.tree != nil && subStmt.tree.ReturnsRows() && subStmt.query != nil {
			cols := subStmt.query.Columns()
			hasStar := false
			for _, col := range cols {
				if col == "*" || strings.HasSuffix(col, ".*") {
					hasStar = true
					break
				}
			}
			if len(cols) == 0 || hasStar {
				_ = subStmt.Close()
				canProbe = false
				break
			}
			var subSchema []query.OutputColumn
			if subStmt.query != nil {
				subSchema = subStmt.query.AppendSchema(nil)
			}
			stub.WriteString("SELECT ")
			for ci, col := range cols {
				if ci > 0 {
					stub.WriteString(", ")
				}
				var tsKind sqlast.TimestampTypeKind
				if ci < len(subStmt.timestampCols) {
					tsKind = subStmt.timestampCols[ci]
				}
				var colMeta query.OutputColumn
				if ci < len(subSchema) {
					colMeta = subSchema[ci]
				}
				stub.WriteString(sqlNullLiteralForCTEColumn(tsKind, colMeta))
				stub.WriteString(" AS ")
				stub.WriteString(quoteSQLIdent(col))
			}
			stub.WriteString(" WHERE FALSE")
		} else {
			stub.WriteString("SELECT 1 WHERE FALSE")
		}
		if c.memory != nil && subStmt.query != nil && directReturningCTE(sel, subStmt.query.Columns()) {
			s.returningCTE, s.returningEpoch = subStmt, c.temps.epoch
		} else {
			_ = subStmt.Close()
		}
		reps = append(reps, stubRep{start: cte.MutationStart, end: cte.MutationEnd, sql: stub.String()})
	}
	if canProbe && len(reps) > 0 {
		stubSQL := s.text
		for i := len(reps) - 1; i >= 0; i-- {
			r := reps[i]
			if r.start < 0 || r.end > len(stubSQL) || r.start > r.end {
				canProbe = false
				break
			}
			stubSQL = stubSQL[:r.start] + r.sql + stubSQL[r.end:]
		}
		if canProbe {
			stubStmt, err := c.prepareContext(ctx, stubSQL)
			if err != nil {
				return err
			}
			if stubStmt.query != nil {
				s.mutCTECols = append([]string(nil), stubStmt.query.Columns()...)
				s.mutCTESchema = stubStmt.query.AppendSchema(nil)
				s.timestampCols = append([]sqlast.TimestampTypeKind(nil), stubStmt.timestampCols...)
				for i := range s.mutCTESchema {
					if i < len(s.timestampCols) && s.timestampCols[i] != sqlast.TimestampTypeNone {
						s.mutCTESchema[i].IsTimestamp = true
						s.mutCTESchema[i].TimestampKind = s.timestampCols[i]
					}
				}
			}
			_ = stubStmt.Close()
			if len(s.mutCTECols) > 0 {
				return nil
			}
		}
	}
	// Fallback when RETURNING * or deferred schema cannot be stubbed statically:
	// derive explicit output names from the outer SELECT list.
	target := sel
	if target.Set != nil && target.Set.First != nil {
		target = target.Set.First
	}
	if len(target.Columns) == 0 {
		return nil
	}
	cols := make([]string, len(target.Columns))
	schema := make([]query.OutputColumn, len(target.Columns))
	for i := range target.Columns {
		col := &target.Columns[i]
		name := col.Alias
		if name == "" && col.Path != nil && len(col.Path.Segments) > 0 && !col.Path.Segments[len(col.Path.Segments)-1].IsIndex {
			name = col.Path.Segments[len(col.Path.Segments)-1].Key
		}
		if name == "" && col.Scalar != nil && col.Scalar.Kind == sqlast.ScalarPath && col.Scalar.Path != nil &&
			len(col.Scalar.Path.Segments) > 0 && !col.Scalar.Path.Segments[len(col.Scalar.Path.Segments)-1].IsIndex {
			name = col.Scalar.Path.Segments[len(col.Scalar.Path.Segments)-1].Key
		}
		if name == "" {
			name = "col_" + strconv.Itoa(i+1)
		}
		cols[i] = name
		schema[i] = query.OutputColumn{Header: name, Ordinal: uint32(i), Type: query.TypeAny}
	}
	s.mutCTECols = cols
	s.mutCTESchema = schema
	return nil
}

// derefMutationCTEArg unwraps pointer scalar forms produced by runtime/pgwire
// binding into concrete values accepted by subStmt.QueryContext / ExecContext.
func derefMutationCTEArg(v any) any {
	switch x := v.(type) {
	case *bool:
		if x == nil {
			return nil
		}
		return *x
	case *int64:
		if x == nil {
			return nil
		}
		return *x
	case *float64:
		if x == nil {
			return nil
		}
		return *x
	case *string:
		if x == nil {
			return nil
		}
		return *x
	case *[]byte:
		if x == nil {
			return nil
		}
		return *x
	case *query.Number:
		if x == nil {
			return nil
		}
		return *x
	default:
		return v
	}
}

// A SELECT that forwards all RETURNING columns in order needs no SQL
// literal serialization or second query. Keep every other shape on the
// general path, including aliases, filtering, sorting and row limits.
func directReturningCTE(sel *sqlast.SelectStmt, cols []string) bool {
	if len(sel.With.CTEs) != 1 || len(sel.From) != 1 || sel.Set != nil || sel.Extensions != nil ||
		sel.Distinct || sel.LockMode != 0 || sel.Where != nil || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.Windows) != 0 || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.Correlation != nil || len(cols) == 0 || len(sel.Columns) != len(cols) {
		return false
	}
	cte := &sel.With.CTEs[0]
	if len(cte.Columns) != 0 || sel.From[0].Name != cte.Name || sel.From[0].Kind != sqlast.RelationCTE {
		return false
	}
	for i, col := range sel.Columns {
		if col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil || col.Alias != "" ||
			col.Path == nil || col.Path.Source != 0 || len(col.Path.Segments) != 1 || col.Path.Segments[0].IsIndex || col.Path.Segments[0].Key != cols[i] {
			return false
		}
	}
	return true
}

// queryMutationCTEArgs copies connection-owned positional args (already
// expanded in exact lexical '?' order) into a standalone NamedValue slice so
// nested sub-statement preparations/executions cannot alias c.args.
func (s *stmt) queryMutationCTEArgs(ctx context.Context, args []any) (*rows, error) {
	s.conn.enterStatement(ctx)
	defer s.conn.leaveStatement()
	if s.returningCTE != nil && s.conn.temps.epoch == s.returningEpoch {
		return s.returningCTE.queryRows(ctx, args)
	}
	var named []sqldriver.NamedValue
	if len(args) > 0 {
		named = make([]sqldriver.NamedValue, len(args))
		for i, v := range args {
			named[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: derefMutationCTEArg(v)}
		}
		clear(args)
	}
	return s.conn.queryMutationCTE(ctx, s.text, s.tree.Select, named)
}

func (c *conn) beginMutationCTEDurableGate(ctx context.Context, deps []physicalDependency) (*mutationCTEGate, error) {
	const internalSP = "__vibedb_mutation_cte_internal_sp"
	gate := &mutationCTEGate{conn: c}
	if !c.inActiveTx() {
		tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
		if err != nil {
			return nil, err
		}
		gate.tx = tx
		gate.startedTx = true
	}
	if c.tx != nil && c.tx.isolation == IsolationReadCommitted && len(deps) > 0 {
		filtered := make([]physicalDependency, 0, len(deps))
		for _, dep := range deps {
			if dep.name == "" || c.isTempName(dep.name) || isVirtualCatalogTable(dep.name) {
				continue
			}
			if _, ok := c.tx.tableLayoutAtBegin(dep.name); !ok {
				continue
			}
			filtered = append(filtered, dep)
		}
		if len(filtered) > 0 {
			if err := c.tx.refreshStatementCut(ctx, filtered[0].name, filtered, nil); err != nil {
				if gate.startedTx && gate.tx != nil {
					_ = gate.tx.Rollback()
				}
				return nil, err
			}
		}
	}
	if err := c.execSavepointTree(&sqlast.Statement{
		Kind:      sqlast.KindSavepoint,
		Savepoint: &sqlast.SavepointStmt{Name: internalSP},
	}); err != nil {
		if gate.startedTx && gate.tx != nil {
			_ = gate.tx.Rollback()
		}
		return nil, err
	}
	if !gate.startedTx {
		gate.spName = internalSP
	}
	if c.tx != nil && len(c.tx.savepoints) > 0 {
		c.tx.mutCTECutActive = true
		c.tx.mutCTEMarkIdx = len(c.tx.savepoints) - 1
	}
	return gate, nil
}

func collectMutationCTEDependencies(sel *sqlast.SelectStmt, subStmts []*stmt) []physicalDependency {
	var seen inlineSeenStrings
	var deps []physicalDependency
	add := func(dep physicalDependency) {
		if dep.name != "" && seen.add(dep.name) {
			deps = append(deps, dep)
		}
	}
	for _, s := range subStmts {
		if s == nil {
			continue
		}
		for _, dep := range s.dependencies {
			add(dep)
		}
		if s.mutation != nil && s.mutation.Table() != "" {
			add(physicalDependency{name: s.mutation.Table()})
		}
	}
	for _, dep := range selectExecutablePhysicalDependencies(sel) {
		add(dep)
	}
	return deps
}

type cteReplacement struct {
	start int
	end   int
	sql   string
}

type preparedMutationCTE struct {
	cte     *sqlast.CommonTableExpr
	stmt    *stmt
	argFrom int
	argTo   int
}

func closePreparedMutationCTEs(prepared []preparedMutationCTE) {
	for _, pm := range prepared {
		if pm.stmt != nil {
			_ = pm.stmt.Close()
		}
	}
}

func cteColTSKind(kinds []sqlast.TimestampTypeKind, ci int) sqlast.TimestampTypeKind {
	if ci >= 0 && ci < len(kinds) {
		return kinds[ci]
	}
	return sqlast.TimestampTypeNone
}

func cteColMeta(schema []query.OutputColumn, ci int) query.OutputColumn {
	if ci >= 0 && ci < len(schema) {
		return schema[ci]
	}
	return query.OutputColumn{}
}

// prepareMutationCTEs prepares, checks RBAC, and validates exact argument
// counts for ALL mutation CTEs, non-mutation CTEs, and the outer SELECT BEFORE
// executing the first mutation so an unauthorized or wrong-arity call never
// commits any CTE.
func (c *conn) prepareMutationCTEs(
	ctx context.Context,
	sel *sqlast.SelectStmt,
	values []sqldriver.NamedValue,
) ([]preparedMutationCTE, []sqldriver.NamedValue, error) {
	var prepared []preparedMutationCTE
	argCursor := 0
	totalMutParams := 0
	var outerValues []sqldriver.NamedValue
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.MutationSQL == "" {
			if cte.Query != nil && cte.Query.Params > 0 {
				end := argCursor + cte.Query.Params
				if end > len(values) {
					closePreparedMutationCTEs(prepared)
					return nil, nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", sel.Params+totalMutParams, len(values))
				}
				outerValues = append(outerValues, values[argCursor:end]...)
				argCursor = end
			}
			continue
		}
		subStmt, err := c.prepareContext(ctx, cte.MutationSQL)
		if err != nil {
			closePreparedMutationCTEs(prepared)
			return nil, nil, err
		}
		if err := subStmt.checkRBAC(); err != nil {
			_ = subStmt.Close()
			closePreparedMutationCTEs(prepared)
			return nil, nil, err
		}
		subN := subStmt.NumInput()
		totalMutParams += subN
		if argCursor+subN > len(values) {
			_ = subStmt.Close()
			closePreparedMutationCTEs(prepared)
			return nil, nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", sel.Params+totalMutParams, len(values))
		}
		prepared = append(prepared, preparedMutationCTE{
			cte:     cte,
			stmt:    subStmt,
			argFrom: argCursor,
			argTo:   argCursor + subN,
		})
		argCursor += subN
	}
	if argCursor < len(values) {
		outerValues = append(outerValues, values[argCursor:]...)
	}
	expectedTotal := sel.Params + totalMutParams
	if len(values) != expectedTotal || len(outerValues) != sel.Params {
		closePreparedMutationCTEs(prepared)
		return nil, nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedTotal, len(values))
	}
	for i := range outerValues {
		outerValues[i].Ordinal = i + 1
	}
	return prepared, outerValues, nil
}

// beginMutationCTEGate opens either a memory CoW staging window (copying only
// targeted table maps while sharing immutable row bytes, keeping sequence
// advances) or a durable transaction/savepoint gate covering all dependencies.
func (c *conn) beginMutationCTEGate(
	ctx context.Context,
	sel *sqlast.SelectStmt,
	prepared []preparedMutationCTE,
) (*mutationCTEGate, error) {
	if c.memory != nil {
		tc := c.temps
		if tc.txReadOnly {
			return nil, ErrReadOnlyTransaction
		}
		before := tc.tables
		staged := before.clone()
		for name, tbl := range before.all {
			staged.set(name, tbl.clone())
		}
		for _, sub := range prepared {
			target, ok := tableTargetRequiringBaseRelation(sub.stmt.tree)
			if !ok {
				return nil, fmt.Errorf("vibedb: unsupported mutation CTE target")
			}
			name, _ := stripPGTempPrefix(target.name)
			if before.get(name) == nil {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
			}
		}
		gate := &mutationCTEGate{
			conn:          c,
			memory:        true,
			memoryOuterTx: tc.inTx,
			memoryBefore:  before,
		}
		tc.mutCTEReadTables = before
		tc.mutCTEModified = nil
		tc.tables, tc.inTx = staged, true
		return gate, nil
	}
	subStmts := make([]*stmt, len(prepared))
	for i := range prepared {
		subStmts[i] = prepared[i].stmt
	}
	return c.beginMutationCTEDurableGate(ctx, collectMutationCTEDependencies(sel, subStmts))
}

func buildMutationCTEReplacementSQL(
	cols []string,
	colTSKinds []sqlast.TimestampTypeKind,
	colSchema []query.OutputColumn,
	matRowLiterals [][]string,
) string {
	var b strings.Builder
	if len(cols) == 0 {
		b.WriteString("SELECT 1 WHERE FALSE")
		return b.String()
	}
	if len(matRowLiterals) == 0 {
		b.WriteString("SELECT ")
		for ci, col := range cols {
			if ci > 0 {
				b.WriteString(", ")
			}
			b.WriteString(sqlNullLiteralForCTEColumn(cteColTSKind(colTSKinds, ci), cteColMeta(colSchema, ci)))
			b.WriteString(" AS ")
			b.WriteString(quoteSQLIdent(col))
		}
		b.WriteString(" WHERE FALSE")
		return b.String()
	}
	for ri, row := range matRowLiterals {
		if ri > 0 {
			b.WriteString(" UNION ALL ")
		}
		b.WriteString("SELECT ")
		for ci, lit := range row {
			if ci > 0 {
				b.WriteString(", ")
			}
			b.WriteString(lit)
			if ri == 0 {
				b.WriteString(" AS ")
				b.WriteString(quoteSQLIdent(cols[ci]))
			}
		}
	}
	return b.String()
}

func execMutationCTESubStmt(
	ctx context.Context,
	pm *preparedMutationCTE,
	values []sqldriver.NamedValue,
) (cteReplacement, error) {
	subStmt := pm.stmt
	var subValues []sqldriver.NamedValue
	if pm.argTo > pm.argFrom {
		subValues = make([]sqldriver.NamedValue, pm.argTo-pm.argFrom)
		copy(subValues, values[pm.argFrom:pm.argTo])
		for i := range subValues {
			subValues[i].Ordinal = i + 1
		}
	}
	var cols []string
	var colTSKinds []sqlast.TimestampTypeKind
	var colSchema []query.OutputColumn
	var matRowLiterals [][]string
	if subStmt.tree.ReturnsRows() {
		colTSKinds = append([]sqlast.TimestampTypeKind(nil), subStmt.timestampCols...)
		if subStmt.query != nil {
			colSchema = subStmt.query.AppendSchema(nil)
		}
		r, qErr := subStmt.QueryContext(ctx, subValues)
		if qErr != nil {
			return cteReplacement{}, qErr
		}
		cols = append([]string(nil), r.Columns()...)
		nativeRows, isNative := r.(*rows)
		for {
			row := make([]sqldriver.Value, len(cols))
			nErr := r.Next(row)
			if nErr == io.EOF {
				break
			}
			if nErr != nil {
				_ = r.Close()
				return cteReplacement{}, nErr
			}
			literals := make([]string, len(cols))
			for ci, v := range row {
				var cellKind query.ValueType
				if isNative {
					cellKind = nativeRows.cursor.Cell(ci).Kind()
				}
				literals[ci] = sqlLiteralForCTEValueWithMeta(v, cellKind, cteColTSKind(colTSKinds, ci), cteColMeta(colSchema, ci))
			}
			matRowLiterals = append(matRowLiterals, literals)
		}
		_ = r.Close()
	} else if _, eErr := subStmt.ExecContext(ctx, subValues); eErr != nil {
		return cteReplacement{}, eErr
	}
	_ = subStmt.Close()
	pm.stmt = nil
	return cteReplacement{
		start: pm.cte.MutationStart,
		end:   pm.cte.MutationEnd,
		sql:   buildMutationCTEReplacementSQL(cols, colTSKinds, colSchema, matRowLiterals),
	}, nil
}

// queryMutationCTE executes a WITH statement containing one or more
// data-modifying CTEs. originalSQL is always the '?' placeholder form produced
// by rewriteDriverNumberedParameters (or pgwire's rewriteNumberedParameters),
// and values is already expanded into exact lexical '?' order across all CTEs
// and the outer SELECT.
func (c *conn) queryMutationCTE(
	ctx context.Context,
	originalSQL string,
	sel *sqlast.SelectStmt,
	values []sqldriver.NamedValue,
) (*rows, error) {
	if sel == nil || sel.With == nil {
		return nil, fmt.Errorf("vibedb: missing WITH clause for mutation CTE")
	}
	prepared, outerValues, err := c.prepareMutationCTEs(ctx, sel, values)
	if err != nil {
		return nil, err
	}
	defer closePreparedMutationCTEs(prepared)

	cteGate, err := c.beginMutationCTEGate(ctx, sel, prepared)
	if err != nil {
		return nil, err
	}
	published := false
	defer func() {
		if !published && cteGate != nil {
			_ = cteGate.rollback()
		}
	}()

	reps := make([]cteReplacement, len(prepared))
	for pi := range prepared {
		rep, err := execMutationCTESubStmt(ctx, &prepared[pi], values)
		if err != nil {
			return nil, err
		}
		reps[pi] = rep
	}

	// Substitute replacements from right to left so earlier offsets remain valid.
	rewritten := originalSQL
	for i := len(reps) - 1; i >= 0; i-- {
		r := reps[i]
		rewritten = rewritten[:r.start] + r.sql + rewritten[r.end:]
	}
	finalStmt, err := c.prepareContext(ctx, rewritten)
	if err != nil {
		return nil, err
	}
	res, err := finalStmt.QueryContext(ctx, outerValues)
	if err != nil {
		_ = finalStmt.Close()
		return nil, err
	}
	rs, ok := res.(*rows)
	if !ok {
		_ = res.Close()
		_ = finalStmt.Close()
		return nil, fmt.Errorf("vibedb: unexpected rows implementation %T from mutation CTE", res)
	}
	rs.ownedStmt = finalStmt
	rs.mutCTEGate = cteGate
	published = true
	return rs, nil
}

func sqlNullLiteralForCTEColumn(tsKind sqlast.TimestampTypeKind, col query.OutputColumn) string {
	switch tsKind {
	case sqlast.TimestampTypeWithTZ:
		return "CAST(NULL AS TIMESTAMPTZ)"
	case sqlast.TimestampTypeNoTZ:
		return "CAST(NULL AS TIMESTAMP)"
	}
	switch col.Representation {
	case query.OutputSQLFloat8:
		return "CAST(NULL AS DOUBLE PRECISION)"
	case query.OutputSQLNumeric:
		return "CAST(NULL AS NUMERIC)"
	case query.OutputSQLInt8:
		return "CAST(NULL AS BIGINT)"
	case query.OutputSQLInt4:
		return "CAST(NULL AS INTEGER)"
	case query.OutputSQLInt2:
		return "CAST(NULL AS SMALLINT)"
	case query.OutputSQLBool:
		return "CAST(NULL AS BOOLEAN)"
	}
	if col.Type == query.TypeJSON {
		return "CAST(NULL AS JSONB)"
	}
	return "NULL"
}

func isCTENumericToken(s string) bool {
	if len(s) == 0 {
		return false
	}
	i := 0
	if s[i] == '-' || s[i] == '+' {
		i++
	}
	if i >= len(s) {
		return false
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		digits++
		i++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			digits++
			i++
		}
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '-' || s[i] == '+') {
			i++
		}
		expDigits := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			expDigits++
			i++
		}
		if expDigits == 0 {
			return false
		}
	}
	return i == len(s)
}

func sqlNonFiniteFloatLiteral(s string) (string, bool) {
	switch strings.ToLower(s) {
	case "nan", "+nan", "-nan":
		return "CAST('NaN' AS DOUBLE PRECISION)", true
	case "inf", "+inf", "infinity", "+infinity":
		return "CAST('Infinity' AS DOUBLE PRECISION)", true
	case "-inf", "-infinity":
		return "CAST('-Infinity' AS DOUBLE PRECISION)", true
	default:
		return "", false
	}
}

func sqlLiteralForCTEValueTyped(v sqldriver.Value, tsKind sqlast.TimestampTypeKind) string {
	return sqlLiteralForCTEValueWithMeta(v, query.TypeAny, tsKind, query.OutputColumn{})
}

func sqlLiteralForCTEValueWithMeta(
	v sqldriver.Value,
	cellKind query.ValueType,
	tsKind sqlast.TimestampTypeKind,
	col query.OutputColumn,
) string {
	if v == nil || cellKind == query.TypeNull {
		return sqlNullLiteralForCTEColumn(tsKind, col)
	}
	switch x := v.(type) {
	case bool:
		if x {
			return "TRUE"
		}
		return "FALSE"
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		if math.IsNaN(x) {
			return "CAST('NaN' AS DOUBLE PRECISION)"
		}
		if math.IsInf(x, 1) {
			return "CAST('Infinity' AS DOUBLE PRECISION)"
		}
		if math.IsInf(x, -1) {
			return "CAST('-Infinity' AS DOUBLE PRECISION)"
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		if cellKind == query.TypeNumber || col.Type == query.TypeNumber {
			if nf, ok := sqlNonFiniteFloatLiteral(x); ok {
				return nf
			}
			if isCTENumericToken(x) {
				return x
			}
		}
		if cellKind == query.TypeJSON || col.Type == query.TypeJSON {
			return "CAST('" + strings.ReplaceAll(x, "'", "''") + "' AS JSONB)"
		}
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		s := string(x)
		if cellKind == query.TypeNumber || col.Type == query.TypeNumber {
			if nf, ok := sqlNonFiniteFloatLiteral(s); ok {
				return nf
			}
			if isCTENumericToken(s) {
				return s
			}
		}
		if cellKind == query.TypeJSON || col.Type == query.TypeJSON {
			return "CAST('" + strings.ReplaceAll(s, "'", "''") + "' AS JSONB)"
		}
		return "'" + strings.ReplaceAll(s, "'", "''") + "'"
	case time.Time:
		if tsKind == sqlast.TimestampTypeNoTZ {
			return "TIMESTAMP '" + formatCanonicalTimestampUTC(x) + "'"
		}
		return "TIMESTAMPTZ '" + formatCanonicalTimestampUTC(x) + "'"
	default:
		raw, _ := vibejson.Marshal(&x)
		return "'" + strings.ReplaceAll(string(raw), "'", "''") + "'"
	}
}
