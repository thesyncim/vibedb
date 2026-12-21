package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"
	"time"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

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
			stub.WriteString("SELECT ")
			for ci, col := range cols {
				if ci > 0 {
					stub.WriteString(", ")
				}
				var tsKind sqlast.TimestampTypeKind
				if ci < len(subStmt.timestampCols) {
					tsKind = subStmt.timestampCols[ci]
				}
				stub.WriteString(sqlNullLiteralForCTEColumn(tsKind))
				stub.WriteString(" AS ")
				stub.WriteString(quoteIdentForCTE(col))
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
			name = fmt.Sprintf("col_%d", i+1)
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
	type replacement struct {
		start int
		end   int
		sql   string
	}
	type preparedMutation struct {
		cte     *sqlast.CommonTableExpr
		stmt    *stmt
		argFrom int
		argTo   int
	}
	var prepared []preparedMutation
	closePrepared := func() {
		for _, pm := range prepared {
			if pm.stmt != nil {
				_ = pm.stmt.Close()
			}
		}
	}
	// Prepare, check RBAC, and validate exact argument counts for ALL mutation
	// CTEs, non-mutation CTEs, and the outer SELECT BEFORE executing the first
	// mutation so an unauthorized or wrong-arity call never commits any CTE.
	// Track each CTE's positional slice within values in lexical source order.
	argCursor := 0
	totalMutParams := 0
	var outerValues []sqldriver.NamedValue
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.MutationSQL == "" {
			if cte.Query != nil && cte.Query.Params > 0 {
				end := argCursor + cte.Query.Params
				if end > len(values) {
					closePrepared()
					return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", sel.Params+totalMutParams, len(values))
				}
				outerValues = append(outerValues, values[argCursor:end]...)
				argCursor = end
			}
			continue
		}
		subStmt, err := c.prepareContext(ctx, cte.MutationSQL)
		if err != nil {
			closePrepared()
			return nil, err
		}
		if err := subStmt.checkRBAC(); err != nil {
			_ = subStmt.Close()
			closePrepared()
			return nil, err
		}
		subN := subStmt.NumInput()
		totalMutParams += subN
		if argCursor+subN > len(values) {
			_ = subStmt.Close()
			closePrepared()
			return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", sel.Params+totalMutParams, len(values))
		}
		prepared = append(prepared, preparedMutation{
			cte:     cte,
			stmt:    subStmt,
			argFrom: argCursor,
			argTo:   argCursor + subN,
		})
		argCursor += subN
	}
	defer closePrepared()
	if argCursor < len(values) {
		outerValues = append(outerValues, values[argCursor:]...)
	}
	expectedTotal := sel.Params + totalMutParams
	if len(values) != expectedTotal || len(outerValues) != sel.Params {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedTotal, len(values))
	}
	for i := range outerValues {
		outerValues[i].Ordinal = i + 1
	}

	// A memory statement must publish every sub-mutation or none. Copy
	// only the targeted table maps and share their immutable row bytes.
	// Keep sequence advances, as for an ordinary transaction rollback.
	published := false
	if c.memory != nil {
		tc := c.temps
		if tc.txReadOnly {
			return nil, ErrReadOnlyTransaction
		}
		before := tc.tables
		staged := maps.Clone(before)
		for _, sub := range prepared {
			target, ok := tableTargetRequiringBaseRelation(sub.stmt.tree)
			if !ok {
				return nil, fmt.Errorf("vibedb: unsupported mutation CTE target")
			}
			name, _ := stripPGTempPrefix(target.name)
			if before[name] == nil {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
			}
			if staged[name] == before[name] {
				staged[name] = before[name].clone()
			}
		}
		outerTx := tc.inTx
		tc.tables, tc.inTx = staged, true
		defer func() {
			tc.inTx = outerTx
			if !published {
				tc.tables = before
				tc.readSnapshot = store.DatabaseSnapshot{}
			} else if !outerTx {
				tc.applyOnCommit()
			}
		}()
	}
	var reps []replacement
	for pi := range prepared {
		cte := prepared[pi].cte
		subStmt := prepared[pi].stmt
		var subValues []sqldriver.NamedValue
		if prepared[pi].argTo > prepared[pi].argFrom {
			subValues = make([]sqldriver.NamedValue, prepared[pi].argTo-prepared[pi].argFrom)
			copy(subValues, values[prepared[pi].argFrom:prepared[pi].argTo])
			for i := range subValues {
				subValues[i].Ordinal = i + 1
			}
		}
		var cols []string
		var colTSKinds []sqlast.TimestampTypeKind
		var matRows [][]sqldriver.Value
		if subStmt.tree.ReturnsRows() {
			colTSKinds = append([]sqlast.TimestampTypeKind(nil), subStmt.timestampCols...)
			r, qErr := subStmt.QueryContext(ctx, subValues)
			if qErr != nil {
				return nil, qErr
			}
			cols = append([]string(nil), r.Columns()...)
			for {
				row := make([]sqldriver.Value, len(cols))
				nErr := r.Next(row)
				if nErr == io.EOF {
					break
				}
				if nErr != nil {
					_ = r.Close()
					return nil, nErr
				}
				matRows = append(matRows, row)
			}
			_ = r.Close()
		} else {
			if _, eErr := subStmt.ExecContext(ctx, subValues); eErr != nil {
				return nil, eErr
			}
		}
		_ = subStmt.Close()
		prepared[pi].stmt = nil

		colTSKindAt := func(ci int) sqlast.TimestampTypeKind {
			if ci >= 0 && ci < len(colTSKinds) {
				return colTSKinds[ci]
			}
			return sqlast.TimestampTypeNone
		}

		// Build a pure SELECT replacement for this CTE body, preserving
		// TIMESTAMP vs TIMESTAMPTZ types for both materialized rows and empty sets.
		var b strings.Builder
		if len(cols) == 0 {
			b.WriteString("SELECT 1 WHERE FALSE")
		} else if len(matRows) == 0 {
			b.WriteString("SELECT ")
			for ci, col := range cols {
				if ci > 0 {
					b.WriteString(", ")
				}
				b.WriteString(sqlNullLiteralForCTEColumn(colTSKindAt(ci)))
				b.WriteString(" AS ")
				b.WriteString(quoteIdentForCTE(col))
			}
			b.WriteString(" WHERE FALSE")
		} else {
			for ri, row := range matRows {
				if ri > 0 {
					b.WriteString(" UNION ALL ")
				}
				b.WriteString("SELECT ")
				for ci, v := range row {
					if ci > 0 {
						b.WriteString(", ")
					}
					b.WriteString(sqlLiteralForCTEValueTyped(v, colTSKindAt(ci)))
					if ri == 0 {
						b.WriteString(" AS ")
						b.WriteString(quoteIdentForCTE(cols[ci]))
					}
				}
			}
		}
		reps = append(reps, replacement{start: cte.MutationStart, end: cte.MutationEnd, sql: b.String()})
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
	published = true
	return rs, nil
}

func quoteIdentForCTE(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func sqlNullLiteralForCTEColumn(tsKind sqlast.TimestampTypeKind) string {
	switch tsKind {
	case sqlast.TimestampTypeWithTZ:
		return "CAST(NULL AS TIMESTAMPTZ)"
	case sqlast.TimestampTypeNoTZ:
		return "CAST(NULL AS TIMESTAMP)"
	default:
		return "NULL"
	}
}

func sqlLiteralForCTEValue(v sqldriver.Value) string {
	return sqlLiteralForCTEValueTyped(v, sqlast.TimestampTypeNone)
}

func sqlLiteralForCTEValueTyped(v sqldriver.Value, tsKind sqlast.TimestampTypeKind) string {
	if v == nil {
		return sqlNullLiteralForCTEColumn(tsKind)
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
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		return "'" + strings.ReplaceAll(string(x), "'", "''") + "'"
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
