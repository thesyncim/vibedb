package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func expandNamedValuesForOrder(args []sqldriver.NamedValue, order []int, expectedInputs int) ([]sqldriver.NamedValue, error) {
	if len(args) != expectedInputs {
		return nil, fmt.Errorf("vibedb: statement expects %d arguments, got %d", expectedInputs, len(args))
	}
	if len(order) == 0 {
		return args, nil
	}
	if err := validateOrderedNamedArgs(args); err != nil {
		return nil, err
	}
	expanded := make([]sqldriver.NamedValue, len(order))
	for i, paramNum := range order {
		if paramNum < 1 || paramNum > len(args) {
			return nil, fmt.Errorf("vibedb: parameter $%d out of range for %d arguments", paramNum, len(args))
		}
		expanded[i] = sqldriver.NamedValue{
			Ordinal: i + 1,
			Value:   normalizeDriverParamValue(args[paramNum-1].Value),
		}
	}
	return expanded, nil
}

func TestRewriteDriverNumberedParametersDollarIdentGuard(t *testing.T) {
	// Identifier-preceded '$' (a$b$) MUST NOT open a $b$ dollar-quoted string
	// that would swallow subsequent $1 placeholders.
	gotSQL, gotOrder, gotInputs, err := rewriteDriverNumberedParameters(`SELECT a$b$, $1`)
	if err != nil {
		t.Fatalf("rewriteDriverNumberedParameters(a$b$, $1): %v", err)
	}
	if gotSQL != `SELECT a$b$, ? ` {
		t.Fatalf("gotSQL = %q, want %q", gotSQL, `SELECT a$b$, ? `)
	}
	if gotInputs != 1 || !reflect.DeepEqual(gotOrder, []int{1}) {
		t.Fatalf("gotOrder=%v gotInputs=%d, want [1] 1", gotOrder, gotInputs)
	}

	// Genuine standalone $b$...$b$ dollar-quoting MUST still protect inner $1.
	gotSQL, gotOrder, gotInputs, err = rewriteDriverNumberedParameters(`SELECT $b$hello $1$b$, $1`)
	if err != nil {
		t.Fatalf("rewriteDriverNumberedParameters($b$...$b$, $1): %v", err)
	}
	if gotSQL != `SELECT $b$hello $1$b$, ? ` {
		t.Fatalf("gotSQL = %q, want %q", gotSQL, `SELECT $b$hello $1$b$, ? `)
	}
	if gotInputs != 1 || !reflect.DeepEqual(gotOrder, []int{1}) {
		t.Fatalf("gotOrder=%v gotInputs=%d, want [1] 1", gotOrder, gotInputs)
	}
}

func TestBindHelpersRejectSurplusAndMissingArgs(t *testing.T) {
	c := &conn{}

	// bindNamedValues with numbered paramOrder [1] expecting 1 input.
	if _, err := c.bindNamedValues(
		[]sqldriver.NamedValue{{Ordinal: 1, Value: "a"}, {Ordinal: 2, Value: "extra"}},
		[]int{1},
		1,
	); err == nil {
		t.Fatalf("bindNamedValues accepted surplus argument")
	}
	if _, err := c.bindNamedValues(nil, []int{1}, 1); err == nil {
		t.Fatalf("bindNamedValues accepted missing argument")
	}
	gotNamed, err := c.bindNamedValues(
		[]sqldriver.NamedValue{{Ordinal: 1, Value: "a"}, {Ordinal: 2, Value: "b"}},
		[]int{2, 1, 2},
		2,
	)
	if err != nil || !reflect.DeepEqual(gotNamed, []any{"b", "a", "b"}) {
		t.Fatalf("bindNamedValues valid = (%v, %v), want ([b a b], nil)", gotNamed, err)
	}
	// Positional '?' mode (order == nil) also enforces expectedInputs.
	if _, err := c.bindNamedValues(
		[]sqldriver.NamedValue{{Ordinal: 1, Value: "a"}, {Ordinal: 2, Value: "extra"}},
		nil,
		1,
	); err == nil {
		t.Fatalf("bindNamedValues (positional) accepted surplus argument")
	}

	// bindPositionalValues with numbered paramOrder [1] expecting 1 input.
	if _, err := c.bindPositionalValues([]sqldriver.Value{"a", "extra"}, []int{1}, 1); err == nil {
		t.Fatalf("bindPositionalValues accepted surplus argument")
	}
	if _, err := c.bindPositionalValues(nil, []int{1}, 1); err == nil {
		t.Fatalf("bindPositionalValues accepted missing argument")
	}
	gotPos, err := c.bindPositionalValues([]sqldriver.Value{"a", "b"}, []int{2, 1}, 2)
	if err != nil || !reflect.DeepEqual(gotPos, []any{"b", "a"}) {
		t.Fatalf("bindPositionalValues valid = (%v, %v), want ([b a], nil)", gotPos, err)
	}

	// expandNamedValuesForOrder with numbered paramOrder [1] expecting 1 input.
	if _, err := expandNamedValuesForOrder(
		[]sqldriver.NamedValue{{Ordinal: 1, Value: "a"}, {Ordinal: 2, Value: "extra"}},
		[]int{1},
		1,
	); err == nil {
		t.Fatalf("expandNamedValuesForOrder accepted surplus argument")
	}
	if _, err := expandNamedValuesForOrder(nil, []int{1}, 1); err == nil {
		t.Fatalf("expandNamedValuesForOrder accepted missing argument")
	}
	gotExp, err := expandNamedValuesForOrder(
		[]sqldriver.NamedValue{{Ordinal: 1, Value: "x"}, {Ordinal: 2, Value: "y"}},
		[]int{2, 1, 1},
		2,
	)
	if err != nil || len(gotExp) != 3 || gotExp[0].Value != "y" || gotExp[1].Value != "x" || gotExp[2].Value != "x" {
		t.Fatalf("expandNamedValuesForOrder valid = (%+v, %v)", gotExp, err)
	}

	// runtimeValuesOrdered with numbered paramOrder [1] expecting 1 input.
	kinds := []ParamKind{ParamScalar}
	if _, err := c.runtimeValuesOrdered(kinds, []int{1}, 1, []any{"a", "extra"}); err == nil {
		t.Fatalf("runtimeValuesOrdered accepted surplus argument")
	}
	if _, err := c.runtimeValuesOrdered(kinds, []int{1}, 1, nil); err == nil {
		t.Fatalf("runtimeValuesOrdered accepted missing argument")
	}
	if _, err := c.runtimeValuesOrdered(nil, nil, 0, []any{"unexpected"}); err == nil {
		t.Fatalf("runtimeValuesOrdered (0 expected) accepted surplus argument")
	}
	if _, err := c.runtimeValuesOrdered(kinds, nil, 1, []any{"a", "extra"}); err == nil {
		t.Fatalf("runtimeValuesOrdered (positional) accepted surplus argument")
	}
	if _, err := c.runtimeValuesOrdered(kinds, nil, 1, nil); err == nil {
		t.Fatalf("runtimeValuesOrdered (positional) accepted missing argument")
	}
	gotRuntimePos, err := c.runtimeValuesOrdered(kinds, nil, 1, []any{"ok"})
	if err != nil || !reflect.DeepEqual(gotRuntimePos, []any{"ok"}) {
		t.Fatalf("runtimeValuesOrdered (positional) valid = (%v, %v), want ([ok], nil)", gotRuntimePos, err)
	}
	gotRuntime, err := c.runtimeValuesOrdered([]ParamKind{ParamScalar, ParamScalar}, []int{2, 1}, 2, []any{"a", "b"})
	if err != nil || !reflect.DeepEqual(gotRuntime, []any{"b", "a"}) {
		t.Fatalf("runtimeValuesOrdered valid = (%v, %v), want ([b a], nil)", gotRuntime, err)
	}
}

func TestIsSelectOutputTimestampMemoizedLinearTime(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "memo_ts.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE wide_base (id TEXT PRIMARY KEY, name TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO wide_base (id, name, ts) VALUES ('r1', 'target', '2024-06-01 10:00:00+00')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	// 1. 16 nested derived tables with duplicate '*' columns comparing a non-timestamp column.
	// Without memoization this triggers O(3^16) work under db.mu.RLock.
	derivedSQL := `SELECT id, name FROM wide_base`
	for i := 0; i < 16; i++ {
		derivedSQL = `SELECT *, *, * FROM (` + derivedSQL + `) AS d` + string(rune('a'+i))
	}
	derivedSQL = `SELECT name FROM (` + derivedSQL + `) AS top WHERE name = 'target'`

	start := time.Now()
	pDerived, err := sess.Prepare(ctx, derivedSQL)
	elapsedDerived := time.Since(start)
	if err == nil {
		_ = pDerived.Close()
	}
	if elapsedDerived > 50*time.Millisecond {
		t.Fatalf("16-level duplicate-star derived prepare took %v, want < 50ms (err=%v)", elapsedDerived, err)
	}

	// 2. 16 chained CTEs with duplicate '*' columns comparing a non-timestamp column.
	var cteBuilder strings.Builder
	cteBuilder.WriteString(`WITH c0 AS (SELECT *, *, * FROM wide_base)`)
	for i := 1; i < 16; i++ {
		cteBuilder.WriteString(`, c`)
		cteBuilder.WriteString(string(rune('a' + i)))
		cteBuilder.WriteString(` AS (SELECT *, *, * FROM `)
		if i == 1 {
			cteBuilder.WriteString(`c0`)
		} else {
			cteBuilder.WriteString(`c`)
			cteBuilder.WriteString(string(rune('a' + i - 1)))
		}
		cteBuilder.WriteString(`)`)
	}
	cteBuilder.WriteString(` SELECT name FROM cp WHERE name = 'target'`)

	start = time.Now()
	pCTE, err := sess.Prepare(ctx, cteBuilder.String())
	elapsedCTE := time.Since(start)
	if err == nil {
		_ = pCTE.Close()
	}
	if elapsedCTE > 50*time.Millisecond {
		t.Fatalf("16-level duplicate-star CTE prepare took %v, want < 50ms (err=%v)", elapsedCTE, err)
	}

	// 3. Direct bindStatementColumnTypes call on a synthetic
	//    16-level duplicate-star derived-table AST (even if planner rejects
	//    duplicate output names at a later phase) MUST execute in < 50ms.
	leaf := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: "wide_base", Alias: "wide_base"}},
		Columns: []sqlast.ResultColumn{
			{Path: &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "id"}}}},
			{Path: &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "name"}}}},
		},
	}
	cur := leaf
	for i := 0; i < 16; i++ {
		cur = &sqlast.SelectStmt{
			From: []sqlast.TableRef{{Kind: sqlast.RelationDerived, Query: cur, Alias: "d"}},
			Columns: []sqlast.ResultColumn{
				{Path: &sqlast.PathExpr{Source: 0}},
				{Path: &sqlast.PathExpr{Source: 0}},
				{Path: &sqlast.PathExpr{Source: 0}},
				{Path: &sqlast.PathExpr{Source: 0}},
			},
		}
	}
	top := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Kind: sqlast.RelationDerived, Query: cur, Alias: "top"}},
		Where: &sqlast.Expr{
			Kind:  sqlast.ExprCompare,
			Op:    sqlast.OpEq,
			Path:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "name"}}},
			Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "target"},
		},
	}
	synTree := &sqlast.Statement{Kind: sqlast.KindSelect, Select: top}
	synStmt := &stmt{params: 0}
	start = time.Now()
	if err := sess.conn.bindStatementColumnTypes(ctx, synTree, synStmt, nil); err != nil {
		t.Fatalf("bindStatementColumnTypes synthetic 16-level: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("synthetic 16-level 4-star bindStatementColumnTypes took %v, want < 50ms", elapsed)
	}
}

func TestThreeLevelNestedSubqueryParamBaseSlotsExact(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "nested_slots.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	pCreate, err := sess.Prepare(ctx, `CREATE TABLE slot_events (id TEXT PRIMARY KEY, note TEXT NOT NULL, occurred_at TIMESTAMPTZ NOT NULL, local_ts TIMESTAMP NOT NULL)`)
	if err != nil {
		t.Fatalf("prepare create: %v", err)
	}
	if _, err := pCreate.Exec(ctx, nil); err != nil {
		_ = pCreate.Close()
		t.Fatalf("exec create: %v", err)
	}
	_ = pCreate.Close()

	// Parameters precede the inner subquery at EVERY nesting level:
	//   Level 1: note = $1 (TEXT)
	//   Level 2: note = $2 (TEXT), occurred_at >= $3 (TIMESTAMPTZ)
	//   Level 3: note = $4 (TEXT), local_ts <= $5 (TIMESTAMP WITHOUT TIME ZONE)
	q := `
		SELECT id FROM slot_events
		WHERE note = $1
		  AND id IN (
		    SELECT id FROM slot_events
		    WHERE note = $2 AND occurred_at >= $3
		      AND id IN (
		        SELECT id FROM slot_events
		        WHERE note = $4 AND local_ts <= $5
		      )
		  )
	`
	st, err := sess.conn.prepareContext(ctx, q)
	if err != nil {
		t.Fatalf("prepareContext 3-level nested: %v", err)
	}
	defer st.Close()

	wantSlots := []sqlast.SQLType{
		sqlast.SQLTypeUnknown,
		sqlast.SQLTypeUnknown,
		sqlast.SQLTypeTimestampTZ,
		sqlast.SQLTypeUnknown,
		sqlast.SQLTypeTimestamp,
	}
	if !reflect.DeepEqual(st.paramColumnTypes, wantSlots) {
		t.Fatalf("3-level nested paramColumnTypes = %v, want %v", st.paramColumnTypes, wantSlots)
	}
}

func TestScalarSubqueryCanonicalizationSelectAndComparisonTwoLevels(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "scalar_subq_canon.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE ev (id TEXT PRIMARY KEY, val INTEGER NOT NULL, ts TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO ev (id, val, ts) VALUES
			('e1', 10, '2024-06-01 10:00:00+00'),
			('e2', 20, '2024-06-02 10:00:00+00'),
			('e3', 30, '2024-06-03 10:00:00+00')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	// 1. Two-level nested scalar subquery in SELECT list with BOTH non-canonical literal
	//    and positional '?' parameter (offset +02:00 requires UTC shift to match canonical storage).
	qSelect := `
		SELECT id,
		       (SELECT COUNT(*) FROM ev e1
		        WHERE e1.ts = '2024-06-02 12:00:00+02:00'
		          AND e1.val > (SELECT MIN(e2.val) FROM ev e2 WHERE e2.ts = ?))
		FROM ev
		WHERE id = 'e1'
	`
	pSel, err := sess.Prepare(ctx, qSelect)
	if err != nil {
		t.Fatalf("prepare 2-level SELECT scalar subquery: %v", err)
	}
	defer pSel.Close()
	if !reflect.DeepEqual(pSel.statement.paramColumnTypes, []sqlast.SQLType{sqlast.SQLTypeTimestampTZ}) {
		t.Fatalf("SELECT 2-level scalar subquery slots = %v, want [WithTZ]", pSel.statement.paramColumnTypes)
	}
	cSel, err := pSel.Query(ctx, []any{"2024-06-01 12:00:00+02:00"})
	if err != nil {
		t.Fatalf("query 2-level SELECT scalar subquery: %v", err)
	}
	if !cSel.Next() {
		_ = cSel.Close()
		t.Fatalf("expected 1 row from 2-level SELECT scalar subquery")
	}
	gotID, _ := cSel.Cell(0).Text()
	gotCnt, _ := cSel.Cell(1).Int64()
	_ = cSel.Close()
	if gotID != "e1" || gotCnt != 1 {
		t.Fatalf("2-level SELECT scalar subquery got (%q, %d), want (e1, 1)", gotID, gotCnt)
	}

	// 2. Two-level nested scalar subquery as comparison RHS in WHERE, with BOTH
	//    a non-canonical literal and a '?' parameter.
	qWhere := `
		SELECT id FROM ev
		WHERE val > (
			SELECT MAX(e1.val) FROM ev e1
			WHERE e1.ts = '2024-06-02 12:00:00+02:00'
			  AND e1.val > (SELECT MIN(e2.val) FROM ev e2 WHERE e2.ts = ?)
		)
	`
	pWhere, err := sess.Prepare(ctx, qWhere)
	if err != nil {
		t.Fatalf("prepare 2-level WHERE RHS scalar subquery: %v", err)
	}
	defer pWhere.Close()
	if !reflect.DeepEqual(pWhere.statement.paramColumnTypes, []sqlast.SQLType{sqlast.SQLTypeTimestampTZ}) {
		t.Fatalf("WHERE RHS 2-level scalar subquery slots = %v, want [WithTZ]", pWhere.statement.paramColumnTypes)
	}
	cWhere, err := pWhere.Query(ctx, []any{"2024-06-01 12:00:00+02:00"})
	if err != nil {
		t.Fatalf("query 2-level WHERE RHS scalar subquery: %v", err)
	}
	if !cWhere.Next() {
		_ = cWhere.Close()
		t.Fatalf("expected 1 row from 2-level WHERE RHS scalar subquery")
	}
	gotWhereID, _ := cWhere.Cell(0).Text()
	_ = cWhere.Close()
	if gotWhereID != "e3" {
		t.Fatalf("2-level WHERE RHS scalar subquery got %q, want e3", gotWhereID)
	}
}

func TestTimestampCanonicalizerThreeThousandOrTermsAndCancel(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "or3000_ts.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE big_or (id TEXT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO big_or (id, ts) VALUES ('hit', '2024-06-01 10:00:00+00')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	// 1. 3,000-term OR chain whose LAST term compares ts against a non-canonical
	//    offset-bearing literal MUST canonicalize and match (never silently miss).
	var sb strings.Builder
	sb.WriteString(`SELECT id FROM big_or WHERE `)
	for i := 0; i < 2999; i++ {
		if i > 0 {
			sb.WriteString(` OR `)
		}
		sb.WriteString(`id = 'miss_`)
		sb.WriteString(strconv.Itoa(i))
		sb.WriteByte('\'')
	}
	sb.WriteString(` OR ts = '2024-06-01 12:00:00+02:00'`)
	pOrLit, err := sess.Prepare(ctx, sb.String())
	if err != nil {
		t.Fatalf("prepare 3000-term OR literal: %v", err)
	}
	cOrLit, err := pOrLit.Query(ctx, nil)
	if err != nil {
		_ = pOrLit.Close()
		t.Fatalf("query 3000-term OR literal: %v", err)
	}
	if !cOrLit.Next() {
		_ = cOrLit.Close()
		_ = pOrLit.Close()
		t.Fatalf("3000-term OR literal silently missed matching row")
	}
	gotLit, _ := cOrLit.Cell(0).Text()
	_ = cOrLit.Close()
	_ = pOrLit.Close()
	if gotLit != "hit" {
		t.Fatalf("3000-term OR literal got %q, want hit", gotLit)
	}

	// 2. Same 3,000-term OR chain with parameterized last term ($1).
	var sbParam strings.Builder
	sbParam.WriteString(`SELECT id FROM big_or WHERE `)
	for i := 0; i < 2999; i++ {
		if i > 0 {
			sbParam.WriteString(` OR `)
		}
		sbParam.WriteString(`id = 'miss_`)
		sbParam.WriteString(strconv.Itoa(i))
		sbParam.WriteByte('\'')
	}
	sbParam.WriteString(` OR ts = $1`)
	pOrParam, err := sess.Prepare(ctx, sbParam.String())
	if err != nil {
		t.Fatalf("prepare 3000-term OR param: %v", err)
	}
	cOrParam, err := pOrParam.Query(ctx, []any{"2024-06-01 12:00:00+02:00"})
	if err != nil {
		_ = pOrParam.Close()
		t.Fatalf("query 3000-term OR param: %v", err)
	}
	if !cOrParam.Next() {
		_ = cOrParam.Close()
		_ = pOrParam.Close()
		t.Fatalf("3000-term OR param silently missed matching row")
	}
	gotParam, _ := cOrParam.Cell(0).Text()
	_ = cOrParam.Close()
	_ = pOrParam.Close()
	if gotParam != "hit" {
		t.Fatalf("3000-term OR param got %q, want hit", gotParam)
	}

	// 3. Canceled context in bindStatementColumnTypes and
	//    resolveStatementTimestampCols MUST propagate context.Canceled (never fail open).
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	stValid, err := sess.conn.prepareContext(ctx, `SELECT ts FROM big_or WHERE ts = $1`)
	if err != nil {
		t.Fatalf("prepare valid: %v", err)
	}
	defer stValid.Close()
	if err := sess.conn.bindStatementColumnTypes(canceledCtx, stValid.tree, stValid, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("bindStatementColumnTypes(canceled) = %v, want context.Canceled", err)
	}
	if _, err := sess.conn.resolveStatementTimestampCols(canceledCtx, stValid.query, stValid.tree.Select); !errors.Is(err, context.Canceled) {
		t.Fatalf("resolveStatementTimestampCols(canceled) = %v, want context.Canceled", err)
	}

	// 4. 2100 distinct derived tables each resolve their column's type.
	leaf := &sqlast.SelectStmt{
		From: []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: "big_or", Alias: "big_or"}},
		Columns: []sqlast.ResultColumn{
			{Path: &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "ts"}}}},
		},
	}
	kids := make([]*sqlast.Expr, 2100)
	for i := range kids {
		derived := &sqlast.SelectStmt{
			From: []sqlast.TableRef{{Kind: sqlast.RelationDerived, Query: leaf, Alias: "d"}},
			Columns: []sqlast.ResultColumn{
				{Path: &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "ts"}}}},
			},
		}
		outer := &sqlast.SelectStmt{
			From: []sqlast.TableRef{{Kind: sqlast.RelationDerived, Query: derived, Alias: "o"}},
			Where: &sqlast.Expr{
				Kind:  sqlast.ExprCompare,
				Op:    sqlast.OpEq,
				Path:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "ts"}}},
				Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "2024-06-01 12:00:00+02:00"},
			},
		}
		kids[i] = &sqlast.Expr{Kind: sqlast.ExprExists, Subquery: outer}
	}
	manyDerived := &sqlast.Statement{
		Kind: sqlast.KindSelect,
		Select: &sqlast.SelectStmt{
			From:  []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: "big_or", Alias: "big_or"}},
			Where: &sqlast.Expr{Kind: sqlast.ExprOr, Kids: kids},
		},
	}
	if err := sess.conn.bindStatementColumnTypes(ctx, manyDerived, &stmt{}, nil); err != nil {
		t.Fatalf("bindStatementColumnTypes over 2100 derived tables = %v", err)
	}
	for i, kid := range kids {
		if got := kid.Subquery.Where.Value.Text; got != "2024-06-01T10:00:00.000000Z" {
			t.Fatalf("derived table %d literal = %q, want the stored UTC spelling", i, got)
		}
	}
}

func TestRepeatedDollarParamArityAcrossAllEntryPoints(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "repeated_arity.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE pairs (id TEXT PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL, note TEXT NOT NULL)`,
		`INSERT INTO pairs (id, a, b, note) VALUES ('p1', 'alpha', 'beta', 'init'), ('p2', 'gamma', 'alpha', 'init')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	const selSQL = `SELECT id FROM pairs WHERE a = $1 OR b = $1 ORDER BY id`
	// 1. Prepared.Query (driver.Session runtime entry point).
	prepSel, err := sess.Prepare(ctx, selSQL)
	if err != nil {
		t.Fatalf("Session.Prepare: %v", err)
	}
	defer prepSel.Close()
	if prepSel.NumParams() != 1 {
		t.Fatalf("Prepared.NumParams() = %d, want 1", prepSel.NumParams())
	}
	if _, err := prepSel.Query(ctx, nil); err == nil {
		t.Fatalf("Prepared.Query accepted 0 args for repeated $1")
	}
	if _, err := prepSel.Query(ctx, []any{"alpha", "extra"}); err == nil {
		t.Fatalf("Prepared.Query accepted 2 args for repeated $1")
	}
	cur, err := prepSel.Query(ctx, []any{"alpha"})
	if err != nil {
		t.Fatalf("Prepared.Query repeated $1: %v", err)
	}
	var gotRuntime []string
	for cur.Next() {
		id, _ := cur.Cell(0).Text()
		gotRuntime = append(gotRuntime, id)
	}
	_ = cur.Close()
	if !reflect.DeepEqual(gotRuntime, []string{"p1", "p2"}) {
		t.Fatalf("Prepared.Query repeated $1 = %v, want [p1 p2]", gotRuntime)
	}

	// 2. Direct stmt.Query (legacy database/sql/driver.Stmt) and stmt.QueryContext.
	rawStmt, err := sess.conn.prepareContext(ctx, selSQL)
	if err != nil {
		t.Fatalf("prepareContext: %v", err)
	}
	defer rawStmt.Close()
	if rawStmt.NumInput() != 1 {
		t.Fatalf("stmt.NumInput() = %d, want 1", rawStmt.NumInput())
	}
	if _, err := rawStmt.Query(nil); err == nil {
		t.Fatalf("stmt.Query accepted 0 args")
	}
	if _, err := rawStmt.Query([]sqldriver.Value{"alpha", "extra"}); err == nil {
		t.Fatalf("stmt.Query accepted 2 args")
	}
	rPos, err := rawStmt.Query([]sqldriver.Value{"alpha"})
	if err != nil {
		t.Fatalf("stmt.Query repeated $1: %v", err)
	}
	var gotPos []string
	dest := make([]sqldriver.Value, 1)
	for rPos.Next(dest) == nil {
		gotPos = append(gotPos, fmt.Sprintf("%s", dest[0]))
	}
	_ = rPos.Close()
	if !reflect.DeepEqual(gotPos, []string{"p1", "p2"}) {
		t.Fatalf("stmt.Query repeated $1 = %v, want [p1 p2]", gotPos)
	}

	if _, err := rawStmt.QueryContext(ctx, nil); err == nil {
		t.Fatalf("stmt.QueryContext accepted 0 args")
	}
	if _, err := rawStmt.QueryContext(ctx, []sqldriver.NamedValue{{Ordinal: 1, Value: "alpha"}, {Ordinal: 2, Value: "extra"}}); err == nil {
		t.Fatalf("stmt.QueryContext accepted 2 args")
	}
	rNamed, err := rawStmt.QueryContext(ctx, []sqldriver.NamedValue{{Ordinal: 1, Value: "alpha"}})
	if err != nil {
		t.Fatalf("stmt.QueryContext repeated $1: %v", err)
	}
	var gotNamed []string
	for rNamed.Next(dest) == nil {
		gotNamed = append(gotNamed, fmt.Sprintf("%s", dest[0]))
	}
	_ = rNamed.Close()
	if !reflect.DeepEqual(gotNamed, []string{"p1", "p2"}) {
		t.Fatalf("stmt.QueryContext repeated $1 = %v, want [p1 p2]", gotNamed)
	}

	// 3. Exec / ExecContext / Prepared.Exec with repeated $1 (tests preflightExec).
	const updSQL = `UPDATE pairs SET note = $1 WHERE a = $1 OR b = $1`
	updStmt, err := sess.conn.prepareContext(ctx, updSQL)
	if err != nil {
		t.Fatalf("prepareContext UPDATE: %v", err)
	}
	defer updStmt.Close()
	if _, err := updStmt.Exec(nil); err == nil {
		t.Fatalf("stmt.Exec accepted 0 args for repeated $1")
	}
	if _, err := updStmt.Exec([]sqldriver.Value{"alpha", "extra"}); err == nil {
		t.Fatalf("stmt.Exec accepted 2 args for repeated $1")
	}
	if _, err := updStmt.Exec([]sqldriver.Value{"alpha"}); err != nil {
		t.Fatalf("stmt.Exec repeated $1: %v", err)
	}
	if _, err := updStmt.ExecContext(ctx, []sqldriver.NamedValue{{Ordinal: 1, Value: "alpha"}, {Ordinal: 2, Value: "extra"}}); err == nil {
		t.Fatalf("stmt.ExecContext accepted 2 args for repeated $1")
	}
	if _, err := updStmt.ExecContext(ctx, []sqldriver.NamedValue{{Ordinal: 1, Value: "alpha"}}); err != nil {
		t.Fatalf("stmt.ExecContext repeated $1: %v", err)
	}
	prepUpd, err := sess.Prepare(ctx, updSQL)
	if err != nil {
		t.Fatalf("Session.Prepare UPDATE: %v", err)
	}
	defer prepUpd.Close()
	if _, err := prepUpd.Exec(ctx, []any{"alpha", "extra"}); err == nil {
		t.Fatalf("Prepared.Exec accepted 2 args for repeated $1")
	}
	if _, err := prepUpd.Exec(ctx, []any{"alpha"}); err != nil {
		t.Fatalf("Prepared.Exec repeated $1: %v", err)
	}
}

func TestTimestampCanonicalizerDeepCTEAndLongArithmetic(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "deep_cte_arith.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	for _, ddl := range []string{
		`CREATE TABLE items (id TEXT PRIMARY KEY, col TEXT NOT NULL, n INT NOT NULL, ts TIMESTAMPTZ NOT NULL)`,
		`INSERT INTO items (id, col, n, ts) VALUES ('k1', 'x', 1, '2024-06-01T10:00:00Z'), ('k2', 'y', 2, '2024-06-02T10:00:00Z')`,
	} {
		p, err := sess.Prepare(ctx, ddl)
		if err != nil {
			t.Fatalf("prepare %q: %v", ddl, err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			_ = p.Close()
			t.Fatalf("exec %q: %v", ddl, err)
		}
		_ = p.Close()
	}

	// 1. 30-level CTE chain passing an explicitly listed column + timestamp column through.
	var sbCTE strings.Builder
	sbCTE.WriteString(`WITH c0 AS (SELECT id, col, ts FROM items)`)
	for i := 1; i < 30; i++ {
		sbCTE.WriteString(`, c`)
		sbCTE.WriteString(strconv.Itoa(i))
		sbCTE.WriteString(` AS (SELECT id, col, ts FROM c`)
		sbCTE.WriteString(strconv.Itoa(i - 1))
		sbCTE.WriteByte(')')
	}
	sbCTE.WriteString(` SELECT id FROM c29 WHERE col = 'x' AND ts = '2024-06-01 12:00:00+02:00'`)
	pCTE, err := sess.Prepare(ctx, sbCTE.String())
	if err != nil {
		t.Fatalf("prepare 30-level CTE chain: %v", err)
	}
	cCTE, err := pCTE.Query(ctx, nil)
	if err != nil {
		_ = pCTE.Close()
		t.Fatalf("query 30-level CTE chain: %v", err)
	}
	if !cCTE.Next() {
		_ = cCTE.Close()
		_ = pCTE.Close()
		t.Fatalf("30-level CTE chain returned 0 rows, want k1")
	}
	gotID, _ := cCTE.Cell(0).Text()
	_ = cCTE.Close()
	_ = pCTE.Close()
	if gotID != "k1" {
		t.Fatalf("30-level CTE chain got %q, want k1", gotID)
	}

	// 2. 100-term arithmetic comparison (n + n + ... + n > 0) must prepare cleanly.
	var sbArith strings.Builder
	sbArith.WriteString(`SELECT id FROM items WHERE `)
	for i := 0; i < 100; i++ {
		if i > 0 {
			sbArith.WriteString(` + `)
		}
		sbArith.WriteString(`n`)
	}
	sbArith.WriteString(` > 0 ORDER BY id`)
	pArith, err := sess.Prepare(ctx, sbArith.String())
	if err != nil {
		t.Fatalf("prepare 100-term arithmetic comparison: %v", err)
	}
	cArith, err := pArith.Query(ctx, nil)
	if err != nil {
		_ = pArith.Close()
		t.Fatalf("query 100-term arithmetic comparison: %v", err)
	}
	var ids []string
	for cArith.Next() {
		v, _ := cArith.Cell(0).Text()
		ids = append(ids, v)
	}
	_ = cArith.Close()
	_ = pArith.Close()
	if len(ids) != 2 || ids[0] != "k1" || ids[1] != "k2" {
		t.Fatalf("100-term arithmetic got %v, want [k1 k2]", ids)
	}

	// 3. 2-row RETURNING timestamp mutation CTE (UNION ALL materialization) scans as time.Time.
	sqlDB, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "mut_cte_2row.vdb"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer sqlDB.Close()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ev (id TEXT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create ev: %v", err)
	}
	rows, err := sqlDB.QueryContext(ctx, `
		WITH ins AS (
			INSERT INTO ev (id, ts)
			VALUES ('e1', '2024-06-01 12:00:00+02:00'), ('e2', '2024-06-02 12:00:00+02:00')
			RETURNING id, ts
		)
		SELECT id, ts FROM ins ORDER BY id
	`)
	if err != nil {
		t.Fatalf("2-row mutation CTE query: %v", err)
	}
	defer rows.Close()
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatalf("ColumnTypes: %v", err)
	}
	if len(colTypes) != 2 || colTypes[1].DatabaseTypeName() != "TIMESTAMPTZ" {
		t.Fatalf("2-row mutation CTE colTypes[1] = %q, want TIMESTAMPTZ", colTypes[1].DatabaseTypeName())
	}
	rowCount := 0
	for rows.Next() {
		var id string
		var ts any
		if err := rows.Scan(&id, &ts); err != nil {
			t.Fatalf("scan 2-row mutation CTE row %d: %v", rowCount, err)
		}
		if _, ok := ts.(time.Time); !ok {
			t.Fatalf("2-row mutation CTE row %d ts type = %T (%v), want time.Time", rowCount, ts, ts)
		}
		rowCount++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if rowCount != 2 {
		t.Fatalf("2-row mutation CTE returned %d rows, want 2", rowCount)
	}
}

func TestRuntimeTimestampBindZeroAlloc(t *testing.T) {
	ts := time.Date(2026, 12, 31, 23, 58, 59, 123456789, time.FixedZone("west", -3600))
	nullable := sql.NullTime{Time: ts.Add(time.Second), Valid: true}
	in := []any{&ts, nullable, ts, (*time.Time)(nil), &nullable, sql.NullTime{}}
	order := []int{2, 1, 3, 5, 1, 4, 6}
	want := []string{
		"2027-01-01T00:59:00.123456Z", "2027-01-01T00:58:59.123456Z",
		"2027-01-01T00:58:59.123456Z", "2027-01-01T00:59:00.123456Z",
		"2027-01-01T00:58:59.123456Z", "", "",
	}
	types := []sqlast.SQLType{sqlast.SQLTypeTimestamp, sqlast.SQLTypeTimestampTZ}
	var c conn
	run := func() {
		args, err := c.runtimeValuesOrdered(nil, order, len(in), in)
		if err != nil {
			t.Fatal(err)
		}
		if err := CoerceParameters(args, types, time.Time{}); err != nil {
			t.Fatal(err)
		}
		for i, arg := range args {
			if arg == nil && want[i] == "" {
				continue
			}
			if raw, ok := arg.([]byte); ok && string(raw) == want[i] && len(raw) == cap(raw) {
				continue
			}
			t.Fatalf("bound value %d = %v, want %s", i, arg, want[i])
		}
		clear(args)
	}
	run()
	assertZeroAllocs(t, "ordered timestamp bind", 100, run)
	ts = ts.Add(time.Minute)
	want[1], want[4] = "2027-01-01T00:59:59.123456Z", "2027-01-01T00:59:59.123456Z"
	run()
	if _, err := c.runtimeValuesOrdered(nil, []int{1, 0}, len(in), in); err == nil {
		t.Fatal("invalid slot accepted")
	}
	for i, v := range c.args {
		if v != nil {
			t.Fatalf("slot %d survived failed bind", i)
		}
	}
	run()
}

func TestRuntimeTimestampBindLifetime(t *testing.T) {
	db, session := openRuntimeSession(t)
	defer db.Close()
	defer session.Close()
	ctx := context.Background()
	if _, err := session.Exec(ctx, "CREATE TABLE events (id BIGINT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	write := runtimePrepare(t, session, "INSERT INTO events (id, ts) VALUES ($1, $2)")
	start := time.Date(2026, 12, 31, 23, 58, 59, 123456789, time.UTC)
	for i := range 3 {
		ts := start.Add(time.Minute * time.Duration(i))
		if _, err := write.Exec(ctx, []any{int64(i), &ts}); err != nil {
			t.Fatal(err)
		}
	}
	read := runtimePrepare(t, session, "SELECT ts FROM events WHERE ts >= $1 ORDER BY id")
	var cur Cursor
	for i := range 3 {
		ts := start.Add(time.Minute * time.Duration(i))
		if err := read.QueryInto(ctx, []any{&ts}, &cur); err != nil {
			t.Fatal(err)
		}
		for j := i; j < 3; j++ {
			if !cur.Next() {
				t.Fatalf("missing row %d", j)
			}
			got, ok := cur.Cell(0).TextBytes()
			want := sqlast.FormatCanonicalTimestamptzUTC(start.Add(time.Minute * time.Duration(j)))
			if !ok || string(got) != want {
				t.Fatalf("row %d: got %q, want %q", j, got, want)
			}
		}
		if cur.Next() {
			t.Fatal("extra row")
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
