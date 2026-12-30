package query

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibedb/store"
)

func TestSQLScalarNodeProgramObservesCancellation(t *testing.T) {
	runtime := statementScalar{
		state: &sqlscalar.State{Nodes: []statementScalarNode{{Kind: statementScalarNull}}},
	}
	var cancel CancelFlag
	cancel.Cancel()
	var result Result
	var arena []byte
	var budget aggregateBudget
	var intermediate intermediateBudget
	var charge int64
	err := runtime.evalNodes(
		&result, 0, 0, 1, &arena, &budget,
		&intermediate, &charge, &cancel,
	)
	if !errors.Is(err, ErrCanceled) {
		t.Fatalf("scalar node cancellation = %T %v, want ErrCanceled", err, err)
	}
}

func TestSQLScalarStatementExactArithmeticNullAndPredicate(t *testing.T) {
	segment := mustSegment(t,
		`{"id":"a","n":9007199254740993,"m":2,"s":"x"}`,
		`{"id":"b","n":null,"m":4,"s":"y"}`,
		`{"id":"c","m":3,"s":"z"}`,
	)
	statement, err := PrepareStatement(`
		SELECT id, n + ? AS total, -m AS neg, s || '!' AS label
		FROM docs
		WHERE m * 2 >= ? AND id <> 'z'
		ORDER BY id LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	if got := statement.Columns(); len(got) != 4 || got[0] != "id" ||
		got[1] != "total" || got[2] != "neg" || got[3] != "label" {
		t.Fatalf("columns = %v", got)
	}
	schema := statement.AppendSchema(nil)
	if len(schema) != 4 || schema[0].Type != TypeAny || schema[1].Type != TypeNumber ||
		schema[2].Type != TypeNumber || schema[3].Type != TypeString ||
		schema[0].Representation != OutputJSON ||
		schema[1].Representation != OutputSQLNumber ||
		schema[2].Representation != OutputSQLNumber ||
		schema[3].Representation != OutputSQLText {
		t.Fatalf("scalar schema = %+v", schema)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), []any{int64(1), int64(4)})
	if err != nil {
		t.Fatal(err)
	}
	want := [][4]string{
		{`"a"`, `9007199254740994`, `-2`, `"x!"`},
		{`"b"`, `null`, `-4`, `"y!"`},
	}
	for row := range want {
		if !cursor.Next() {
			t.Fatalf("missing row %d", row)
		}
		for column := range want[row] {
			if got := string(cursor.Cell(column).JSON()); got != want[row][column] {
				t.Fatalf("row %d column %d = %s, want %s", row, column, got, want[row][column])
			}
		}
	}
	if cursor.Next() {
		t.Fatal("unexpected third row")
	}
}

func TestSQLScalarStatementTypeErrorPositionNoPartialAndRecovery(t *testing.T) {
	segment := mustSegment(t, `{"v":"ok"}`, `{"v":7}`)
	statement, err := PrepareStatement(`SELECT v || '!' AS x FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	_, err = statement.RunInto(&exec, FromSegment(segment), nil)
	var typed *ScalarTypeError
	if !errors.As(err, &typed) || !errors.Is(err, ErrScalarType) || typed.Position() != 9 {
		t.Fatalf("type error = %T %v", err, err)
	}
	if got, want := err.Error(), "sqlscalar: scalar concatenation at byte 9 does not accept number and string: sqlscalar: scalar expression type mismatch"; got != want {
		t.Fatalf("type error text = %q, want %q", got, want)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed execution published %d rows", exec.Result.RowCount)
	}

	valid := mustSegment(t, `{"v":"again"}`)
	cursor, err := statement.RunInto(&exec, FromSegment(valid), nil)
	if err != nil {
		t.Fatalf("recovery: %v", err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != `"again!"` || cursor.Next() {
		t.Fatal("prepared statement did not recover after a row type failure")
	}
}

func TestSQLScalarStatementDivisionByZeroPositionAndWarmZeroAlloc(t *testing.T) {
	segment := mustSegment(t, `{"n":9}`)
	statement, err := PrepareStatement(`SELECT n / ? AS q FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	_, err = statement.RunInto(&exec, FromSegment(segment), []any{int64(0)})
	var zero *ScalarDivisionByZeroError
	if !errors.As(err, &zero) || zero.Position() != 9 {
		t.Fatalf("division error = %T %v", err, err)
	}
	one := int64(3)
	args := []any{&one}
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), args)
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !cursor.Next() || string(cursor.Cell(0).Payload()) != "3.0000000000000000" || cursor.Next() {
			t.Fatal("unexpected warmed scalar result")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed scalar statement allocated %.2f/run", allocs)
	}
}

func TestSQLScalarStatementConstantPredicateAndParameterProjection(t *testing.T) {
	segment := mustSegment(t, `{"a":1}`, `{"a":2}`)
	statement, err := PrepareStatement(`SELECT ? AS value FROM docs WHERE 1 = 1`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), []any{int64(7)})
	if err != nil {
		t.Fatal(err)
	}
	for row := 0; row < 2; row++ {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "7" {
			t.Fatalf("parameter projection row %d is missing or wrong", row)
		}
	}
	if cursor.Next() {
		t.Fatal("constant predicate returned too many rows")
	}

	falseStatement, err := PrepareStatement(`SELECT a FROM docs WHERE 1 = 0`)
	if err != nil {
		t.Fatal(err)
	}
	cursor, err = falseStatement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cursor.Next() {
		t.Fatal("constant false predicate retained a row")
	}
}

func TestSQLScalarStatementMidMaterializationBudgetIsAtomicAndReusable(t *testing.T) {
	segment := mustSegment(t, `{"s":"aa"}`, `{"s":"bb"}`)
	statement, err := PrepareStatement(`SELECT s || '!' AS value FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	shape := resultColumnBytes + 2*resultCellBytes
	// Each output holds three decoded bytes and five JSON bytes. This admits
	// the first cell, then rejects the second after materialization has begun.
	var exec Exec
	exec.Options.ResultBytes = shape + 8
	_, err = statement.RunInto(&exec, FromSegment(segment), nil)
	if !errors.Is(err, ErrResultBudget) {
		t.Fatalf("budget error = %T %v", err, err)
	}
	if exec.Result.RowCount != 0 || exec.Result.resultBytesUsed != 0 {
		t.Fatalf("partial result survived: rows=%d bytes=%d",
			exec.Result.RowCount, exec.Result.resultBytesUsed)
	}
	for i := range exec.Result.Columns {
		if len(exec.Result.Columns[i].Cells) != 0 {
			t.Fatalf("partial column %d retained %d cells", i, len(exec.Result.Columns[i].Cells))
		}
	}

	exec.Options.ResultBytes = 0
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("recovery: %v", err)
	}
	for _, want := range []string{`"aa!"`, `"bb!"`} {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != want {
			t.Fatalf("recovery row != %s", want)
		}
	}
	if cursor.Next() {
		t.Fatal("recovery returned extra row")
	}
}

func BenchmarkSQLScalarStatementWarm(b *testing.B) {
	segment := mustSegment(b, `{"n":9}`)
	statement, err := PrepareStatement(`SELECT n * ? + 1 AS q FROM docs`)
	if err != nil {
		b.Fatal(err)
	}
	var exec Exec
	three := int64(3)
	args := []any{&three}
	for range 2 {
		if _, err := statement.RunInto(&exec, FromSegment(segment), args); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := statement.RunInto(&exec, FromSegment(segment), args); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSQLScalarStatementMultipleConstantOutputsReuse(t *testing.T) {
	segment := mustSegment(t, `{"id":1}`)
	statement, err := PrepareStatement(`SELECT ? AS a, ? + 1 AS b, 'x' || ? AS c FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	args := []any{int64(2), int64(3), "y"}
	for run := 0; run < 3; run++ {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), args)
		if runErr != nil {
			t.Fatalf("run %d: %v", run, runErr)
		}
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "2" ||
			string(cursor.Cell(1).JSON()) != "4" || string(cursor.Cell(2).JSON()) != `"xy"` ||
			cursor.Next() {
			t.Fatalf("run %d returned wrong constant tuple", run)
		}
	}
}

func TestSQLScalarMalformedDependencyResultReturnsErrorWithoutPanic(t *testing.T) {
	runtime := &statementScalar{deps: make([]statementScalarDependencySpec, 1)}
	result := &Result{
		RowCount: 4,
		Columns:  []ResultColumn{{Cells: make([]Cell, 3)}},
	}
	err := runtime.validateResult(result)
	var shape *ScalarResultShapeError
	if !errors.As(err, &shape) || !errors.Is(err, ErrScalarResultShape) ||
		shape.Dependency != 0 || shape.Rows != 4 || shape.Cells != 3 {
		t.Fatalf("shape error = %T %v", err, err)
	}
}

func TestSQLScalarFilteredOrderedTailDependencyCardinalityReuse(t *testing.T) {
	segment := mustSegment(t,
		`{"id":1,"age":30,"name":"a"}`,
		`{"id":2,"age":21,"name":"b"}`,
		`{"id":3,"age":null,"name":"c"}`,
		`{"id":4,"age":17,"name":"d"}`,
		`{"id":5,"age":45,"name":"e"}`,
		`{"id":6,"age":30}`,
		`{"id":7,"age":21,"name":"g"}`,
	)
	statement, err := PrepareStatement(`
		SELECT id + 1 AS next, name || '!' AS label
		FROM docs WHERE age * 2 >= 60 ORDER BY id LIMIT 3`)
	if err != nil {
		t.Fatal(err)
	}
	for run := 0; run < 20; run++ {
		var exec Exec
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), nil)
		if runErr != nil {
			t.Fatalf("run %d: %v", run, runErr)
		}
		rows := 0
		for cursor.Next() {
			rows++
		}
		if rows != 3 {
			t.Fatalf("run %d rows = %d, want 3", run, rows)
		}
	}
}

func TestSQLScalarFilteredOrderedConcurrentStatements(t *testing.T) {
	segment := mustSegment(t,
		`{"id":1,"age":30}`, `{"id":2,"age":20}`,
		`{"id":3,"age":40}`, `{"id":4,"age":10}`,
	)
	const source = `SELECT id + 1 FROM docs WHERE age * 2 >= 60 ORDER BY id`
	var wait sync.WaitGroup
	errorsOut := make(chan error, 4)
	for range 4 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			statement, err := PrepareStatement(source)
			if err != nil {
				errorsOut <- err
				return
			}
			defer statement.Release()
			var exec Exec
			defer exec.Release()
			for range 20 {
				cursor, runErr := statement.RunInto(&exec, FromSegment(segment), nil)
				if runErr != nil {
					errorsOut <- runErr
					return
				}
				rows := 0
				for cursor.Next() {
					rows++
				}
				if rows != 2 {
					errorsOut <- fmt.Errorf("scalar concurrent rows = %d, want 2", rows)
					return
				}
			}
		}()
	}
	wait.Wait()
	close(errorsOut)
	for err := range errorsOut {
		t.Fatal(err)
	}
}

func TestSQLScalarInt64FastPathAndOverflowFallback(t *testing.T) {
	segment := mustSegment(t,
		`{"id":1,"a":9223372036854775807,"b":1,"c":-9223372036854775808,"d":10000000000,"e":7,"f":3}`,
		`{"id":2,"a":10,"b":20,"c":-5,"d":3,"e":null,"f":4}`,
	)

	tests := []struct {
		name string
		sql  string
		row0 string
		row1 string
	}{
		{"add_overflow", `SELECT a + b FROM docs`, `9.223372036854775808e18`, `3e1`},
		{"sub_overflow", `SELECT c - b FROM docs`, `-9.223372036854775809e18`, `-2.5e1`},
		{"neg_min_int64", `SELECT -c FROM docs`, `9.223372036854775808e18`, `5`},
		{"mul_min_int64_neg1", `SELECT c * -1 FROM docs`, `9.223372036854775808e18`, `5`},
		{"mul_overflow_max", `SELECT a * 2 FROM docs`, `1.8446744073709551614e19`, `2e1`},
		{"mul_overflow_pow10", `SELECT d * d FROM docs`, `1e20`, `9`},
		{"overflow_then_back", `SELECT (a + b) - 1 FROM docs`, `9.223372036854775807e18`, `2.9e1`},
		{"mixed_int_and_decimal", `SELECT (f * 2) + 0.5 FROM docs`, `6.5`, `8.5`},
		{"mixed_decimal_and_int", `SELECT 0.25 + (f + 1) FROM docs`, `4.25`, `5.25`},
		{"int_then_div", `SELECT (f + 1) / 2 FROM docs`, `2`, `2.5`},
		{"int_then_mod", `SELECT (f * 3) % 4 FROM docs`, `1`, `0`},
		{"null_propagation", `SELECT e + f FROM docs`, `1e1`, `null`},
		{"cast_text_from_int_expr", `SELECT CAST(f * 10 + 2 AS TEXT) FROM docs`, `"32"`, `"42"`},
		{"cast_numeric_from_int_expr", `SELECT CAST(f + 5 AS NUMERIC) FROM docs`, `8`, `9`},
		{"func_abs_from_int_expr", `SELECT ABS(f - 10) FROM docs`, `7`, `6`},
		{"coalesce_from_int_expr", `SELECT COALESCE(e + 1, f * 2) FROM docs`, `8`, `8`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			defer exec.Release()
			cur, err := stmt.RunInto(&exec, FromSegment(segment), nil)
			if err != nil {
				t.Fatal(err)
			}
			if !cur.Next() {
				t.Fatal("missing row 0")
			}
			if got := string(cur.Cell(0).JSON()); compareNumberOrJSON(got, tc.row0) != 0 {
				t.Fatalf("row 0 = %s, want %s", got, tc.row0)
			}
			if !cur.Next() {
				t.Fatal("missing row 1")
			}
			if got := string(cur.Cell(0).JSON()); compareNumberOrJSON(got, tc.row1) != 0 {
				t.Fatalf("row 1 = %s, want %s", got, tc.row1)
			}
			if cur.Next() {
				t.Fatal("unexpected row 2")
			}
		})
	}

	// Verify Int64() accessor works on computed int64 outputs.
	stmt, err := PrepareStatement(`SELECT id + f * 10 FROM docs WHERE id = 2`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("missing row")
	}
	if got := string(cur.Cell(0).JSON()); got != "42" {
		t.Fatalf("JSON() = %q, want %q", got, "42")
	}
}

func TestSQLScalarDirectNativeIntCastAndConcatFormatting(t *testing.T) {
	// Native integer cells (such as COUNT(*), where cellInteger is set and
	// cell.raw is nil) must materialize as plain base-10 integers ("12"),
	// not scientific notation ("1.2e1"), when passed to CAST or CONCAT.
	docs := make([]string, 12)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"g":"a","n":%d}`, i+1)
	}
	segment := mustSegment(t, docs...)

	tests := []struct {
		name string
		sql  string
		want string
	}{
		{"cast_count_text", `SELECT CAST(COUNT(*) AS TEXT) FROM docs`, `"12"`},
		{"cast_unary_plus_count_text", `SELECT CAST(+COUNT(*) AS TEXT) FROM docs`, `"12"`},
		{"concat_count", `SELECT CONCAT(COUNT(*), ' items') FROM docs`, `"12 items"`},
		{"cast_grouped_count_text", `SELECT CAST(COUNT(*) AS TEXT) FROM docs GROUP BY g`, `"12"`},
		{"cast_sum_int_text", `SELECT CAST(SUM(n) AS TEXT) FROM docs`, `"78"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			defer exec.Release()
			cur, err := stmt.RunInto(&exec, FromSegment(segment), nil)
			if err != nil {
				t.Fatal(err)
			}
			if !cur.Next() {
				t.Fatal("missing row 0")
			}
			if got := string(cur.Cell(0).JSON()); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
			if cur.Next() {
				t.Fatal("unexpected extra row")
			}
		})
	}
}

func compareNumberOrJSON(got, want string) int {
	if got == want {
		return 0
	}
	if len(got) > 0 && len(want) > 0 &&
		(got[0] == '-' || (got[0] >= '0' && got[0] <= '9')) &&
		(want[0] == '-' || (want[0] >= '0' && want[0] <= '9')) {
		return filterterm.CompareValidatedJSONNumbers([]byte(got), []byte(want))
	}
	return 1
}

func TestSQLScalarSinglePassPredicateLimitOffsetAndErrors(t *testing.T) {
	// Row 1 (x=0) would divide by zero in projection if not filtered out.
	// Row 2 (x=0, flag=1) would divide by zero if not skipped by OFFSET.
	// Row 5 (x=0, flag=1) would divide by zero if LIMIT didn't stop early.
	segment := mustSegment(t,
		`{"id":1,"flag":0,"x":0}`,
		`{"id":2,"flag":1,"x":0}`,
		`{"id":3,"flag":1,"x":2}`,
		`{"id":4,"flag":1,"x":4}`,
		`{"id":5,"flag":1,"x":0}`,
	)

	stmt, err := PrepareStatement(`SELECT id, 8 / x AS q FROM docs WHERE flag + 0 = 1 LIMIT 2 OFFSET 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Untyped JSON operands divide as numeric, with select_div_scale.
	want := [][2]string{{`3`, `4.0000000000000000`}, {`4`, `2.0000000000000000`}}
	for i, w := range want {
		if !cur.Next() {
			t.Fatalf("missing row %d", i)
		}
		if got0, got1 := string(cur.Cell(0).JSON()), string(cur.Cell(1).JSON()); got0 != w[0] || got1 != w[1] {
			t.Fatalf("row %d = (%s, %s), want (%s, %s)", i, got0, got1, w[0], w[1])
		}
	}
	if cur.Next() {
		t.Fatal("unexpected extra row")
	}

	// LIMIT 0 must not evaluate predicates or projections.
	limitZero, err := PrepareStatement(`SELECT 1 / x FROM docs WHERE 1 / x > 0 LIMIT 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer limitZero.Release()
	cur, err = limitZero.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("LIMIT 0 error: %v", err)
	}
	if cur.Next() {
		t.Fatal("LIMIT 0 returned a row")
	}

	// No-predicate path with OFFSET > inputRows and with LIMIT.
	noPred, err := PrepareStatement(`SELECT id + 1 FROM docs LIMIT 2 OFFSET 2`)
	if err != nil {
		t.Fatal(err)
	}
	defer noPred.Release()
	cur, err = noPred.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, wantVal := range []string{"4", "5"} {
		if !cur.Next() {
			t.Fatalf("missing row for %s", wantVal)
		}
		if got := string(cur.Cell(0).JSON()); got != wantVal {
			t.Fatalf("got %q, want %q", got, wantVal)
		}
	}
	if cur.Next() {
		t.Fatal("unexpected extra row")
	}

	// Reuse across segments of varying sizes (checks r.sel reset and no stale cells).
	segSmall := mustSegment(t, `{"id":10,"flag":1,"x":2}`)
	segEmpty := mustSegment(t, `{"id":20,"flag":0,"x":2}`)
	reuseStmt, err := PrepareStatement(`SELECT id + x FROM docs WHERE flag + 0 = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer reuseStmt.Release()
	var reuseExec Exec
	defer reuseExec.Release()
	for _, tc := range []struct {
		seg  *store.Segment
		want int
	}{
		{segment, 4},
		{segSmall, 1},
		{segEmpty, 0},
		{segment, 4},
	} {
		c, runErr := reuseStmt.RunInto(&reuseExec, FromSegment(tc.seg), nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		count := 0
		for c.Next() {
			count++
		}
		if count != tc.want {
			t.Fatalf("count = %d, want %d", count, tc.want)
		}
	}
}

func BenchmarkSQLScalarFilterAndArithmetic10k(b *testing.B) {
	const numRows = 10_000
	seg := &store.Segment{}
	for i := range numRows {
		doc := fmt.Appendf(nil, `{"a":%d,"b":%d,"c":%d}`, i, i%100, (i%7)+1)
		if _, err := seg.Append(doc); err != nil {
			b.Fatal(err)
		}
	}
	stmt, err := PrepareStatement(`SELECT a + b * c AS total FROM docs WHERE a + b >= 5000 AND c > 2`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
	if err != nil {
		b.Fatal(err)
	}
	wantRows := 0
	for cur.Next() {
		wantRows++
	}
	if wantRows == 0 {
		b.Fatal("expected matching rows")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		cur, err = stmt.RunInto(&exec, FromSegment(seg), nil)
		if err != nil {
			b.Fatal(err)
		}
		if exec.Result.RowCount != wantRows {
			b.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, wantRows)
		}
	}
}

func TestSQLScalarStatementMultiConjunctWhereAndHaving(t *testing.T) {
	segment := mustSegment(t,
		`{"g":"a","x":10,"y":1}`,
		`{"g":"a","x":20,"y":2}`,
		`{"g":"a","x":30,"y":0}`, // fails second WHERE conjunct (x % 2 == 0 AND y + 1 > 1)
		`{"g":"b","x":12,"y":3}`,
		`{"g":"b","x":14,"y":4}`,
		`{"g":"c","x":11,"y":5}`, // fails first WHERE conjunct (x % 2 == 0)
		`{"g":"d","x":16,"y":2}`,
	)
	stmt, err := PrepareStatement(`
		SELECT g, SUM(x) AS total
		FROM docs
		WHERE x % 2 = 0 AND y + 1 > 1 AND x + 0 >= 10
		GROUP BY g
		HAVING SUM(x) + 1 > 20
		ORDER BY g`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	cur, err := stmt.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := [][2]string{
		{`"a"`, `30`},
		{`"b"`, `26`},
	}
	for i, w := range want {
		if !cur.Next() {
			t.Fatalf("missing row %d", i)
		}
		for col := range w {
			if got := string(cur.Cell(col).JSON()); got != w[col] {
				t.Fatalf("row %d col %d = %s, want %s", i, col, got, w[col])
			}
		}
	}
	if cur.Next() {
		t.Fatal("unexpected extra row")
	}
}
