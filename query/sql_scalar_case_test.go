package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestSQLScalarCaseSearchedSimpleNestedExactValuesAndSchema(t *testing.T) {
	segment := mustSegment(t,
		`{"id":"a","active":true,"n":"2"}`,
		`{"id":"b","active":null,"n":"7"}`,
		`{"id":"c","active":false,"n":"4"}`,
	)
	statement, err := PrepareStatement(`SELECT
		CASE WHEN active THEN CAST(n AS NUMERIC) + 1
			WHEN active IS NULL THEN 0 ELSE CAST(n AS NUMERIC) END AS score,
		CASE id WHEN 'a' THEN 'first' WHEN 'b' THEN 'second' ELSE 'other' END AS label,
		CASE WHEN id = 'z' THEN 1 END AS absent,
		CASE WHEN active THEN CASE id WHEN 'a' THEN CAST(n AS NUMERIC) * 2 ELSE 9 END ELSE 0 END AS nested
		FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	schema := statement.AppendSchema(nil)
	if len(schema) != 4 || schema[0].Type != TypeNumber || schema[0].Representation != OutputSQLNumeric ||
		schema[1].Type != TypeString || schema[1].Representation != OutputSQLText ||
		schema[2].Type != TypeNumber || schema[3].Type != TypeNumber {
		t.Fatalf("CASE schema = %+v", schema)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := [][4]string{
		{`3`, `"first"`, `null`, `4`},
		{`0`, `"second"`, `null`, `0`},
		{`4`, `"other"`, `null`, `0`},
	}
	for row := range want {
		if !cursor.Next() {
			t.Fatalf("missing CASE row %d", row)
		}
		for column := range want[row] {
			if got := string(cursor.Cell(column).JSON()); got != want[row][column] {
				t.Fatalf("row %d column %d = %s, want %s", row, column, got, want[row][column])
			}
		}
	}
	if cursor.Next() {
		t.Fatal("unexpected CASE row")
	}
}

func TestSQLScalarCasePathComparisonsMatchWhereDomainsAndErrors(t *testing.T) {
	segment := mustSegment(t,
		`{"id":"equal","a":1,"b":1}`,
		`{"id":"less","a":1,"b":2}`,
		`{"id":"null","a":null,"b":2}`,
		`{"id":"wide","a":9007199254740993,"b":9007199254740993.0}`,
	)
	statement, err := PrepareStatement(`SELECT id,
		CASE WHEN a < b THEN 'less' WHEN a = b THEN 'equal' ELSE 'unknown' END
		FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := [][2]string{
		{`"equal"`, `"equal"`},
		{`"less"`, `"less"`},
		{`"null"`, `"unknown"`},
		{`"wide"`, `"equal"`},
	}
	for row := range want {
		if !cursor.Next() {
			t.Fatalf("missing CASE path-comparison row %d", row)
		}
		for column := range want[row] {
			if got := string(cursor.Cell(column).JSON()); got != want[row][column] {
				t.Fatalf("row %d column %d = %s, want %s", row, column, got, want[row][column])
			}
		}
	}
	if cursor.Next() {
		t.Fatal("unexpected CASE path-comparison row")
	}

	filtered, err := PrepareStatement(`SELECT id FROM docs
		WHERE CASE WHEN NOT (a != b) THEN TRUE ELSE FALSE END = TRUE ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	cursor, err = filtered.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{`"equal"`, `"wide"`} {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != id {
			t.Fatalf("CASE-in-WHERE row != %s", id)
		}
	}
	if cursor.Next() {
		t.Fatal("CASE-in-WHERE retained a false or UNKNOWN row")
	}

	const source = `SELECT CASE WHEN a != b THEN 1 ELSE 0 END FROM docs`
	mismatch, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	_, err = mismatch.RunInto(&exec, FromSegment(mustSegment(t,
		`{"a":1,"b":"1"}`,
	)), nil)
	var undefined *sqlast.UndefinedOperatorError
	if !errors.As(err, &undefined) || undefined.Unpositioned ||
		undefined.Left != "numeric" || undefined.Operator != "<>" ||
		undefined.Right != "text" || undefined.Pos != strings.Index(source, "!=") {
		t.Fatalf("CASE path mismatch = %T %+v", err, undefined)
	}
	var positioned *sqlast.ParseError
	if !errors.As(err, &positioned) {
		t.Fatalf("direct CASE path mismatch lost ParseError position: %T %v", err, err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed CASE path comparison published %d rows", exec.Result.RowCount)
	}
}

func TestSQLScalarCasePostgreSQLTypedCommonTypeValuesSchemaAndWarmAllocation(t *testing.T) {
	statement, err := PrepareStatement(`SELECT
		CASE WHEN TRUE THEN BOOL 't' ELSE 'off' END,
		CASE WHEN TRUE THEN 'no' ELSE BOOLEAN 't' END,
		CASE WHEN FALSE THEN NULL ELSE BOOL 'f' END,
		CASE WHEN TRUE THEN TEXT 'typed' ELSE 'plain' END,
		CASE WHEN TRUE THEN 'unknown' ELSE TEXT 'typed' END`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()

	schema := statement.AppendSchema(nil)
	if len(schema) != 5 {
		t.Fatalf("typed CASE schema = %+v", schema)
	}
	for i := 0; i < 3; i++ {
		if schema[i].Type != TypeBool || schema[i].Representation != OutputSQLBool {
			t.Fatalf("typed CASE boolean schema[%d] = %+v", i, schema[i])
		}
	}
	for i := 3; i < 5; i++ {
		if schema[i].Type != TypeString || schema[i].Representation != OutputSQLText {
			t.Fatalf("typed CASE text schema[%d] = %+v", i, schema[i])
		}
	}

	var exec Exec
	defer exec.Release()
	run := func() {
		cursor, runErr := statement.RunInto(&exec, Source{}, nil)
		if runErr != nil {
			panic(runErr)
		}
		if !cursor.Next() {
			panic("missing typed CASE row")
		}
		want := []string{"true", "false", "false", `"typed"`, `"unknown"`}
		for i := range want {
			if got := string(cursor.Cell(i).JSON()); got != want[i] {
				panic("wrong typed CASE value")
			}
		}
		if cursor.Next() {
			panic("extra typed CASE row")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed typed CASE execution allocated %.2f/run, want zero", allocs)
	}
}

func TestSQLScalarCasePostgreSQLTypedBooleanUnknownFailsAtPrepare(t *testing.T) {
	for _, source := range []string{
		`SELECT CASE WHEN TRUE THEN BOOL 't' ELSE 'not-bool' END`,
		`SELECT CASE WHEN FALSE THEN 'not-bool' ELSE BOOLEAN 'f' END`,
	} {
		_, err := PrepareStatement(source)
		var typed *sqlast.InvalidTextRepresentationError
		if !errors.As(err, &typed) || typed.Pos != strings.Index(source, "'not-bool'") {
			t.Fatalf("%q prepare error = %T %v, want typed boolean input error",
				source, err, err)
		}
	}
}

func TestSQLScalarSimpleCasePostgreSQLTypedSelectorCoercesUnknownWhen(t *testing.T) {
	statement, err := PrepareStatement(`SELECT
		CASE BOOL 't' WHEN 'off' THEN 0 WHEN 'yes' THEN 1 ELSE 2 END,
		CASE TEXT 'x' WHEN 'x' THEN TEXT 'matched' ELSE TEXT 'missed' END`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	var exec Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, Source{}, nil)
	if err != nil || !cursor.Next() {
		t.Fatalf("typed-selector simple CASE = cursor/error %v", err)
	}
	if got := string(cursor.Cell(0).JSON()); got != "1" {
		t.Fatalf("typed BOOL selector result = %s, want 1", got)
	}
	if got := string(cursor.Cell(1).JSON()); got != `"matched"` {
		t.Fatalf("typed TEXT selector result = %s, want matched", got)
	}
	if cursor.Next() {
		t.Fatal("typed-selector simple CASE returned an extra row")
	}

	_, err = PrepareStatement(
		`SELECT CASE BOOL 't' WHEN BOOL 't' THEN 1 WHEN 'not-bool' THEN 2 ELSE 0 END`,
	)
	var typed *sqlast.InvalidTextRepresentationError
	if !errors.As(err, &typed) {
		t.Fatalf("dead invalid simple CASE match = %T %v, want typed input error", err, err)
	}
}

func TestSQLScalarCaseNestedTypedResolutionSchemaValueAndOuterCast(t *testing.T) {
	statement, err := PrepareStatement(`SELECT
		CASE WHEN TRUE THEN CASE WHEN FALSE THEN BOOL 'f' ELSE 'yes' END ELSE 'off' END,
		CASE WHEN TRUE THEN CASE WHEN FALSE THEN TEXT 'x' ELSE 'inner' END ELSE 'outer' END`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	schema := statement.AppendSchema(nil)
	if len(schema) != 2 || schema[0].Type != TypeBool ||
		schema[0].Representation != OutputSQLBool ||
		schema[1].Type != TypeString || schema[1].Representation != OutputSQLText {
		t.Fatalf("nested typed CASE schema = %+v", schema)
	}
	var exec Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, Source{}, nil)
	if err != nil || !cursor.Next() {
		t.Fatalf("nested typed CASE run = %v", err)
	}
	if got := string(cursor.Cell(0).JSON()); got != "true" {
		t.Fatalf("nested BOOL CASE = %s, want true", got)
	}
	if got := string(cursor.Cell(1).JSON()); got != `"inner"` {
		t.Fatalf("nested TEXT CASE = %s, want inner", got)
	}

	for _, target := range []string{"NUMERIC", "JSON"} {
		source := `SELECT (CASE WHEN TRUE THEN CASE WHEN FALSE THEN BOOL 'f' ` +
			`ELSE 'yes' END ELSE 'off' END)::` + target
		_, err = PrepareStatement(source)
		var cannot *sqlast.CannotCoerceError
		if !errors.As(err, &cannot) || cannot.Source != "boolean" ||
			cannot.Target != strings.ToLower(target) {
			t.Fatalf("nested CASE ::%s = %T %v", target, err, err)
		}
	}
}

func TestSQLScalarCaseTypedParameterInferenceExecutionAndWarmAllocation(t *testing.T) {
	statement, err := PrepareStatement(`SELECT
		CASE BOOL 't' WHEN ? THEN BOOL 't' ELSE BOOL 'f' END,
		CASE WHEN FALSE THEN BOOL 'f' ELSE ? END,
		CASE TEXT 'x' WHEN ? THEN TEXT 'matched' ELSE ? END`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()
	wantTypes := []ParameterType{
		ParameterTypeBool, ParameterTypeBool,
		ParameterTypeText, ParameterTypeText,
	}
	for i, want := range wantTypes {
		if got := statement.ParameterType(i); got != want {
			t.Fatalf("CASE ParameterType(%d) = %s, want %s", i, got, want)
		}
	}

	match, fallback := true, true
	textMatch, deadText := "x", "unused"
	args := []any{&match, &fallback, &textMatch, &deadText}
	var exec Exec
	defer exec.Release()
	run := func() {
		cursor, runErr := statement.RunInto(&exec, Source{}, args)
		if runErr != nil || !cursor.Next() {
			panic("typed CASE parameter execution failed")
		}
		want := []string{"true", "true", `"matched"`}
		for i := range want {
			if got := string(cursor.Cell(i).JSON()); got != want[i] {
				panic("typed CASE parameter value mismatch")
			}
		}
		if cursor.Next() {
			panic("extra typed CASE parameter row")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed typed CASE parameter execution allocated %.2f/run", allocs)
	}
}

func TestSQLScalarSimpleCaseUnknownSelectorTypedOperatorFailsAtPrepare(t *testing.T) {
	for _, source := range []string{
		`SELECT CASE NULL WHEN BOOL 't' THEN 1 ELSE 0 END`,
		`SELECT CASE ? WHEN BOOL 't' THEN 1 ELSE 0 END`,
	} {
		_, err := PrepareStatement(source)
		var undefined *sqlast.UndefinedOperatorError
		if !errors.As(err, &undefined) || undefined.Left != "text" ||
			undefined.Right != "boolean" {
			t.Fatalf("%q prepare error = %T %v", source, err, err)
		}
	}
}

func TestSQLPostgreSQLTypedCaseResultMismatchClassAndPosition(t *testing.T) {
	const source = `SELECT CASE WHEN TRUE THEN BOOL 't' ELSE TEXT 'x' END`
	_, err := PrepareStatement(source)
	var mismatch *ScalarTypeError
	if !errors.As(err, &mismatch) || !errors.Is(err, ErrScalarType) ||
		mismatch.Operation != "CASE common type" ||
		mismatch.Position() != strings.Index(source, "BOOL") {
		t.Fatalf("typed CASE mismatch = %T %v, want 42804 at BOOL", err, err)
	}

	const declared = `SELECT CASE WHEN TRUE THEN TEXT 'x' ELSE ? END`
	tree, err := sqlast.ParseStatement(declared)
	if err != nil {
		t.Fatal(err)
	}
	_, err = PrepareParsedStatementWithParameterTypes(
		declared, tree.Select, []ParameterType{ParameterTypeBool},
	)
	if !errors.As(err, &mismatch) || mismatch.Position() != strings.Index(declared, "TEXT") {
		t.Fatalf("declared CASE mismatch = %T %v, want TEXT position", err, err)
	}
}

func TestSQLPostgreSQLTypedCaseDeclaredOtherIsUndefinedOperator(t *testing.T) {
	const source = `SELECT CASE BOOL 't' WHEN ? THEN 1 ELSE 0 END`
	tree, err := sqlast.ParseStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	_, err = PrepareParsedStatementWithParameterTypes(
		source, tree.Select, []ParameterType{ParameterTypeOther},
	)
	var undefined *sqlast.UndefinedOperatorError
	if !errors.As(err, &undefined) || undefined.Pos != strings.Index(source, "?") ||
		undefined.Left != "boolean" || undefined.Right != "other" {
		t.Fatalf("declared-other CASE comparison = %T %v, want 42883 at parameter", err, err)
	}
}

func TestSQLScalarCaseStrictBranchAndPredicateLaziness(t *testing.T) {
	segment := mustSegment(t, `{}`)
	statement, err := PrepareStatement(`SELECT
		CASE WHEN TRUE THEN 7 WHEN CAST('bad' AS BOOLEAN) THEN 8 ELSE 1 / 0 END,
		CASE 1 WHEN 1 THEN 9 WHEN CAST('bad' AS NUMERIC) THEN 8 ELSE 1 / 0 END,
		CASE WHEN FALSE AND CAST('bad' AS BOOLEAN) THEN 1 ELSE 11 END,
		CASE WHEN TRUE OR 1 / 0 = 0 THEN 12 ELSE 1 / 0 END,
		CASE WHEN NULL THEN CAST('bad' AS NUMERIC) ELSE 13 END
		FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	exec.Options.AggregateBytes = 512
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("dead CASE branch raised %T: %v", err, err)
	}
	if !cursor.Next() {
		t.Fatal("missing lazy CASE row")
	}
	want := []string{"7", "9", "11", "12", "13"}
	for i := range want {
		if got := string(cursor.Cell(i).JSON()); got != want[i] {
			t.Fatalf("lazy CASE column %d = %s, want %s", i, got, want[i])
		}
	}
	if cursor.Next() {
		t.Fatal("extra lazy CASE row")
	}
}

func TestSQLScalarCaseSelectedZeroNumeratorDivisionTerminatesExactly(t *testing.T) {
	statement, err := PrepareStatement(`SELECT
		CASE WHEN TRUE THEN 0 / 3 ELSE 1 / 0 END,
		CASE 0 WHEN 0.0 THEN 0e999 / 7 ELSE 1 / 0 END
		FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Release()

	var exec Exec
	defer exec.Release()
	cursor, err := statement.RunInto(&exec, FromSegment(mustSegment(t, `{}`)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() {
		t.Fatal("missing CASE zero-division row")
	}
	// 0 / 3 is integer division; 0e999 / 7 is numeric division, which keeps
	// PostgreSQL's select_div_scale of 20 for a zero dividend.
	for column, want := range []string{"0", "0.00000000000000000000"} {
		if got := string(cursor.Cell(column).JSON()); got != want {
			t.Fatalf("zero division column %d = %s, want %s", column, got, want)
		}
	}
	if cursor.Next() {
		t.Fatal("unexpected extra CASE zero-division row")
	}
}

func TestSQLScalarCaseStaticDeadDependenciesPreserveSemanticsWithoutPayloadWork(t *testing.T) {
	largeNumber := strings.Repeat("9", 4096)
	segment := mustSegment(t,
		`{"id":"a","payload":`+largeNumber+`}`,
		`{"id":"b","payload":`+largeNumber+`}`,
		`{"id":"c","payload":`+largeNumber+`}`,
	)

	constant, err := PrepareStatement(`SELECT CASE WHEN TRUE THEN 1 ELSE payload END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	exec.Options.IntermediateBytes = 8 << 10
	cursor, err := constant.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("dead path retained payload work: %T %v", err, err)
	}
	for row := 0; row < 3; row++ {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" {
			t.Fatalf("constant CASE row %d missing or wrong", row)
		}
	}
	if cursor.Next() {
		t.Fatal("constant CASE returned an extra row")
	}

	aggregate, err := PrepareStatement(`SELECT CASE WHEN TRUE THEN 1 ELSE SUM(payload) END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	exec.Options.AggregateBytes = aggregateAccBaseBytes
	cursor, err = aggregate.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("dead aggregate consumed exact-decimal budget: %T %v", err, err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" || cursor.Next() {
		t.Fatal("dead aggregate did not preserve single-row aggregate cardinality")
	}

	empty := mustSegment(t)
	cursor, err = aggregate.RunInto(&exec, FromSegment(empty), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" || cursor.Next() {
		t.Fatal("dead aggregate did not preserve the empty-input aggregate row")
	}
}

func TestSQLScalarCaseStaticDeadDependenciesStillEnforceAggregateAndGroupRules(t *testing.T) {
	_, err := PrepareStatement(`SELECT CASE WHEN TRUE THEN 1 ELSE value END, SUM(n) FROM docs`)
	if err == nil || !strings.Contains(err.Error(), `column "docs.value" must appear in the GROUP BY clause or be used in an aggregate function`) {
		t.Fatalf("dead projection bypassed aggregate validation: %T %v", err, err)
	}

	_, err = PrepareStatement(`SELECT CASE WHEN TRUE THEN 1 ELSE value END FROM docs GROUP BY other`)
	if err == nil || !strings.Contains(err.Error(), `path "value", which is not a GROUP BY key`) {
		t.Fatalf("dead projection bypassed GROUP BY validation: %T %v", err, err)
	}
}
