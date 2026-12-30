package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestSQLScalarCaseSimpleStaticPrunesPathsAndUsesExactFirstMatch(t *testing.T) {
	largeNumber := strings.Repeat("9", 4096)
	segment := mustSegment(t,
		`{"candidate":2,"payload":`+largeNumber+`}`,
		`{"candidate":1,"payload":`+largeNumber+`}`,
		`{"candidate":0,"payload":`+largeNumber+`}`,
	)
	statement, err := PrepareStatement(`SELECT CASE 1
		WHEN 0 THEN payload
		WHEN 1.0 THEN 7
		WHEN candidate THEN payload
		WHEN 1 THEN 1 / 0
		ELSE payload END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	runtime := statement.scalarStatement()
	if runtime == nil || len(runtime.state.Cases) != 1 || runtime.state.Cases[0].ArmCount != 1 {
		t.Fatalf("simple CASE executable arms = %+v", runtime)
	}
	if len(runtime.deps) != 1 || !runtime.cardinality {
		t.Fatalf("dead simple CASE retained executable dependencies: %+v", runtime.deps)
	}
	if len(runtime.semanticDeps) != 2 {
		t.Fatalf("simple CASE semantic dependencies = %+v", runtime.semanticDeps)
	}

	var exec Exec
	exec.Options.IntermediateBytes = 8 << 10
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("pruned simple CASE retained payload/division work: %T %v", err, err)
	}
	for row := 0; row < 3; row++ {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "7" {
			t.Fatalf("exact first-match row %d missing or wrong", row)
		}
	}
	if cursor.Next() {
		t.Fatal("simple CASE returned an extra row")
	}

	ordered, err := PrepareStatement(`SELECT CASE 1
		WHEN candidate THEN 5
		WHEN 1.0 THEN 7
		WHEN 2 THEN payload
		ELSE payload END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	orderedRuntime := ordered.scalarStatement()
	if orderedRuntime == nil || orderedRuntime.state.Cases[0].ArmCount != 2 ||
		len(orderedRuntime.deps) != 1 || orderedRuntime.deps[0].spec != "candidate" {
		t.Fatalf("ordered simple CASE executable shape = %+v", orderedRuntime)
	}
	for _, test := range []struct {
		doc  string
		want string
	}{
		{`{"candidate":1,"payload":` + largeNumber + `}`, "5"},
		{`{"candidate":2,"payload":` + largeNumber + `}`, "7"},
	} {
		cursor, err = ordered.RunInto(&exec, FromSegment(mustSegment(t, test.doc)), nil)
		if err != nil {
			t.Fatalf("ordered simple CASE retained post-terminal payload: %v", err)
		}
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != test.want || cursor.Next() {
			t.Fatalf("ordered simple CASE = %v, want %s", cursor, test.want)
		}
	}
}

func TestSQLScalarCaseSimpleStaticPrunesAggregateWorkPreservesCardinality(t *testing.T) {
	largeNumber := strings.Repeat("9", 4096)
	segment := mustSegment(t,
		`{"payload":`+largeNumber+`}`,
		`{"payload":`+largeNumber+`}`,
		`{"payload":`+largeNumber+`}`,
	)
	statement, err := PrepareStatement(`SELECT CASE 1 WHEN 1.0 THEN 1
		WHEN 2 THEN SUM(payload) ELSE SUM(payload) END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	runtime := statement.scalarStatement()
	if runtime == nil || runtime.hasAggregate || !runtime.hasSemanticAggregate() ||
		len(runtime.deps) != 0 || runtime.state.Cases[0].ArmCount != 1 {
		t.Fatalf("dead aggregate remained executable: %+v", runtime)
	}

	var exec Exec
	exec.Options.AggregateBytes = aggregateAccBaseBytes
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatalf("dead simple CASE aggregate consumed budget: %T %v", err, err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" || cursor.Next() {
		t.Fatal("dead simple CASE aggregate changed aggregate cardinality")
	}

	cursor, err = statement.RunInto(&exec, FromSegment(mustSegment(t)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" || cursor.Next() {
		t.Fatal("dead simple CASE aggregate lost the empty-input aggregate row")
	}
}

func TestSQLScalarCaseSimpleStaticNullFirstMatchAndTypeSemantics(t *testing.T) {
	statement, err := PrepareStatement(`SELECT CASE NULL
		WHEN NULL THEN 1 WHEN 1 THEN 1 / 0 ELSE 3 END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	runtime := statement.scalarStatement()
	if runtime == nil || runtime.state.Cases[0].ArmCount != 0 || runtime.state.Cases[0].Fallback.Root < 0 {
		t.Fatalf("NULL simple CASE executable shape = %+v", runtime)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(mustSegment(t, `{}`)), nil)
	if err != nil {
		t.Fatalf("NULL compared equal or evaluated a dead arm: %v", err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != "3" || cursor.Next() {
		t.Fatal("NULL simple CASE did not select ELSE")
	}

	comparison := `SELECT CASE 1 WHEN 1 THEN 1 WHEN 'x' THEN 2 END FROM docs`
	_, err = PrepareStatement(comparison)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) || unsupported.Pos != strings.Index(comparison, "'x'") {
		t.Fatalf("pruned comparison-domain error = %T %v", err, err)
	}
	results := `SELECT CASE 1 WHEN 1 THEN 1 ELSE 'x' END FROM docs`
	_, err = PrepareStatement(results)
	if !errors.As(err, &unsupported) || unsupported.Pos != strings.Index(results, "'x'") {
		t.Fatalf("pruned result-domain error = %T %v", err, err)
	}
}

func TestSQLScalarCaseSimpleStaticDeadDependenciesStillEnforceAggregateAndGroupRules(t *testing.T) {
	_, err := PrepareStatement(`SELECT CASE 1 WHEN 1 THEN 1 WHEN 2 THEN value END, SUM(n) FROM docs`)
	if err == nil || !strings.Contains(err.Error(), `column "docs.value" must appear in the GROUP BY clause or be used in an aggregate function`) {
		t.Fatalf("dead simple projection bypassed aggregate validation: %T %v", err, err)
	}

	_, err = PrepareStatement(`SELECT CASE 1 WHEN 1 THEN 1 WHEN 2 THEN value END FROM docs GROUP BY other`)
	if err == nil || !strings.Contains(err.Error(), `path "value", which is not a GROUP BY key`) {
		t.Fatalf("dead simple projection bypassed GROUP BY validation: %T %v", err, err)
	}
}

func TestSQLScalarCaseSimpleStaticWarmZeroAllocCancellationAndRecovery(t *testing.T) {
	segment := mustSegment(t, `{"payload":"not-a-number"}`)
	statement, err := PrepareStatement(`SELECT CASE 1 WHEN 1.0 THEN 7
		WHEN 2 THEN CAST(payload AS NUMERIC) ELSE 1 / 0 END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "7" || cursor.Next() {
			t.Fatal("unexpected static simple CASE result")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed static simple CASE allocated %.2f/run", allocs)
	}

	var cancel CancelFlag
	cancel.Cancel()
	exec.Options.Cancel = &cancel
	if _, err := statement.RunInto(&exec, FromSegment(segment), nil); !errors.Is(err, ErrCanceled) {
		t.Fatalf("static simple CASE cancellation = %T %v", err, err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("canceled static simple CASE published %d rows", exec.Result.RowCount)
	}
	cancel.Reset()
	if _, err := statement.RunInto(&exec, FromSegment(segment), nil); err != nil {
		t.Fatalf("static simple CASE recovery after cancellation: %v", err)
	}
}

func TestSQLScalarCaseInPredicatePositionUsesThreeValuedTruth(t *testing.T) {
	segment := mustSegment(t,
		`{"id":"a","flag":true}`,
		`{"id":"b","flag":false}`,
		`{"id":"c","flag":null}`,
		`{"id":"d"}`,
	)
	statement, err := PrepareStatement(`SELECT id FROM docs WHERE
		CASE WHEN flag THEN 1 WHEN flag IS NULL THEN NULL ELSE 0 END = 1
		ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(segment), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() || string(cursor.Cell(0).JSON()) != `"a"` || cursor.Next() {
		t.Fatal("predicate-position CASE did not retain exactly the TRUE row")
	}
}

func TestSQLScalarCaseStaticAndDynamicTypeErrorsAtomicRecovery(t *testing.T) {
	staticSource := `SELECT CASE WHEN flag THEN 'text' ELSE 1 END FROM docs`
	_, err := PrepareStatement(staticSource)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) || unsupported.Pos != strings.Index(staticSource, "1 END") {
		t.Fatalf("static CASE error = %T %v at %d", err, err, unsupportedCasePos(unsupported))
	}

	mixedSimple := `SELECT CASE value WHEN 1 THEN 1 WHEN 'x' THEN 2 END FROM docs`
	_, err = PrepareStatement(mixedSimple)
	if !errors.As(err, &unsupported) || unsupported.Pos != strings.Index(mixedSimple, "'x'") {
		t.Fatalf("simple CASE type error = %T %v", err, err)
	}

	dynamicSource := `SELECT CASE WHEN id = 'a' THEN value ELSE 0 END FROM docs ORDER BY id`
	statement, err := PrepareStatement(dynamicSource)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	_, err = statement.RunInto(&exec, FromSegment(mustSegment(t,
		`{"id":"b","value":2}`, `{"id":"a","value":"bad"}`,
	)), nil)
	var mismatch *ScalarTypeError
	if !errors.As(err, &mismatch) || mismatch.Operation != "CASE result" ||
		mismatch.Pos != strings.Index(dynamicSource, "value") {
		t.Fatalf("dynamic CASE mismatch = %T %v", err, err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed CASE published %d rows", exec.Result.RowCount)
	}
	cursor, err := statement.RunInto(&exec, FromSegment(mustSegment(t,
		`{"id":"a","value":3}`, `{"id":"b","value":"dead"}`,
	)), nil)
	if err != nil {
		t.Fatalf("CASE recovery/dead dynamic branch: %v", err)
	}
	for _, want := range []string{"3", "0"} {
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != want {
			t.Fatalf("CASE recovery value != %s", want)
		}
	}
	if cursor.Next() {
		t.Fatal("CASE recovery returned extra row")
	}
}

func TestSQLScalarCaseEnforcesResolvedSimpleComparisonDomainBeforeMatch(t *testing.T) {
	const source = `SELECT CASE selector WHEN candidate THEN 1 WHEN 2 THEN 2 ELSE 0 END FROM docs`
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	segment := mustSegment(t, `{"selector":"same","candidate":"same"}`)
	var exec Exec
	_, err = statement.RunInto(&exec, FromSegment(segment), nil)
	var mismatch *ScalarTypeError
	if !errors.As(err, &mismatch) || mismatch.Operation != "CASE comparison" ||
		mismatch.Left != TypeString || mismatch.Right != TypeNumber ||
		mismatch.Pos != strings.Index(source, "selector") {
		t.Fatalf("resolved simple CASE domain error = %T %+v", err, mismatch)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed simple CASE published %d rows", exec.Result.RowCount)
	}
}

func unsupportedCasePos(err *sqlast.FeatureNotSupportedError) int {
	if err == nil {
		return -1
	}
	return err.Pos
}

func TestSQLScalarCaseUnsupportedPredicateAndDerivedResolutionArePositioned(t *testing.T) {
	source := `SELECT CASE WHEN name ==> 'a' THEN 1 ELSE 0 END FROM docs`
	_, err := PrepareStatement(source)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) || unsupported.Pos != strings.Index(source, "name") {
		t.Fatalf("unsupported searched predicate = %T %v", err, err)
	}

	resolved, err := PrepareStatement(`SELECT CASE WHEN d.score > 1 THEN d.score ELSE 0 END
		FROM (SELECT score FROM docs) AS d`)
	if err != nil {
		t.Fatalf("derived CASE relation path: %v", err)
	}
	resolved.Release()

	undefined := `SELECT CASE WHEN d.missing > 1 THEN 1 ELSE 0 END FROM (SELECT score FROM docs) AS d`
	_, err = PrepareStatement(undefined)
	var column *RelationColumnError
	if !errors.As(err, &column) || column.Pos != strings.Index(undefined, "missing") {
		t.Fatalf("undefined CASE relation path = %T %v at %d", err, err, column.Position())
	}
}

func TestSQLScalarCasePreparedWarmZeroAllocAndBudgetRelease(t *testing.T) {
	segment := mustSegment(t, `{"flag":true,"n":7,"payload":"not-json"}`)
	statement, err := PrepareStatement(`SELECT CASE WHEN flag THEN n + 1 ELSE CAST(payload AS NUMERIC) END FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "8" || cursor.Next() {
			t.Fatal("unexpected warmed CASE result")
		}
		if statement.nested.frame.intermediate.used != 0 {
			t.Fatalf("CASE retained %d intermediate bytes", statement.nested.frame.intermediate.used)
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed CASE allocated %.2f/run", allocs)
	}

	var cancel CancelFlag
	cancel.Cancel()
	exec.Options.Cancel = &cancel
	if _, err := statement.RunInto(&exec, FromSegment(segment), nil); !errors.Is(err, ErrCanceled) {
		t.Fatalf("CASE cancellation = %T %v", err, err)
	}
	if exec.Result.RowCount != 0 {
		t.Fatalf("canceled CASE published %d rows", exec.Result.RowCount)
	}
	cancel.Reset()
	if _, err := statement.RunInto(&exec, FromSegment(segment), nil); err != nil {
		t.Fatalf("CASE recovery after cancellation: %v", err)
	}
}

func TestSQLScalarCaseGroupedConstantCardinalityHeapAndDurable(t *testing.T) {
	statement, err := PrepareStatement(`SELECT CASE WHEN TRUE THEN 1 ELSE 2 END
		FROM docs GROUP BY bucket ORDER BY bucket`)
	if err != nil {
		t.Fatal(err)
	}
	runtime := statement.scalarStatement()
	if runtime == nil || !runtime.cardinality || !runtime.groupedCardinality ||
		len(runtime.deps) != 1 || runtime.resultDependencyColumns() != 0 {
		t.Fatalf("grouped constant cardinality metadata = %+v", runtime)
	}

	assertRows := func(source Source, want int) {
		t.Helper()
		var exec Exec
		cursor, runErr := statement.RunInto(&exec, source, nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		for row := 0; row < want; row++ {
			if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" {
				t.Fatalf("grouped constant row %d missing or wrong", row)
			}
		}
		if cursor.Next() {
			t.Fatalf("grouped constant returned more than %d rows", want)
		}
	}

	heap := mustSegment(t,
		`{"bucket":"a","payload":"one"}`,
		`{"bucket":"b","payload":"two"}`,
		`{"bucket":"a","payload":"three"}`,
	)
	assertRows(FromSegment(heap), 2)
	assertRows(FromSegment(mustSegment(t)), 0)
	assertRows(FromFile(durableScanCorpus(t, 256)), 128)

	var exec Exec
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(heap), nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		for row := range 2 {
			if !cursor.Next() {
				t.Fatalf("warmed grouped constant missing row %d", row)
			}
		}
		if cursor.Next() {
			t.Fatal("warmed grouped constant returned extra rows")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed grouped constant CASE allocated %.2f/run", allocs)
	}
}

func TestSQLScalarCaseClearsBorrowedLazySlotsOnEveryBoundary(t *testing.T) {
	largeA := strings.Repeat("a", 256<<10)
	largeB := strings.Repeat("b", 256<<10)
	trueSource := mustSegment(t, `{"flag":true,"payload":"`+largeA+`","fallback":"small"}`)
	falseSource := mustSegment(t, `{"flag":false,"payload":"small","fallback":"`+largeB+`"}`)
	emptySource := mustSegment(t)
	errorSource := mustSegment(t, `{"flag":true,"payload":7,"fallback":"safe"}`)
	recoverySource := mustSegment(t, `{"flag":true,"payload":"recovered","fallback":"safe"}`)

	const source = `SELECT CASE WHEN flag THEN payload ELSE CAST(fallback AS TEXT) END FROM docs`
	statement, err := PrepareStatement(source)
	if err != nil {
		t.Fatal(err)
	}
	runtime := statement.scalarStatement()
	if runtime == nil {
		t.Fatal("CASE scalar runtime missing")
	}
	var exec Exec

	assertSuccess := func(input Source, payloadBytes int) {
		t.Helper()
		cursor, runErr := statement.RunInto(&exec, input, nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		assertScalarCaseSlotsCleared(t, runtime)
		if !cursor.Next() || len(cursor.Cell(0).JSON()) != payloadBytes+2 || cursor.Next() {
			t.Fatalf("published CASE output was not preserved after slot clearing")
		}
	}
	assertSuccess(FromSegment(trueSource), len(largeA))
	assertSuccess(FromSegment(falseSource), len(largeB))

	cursor, err := statement.RunInto(&exec, FromSegment(emptySource), nil)
	if err != nil {
		t.Fatal(err)
	}
	assertScalarCaseSlotsCleared(t, runtime)
	if cursor.Next() {
		t.Fatal("zero-row CASE returned a row")
	}

	_, err = statement.RunInto(&exec, FromSegment(errorSource), nil)
	var mismatch *ScalarTypeError
	if !errors.As(err, &mismatch) || mismatch.Operation != "CASE result" {
		t.Fatalf("dynamic CASE error = %T %v", err, err)
	}
	assertScalarCaseSlotsCleared(t, runtime)
	if exec.Result.RowCount != 0 {
		t.Fatalf("failed CASE published %d rows", exec.Result.RowCount)
	}
	assertSuccess(FromSegment(recoverySource), len("recovered"))

	var cancel CancelFlag
	cancel.Cancel()
	exec.Options.Cancel = &cancel
	if _, err := statement.RunInto(&exec, FromSegment(trueSource), nil); !errors.Is(err, ErrCanceled) {
		t.Fatalf("canceled CASE = %T %v", err, err)
	}
	assertScalarCaseSlotsCleared(t, runtime)
	cancel.Reset()
	exec.Options.Cancel = nil

	turn := false
	run := func() {
		turn = !turn
		input, size := FromSegment(trueSource), len(largeA)
		if !turn {
			input, size = FromSegment(falseSource), len(largeB)
		}
		cursor, runErr := statement.RunInto(&exec, input, nil)
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !cursor.Next() || len(cursor.Cell(0).JSON()) != size+2 || cursor.Next() {
			t.Fatal("warmed branch-switch result changed")
		}
		if runtime.caseSlotsRetainValues() {
			t.Fatal("warmed CASE retained a borrowed scalar slot")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed CASE branch switching allocated %.2f/run", allocs)
	}
}

func assertScalarCaseSlotsCleared(t testing.TB, runtime *statementScalar) {
	t.Helper()
	if runtime.caseSlotsRetainValues() {
		t.Fatal("CASE runtime retained a borrowed scalar value after execution")
	}
}

func (runtime *statementScalar) caseSlotsRetainValues() bool {
	retains := func(values []statementScalarValue) bool {
		for i := range values {
			value := &values[i]
			if value.Direct || value.Exact || value.Value.Kind != kindNull ||
				value.Value.BVal || len(value.Value.Num) != 0 || value.Value.IsInt ||
				value.Value.IVal != 0 || value.Value.SVal != "" || len(value.Value.Raw) != 0 ||
				len(value.Cell.Raw) != 0 || value.Cell.Text != "" || value.Cell.Word != 0 ||
				value.Cell.Kind != 0 || value.Cell.Flag != 0 {
				return true
			}
		}
		return false
	}
	return retains(runtime.state.Values) || retains(runtime.state.OutputValues)
}

func BenchmarkSQLScalarCaseWarm(b *testing.B) {
	segment := mustSegment(b, `{"flag":true,"n":7,"payload":"not-json"}`)
	statement, err := PrepareStatement(`SELECT CASE WHEN flag THEN n + 1 ELSE CAST(payload AS NUMERIC) END FROM docs`)
	if err != nil {
		b.Fatal(err)
	}
	var exec Exec
	for range 2 {
		if _, err := statement.RunInto(&exec, FromSegment(segment), nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := statement.RunInto(&exec, FromSegment(segment), nil); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzSQLScalarCaseNeverPanics(f *testing.F) {
	for _, seed := range []string{"true", "false", "0", "1", "x", `{"a":1}`, "\xff"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		if len(value) > 4096 {
			t.Skip()
		}
		statement, err := PrepareStatement(`SELECT CASE WHEN ? THEN CAST(? AS TEXT)
			WHEN FALSE THEN CAST(CAST('bad' AS BOOLEAN) AS TEXT) ELSE CAST(? AS TEXT) END FROM docs`)
		if err != nil {
			t.Fatal(err)
		}
		var exec Exec
		_, _ = statement.RunInto(&exec, FromSegment(mustSegment(t, `{}`)), []any{value, value, value})
	})
}

// Searched CASE conditions accept the same path predicates as WHERE: LIKE,
// NOT LIKE, ILIKE, POSIX regular expressions, IN lists, and their boolean
// composition. An UNKNOWN condition is not true, so NULL codes fall through.
func TestSQLScalarCaseSearchedLikeRegexAndInConditions(t *testing.T) {
	segment := mustSegment(t,
		`{"id":1,"code":"A_x","kind":"k1","body":"hello world"}`,
		`{"id":2,"code":"B_y","kind":"k2","body":"foo"}`,
		`{"id":3,"code":"Cz","kind":"k1","body":null}`,
		`{"id":4,"code":null,"kind":"k3","body":"bar baz"}`,
		`{"id":5,"code":"AAx","kind":"k2","body":"HELLO"}`,
	)
	statement, err := PrepareStatement(`SELECT id,
		CASE WHEN code NOT LIKE 'A\_%' AND code NOT LIKE 'B\_%' THEN 0
			WHEN code LIKE 'A\_%' THEN 1 ELSE 3 END AS tier,
		CASE WHEN body ~* ? THEN 'ci' WHEN body ~ 'ba' THEN 're' WHEN body !~ 'o' THEN 'no' ELSE '-' END AS rx,
		CASE WHEN code ILIKE 'a%' AND kind IN ('k1', 'k2') THEN 'a' WHEN kind NOT IN ('k1') THEN 'n' END AS kin
		FROM docs ORDER BY tier, id`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"3|0|\"-\"|null",
		"5|0|\"ci\"|\"a\"",
		"1|1|\"ci\"|\"a\"",
		"2|3|\"-\"|\"n\"",
		"4|3|\"re\"|\"n\"",
	}
	var exec Exec
	var got []string
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), []any{"HEL+O"})
		if runErr != nil {
			t.Fatal(runErr)
		}
		got = got[:0]
		for cursor.Next() {
			if len(got) == len(want) {
				t.Fatal("too many rows")
			}
			var row string
			for col := 0; col < 4; col++ {
				if col > 0 {
					row += "|"
				}
				row += string(cursor.Cell(col).JSON())
			}
			got = append(got, row)
		}
	}
	run()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	_, err = PrepareStatement(`SELECT CASE WHEN body ~ '(' THEN 1 END FROM docs`)
	if err == nil || !strings.Contains(err.Error(), "invalid regex pattern") {
		t.Fatalf("invalid literal regex in CASE = %v", err)
	}
}

func TestSQLScalarCaseSearchedLikeRegexWarmZeroAlloc(t *testing.T) {
	segment := mustSegment(t,
		`{"code":"A_x","body":"hello world"}`,
		`{"code":"B_y","body":"bar"}`,
	)
	statement, err := PrepareStatement(`SELECT
		CASE WHEN code LIKE 'A\_%' AND body ~* ? THEN 1 WHEN body ~ 'ba' THEN 2 ELSE 0 END
		FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec Exec
	args := []any{"WORLD$"}
	run := func() {
		cursor, runErr := statement.RunInto(&exec, FromSegment(segment), args)
		if runErr != nil {
			t.Fatal(runErr)
		}
		if !cursor.Next() || string(cursor.Cell(0).JSON()) != "1" ||
			!cursor.Next() || string(cursor.Cell(0).JSON()) != "2" || cursor.Next() {
			t.Fatal("unexpected warmed LIKE/regex CASE result")
		}
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed LIKE/regex CASE allocated %.2f/run", allocs)
	}
}
