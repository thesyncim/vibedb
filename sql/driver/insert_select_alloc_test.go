package driver

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func preparedInsertSelectDoNothingWarm(tb testing.TB) *Prepared {
	tb.Helper()
	database, err := Open(filepath.Join(tb.TempDir(), "insert-select-alloc.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := database.Close(); err != nil {
			tb.Error(err)
		}
	})
	session, err := database.NewSession(context.Background())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := session.Close(); err != nil {
			tb.Error(err)
		}
	})
	for _, statement := range []string{
		`CREATE TABLE bench_source (id STRING PRIMARY KEY)`,
		`CREATE TABLE bench_target (id STRING PRIMARY KEY)`,
		`INSERT INTO bench_source VALUES ('{"id":"a"}'),('{"id":"b"}')`,
		`INSERT INTO bench_target VALUES ('{"id":"a"}'),('{"id":"b"}')`,
	} {
		prepared, err := session.Prepare(context.Background(), statement)
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			tb.Fatal(err)
		}
		if err := prepared.Close(); err != nil {
			tb.Fatal(err)
		}
	}
	prepared, err := session.Prepare(
		context.Background(),
		`INSERT INTO bench_target SELECT * FROM bench_source `+
			`ON CONFLICT DO NOTHING`,
	)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := prepared.Close(); err != nil {
			tb.Error(err)
		}
	})
	for range 3 {
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			tb.Fatal(err)
		}
	}
	return prepared
}

func TestPreparedInsertSelectDoNothingWarmAllocations(t *testing.T) {
	prepared := preparedInsertSelectDoNothingWarm(t)
	ctx := context.Background()
	var result Result
	var runErr error
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(200, func() {
			result, runErr = prepared.Exec(ctx, nil)
		})
		if runErr != nil || result.RowsAffected != 0 {
			t.Fatalf("result=%+v err=%v", result, runErr)
		}
		if allocs != 0 {
			t.Fatalf(
				"warmed direct-session INSERT SELECT DO NOTHING allocated %.2f times, want zero",
				allocs,
			)
		}
	}
}

func preparedInsertSelectValuesDoNothingWarm(
	tb testing.TB,
) (*Prepared, []any) {
	tb.Helper()
	database, err := Open(filepath.Join(tb.TempDir(), "insert-select-values-alloc.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := database.Close(); err != nil {
			tb.Error(err)
		}
	})
	session, err := database.NewSession(context.Background())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := session.Close(); err != nil {
			tb.Error(err)
		}
	})
	for _, statement := range []string{
		`CREATE TABLE bench_values_target (id STRING PRIMARY KEY)`,
		`INSERT INTO bench_values_target VALUES ('{"id":"stable"}')`,
	} {
		prepared, err := session.Prepare(context.Background(), statement)
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			tb.Fatal(err)
		}
		if err := prepared.Close(); err != nil {
			tb.Fatal(err)
		}
	}
	const statement = `INSERT INTO bench_values_target (VALUES (?)) ` +
		`ON CONFLICT DO NOTHING`
	prepared, err := session.Prepare(context.Background(), statement)
	if err != nil {
		tb.Fatal(err)
	}
	if got := prepared.ParamKind(0); got != ParamDocument {
		tb.Fatalf("VALUES source ParamKind = %s, want document", got)
	}
	invalid := []any{`{"id":"broken"`}
	_, err = prepared.Exec(context.Background(), invalid)
	var parameterError *query.InsertSelectDocumentParameterError
	if !errors.Is(err, query.ErrParameterType) ||
		!errors.As(err, &parameterError) ||
		parameterError.Position() != strings.Index(statement, "?") {
		tb.Fatalf("typed-runtime invalid JSON = %T %v", err, err)
	}

	document := `{"id":"stable"}`
	args := []any{&document}
	for range 3 {
		result, err := prepared.Exec(context.Background(), args)
		if err != nil || result.RowsAffected != 0 {
			tb.Fatalf("warm result=%+v err=%v", result, err)
		}
	}
	tb.Cleanup(func() {
		if err := prepared.Close(); err != nil {
			tb.Error(err)
		}
	})
	return prepared, args
}

func TestPreparedInsertSelectValuesDoNothingWarmAllocations(t *testing.T) {
	prepared, args := preparedInsertSelectValuesDoNothingWarm(t)
	ctx := context.Background()
	var result Result
	var runErr error
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(200, func() {
			result, runErr = prepared.Exec(ctx, args)
		})
		if runErr != nil || result.RowsAffected != 0 {
			t.Fatalf("result=%+v err=%v", result, runErr)
		}
		if allocs != 0 {
			t.Fatalf(
				"warmed direct-session INSERT VALUES source allocated %.2f times, want zero",
				allocs,
			)
		}
	}
}

func TestPreparedInsertSelectNestedValuesDoNothingWarmAllocations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "insert-select-nested-values-alloc.vdb")
	database, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	for _, statement := range []string{
		`CREATE TABLE nested_alloc_target (id STRING PRIMARY KEY)`,
		`INSERT INTO nested_alloc_target VALUES ('{"id":"stable"}')`,
	} {
		prepared := runtimePrepare(t, session, statement)
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		if err := prepared.Close(); err != nil {
			t.Fatal(err)
		}
	}
	statement := `INSERT INTO nested_alloc_target ` +
		`WITH supplied(doc) AS ((VALUES (?))) ` +
		`SELECT doc FROM supplied ON CONFLICT DO NOTHING`
	prepared := runtimePrepare(t, session, statement)
	defer prepared.Close()
	if prepared.ParamKind(0) != ParamDocument ||
		prepared.ParamPosition(0) != strings.Index(statement, "?") {
		t.Fatalf("nested allocation metadata = %s/%d",
			prepared.ParamKind(0), prepared.ParamPosition(0))
	}
	document := `{"id":"stable"}`
	args := []any{&document}
	for range 3 {
		result, err := prepared.Exec(context.Background(), args)
		if err != nil || result.RowsAffected != 0 {
			t.Fatalf("warm result=%+v err=%v", result, err)
		}
	}
	var result Result
	var runErr error
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(200, func() {
			result, runErr = prepared.Exec(context.Background(), args)
		})
		if runErr != nil || result.RowsAffected != 0 {
			t.Fatalf("result=%+v err=%v", result, runErr)
		}
		if allocs != 0 {
			t.Fatalf("warmed nested VALUES INSERT allocated %.2f times, want zero", allocs)
		}
	}
}

func TestInsertSelectDocumentLineageAbsentValuesExecutionAllocatesZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "values-scalar-absent-alloc.vdb")
	database, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	prepared := runtimePrepare(t, session, `VALUES (?)`)
	defer prepared.Close()
	if prepared.ParamKind(0) != ParamScalar || prepared.ParamPosition(0) != -1 {
		t.Fatalf("standalone VALUES metadata = %s/%d, want scalar/-1",
			prepared.ParamKind(0), prepared.ParamPosition(0))
	}
	args := []any{"still scalar"}
	var cursor Cursor
	for range 3 {
		if err := prepared.QueryInto(context.Background(), args, &cursor); err != nil {
			t.Fatal(err)
		}
		if err := cursor.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var runErr error
	if !raceDetectorEnabled() {
		allocs := testing.AllocsPerRun(200, func() {
			runErr = prepared.QueryInto(context.Background(), args, &cursor)
			if runErr == nil {
				runErr = cursor.Close()
			}
		})
		if runErr != nil {
			t.Fatal(runErr)
		}
		if allocs != 0 {
			t.Fatalf("standalone VALUES absent path allocated %.2f times, want zero", allocs)
		}
	}
}

func BenchmarkPreparedInsertSelectValuesDoNothingWarm(b *testing.B) {
	prepared, args := preparedInsertSelectValuesDoNothingWarm(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := prepared.Exec(ctx, args)
		if err != nil || result.RowsAffected != 0 {
			b.Fatalf("result=%+v err=%v", result, err)
		}
	}
}

func BenchmarkPreparedInsertSelectDoNothingWarm(b *testing.B) {
	prepared := preparedInsertSelectDoNothingWarm(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := prepared.Exec(ctx, nil)
		if err != nil || result.RowsAffected != 0 {
			b.Fatalf("result=%+v err=%v", result, err)
		}
	}
}

func BenchmarkPreparedInsertValuesAbsentSourceWarm(b *testing.B) {
	database, err := Open(filepath.Join(b.TempDir(), "insert-values-bench.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer database.Close()
	session, err := database.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer session.Close()
	for _, statement := range []string{
		`CREATE TABLE bench_target (id STRING PRIMARY KEY)`,
		`INSERT INTO bench_target VALUES ('{"id":"a"}')`,
	} {
		prepared, err := session.Prepare(context.Background(), statement)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := prepared.Exec(context.Background(), nil); err != nil {
			b.Fatal(err)
		}
		prepared.Close()
	}
	prepared, err := session.Prepare(
		context.Background(),
		`INSERT INTO bench_target VALUES (?) ON CONFLICT DO NOTHING`,
	)
	if err != nil {
		b.Fatal(err)
	}
	defer prepared.Close()
	args := []any{`{"id":"a"}`}
	for range 3 {
		if _, err := prepared.Exec(context.Background(), args); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := prepared.Exec(context.Background(), args)
		if err != nil || result.RowsAffected != 0 {
			b.Fatalf("result=%+v err=%v", result, err)
		}
	}
}
