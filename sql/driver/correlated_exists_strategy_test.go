package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
)

func correlatedExistsRuntimePrepare(
	t testing.TB,
	session *Session,
	statement string,
) *Prepared {
	t.Helper()
	prepared, err := session.Prepare(context.Background(), statement)
	if err != nil {
		t.Fatalf("prepare %s: %v", statement, err)
	}
	t.Cleanup(func() { _ = prepared.Close() })
	return prepared
}

func correlatedExistsRuntimeExec(
	t testing.TB,
	session *Session,
	statement string,
	args []any,
) {
	t.Helper()
	prepared, err := session.Prepare(context.Background(), statement)
	if err != nil {
		t.Fatalf("prepare %s: %v", statement, err)
	}
	if _, err := prepared.Exec(context.Background(), args); err != nil {
		_ = prepared.Close()
		t.Fatalf("execute %s: %v", statement, err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatalf("close %s: %v", statement, err)
	}
}

type correlatedExistsExplainAnalysis struct {
	Rows            int    `json:"rows"`
	RowsTotal       uint64 `json:"rows_total"`
	RowsScanned     uint64 `json:"rows_scanned"`
	IndexBounded    bool   `json:"index_bounded"`
	IndexLookups    int    `json:"index_lookups"`
	JoinMemberships int    `json:"join_memberships"`
	JoinLookups     int    `json:"join_lookups"`
	JoinBuilds      int    `json:"join_builds"`
	JoinPairs       uint64 `json:"join_pairs"`
}

type correlatedExistsExplainDocument struct {
	Plan struct {
		Joins []struct {
			AccessPath string `json:"access_path"`
		} `json:"joins"`
		Analyze *correlatedExistsExplainAnalysis `json:"analyze"`
	} `json:"plan"`
}

func correlatedExistsRuntimeExplainAnalyze(
	t testing.TB,
	session *Session,
	statement string,
) correlatedExistsExplainDocument {
	t.Helper()
	prepared, err := session.Prepare(context.Background(), "EXPLAIN ANALYZE "+statement)
	if err != nil {
		t.Fatalf("prepare EXPLAIN ANALYZE: %v", err)
	}
	defer func() {
		if closeErr := prepared.Close(); closeErr != nil {
			t.Errorf("close EXPLAIN ANALYZE: %v", closeErr)
		}
	}()
	cursor, err := prepared.Query(context.Background(), nil)
	if err != nil {
		t.Fatalf("execute EXPLAIN ANALYZE: %v", err)
	}
	if cursor == nil {
		t.Fatal("EXPLAIN ANALYZE returned a nil cursor")
	}
	if !cursor.Next() {
		_ = cursor.Close()
		t.Fatal("EXPLAIN ANALYZE returned no plan row")
	}
	plan, ok := cursor.Cell(0).Text()
	if !ok {
		_ = cursor.Close()
		t.Fatalf("EXPLAIN ANALYZE cell = %s, want text", cursor.Cell(0).JSON())
	}
	if cursor.Next() {
		_ = cursor.Close()
		t.Fatal("EXPLAIN ANALYZE returned more than one plan row")
	}
	if closeErr := cursor.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	var document correlatedExistsExplainDocument
	if err := json.Unmarshal([]byte(plan), &document); err != nil {
		t.Fatalf("decode EXPLAIN ANALYZE %q: %v", plan, err)
	}
	if document.Plan.Analyze == nil {
		t.Fatalf("EXPLAIN ANALYZE omitted measured statistics: %s", plan)
	}
	return document
}

func TestCorrelatedExistsDirectDurableStrategiesAndZeroAllocation(t *testing.T) {
	database, session := openRuntimeSession(t)
	// This test is about the row executor and its indexes.
	session.conn.exec.Options.RowExecutor = true
	defer database.Close()
	defer session.Close()
	for _, statement := range []string{
		`CREATE TABLE ce_stats_outer (id STRING PRIMARY KEY, match_key STRING)`,
		`CREATE INDEX ce_stats_outer_match ON ce_stats_outer (match_key)`,
		`CREATE TABLE ce_stats_inner (id STRING PRIMARY KEY, match_key STRING, active BOOL)`,
		`INSERT INTO ce_stats_outer VALUES ` +
			`('{"id":"a","match_key":"x"}'),` +
			`('{"id":"b","match_key":"y"}'),` +
			`('{"id":"c","match_key":"none"}')`,
		`INSERT INTO ce_stats_inner VALUES ` +
			`('{"id":"i1","match_key":"x","active":true}'),` +
			`('{"id":"i2","match_key":"x","active":true}'),` +
			`('{"id":"i3","match_key":"y","active":true}')`,
	} {
		correlatedExistsRuntimeExec(t, session, statement, nil)
	}
	const scalarSQL = `
		SELECT o.id FROM ce_stats_outer AS o WHERE EXISTS (
			SELECT 1 FROM ce_stats_inner AS i
			WHERE i.match_key = o.match_key AND i.active = TRUE
		) ORDER BY o.id`
	prepared := correlatedExistsRuntimePrepare(t, session, scalarSQL)
	if !prepared.statement.usesDirectDurableCatalog() {
		t.Fatal("decorrelated EXISTS did not select the coherent direct durable catalog")
	}

	ctx := context.Background()
	var cursor Cursor
	run := func() {
		if err := prepared.QueryInto(ctx, nil, &cursor); err != nil {
			panic(err)
		}
		rows := 0
		for cursor.Next() {
			rows++
		}
		if rows != 2 {
			panic(fmt.Sprintf("decorrelated EXISTS returned %d rows, want 2", rows))
		}
		if err := cursor.Close(); err != nil {
			panic(err)
		}
	}
	run()
	scalarPlan := correlatedExistsRuntimeExplainAnalyze(t, session, scalarSQL)
	if len(scalarPlan.Plan.Joins) != 1 ||
		scalarPlan.Plan.Joins[0].AccessPath != "decorrelated-exists-semi" {
		t.Fatalf("scalar correlated plan = %+v, want one decorrelated EXISTS semi-join",
			scalarPlan.Plan.Joins)
	}
	stats := scalarPlan.Plan.Analyze
	if !stats.IndexBounded || stats.IndexLookups == 0 {
		t.Fatalf("scalar-only correlation did not use the safe outer exact index: %+v", stats)
	}
	if stats.JoinMemberships+stats.JoinLookups != 1 ||
		stats.JoinBuilds != 0 || stats.JoinPairs != 0 {
		t.Fatalf("decorrelated EXISTS was not one fan-out-free adaptive semi-join: %+v", stats)
	}
	if allocs := testing.AllocsPerRun(200, run); allocs != 0 {
		t.Fatalf("warmed decorrelated EXISTS allocated %.2f times, want zero", allocs)
	}

	const scalarAntiSQL = `
		SELECT o.id FROM ce_stats_outer AS o WHERE NOT EXISTS (
			SELECT 1 FROM ce_stats_inner AS i
			WHERE i.match_key = o.match_key AND i.active = TRUE
		) ORDER BY o.id`
	anti := correlatedExistsRuntimePrepare(t, session, scalarAntiSQL)
	if !anti.statement.usesDirectDurableCatalog() {
		t.Fatal("decorrelated NOT EXISTS did not select the coherent direct durable catalog")
	}
	var antiCursor Cursor
	runAnti := func() {
		if err := anti.QueryInto(ctx, nil, &antiCursor); err != nil {
			panic(err)
		}
		rows := 0
		for antiCursor.Next() {
			rows++
		}
		if rows != 1 {
			panic(fmt.Sprintf("decorrelated NOT EXISTS returned %d rows, want 1", rows))
		}
		if err := antiCursor.Close(); err != nil {
			panic(err)
		}
	}
	runAnti()
	antiPlan := correlatedExistsRuntimeExplainAnalyze(t, session, scalarAntiSQL)
	if len(antiPlan.Plan.Joins) != 1 ||
		antiPlan.Plan.Joins[0].AccessPath != "decorrelated-exists-anti" {
		t.Fatalf("scalar anti plan = %+v, want one decorrelated EXISTS anti-join",
			antiPlan.Plan.Joins)
	}
	antiStats := antiPlan.Plan.Analyze
	if antiStats.JoinMemberships+antiStats.JoinLookups != 1 ||
		antiStats.JoinBuilds != 0 || antiStats.JoinPairs != 0 {
		t.Fatalf("decorrelated NOT EXISTS was not one fan-out-free adaptive anti-join: %+v",
			antiStats)
	}
	if allocs := testing.AllocsPerRun(200, runAnti); allocs != 0 {
		t.Fatalf("warmed decorrelated NOT EXISTS allocated %.2f times, want zero", allocs)
	}

	for _, statement := range []string{
		`CREATE TABLE ce_stats_container_outer (id STRING PRIMARY KEY, match_key ANY)`,
		`CREATE INDEX ce_stats_container_match ON ce_stats_container_outer (match_key)`,
		`CREATE TABLE ce_stats_container_inner (id STRING PRIMARY KEY, match_key ANY)`,
		`INSERT INTO ce_stats_container_outer VALUES ` +
			`('{"id":"a_match","match_key":"x"}'),` +
			`('{"id":"b_match","match_key":"y"}'),` +
			`('{"id":"c_unmatched","match_key":"none"}'),` +
			`('{"id":"d_missing"}')`,
		`INSERT INTO ce_stats_container_inner VALUES ` +
			`('{"id":"i_x","match_key":"x"}'),` +
			`('{"id":"i_y","match_key":"y"}')`,
	} {
		correlatedExistsRuntimeExec(t, session, statement, nil)
	}
	const containerSQL = `
		SELECT o.id FROM ce_stats_container_outer AS o WHERE EXISTS (
			SELECT 1 FROM ce_stats_container_inner AS i
			WHERE i.match_key = o.match_key
		) ORDER BY o.id`
	container := correlatedExistsRuntimePrepare(t, session, containerSQL)
	if !container.statement.usesDirectDurableCatalog() {
		t.Fatal("container decorrelation did not retain the direct durable catalog")
	}
	containerWant := [...]string{"a_match", "b_match"}
	var containerCursor Cursor
	runContainer := func() {
		if err := container.QueryInto(ctx, nil, &containerCursor); err != nil {
			panic(err)
		}
		rows := 0
		for containerCursor.Next() {
			id, ok := containerCursor.Cell(0).Text()
			if !ok || rows >= len(containerWant) || id != containerWant[rows] {
				panic(fmt.Sprintf("container row %d = %q/%t", rows, id, ok))
			}
			rows++
		}
		if rows != len(containerWant) {
			panic(fmt.Sprintf("container decorrelation returned %d rows, want %d",
				rows, len(containerWant)))
		}
		if err := containerCursor.Close(); err != nil {
			panic(err)
		}
	}
	runContainer()
	containerPlan := correlatedExistsRuntimeExplainAnalyze(t, session, containerSQL)
	if len(containerPlan.Plan.Joins) != 1 ||
		containerPlan.Plan.Joins[0].AccessPath != "decorrelated-exists-semi" {
		t.Fatalf("container correlated plan = %+v, want one decorrelated EXISTS semi-join",
			containerPlan.Plan.Joins)
	}
	containerStats := containerPlan.Plan.Analyze
	if containerStats.IndexBounded || containerStats.IndexLookups != 0 {
		t.Fatalf("container membership unsafely bounded/probed the outer index: %+v", containerStats)
	}
	if containerStats.RowsScanned != containerStats.RowsTotal || containerStats.RowsTotal != 4 {
		t.Fatalf("schemaless membership did not answer from one complete outer scan: %+v", containerStats)
	}
	if containerStats.JoinMemberships+containerStats.JoinLookups != 1 ||
		containerStats.JoinBuilds != 0 || containerStats.JoinPairs != 0 {
		t.Fatalf("container EXISTS was not one fan-out-free adaptive semi-join: %+v", containerStats)
	}
	if allocs := testing.AllocsPerRun(200, runContainer); allocs != 0 {
		t.Fatalf("warmed container decorrelation allocated %.2f times, want zero", allocs)
	}

	const containerAntiSQL = `
		SELECT o.id FROM ce_stats_container_outer AS o WHERE NOT EXISTS (
			SELECT 1 FROM ce_stats_container_inner AS i
			WHERE i.match_key = o.match_key
		) ORDER BY o.id`
	containerAnti := correlatedExistsRuntimePrepare(t, session, containerAntiSQL)
	if !containerAnti.statement.usesDirectDurableCatalog() {
		t.Fatal("container anti-decorrelation did not retain the direct durable catalog")
	}
	containerAntiWant := [...]string{"c_unmatched", "d_missing"}
	var containerAntiCursor Cursor
	runContainerAnti := func() {
		if err := containerAnti.QueryInto(ctx, nil, &containerAntiCursor); err != nil {
			panic(err)
		}
		rows := 0
		for containerAntiCursor.Next() {
			id, ok := containerAntiCursor.Cell(0).Text()
			if !ok || rows >= len(containerAntiWant) || id != containerAntiWant[rows] {
				panic(fmt.Sprintf("container anti row %d = %q/%t", rows, id, ok))
			}
			rows++
		}
		if rows != len(containerAntiWant) {
			panic(fmt.Sprintf("container anti returned %d rows, want %d",
				rows, len(containerAntiWant)))
		}
		if err := containerAntiCursor.Close(); err != nil {
			panic(err)
		}
	}
	runContainerAnti()
	containerAntiPlan := correlatedExistsRuntimeExplainAnalyze(t, session, containerAntiSQL)
	if len(containerAntiPlan.Plan.Joins) != 1 ||
		containerAntiPlan.Plan.Joins[0].AccessPath != "decorrelated-exists-anti" {
		t.Fatalf("container anti plan = %+v, want one decorrelated EXISTS anti-join",
			containerAntiPlan.Plan.Joins)
	}
	containerAntiStats := containerAntiPlan.Plan.Analyze
	if containerAntiStats.IndexBounded || containerAntiStats.IndexLookups != 0 ||
		containerAntiStats.RowsScanned != containerAntiStats.RowsTotal ||
		containerAntiStats.RowsTotal != 4 ||
		containerAntiStats.JoinMemberships+containerAntiStats.JoinLookups != 1 ||
		containerAntiStats.JoinBuilds != 0 || containerAntiStats.JoinPairs != 0 {
		t.Fatalf("container NOT EXISTS plan was not one full-scan adaptive anti-join: %+v",
			containerAntiStats)
	}
	if allocs := testing.AllocsPerRun(200, runContainerAnti); allocs != 0 {
		t.Fatalf("warmed container NOT EXISTS allocated %.2f times, want zero", allocs)
	}
}

func BenchmarkCorrelatedExistsDecorrelated(b *testing.B) {
	database, err := Open(filepath.Join(b.TempDir(), "catalog.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = database.Close() })
	session, err := database.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = session.Close() })
	for _, statement := range []string{
		`CREATE TABLE ce_bench_outer (id STRING PRIMARY KEY, match_key STRING)`,
		`CREATE INDEX ce_bench_outer_match ON ce_bench_outer (match_key)`,
		`CREATE TABLE ce_bench_inner (id STRING PRIMARY KEY, match_key STRING, active BOOL)`,
	} {
		correlatedExistsRuntimeExec(b, session, statement, nil)
	}
	insertOuter := correlatedExistsRuntimePrepare(b, session,
		`INSERT INTO ce_bench_outer VALUES (?)`)
	for i := 0; i < 128; i++ {
		if _, err := insertOuter.Exec(context.Background(), []any{fmt.Sprintf(
			`{"id":"o%03d","match_key":"k%02d"}`, i, i%32)}); err != nil {
			b.Fatal(err)
		}
	}
	insertInner := correlatedExistsRuntimePrepare(b, session,
		`INSERT INTO ce_bench_inner VALUES (?)`)
	for i := 0; i < 32; i++ {
		if _, err := insertInner.Exec(context.Background(), []any{fmt.Sprintf(
			`{"id":"i%02d","match_key":"k%02d","active":true}`, i, i)}); err != nil {
			b.Fatal(err)
		}
	}
	const benchmarkSQL = `
		SELECT o.id FROM ce_bench_outer AS o WHERE EXISTS (
			SELECT 1 FROM ce_bench_inner AS i
			WHERE i.match_key = o.match_key AND i.active = TRUE
		)`
	prepared := correlatedExistsRuntimePrepare(b, session, benchmarkSQL)
	if !prepared.statement.usesDirectDurableCatalog() {
		b.Fatal("benchmark did not select the direct durable catalog")
	}
	ctx := context.Background()
	var cursor Cursor
	run := func() {
		if err := prepared.QueryInto(ctx, nil, &cursor); err != nil {
			b.Fatal(err)
		}
		rows := 0
		for cursor.Next() {
			rows++
		}
		if rows != 128 {
			b.Fatalf("rows = %d, want 128", rows)
		}
		if err := cursor.Close(); err != nil {
			b.Fatal(err)
		}
	}
	run()
	plan := correlatedExistsRuntimeExplainAnalyze(b, session, benchmarkSQL)
	stats := plan.Plan.Analyze
	if !stats.IndexBounded || stats.IndexLookups == 0 ||
		stats.JoinMemberships+stats.JoinLookups != 1 ||
		stats.JoinBuilds != 0 || stats.JoinPairs != 0 {
		b.Fatalf("unexpected decorrelated plan statistics: %+v", stats)
	}
	b.ReportAllocs()
	b.ReportMetric(128, "outer-rows/op")
	b.ResetTimer()
	for b.Loop() {
		run()
	}
}
