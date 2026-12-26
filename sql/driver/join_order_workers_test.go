package driver

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func openBenchSession(tb testing.TB, name string) (*Database, *Session) {
	tb.Helper()
	database, err := Open(filepath.Join(tb.TempDir(), name))
	if err != nil {
		tb.Fatal(err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		_ = database.Close()
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_ = session.Close()
		_ = database.Close()
	})
	return database, session
}

func execSessionSQL(tb testing.TB, session *Session, sqlText string) {
	tb.Helper()
	p, err := session.Prepare(context.Background(), sqlText)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sqlText, err)
	}
	defer p.Close()
	if _, err := p.Exec(context.Background(), nil); err != nil {
		tb.Fatalf("exec %q: %v", sqlText, err)
	}
}

func prepareBenchSQL(tb testing.TB, session *Session, sqlText string) *Prepared {
	tb.Helper()
	p, err := session.Prepare(context.Background(), sqlText)
	if err != nil {
		tb.Fatalf("prepare %q: %v", sqlText, err)
	}
	tb.Cleanup(func() { _ = p.Close() })
	return p
}

func TestCostBasedTwoWayInnerJoinPreservesSemanticsAndSwapsBuildSide(t *testing.T) {
	ctx := context.Background()
	_, session := openBenchSession(t, "join_opt_2way.vdb")

	execSessionSQL(t, session, `CREATE TABLE small_t (id INT PRIMARY KEY, tag TEXT)`)
	execSessionSQL(t, session, `CREATE TABLE big_t (id INT PRIMARY KEY, small_id INT, payload INT)`)

	// Populate small_t (20 rows) and big_t (2000 rows).
	for i := 0; i < 20; i++ {
		execSessionSQL(t, session,
			fmt.Sprintf(`INSERT INTO small_t VALUES ('{"id":%d,"tag":"t%02d"}')`, i, i))
	}
	var sb strings.Builder
	for base := 0; base < 2000; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO big_t VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"small_id":%d,"payload":%d}')`, id, id%20, id*3)
		}
		execSessionSQL(t, session, sb.String())
	}

	// Verify fallback without ANALYZE (exact table row count) AND with ANALYZE.
	for _, phase := range []string{"without_analyze", "with_analyze"} {
		if phase == "with_analyze" {
			execSessionSQL(t, session, `ANALYZE`)
		}
		t.Run(phase, func(t *testing.T) {
			// small_t INNER JOIN big_t: planner must swap driving table to big_t
			// so small_t (20 rows) is the hash-join build side!
			smallFirstSQL := `
				SELECT s.tag, b.payload
				FROM small_t AS s
				INNER JOIN big_t AS b ON s.id = b.small_id
				WHERE s.id = 7 AND b.payload < 100
				ORDER BY b.payload ASC`
			pSmallFirst := prepareBenchSQL(t, session, smallFirstSQL)

			if plan := explainPrepared(t, pSmallFirst); !strings.Contains(plan, `"build_side":"left"`) {
				t.Fatalf("small INNER JOIN big does not build small: %s", plan)
			}
			// Column headers MUST preserve authored order & spelling!
			wantCols := []string{"tag", "b.payload"}
			if gotCols := pSmallFirst.statement.query.Columns(); !reflect.DeepEqual(gotCols, wantCols) {
				t.Fatalf("Columns() = %v, want %v", gotCols, wantCols)
			}

			bigFirstSQL := `
				SELECT s.tag, b.payload
				FROM big_t AS b
				INNER JOIN small_t AS s ON b.small_id = s.id
				WHERE s.id = 7 AND b.payload < 100
				ORDER BY b.payload ASC`
			pBigFirst := prepareBenchSQL(t, session, bigFirstSQL)
			if plan := explainPrepared(t, pBigFirst); !strings.Contains(plan, `"build_side":"right"`) {
				t.Fatalf("big INNER JOIN small does not build small: %s", plan)
			}

			collect := func(p *Prepared) [][]string {
				cur, err := p.Query(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer cur.Close()
				var rows [][]string
				for cur.Next() {
					rows = append(rows, []string{cur.Cell(0).String(), cur.Cell(1).String()})
				}
				return rows
			}
			got1 := collect(pSmallFirst)
			got2 := collect(pBigFirst)
			if len(got1) == 0 || !reflect.DeepEqual(got1, got2) {
				t.Fatalf("row mismatch: smallFirst=%v bigFirst=%v", got1, got2)
			}

			// LEFT JOIN must NEVER swap driving side!
			leftSQL := `
				SELECT s.id, b.id
				FROM small_t AS s
				LEFT JOIN big_t AS b ON s.id = b.small_id AND b.id = -1
				ORDER BY s.id ASC`
			pLeft := prepareBenchSQL(t, session, leftSQL)
			if got := pLeft.statement.query.Table(); got != "small_t" {
				t.Fatalf("small LEFT JOIN big driving table = %q, want small_t", got)
			}
			cur, err := pLeft.Query(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for cur.Next() {
				count++
			}
			_ = cur.Close()
			if count != 20 {
				t.Fatalf("LEFT JOIN preserved %d rows, want 20", count)
			}
		})
	}
}

func TestCostBasedNWayInnerJoinWithOuterJoinBarrier(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE fact (id INT PRIMARY KEY, dim_id INT, val INT)`,
		`CREATE TABLE dim (id INT PRIMARY KEY, grp_id INT, label TEXT)`,
		`CREATE TABLE grp (id INT PRIMARY KEY, name TEXT)`,
		`CREATE TABLE extra (id INT PRIMARY KEY, fact_id INT, note TEXT)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO grp VALUES ('{"id":%d,"name":"g%d"}')`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 25; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO dim VALUES ('{"id":%d,"grp_id":%d,"label":"d%d"}')`, i, i%5, i)); err != nil {
			t.Fatal(err)
		}
	}
	var fb strings.Builder
	for base := 0; base < 500; base += 50 {
		fb.Reset()
		fb.WriteString(`INSERT INTO fact VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				fb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&fb, `('{"id":%d,"dim_id":%d,"val":%d}')`, id, id%25, id)
		}
		if _, err := db.Exec(fb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO extra VALUES ('{"id":1,"fact_id":0,"note":"hit"}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`ANALYZE`); err != nil {
		t.Fatal(err)
	}

	// Leading 3-way INNER JOIN (fact -> dim -> grp) reordered to grp -> dim -> fact,
	// followed by LEFT JOIN extra barrier!
	querySQL := `
		SELECT f.id, d.label, g.name, e.note
		FROM fact AS f
		INNER JOIN dim AS d ON f.dim_id = d.id
		INNER JOIN grp AS g ON d.grp_id = g.id
		LEFT JOIN extra AS e ON f.id = e.fact_id
		WHERE g.name = 'g0' AND f.id < 30
		ORDER BY f.id ASC`

	rows, err := db.Query(querySQL)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var id int
		var label, name string
		var note stdsql.NullString
		if err := rows.Scan(&id, &label, &name, &note); err != nil {
			t.Fatal(err)
		}
		noteStr := "NULL"
		if note.Valid {
			noteStr = note.String
		}
		got = append(got, fmt.Sprintf("%d:%s:%s:%s", id, label, name, noteStr))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	// f.id in [0..29] where (f.id % 25) % 5 == 0 -> f.id in {0, 5, 10, 15, 20, 25}.
	// Only f.id == 0 has extra.note = 'hit'.
	want := []string{
		"0:d0:g0:hit",
		"5:d5:g0:NULL",
		"10:d10:g0:NULL",
		"15:d15:g0:NULL",
		"20:d20:g0:NULL",
		"25:d0:g0:NULL",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("N-way INNER + LEFT barrier rows =\n  %v\nwant:\n  %v", got, want)
	}
}

func TestDynamicQueryWorkersScalingAndPointQueryOverhead(t *testing.T) {
	// Unit-check the heuristic directly.
	if w := driverDynamicWorkers(driverQueryWorkers, 100, false); w != 1 {
		t.Fatalf("small scan workers = %d, want 1", w)
	}
	if w := driverDynamicWorkers(driverQueryWorkers, 100000, true); w != 1 {
		t.Fatalf("point read workers = %d, want 1", w)
	}
	if w := driverDynamicWorkers(3, 100000, false); w != 3 {
		t.Fatalf("explicit override workers = %d, want 3", w)
	}
	wantLarge := runtime.GOMAXPROCS(0)
	if wantLarge > driverMaxAutoWorkers {
		wantLarge = driverMaxAutoWorkers
	}
	if wantLarge < 1 {
		wantLarge = 1
	}
	if w := driverDynamicWorkers(driverQueryWorkers, 50000, false); w != wantLarge {
		t.Fatalf("large scan workers = %d, want %d", w, wantLarge)
	}

	// End-to-end execution check: point query uses 1 worker, large scan scales up
	// and restores connection default Workers back to 1.
	ctx := context.Background()
	_, session := openBenchSession(t, "dynamic_workers.vdb")

	execSessionSQL(t, session, `CREATE TABLE big_scan (id INT PRIMARY KEY, grp INT, v INT)`)
	const totalRows = 6000
	var b strings.Builder
	for base := 0; base < totalRows; base += 50 {
		b.Reset()
		b.WriteString(`INSERT INTO big_scan VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&b, `('{"id":%d,"grp":%d,"v":%d}')`, id, id%10, id)
		}
		execSessionSQL(t, session, b.String())
	}

	// 1. Point query must stay at 1 worker.
	pointStmt := prepareBenchSQL(t, session, `SELECT v FROM big_scan WHERE id = 42`)
	cur, err := pointStmt.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() || cur.Cell(0).String() != "42" || cur.Next() {
		t.Fatal("point query returned wrong result")
	}
	_ = cur.Close()
	if session.conn.exec.Options.Workers != driverQueryWorkers {
		t.Fatalf("connection workers after point query = %d, want 1", session.conn.exec.Options.Workers)
	}

	// This test is about the row executor and its workers.
	session.conn.exec.Options.RowExecutor = true

	// 2. Large filtered aggregation scan scales up dynamically via the batched
	// parallel worker pool when GOMAXPROCS > 1 and restores connection default Workers == 1.
	// HAVING keeps this query on the batched parallel executor rather than the
	// single-threaded VRS1 fixed-schema fast path.
	aggStmt := prepareBenchSQL(t, session, `SELECT grp, COUNT(*), SUM(v) FROM big_scan WHERE v > 100 GROUP BY grp HAVING COUNT(*) > 0 ORDER BY grp`)
	cur, err = aggStmt.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	groups := 0
	for cur.Next() {
		groups++
	}
	_ = cur.Close()
	if groups != 10 {
		t.Fatalf("groups = %d, want 10", groups)
	}
	if session.conn.exec.Options.Workers != driverQueryWorkers {
		t.Fatalf("connection workers after large scan = %d, want 1", session.conn.exec.Options.Workers)
	}
	if runtime.GOMAXPROCS(0) > 1 && session.conn.exec.Stats.Workers <= 1 {
		t.Fatalf("large scan used %d worker(s) with GOMAXPROCS=%d, want >1",
			session.conn.exec.Stats.Workers, runtime.GOMAXPROCS(0))
	}

	// 3. Cancellation under dynamic parallel workers must succeed cleanly.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := aggStmt.Query(cancelCtx, nil); err == nil {
		t.Fatal("expected canceled context to fail query")
	}
	if session.conn.exec.Options.Workers != driverQueryWorkers {
		t.Fatalf("connection workers after canceled query = %d, want 1", session.conn.exec.Options.Workers)
	}
}

func BenchmarkDynamicWorkersLargeScanAggregation(b *testing.B) {
	ctx := context.Background()
	_, session := openBenchSession(b, "bench_workers.vdb")

	execSessionSQL(b, session, `CREATE TABLE items (id INT PRIMARY KEY, grp INT, amount INT)`)
	const totalRows = 20000
	var sb strings.Builder
	for base := 0; base < totalRows; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO items VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"grp":%d,"amount":%d}')`, id, id%16, (id*7)%1000)
		}
		execSessionSQL(b, session, sb.String())
	}

	stmt := prepareBenchSQL(b, session, `SELECT grp, COUNT(*), SUM(amount) FROM items WHERE amount > 200 GROUP BY grp ORDER BY grp`)

	b.Run("dynamic_workers", func(b *testing.B) {
		var cur Cursor
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := stmt.QueryInto(ctx, nil, &cur); err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			if err := cur.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("single_worker_baseline", func(b *testing.B) {
		prev := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prev)
		var cur Cursor
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := stmt.QueryInto(ctx, nil, &cur); err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			if err := cur.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSkewedInnerJoinBuildSideSelection(b *testing.B) {
	ctx := context.Background()
	_, session := openBenchSession(b, "bench_join_skew.vdb")

	execSessionSQL(b, session, `CREATE TABLE small_dim (id INT PRIMARY KEY, name TEXT)`)
	execSessionSQL(b, session, `CREATE TABLE big_fact (id INT PRIMARY KEY, dim_id INT, amount INT)`)

	var sb strings.Builder
	sb.WriteString(`INSERT INTO small_dim VALUES `)
	for i := 0; i < 32; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `('{"id":%d,"name":"d%02d"}')`, i, i)
	}
	execSessionSQL(b, session, sb.String())
	for base := 0; base < 10000; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO big_fact VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"dim_id":%d,"amount":%d}')`, id, id%500, id)
		}
		execSessionSQL(b, session, sb.String())
	}
	execSessionSQL(b, session, `ANALYZE`)

	smallFirst := prepareBenchSQL(b, session, `
		SELECT s.name, SUM(f.amount)
		FROM small_dim AS s
		INNER JOIN big_fact AS f ON s.id = f.dim_id
		GROUP BY s.name`)

	bigFirst := prepareBenchSQL(b, session, `
		SELECT s.name, SUM(f.amount)
		FROM big_fact AS f
		INNER JOIN small_dim AS s ON f.dim_id = s.id
		GROUP BY s.name`)

	for _, tc := range []struct {
		name string
		stmt *Prepared
	}{
		{"small_INNER_JOIN_big", smallFirst},
		{"big_INNER_JOIN_small", bigFirst},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var cur Cursor
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := tc.stmt.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
				if err := cur.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSmallPointQueryNoRegression(b *testing.B) {
	ctx := context.Background()
	_, session := openBenchSession(b, "bench_point.vdb")

	execSessionSQL(b, session, `CREATE TABLE kv (id INT PRIMARY KEY, v INT)`)
	var sb strings.Builder
	for base := 0; base < 200; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO kv VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"v":%d}')`, id, id*10)
		}
		execSessionSQL(b, session, sb.String())
	}

	stmt := prepareBenchSQL(b, session, `SELECT v FROM kv WHERE id = ?`)
	args := []any{int64(42)}
	var cur Cursor
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stmt.QueryInto(ctx, args, &cur); err != nil {
			b.Fatal(err)
		}
		for cur.Next() {
		}
		if err := cur.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func explainPrepared(t *testing.T, p *Prepared) string {
	t.Helper()
	plan, err := p.statement.query.Explain()
	if err != nil {
		t.Fatal(err)
	}
	return string(plan)
}

// TestCostBasedTwoWayInnerJoinPreservesSpecBufColumnNames verifies that swapping
// a 2-way INNER JOIN never overwrites or corrupts immutable Go strings
// in s.Columns() backed by Statement.specBuf.
func TestCostBasedTwoWayInnerJoinPreservesSpecBufColumnNames(t *testing.T) {
	ctx := context.Background()
	_, session := openBenchSession(t, "join_specbuf_names.vdb")

	execSessionSQL(t, session, `CREATE TABLE small_s (id INT PRIMARY KEY, alpha TEXT, beta TEXT, gamma TEXT)`)
	execSessionSQL(t, session, `CREATE TABLE big_b (id INT PRIMARY KEY, sid INT, delta INT, epsilon INT)`)

	for i := 0; i < 5; i++ {
		execSessionSQL(t, session, fmt.Sprintf(
			`INSERT INTO small_s VALUES ('{"id":%d,"alpha":"a%d","beta":"b%d","gamma":"g%d"}')`, i, i, i, i))
	}
	var sb strings.Builder
	for base := 0; base < 400; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO big_b VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"sid":%d,"delta":%d,"epsilon":%d}')`, id, id%5, id, id*2)
		}
		execSessionSQL(t, session, sb.String())
	}
	execSessionSQL(t, session, `ANALYZE`)

	// Multiple columns + aggregate header so later names live in specBuf's final
	// backing array before a swap re-lowers and writes over them if
	// specBuf is erroneously truncated to [:0].
	q := `
		SELECT s.alpha, s.beta, s.gamma, s.id, b.delta, b.epsilon, b.id, b.sid
		FROM small_s AS s
		INNER JOIN big_b AS b ON s.id = b.sid
		LIMIT 3`
	p := prepareBenchSQL(t, session, q)
	if plan := explainPrepared(t, p); !strings.Contains(plan, `"build_side":"left"`) {
		t.Fatalf("small INNER JOIN big does not build small: %s", plan)
	}
	wantCols := []string{"alpha", "beta", "gamma", "id", "b.delta", "b.epsilon", "b.id", "b.sid"}
	if gotCols := p.statement.query.Columns(); !reflect.DeepEqual(gotCols, wantCols) {
		t.Fatalf("Columns() corrupted after swapLegacyJoin: got %q, want %q", gotCols, wantCols)
	}
	cur, err := p.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("expected at least 1 row")
	}
}

// TestCostBasedNWayInnerJoinExplainReflectsReorderedPlan verifies that EXPLAIN
// and EXPLAIN ANALYZE on a reordered N-way inner join report the actual
// executed stage order, keys, build_side, and per-stage pair counts.
func TestCostBasedNWayInnerJoinExplainReflectsReorderedPlan(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(1)
	useRowExecutor(t, db)
	for _, stmt := range []string{
		`CREATE TABLE fact_e (id INT PRIMARY KEY, dim_id INT, val INT)`,
		`CREATE TABLE dim_e (id INT PRIMARY KEY, grp_id INT, label TEXT)`,
		`CREATE TABLE grp_e (id INT PRIMARY KEY, name TEXT)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO grp_e VALUES ('{"id":%d,"name":"g%d"}')`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO dim_e VALUES ('{"id":%d,"grp_id":%d,"label":"d%d"}')`, i, i%4, i)); err != nil {
			t.Fatal(err)
		}
	}
	var fb strings.Builder
	for base := 0; base < 400; base += 50 {
		fb.Reset()
		fb.WriteString(`INSERT INTO fact_e VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				fb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&fb, `('{"id":%d,"dim_id":%d,"val":%d}')`, id, id%20, id)
		}
		if _, err := db.Exec(fb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`ANALYZE`); err != nil {
		t.Fatal(err)
	}

	var planJSON string
	err := db.QueryRow(`
		EXPLAIN ANALYZE
		SELECT f.id, d.label, g.name
		FROM fact_e AS f
		INNER JOIN dim_e AS d ON f.dim_id = d.id
		INNER JOIN grp_e AS g ON d.grp_id = g.id`).Scan(&planJSON)
	if err != nil {
		t.Fatal(err)
	}

	var envelope struct {
		Plan struct {
			Joins []struct {
				Table     string  `json:"table"`
				BuildSide string  `json:"build_side"`
				Pairs     *uint64 `json:"pairs"`
				Keys      []struct {
					Left  string `json:"left"`
					Right string `json:"right"`
				} `json:"keys"`
			} `json:"joins"`
		} `json:"plan"`
	}
	if err := json.Unmarshal([]byte(planJSON), &envelope); err != nil {
		t.Fatalf("unmarshal EXPLAIN ANALYZE json: %v\n%s", err, planJSON)
	}
	plan := envelope.Plan
	if len(plan.Joins) != 2 {
		t.Fatalf("expected 2 join stages in EXPLAIN ANALYZE, got %d:\n%s", len(plan.Joins), planJSON)
	}
	// Reordered plan: dim_e (20) -> grp_e (4) -> fact_e (400).
	// Stage 0 joins dim_e with grp_e -> 20 pairs, built on right (grp_e, 4 <= 20).
	// Stage 1 joins (dim_e x grp_e, 20) with fact_e (400) -> 400 pairs, built on left (20 < 400).
	if plan.Joins[0].Table != "grp_e" || plan.Joins[1].Table != "fact_e" {
		t.Fatalf("EXPLAIN ANALYZE join stages = [%s, %s], want [grp_e, fact_e]\n%s",
			plan.Joins[0].Table, plan.Joins[1].Table, planJSON)
	}
	if plan.Joins[0].Pairs == nil || *plan.Joins[0].Pairs != 20 {
		t.Fatalf("stage 0 pairs = %v, want 20\n%s", plan.Joins[0].Pairs, planJSON)
	}
	if plan.Joins[1].Pairs == nil || *plan.Joins[1].Pairs != 400 {
		t.Fatalf("stage 1 pairs = %v, want 400\n%s", plan.Joins[1].Pairs, planJSON)
	}
	if plan.Joins[0].BuildSide != "right" || plan.Joins[1].BuildSide != "left" {
		t.Fatalf("build sides = [%s, %s], want [right, left]\n%s",
			plan.Joins[0].BuildSide, plan.Joins[1].BuildSide, planJSON)
	}
	if len(plan.Joins[0].Keys) != 1 || len(plan.Joins[1].Keys) != 1 ||
		plan.Joins[0].Keys[0].Left != "d.grp_id" || plan.Joins[0].Keys[0].Right != "g.id" ||
		plan.Joins[1].Keys[0].Left != "d.id" || plan.Joins[1].Keys[0].Right != "f.dim_id" {
		t.Fatalf("unexpected reordered stage keys: %+v\n%s", plan.Joins, planJSON)
	}
}

// TestCostBasedNWayInnerJoinMixedDerivedAndPhysical verifies an N-way inner
// join mixing a CTE / derived table (unknown stats) with physical tables that
// have ANALYZE stats preserves exact SQL semantics.
func TestCostBasedNWayInnerJoinMixedDerivedAndPhysical(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE m_big (id INT PRIMARY KEY, mid_id INT, v INT)`,
		`CREATE TABLE m_mid (id INT PRIMARY KEY, small_id INT, tag TEXT)`,
		`CREATE TABLE m_small (id INT PRIMARY KEY, code TEXT)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO m_small VALUES ('{"id":%d,"code":"c%d"}')`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 16; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO m_mid VALUES ('{"id":%d,"small_id":%d,"tag":"t%d"}')`, i, i%4, i)); err != nil {
			t.Fatal(err)
		}
	}
	var sb strings.Builder
	for base := 0; base < 200; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO m_big VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"mid_id":%d,"v":%d}')`, id, id%16, id)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`ANALYZE`); err != nil {
		t.Fatal(err)
	}

	rows, err := db.Query(`
		WITH filtered_mid AS (
			SELECT id, small_id, tag FROM m_mid WHERE id < 8
		)
		SELECT b.id, fm.tag, s.code
		FROM m_big AS b
		INNER JOIN filtered_mid AS fm ON b.mid_id = fm.id
		INNER JOIN m_small AS s ON fm.small_id = s.id
		WHERE s.code = 'c1' AND b.id < 40
		ORDER BY b.id ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var id int
		var tag, code string
		if err := rows.Scan(&id, &tag, &code); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%d:%s:%s", id, tag, code))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	// fm.id in [0..7] with fm.id % 4 == 1 -> fm.id in {1, 5}.
	// b.id < 40 with b.id % 16 in {1, 5} -> {1, 5, 17, 21, 33, 37}.
	want := []string{
		"1:t1:c1",
		"5:t5:c1",
		"17:t1:c1",
		"21:t5:c1",
		"33:t1:c1",
		"37:t5:c1",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed CTE+physical N-way join = %v, want %v", got, want)
	}
}

// TestDynamicQueryWorkersConcurrentPoolRace exercises simultaneous large scans
// and point queries across a database/sql pool with MaxOpenConns > 8 under -race.
func TestDynamicQueryWorkersConcurrentPoolRace(t *testing.T) {
	db := openTestDB(t)
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(12)

	if _, err := db.Exec(`CREATE TABLE conc_t (id INT PRIMARY KEY, grp INT, v INT)`); err != nil {
		t.Fatal(err)
	}
	const totalRows = 5000
	var sb strings.Builder
	for base := 0; base < totalRows; base += 50 {
		sb.Reset()
		sb.WriteString(`INSERT INTO conc_t VALUES `)
		for i := 0; i < 50; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			id := base + i
			fmt.Fprintf(&sb, `('{"id":%d,"grp":%d,"v":%d}')`, id, id%8, id)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 12)
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 3; iter++ {
				if worker%2 == 0 {
					var cnt, sum int64
					err := db.QueryRow(`SELECT COUNT(*), SUM(v) FROM conc_t WHERE grp = ?`, worker%8).Scan(&cnt, &sum)
					if err != nil {
						errCh <- err
						return
					}
					if cnt != totalRows/8 {
						errCh <- fmt.Errorf("worker %d: count=%d, want %d", worker, cnt, totalRows/8)
						return
					}
				} else {
					id := (worker*37 + iter) % totalRows
					var v int
					err := db.QueryRow(`SELECT v FROM conc_t WHERE id = ?`, id).Scan(&v)
					if err != nil {
						errCh <- err
						return
					}
					if v != id {
						errCh <- fmt.Errorf("worker %d: v=%d, want %d", worker, v, id)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// TestJoinsDoNotCopyTheirTables reads tables whose heap copy would exceed the
// default query memory.
func TestJoinsDoNotCopyTheirTables(t *testing.T) {
	db := openTestDB(t)
	for _, table := range []string{"parents", "children"} {
		if _, err := db.Exec(`CREATE TABLE ` + table + ` (id INT PRIMARY KEY, ref INT, pad TEXT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO ` + table + ` SELECT n, n % 500, repeat('x', 1500) FROM generate_series(1, 2000) AS g(n)`); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		sql  string
		want int
	}{
		{`SELECT count(*) FROM parents p JOIN children c ON c.ref = p.id`, 1996},
		{`SELECT count(*) FROM parents p LEFT JOIN children c ON c.ref = p.id`, 3497},
		{`SELECT count(*) FROM parents WHERE id IN (SELECT ref FROM children)`, 499},
		{`WITH j AS MATERIALIZED (SELECT p.id FROM parents p JOIN children c ON c.ref = p.id) SELECT count(*) FROM j`, 1996},
	} {
		var got int
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %d, want %d", tc.sql, got, tc.want)
		}
	}
}

// UseRowExecutor is useRowExecutor for the tests outside the package.
var UseRowExecutor = useRowExecutor

// useRowExecutor keeps the statements of db's only connection off column plans.
func useRowExecutor(t *testing.T, db *stdsql.DB) {
	t.Helper()
	pinned, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()
	if err := pinned.Raw(func(dc any) error {
		dc.(*conn).exec.Options.RowExecutor = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
