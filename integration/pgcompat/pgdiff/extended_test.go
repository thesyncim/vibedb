package pgdiff_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

func TestExtendedGeneratorDeterminismAndCoverage(t *testing.T) {
	p1 := pgdiff.GenerateExtendedSession(0xabcdef0102030405, 40)
	p2 := pgdiff.GenerateExtendedSession(0xabcdef0102030405, 40)
	if !slices.Equal(p1.Setup, p2.Setup) || !slices.Equal(p1.Queries, p2.Queries) {
		t.Fatalf("extended generator not deterministic for identical seed")
	}

	var corpus strings.Builder
	for s := uint64(1); s <= 6; s++ {
		plan := pgdiff.GenerateExtendedSession(s*0x517cc1b727220a95, 50)
		for _, st := range plan.Setup {
			corpus.WriteString(st.SQL)
			corpus.WriteByte('\n')
		}
		for _, st := range plan.Queries {
			corpus.WriteString(st.SQL)
			corpus.WriteByte('\n')
		}
	}
	allSQL := corpus.String()
	required := []string{
		"WITH ",
		"WITH RECURSIVE",
		"LEFT JOIN LATERAL",
		"EXISTS (",
		"NOT EXISTS (",
		"IN (SELECT",
		"NOT IN (SELECT",
		"LEFT JOIN",
		"RIGHT JOIN",
		"FULL OUTER JOIN",
		"GROUPING SETS",
		"ROLLUP",
		"CUBE",
		"ROWS BETWEEN",
		"RANGE BETWEEN",
		"GROUPS BETWEEN",
		"LIMIT ",
		"OFFSET ",
		"BEGIN",
		"SAVEPOINT ",
		"ROLLBACK TO SAVEPOINT ",
		"RELEASE SAVEPOINT ",
		"JSONB",
		"INTEGER[]",
		"TIMESTAMPTZ",
		"jsonb_typeof(",
		"array_length(",
		"EXTRACT(YEAR FROM",
	}
	for _, tok := range required {
		if !strings.Contains(allSQL, tok) {
			t.Errorf("extended SQL corpus missing required construct %q", tok)
		}
	}
}

func TestMinimizeHistoryDeltaDebugging(t *testing.T) {
	history := []string{
		"CREATE TABLE t (id INT)",
		"INSERT INTO t VALUES (1)",
		"INSERT INTO t VALUES (2)",
		"INSERT INTO t VALUES (3)",
		"UPDATE t SET id = 99 WHERE id = 2",
		"INSERT INTO t VALUES (4)",
		"INSERT INTO t VALUES (5)",
		"DELETE FROM t WHERE id = 5",
	}
	// Failure occurs iff CREATE TABLE, INSERT 2, and UPDATE 2 are present.
	checks := 0
	reproduces := func(cand []string) bool {
		checks++
		has := func(s string) bool { return slices.Contains(cand, s) }
		return has("CREATE TABLE t (id INT)") &&
			has("INSERT INTO t VALUES (2)") &&
			has("UPDATE t SET id = 99 WHERE id = 2")
	}
	got := pgdiff.MinimizeHistory(history, reproduces)
	want := []string{
		"CREATE TABLE t (id INT)",
		"INSERT INTO t VALUES (2)",
		"UPDATE t SET id = 99 WHERE id = 2",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("MinimizeHistory = %v, want %v", got, want)
	}
	t.Logf("ddmin shrunk %d -> %d statements in %d checks", len(history), len(got), checks)
}

func TestShrinkQuery(t *testing.T) {
	sql := "SELECT id, val FROM t WHERE a = 1 AND b = 2 AND c = 3 ORDER BY id ASC LIMIT 10 OFFSET 2"
	got := pgdiff.ShrinkQuery(sql, func(cand string) bool {
		// Bug reproduces whenever "b = 2" appears in WHERE.
		return strings.Contains(cand, "b = 2")
	})
	want := "SELECT id, val FROM t WHERE b = 2"
	if got != want {
		t.Fatalf("ShrinkQuery = %q, want %q", got, want)
	}
}

func TestTLPComparisonHelper(t *testing.T) {
	cols := []pgdiff.ColumnDesc{{Name: "id", TypeOID: pgdiff.OIDInt4}}
	orig := pgdiff.QueryResult{
		Columns: cols,
		Rows:    [][]pgdiff.Cell{{{Raw: []byte("1")}}, {{Raw: []byte("2")}}, {{Raw: []byte("3")}}},
	}
	goodPart := pgdiff.QueryResult{
		Columns: cols,
		Rows:    [][]pgdiff.Cell{{{Raw: []byte("3")}}, {{Raw: []byte("1")}}, {{Raw: []byte("2")}}},
	}
	badPart := pgdiff.QueryResult{
		Columns: cols,
		Rows:    [][]pgdiff.Cell{{{Raw: []byte("1")}}, {{Raw: []byte("2")}}},
	}
	if !pgdiff.CheckTLPResult(orig, goodPart).Match {
		t.Fatal("expected TLP match on reordered multiset")
	}
	if pgdiff.CheckTLPResult(orig, badPart).Match {
		t.Fatal("expected TLP violation on missing NULL-partition row")
	}
}

// TestTLPOnInProcessVibeDB runs SQLancer Ternary Logic Partitioning directly
// against an in-process VibeDB instance. It logs the known VibeDB parser gap
// for `(predicate) IS NULL` (SQLSTATE 42601) without hiding it, and also runs
// an equivalent CASE-based 3VL partition check to catch execution bugs.
func TestTLPOnInProcessVibeDB(t *testing.T) {
	vibeDSN := startInProcessVibeDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := dialTestClient(t, ctx, vibeDSN)
	plan := pgdiff.GenerateExtendedSession(0x1122334455667788, 14)
	for _, st := range plan.Setup {
		res, err := client.Exec(ctx, st.SQL)
		if err != nil {
			t.Fatalf("setup transport error: %v", err)
		}
		if res.Err != nil {
			t.Fatalf("setup SQL error %s on %s", res.Err, st.SQL)
		}
	}
	defer func() {
		for _, cl := range plan.Cleanup {
			_, _ = client.Exec(ctx, cl.SQL)
		}
	}()

	preds := pgdiff.GenerateTLPPredicates(plan.Seed, 15)
	tbl := plan.Prefix + "_p"
	report, err := pgdiff.RunTLP(ctx, client, "vibedb", plan.Seed, tbl, "id, grp, val, amt, active, label", preds, 10*time.Second)
	if err != nil {
		t.Fatalf("RunTLP failed: %v", err)
	}
	t.Logf("TLP standard ((P) IS NULL) vibedb: checks=%d passed=%d both_err=%d violations=%d",
		report.ChecksRun, report.ChecksPassed, report.ChecksErrored, report.ViolationCount)
	for _, v := range report.Violations {
		if v.Partitioned.Error != nil && v.Partitioned.Error.Code == "42601" {
			t.Logf("KNOWN_GAP W56-02 (parser rejects '(expr) IS NULL' or scalar subquery sum): mode=%s pred=%q err=%s",
				v.Mode, v.Predicate, v.Partitioned.Error)
			continue
		}
		t.Error(v.Format())
	}

	// Verify 3VL execution semantics via parser-compatible CASE rewrite.
	for _, p := range preds {
		origSQL := "SELECT id, grp, val, amt, active, label FROM " + tbl
		partSQL := "SELECT id, grp, val, amt, active, label FROM " + tbl + " WHERE (" + p + ") " +
			"UNION ALL SELECT id, grp, val, amt, active, label FROM " + tbl + " WHERE NOT (" + p + ") " +
			"UNION ALL SELECT id, grp, val, amt, active, label FROM " + tbl + " WHERE CASE WHEN (" + p + ") THEN FALSE WHEN NOT (" + p + ") THEN FALSE ELSE TRUE END"
		rO, err := client.Exec(ctx, origSQL)
		if err != nil {
			t.Fatalf("tlp-case orig transport err: %v", err)
		}
		rP, err := client.Exec(ctx, partSQL)
		if err != nil {
			t.Fatalf("tlp-case part transport err: %v", err)
		}
		if comp := pgdiff.CheckTLPResult(rO, rP); !comp.Match {
			t.Errorf("TLP-CASE violation for pred=%q: %s", p, comp.Reason)
		}
	}
}

func TestTLPExtendedAndDQPCoverage(t *testing.T) {
	modes := pgdiff.AllTLPModes()
	wantModes := []pgdiff.TLPMode{
		pgdiff.TLPWhere,
		pgdiff.TLPDistinct,
		pgdiff.TLPAggregate,
		pgdiff.TLPGroupingSets,
		pgdiff.TLPLateral,
		pgdiff.TLPCTE,
		pgdiff.TLPWindow,
		pgdiff.TLPJSONB,
		pgdiff.TLPArray,
	}
	if !slices.Equal(modes, wantModes) {
		t.Fatalf("AllTLPModes = %v, want %v", modes, wantModes)
	}

	preds := pgdiff.GenerateTLPPredicates(0x1234567890abcdef, 120)
	joinedPreds := strings.Join(preds, "\n")
	for _, tok := range []string{"payload->>'k'", "payload ?", "payload @>", "jsonb_typeof(", "ANY(tags)", "tags @>", "tags &&", "cardinality(tags)"} {
		if !strings.Contains(joinedPreds, tok) {
			t.Errorf("GenerateTLPPredicates missing token %q", tok)
		}
	}

	for _, mode := range modes {
		for _, useCase := range []bool{false, true} {
			orig, part := pgdiff.BuildTLPQueries(mode, "p_tbl", "c_tbl", "id, grp, val, amt, active, label", "val > 0", useCase)
			if orig == "" || part == "" {
				t.Fatalf("BuildTLPQueries(%s, useCase=%v) returned empty SQL", mode, useCase)
			}
			if useCase && !strings.Contains(part, "CASE WHEN") {
				t.Errorf("BuildTLPQueries(%s, useCase=true) missing CASE WHEN: %s", mode, part)
			}
			if !useCase && !strings.Contains(part, "IS NULL") {
				t.Errorf("BuildTLPQueries(%s, useCase=false) missing IS NULL: %s", mode, part)
			}
		}
	}

	dqp := pgdiff.GenerateDQPQueries("pfx")
	var dqpSQL strings.Builder
	for _, st := range dqp {
		if st.Kind != pgdiff.StmtQuery {
			t.Errorf("GenerateDQPQueries returned non-query statement: %+v", st)
		}
		dqpSQL.WriteString(st.SQL)
		dqpSQL.WriteByte('\n')
	}
	allDQP := dqpSQL.String()
	for _, tok := range []string{"GROUPING SETS", "ROLLUP", "CUBE", "LEFT JOIN LATERAL", "WITH ", "WITH RECURSIVE", "ROWS BETWEEN", "RANGE BETWEEN", "GROUPS BETWEEN", "jsonb_typeof(", "array_length(", "cardinality("} {
		if !strings.Contains(allDQP, tok) {
			t.Errorf("GenerateDQPQueries missing required construct %q", tok)
		}
	}
}
