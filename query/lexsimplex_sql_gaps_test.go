package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func buildGapTestCatalog(t *testing.T, tables map[string][]string) store.DatabaseSnapshot {
	t.Helper()
	var db store.Database
	for name, docs := range tables {
		col, err := db.CreateCollection(name, store.Options{})
		if err != nil {
			t.Fatalf("create collection %q: %v", name, err)
		}
		for i, doc := range docs {
			if _, err := col.Put(docKey(i), []byte(doc)); err != nil {
				t.Fatalf("put %q[%d]: %v", name, i, err)
			}
		}
	}
	return db.Snapshot()
}

func docKey(i int) string {
	return string([]byte{
		'k',
		byte('0' + (i/100)%10),
		byte('0' + (i/10)%10),
		byte('0' + i%10),
	})
}

func runGapQueryJSON(
	t *testing.T,
	catalog store.DatabaseSnapshot,
	sqlText string,
	args ...any,
) [][]string {
	t.Helper()
	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatalf("PrepareSQL(%q): %v", sqlText, err)
	}
	defer stmt.Release()

	var exec Exec
	defer exec.Release()

	cur, err := stmt.RunInto(&exec, FromDatabase(catalog, stmt.Collection()), args)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", sqlText, err)
	}
	ncols := len(stmt.Columns())
	var out [][]string
	for cur.Next() {
		row := make([]string, ncols)
		for i := 0; i < ncols; i++ {
			c := cur.Cell(i)
			if c.IsNull() {
				row[i] = "NULL"
			} else {
				row[i] = string(c.JSON())
			}
		}
		out = append(out, row)
	}
	return out
}

func TestLexSimplexSQLGap1_CTEGroupByFilter(t *testing.T) {
	catalog := buildGapTestCatalog(t, map[string][]string{
		"court_decisions": {
			`{"id":1,"court":"STJ","outcome":"procedente","year":2025}`,
			`{"id":2,"court":"STJ","outcome":"improcedente","year":2025}`,
			`{"id":3,"court":"STJ","outcome":"procedente","year":2024}`,
			`{"id":4,"court":"TRL","outcome":"improcedente","year":2025}`,
			`{"id":5,"court":"TRL","outcome":"parcial","year":2025}`,
		},
	})

	const sqlText = `
		WITH base AS (
			SELECT court, outcome FROM court_decisions WHERE year >= ?
		)
		SELECT court,
		       COUNT(*) FILTER (WHERE outcome = 'procedente') AS proc_cnt,
		       COUNT(*) AS total
		FROM base
		GROUP BY court
		ORDER BY court`

	stmt, err := PrepareStatement(sqlText)
	if err != nil {
		t.Fatalf("PrepareSQL: %v", err)
	}
	defer stmt.Release()

	var exec Exec
	defer exec.Release()

	// Run 1: year >= 2024
	cur, err := stmt.RunInto(&exec, FromDatabase(catalog, stmt.Collection()), []any{int64(2024)})
	if err != nil {
		t.Fatalf("RunInto(2024): %v", err)
	}
	var got [][3]string
	for cur.Next() {
		court, _ := cur.Cell(0).Text()
		got = append(got, [3]string{court, string(cur.Cell(1).JSON()), string(cur.Cell(2).JSON())})
	}
	want1 := [][3]string{{"STJ", "2", "3"}, {"TRL", "0", "2"}}
	if len(got) != len(want1) || got[0] != want1[0] || got[1] != want1[1] {
		t.Fatalf("2024 rows = %v, want %v", got, want1)
	}

	// Run 2 (warm reuse with different arg): year >= 2025
	cur, err = stmt.RunInto(&exec, FromDatabase(catalog, stmt.Collection()), []any{int64(2025)})
	if err != nil {
		t.Fatalf("RunInto(2025): %v", err)
	}
	got = got[:0]
	for cur.Next() {
		court, _ := cur.Cell(0).Text()
		got = append(got, [3]string{court, string(cur.Cell(1).JSON()), string(cur.Cell(2).JSON())})
	}
	want2 := [][3]string{{"STJ", "1", "2"}, {"TRL", "0", "2"}}
	if len(got) != len(want2) || got[0] != want2[0] || got[1] != want2[1] {
		t.Fatalf("2025 rows = %v, want %v", got, want2)
	}

	// EXPLAIN must not fail on CTE + FILTER + GROUP BY.
	if _, err := stmt.Explain(); err != nil {
		t.Fatalf("Explain: %v", err)
	}
}

func TestLexSimplexSQLGap2_AnyAllAndArrayContains(t *testing.T) {
	catalog := buildGapTestCatalog(t, map[string][]string{
		"items": {
			`{"id":1,"status":"em_vigor","score":10,"cited":["art1","art2"]}`,
			`{"id":2,"status":"revogado","score":20,"cited":["art2","art3"]}`,
			`{"id":3,"status":"parcial","score":30,"cited":["art1","art3"]}`,
			`{"id":4,"status":null,"score":null,"cited":[]}`,
		},
	})

	// 1. col = ANY(ARRAY[...]) with element type casts
	rows := runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE status = ANY(ARRAY['em_vigor'::text, 'parcial'::text]) ORDER BY id`)
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("= ANY(ARRAY[...]) = %v, want [[1] [3]]", rows)
	}

	// 2. col = ANY(?) with JSON array, PG array literal, Go []string, Go []int64, and nil
	for name, arg := range map[string]any{
		"json":     `["em_vigor","revogado"]`,
		"pg_array": `{em_vigor,revogado}`,
		"go_slice": []string{"em_vigor", "revogado"},
	} {
		rows = runGapQueryJSON(t, catalog, `SELECT id FROM items WHERE status = ANY(?) ORDER BY id`, arg)
		if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
			t.Fatalf("= ANY(%s) = %v, want [[1] [2]]", name, rows)
		}
	}
	rows = runGapQueryJSON(t, catalog, `SELECT id FROM items WHERE id = ANY(?) ORDER BY id`, []int64{2, 4})
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "4" {
		t.Fatalf("id = ANY([]int64) = %v, want [[2] [4]]", rows)
	}
	rows = runGapQueryJSON(t, catalog, `SELECT id FROM items WHERE status = ANY(?) ORDER BY id`, nil)
	if len(rows) != 0 {
		t.Fatalf("= ANY(NULL) = %v, want empty", rows)
	}

	// 3. col <> ALL(...) including NULL 3-valued logic and empty array
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE status <> ALL(ARRAY['em_vigor', 'revogado']) ORDER BY id`)
	if len(rows) != 1 || rows[0][0] != "3" {
		t.Fatalf("<> ALL(ARRAY[...]) = %v, want [[3]]", rows)
	}
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE status <> ALL(?) ORDER BY id`, `["em_vigor", null]`)
	if len(rows) != 0 {
		t.Fatalf("<> ALL with NULL = %v, want empty (3-valued SQL logic)", rows)
	}
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE status <> ALL(ARRAY[]::text[]) ORDER BY id`)
	if len(rows) != 4 {
		t.Fatalf("<> ALL(empty array) = %v, want all 4 rows", rows)
	}

	// 4. Computed LHS: upper(status) = ANY(...) and numeric > ANY / >= ALL
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE upper(status) = ANY(ARRAY['EM_VIGOR', 'PARCIAL']) ORDER BY id`)
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("upper(status) = ANY(ARRAY) = %v, want [[1] [3]]", rows)
	}
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE score > ANY(ARRAY[15, 25]) ORDER BY id`)
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "3" {
		t.Fatalf("score > ANY = %v, want [[2] [3]]", rows)
	}
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE score >= ALL(ARRAY[10, 20]) ORDER BY id`)
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "3" {
		t.Fatalf("score >= ALL = %v, want [[2] [3]]", rows)
	}

	// 5. Array containment @> ARRAY[...] (constant and parameterized)
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE cited @> ARRAY['art1', 'art2'] ORDER BY id`)
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("cited @> ARRAY[const] = %v, want [[1]]", rows)
	}
	rows = runGapQueryJSON(t, catalog,
		`SELECT id FROM items WHERE cited @> ARRAY[?] ORDER BY id`, "art3")
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "3" {
		t.Fatalf("cited @> ARRAY[?] = %v, want [[2] [3]]", rows)
	}
}

func TestLexSimplexSQLGap3_JoinOnExprAndScalarILike(t *testing.T) {
	catalog := buildGapTestCatalog(t, map[string][]string{
		"diplomas": {
			`{"id":1,"short_code":"dl 68/2004"}`,
			`{"id":2,"short_code":"lei 10/2020"}`,
			`{"id":3,"short_code":"dl 99/2025"}`,
		},
		"edges": {
			`{"id":10,"dst_code":"DL 68/2004","parent_id":1}`,
			`{"id":11,"dst_code":"LEI 10/2020","parent_id":null}`,
		},
		"official_tables": {
			`{"id":1,"code":"IMT","value_json":{"taxa":0.02,"limite":104261}}`,
			`{"id":2,"code":"IMT","value_json":{"taxa":0.05,"limite":250000}}`,
		},
	})

	// 1. Computed JOIN ON: upper(d.short_code) = e.dst_code (INNER + LEFT)
	rows := runGapQueryJSON(t, catalog, `
		SELECT d.id, e.id
		FROM diplomas d
		JOIN edges e ON upper(d.short_code) = e.dst_code
		ORDER BY d.id`)
	if len(rows) != 2 || rows[0][0] != "1" || rows[0][1] != "10" || rows[1][0] != "2" || rows[1][1] != "11" {
		t.Fatalf("INNER JOIN upper() = %v", rows)
	}

	rows = runGapQueryJSON(t, catalog, `
		SELECT d.id, e.id
		FROM diplomas d
		LEFT JOIN edges e ON upper(d.short_code) = e.dst_code
		ORDER BY d.id`)
	if len(rows) != 3 || rows[2][0] != "3" || rows[2][1] != "NULL" {
		t.Fatalf("LEFT JOIN upper() = %v", rows)
	}

	// 2. Computed JOIN ON with COALESCE fallback
	rows = runGapQueryJSON(t, catalog, `
		SELECT e.id, d.id
		FROM edges e
		LEFT JOIN diplomas d ON d.id = COALESCE(e.parent_id, 2)
		ORDER BY e.id`)
	if len(rows) != 2 || rows[0][1] != "1" || rows[1][1] != "2" {
		t.Fatalf("LEFT JOIN COALESCE = %v", rows)
	}

	// 3. ILIKE / NOT ILIKE on computed expression (value_json::text ILIKE ...)
	rows = runGapQueryJSON(t, catalog, `
		SELECT id FROM official_tables
		WHERE code = 'IMT' AND value_json::text ILIKE '%104261%'
		ORDER BY id`)
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("value_json::text ILIKE = %v, want [[1]]", rows)
	}
	rows = runGapQueryJSON(t, catalog, `
		SELECT id FROM official_tables
		WHERE value_json::text ILIKE '%' || ? || '%'
		ORDER BY id`, "250000")
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("value_json::text ILIKE dynamic pattern = %v, want [[2]]", rows)
	}
}

func TestLexSimplexSQLGap4_ScalarSubqueriesInSelect(t *testing.T) {
	catalog := buildGapTestCatalog(t, map[string][]string{
		"legal_cases": {
			`{"id":"c1","name":"Case 1","updated_at":"2026-01-03"}`,
			`{"id":"c2","name":"Case 2","updated_at":"2026-01-01"}`,
			`{"id":"c3","name":"Case 3","updated_at":"2026-01-02"}`,
		},
		"case_items": {
			`{"id":"i1","case_id":"c1","label":"alpha","n":10}`,
			`{"id":"i2","case_id":"c1","label":"beta","n":20}`,
			`{"id":"i3","case_id":"c2","label":"gamma","n":30}`,
		},
		"empty_docs": {},
	})

	// 1. Uncorrelated FROM-less scalar subquery + empty -> NULL
	rows := runGapQueryJSON(t, catalog, `SELECT (SELECT MAX(n) FROM case_items) AS mx, (SELECT MAX(n) FROM empty_docs) AS emp`)
	if len(rows) != 1 || rows[0][0] != "30" || rows[0][1] != "NULL" {
		t.Fatalf("uncorrelated scalar subquery = %v, want [[30 NULL]]", rows)
	}

	// 2. Correlated COUNT(*) + ORDER BY LIMIT 1 scalar subqueries + COALESCE
	rows = runGapQueryJSON(t, catalog, `
		SELECT c.id,
		       (SELECT COUNT(*) FROM case_items i WHERE i.case_id = c.id) AS item_cnt,
		       (SELECT COUNT(*) FROM empty_docs d WHERE d.case_id = c.id) AS doc_cnt,
		       COALESCE((SELECT i.label FROM case_items i WHERE i.case_id = c.id ORDER BY i.label DESC LIMIT 1), 'none') AS top_lbl
		FROM legal_cases c
		ORDER BY c.updated_at DESC`)
	if len(rows) != 3 {
		t.Fatalf("correlated rows = %v", rows)
	}
	if rows[0][0] != `"c1"` || rows[0][1] != "2" || rows[0][2] != "0" || rows[0][3] != `"beta"` {
		t.Fatalf("row[0] = %v, want [c1 2 0 beta]", rows[0])
	}
	if rows[1][0] != `"c3"` || rows[1][1] != "0" || rows[1][2] != "0" || rows[1][3] != `"none"` {
		t.Fatalf("row[1] = %v, want [c3 0 0 none]", rows[1])
	}
	if rows[2][0] != `"c2"` || rows[2][1] != "1" || rows[2][2] != "0" || rows[2][3] != `"gamma"` {
		t.Fatalf("row[2] = %v, want [c2 1 0 gamma]", rows[2])
	}

	// 3. Cardinality violation (21000) when scalar subquery returns >1 row
	stmt, err := PrepareStatement(`SELECT c.id, (SELECT i.label FROM case_items i WHERE i.case_id = c.id) FROM legal_cases c`)
	if err != nil {
		t.Fatalf("PrepareSQL cardinality: %v", err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	_, err = stmt.RunInto(&exec, FromDatabase(catalog, stmt.Collection()), nil)
	var cardErr *CardinalityViolationError
	if !errors.As(err, &cardErr) {
		t.Fatalf("expected CardinalityViolationError, got %v", err)
	}

	// 4. Dead CASE arm must NOT evaluate scalar subquery cardinality error
	rows = runGapQueryJSON(t, catalog, `
		SELECT CASE WHEN false THEN (SELECT label FROM case_items) ELSE 'safe' END AS v`)
	if len(rows) != 1 || rows[0][0] != `"safe"` {
		t.Fatalf("dead CASE arm = %v, want [[\"safe\"]]", rows)
	}
}

func TestLexSimplexSQLGap6A_ColumnVsColumnIn(t *testing.T) {
	catalog := buildGapTestCatalog(t, map[string][]string{
		"articles": {
			`{"id":1,"diploma_id":10,"article_key":"art1","fallback":"art1"}`,
			`{"id":2,"diploma_id":10,"article_key":"art2","fallback":"art9"}`,
			`{"id":3,"diploma_id":10,"article_key":"art3","fallback":null}`,
		},
		"graph": {
			`{"diploma_id":10,"rev_key":"art1","entry_key":"art2"}`,
		},
	})

	// 1. JOIN ON with a.col IN (g.col1, g.col2)
	rows := runGapQueryJSON(t, catalog, `
		SELECT a.id
		FROM graph g
		JOIN articles a
		  ON a.diploma_id = g.diploma_id
		 AND a.article_key IN (g.rev_key, g.entry_key)
		ORDER BY a.id`)
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("JOIN ON IN (col1, col2) = %v, want [[1] [2]]", rows)
	}

	// 2. WHERE literal/param IN (col1, col2) and NOT IN with NULL 3-valued logic
	rows = runGapQueryJSON(t, catalog, `
		SELECT id FROM articles WHERE 'art1' IN (article_key, fallback) ORDER BY id`)
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("literal IN (col1, col2) = %v, want [[1]]", rows)
	}
	rows = runGapQueryJSON(t, catalog, `
		SELECT id FROM articles WHERE ? NOT IN (article_key, fallback) ORDER BY id`, "art1")
	// Row 1: art1 in (art1, art1) -> FALSE
	// Row 2: art1 not in (art2, art9) -> TRUE
	// Row 3: art1 not in (art3, NULL) -> UNKNOWN (filtered out!)
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("param NOT IN (col1, col2) with NULL = %v, want [[2]]", rows)
	}

	// Ensure unrelated SQL text sanity
	if strings.TrimSpace(rows[0][0]) != "2" {
		t.Fatalf("unexpected row[0][0] = %q", rows[0][0])
	}
}
