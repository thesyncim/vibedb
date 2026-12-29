package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestFetchWithTiesParsing(t *testing.T) {
	cases := []struct {
		name  string
		sql   string
		limit string
	}{
		{"first n rows", `SELECT id FROM t ORDER BY score FETCH FIRST 2 ROWS WITH TIES`, "2"},
		{"next n rows", `SELECT id FROM t ORDER BY score DESC FETCH NEXT 3 ROWS WITH TIES`, "3"},
		{"implicit single row", `SELECT id FROM t ORDER BY score FETCH FIRST ROW WITH TIES`, "1"},
		{"zero rows", `SELECT id FROM t ORDER BY score FETCH FIRST 0 ROWS WITH TIES`, "0"},
		{"with offset", `SELECT id FROM t ORDER BY score OFFSET 1 ROW FETCH NEXT 2 ROWS WITH TIES`, "2"},
		{"set union", `SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id FETCH FIRST 2 ROWS WITH TIES`, "2"},
		{"set intersect", `SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id FETCH NEXT 1 ROW WITH TIES`, "1"},
		{"set except", `SELECT id FROM a EXCEPT SELECT id FROM b ORDER BY id FETCH FIRST ROW WITH TIES`, "1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			if stmt.Set != nil {
				if stmt.Set.Tail == nil || !stmt.Set.Tail.FetchWithTies || stmt.Set.Tail.Limit == nil || stmt.Set.Tail.Limit.Text != tc.limit {
					t.Fatalf("unexpected set tail: %+v", stmt.Set.Tail)
				}
			} else {
				if !stmt.FetchWithTies() || stmt.Limit == nil || stmt.Limit.Text != tc.limit {
					t.Fatalf("unexpected limit/withTies: limit=%+v withTies=%v", stmt.Limit, stmt.FetchWithTies())
				}
			}
		})
	}
}

func TestFetchWithTiesRequiresOrderBy(t *testing.T) {
	cases := []string{
		`SELECT id FROM t FETCH FIRST 1 ROW WITH TIES`,
		`SELECT id FROM t FETCH NEXT 2 ROWS WITH TIES`,
		`SELECT id FROM t OFFSET 1 ROW FETCH FIRST 2 ROWS WITH TIES`,
		`SELECT id FROM a UNION SELECT id FROM b FETCH FIRST 2 ROWS WITH TIES`,
		`SELECT id FROM t ORDER BY id FETCH FIRST 2 ROWS WITH`,
		`SELECT id FROM t ORDER BY id FETCH FIRST 2 ROWS WITH ONLY`,
	}
	for _, src := range cases {
		_, err := Parse(src)
		if err == nil {
			t.Fatalf("Parse(%q) succeeded, want 42601 ParseError", src)
		}
		var pe *ParseError
		if !errors.As(err, &pe) {
			t.Fatalf("Parse(%q) = %T, want *ParseError", src, err)
		}
		if pe.Pos < 0 {
			t.Fatalf("Parse(%q) reported negative offset %d", src, pe.Pos)
		}
	}
}

func TestFetchWithTiesNormalQueryNoExtraExtensions(t *testing.T) {
	stmt, err := Parse(`SELECT id FROM t ORDER BY score FETCH FIRST 2 ROWS ONLY`)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.FetchWithTies() {
		t.Fatal("FETCH ONLY must not set FetchWithTies")
	}
	if stmt.Extensions != nil {
		t.Fatalf("FETCH ONLY allocated Extensions: %+v", stmt.Extensions)
	}
}

func TestNullComparisonParsing(t *testing.T) {
	ops := []string{"=", "!=", "<>", "<", "<=", ">", ">="}
	for _, op := range ops {
		for _, src := range []string{
			`SELECT a FROM t WHERE b ` + op + ` NULL`,
			`SELECT a FROM t WHERE NULL ` + op + ` b`,
			`SELECT a FROM t WHERE NOT (b ` + op + ` NULL)`,
			`SELECT a FROM t WHERE (b ` + op + ` NULL) IS UNKNOWN`,
			`SELECT a FROM t WHERE (b ` + op + ` NULL) IS NOT TRUE`,
			`SELECT a FROM t WHERE (b ` + op + ` NULL) IS FALSE`,
			`SELECT b ` + op + ` NULL FROM t`,
			`SELECT a FROM t WHERE (a, b) ` + op + ` (1, NULL)`,
		} {
			if _, err := Parse(src); err != nil {
				t.Errorf("Parse(%q) failed: %v", src, err)
			}
		}
	}
}

func TestFetchWithTiesRoundTripPrint(t *testing.T) {
	src := `SELECT id FROM t ORDER BY score FETCH FIRST 2 ROWS WITH TIES`
	stmt, err := Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	printedBytes, err := AppendSelect(nil, stmt)
	if err != nil {
		t.Fatalf("AppendSelect(%q): %v", src, err)
	}
	printed := string(printedBytes)
	if !strings.Contains(printed, "WITH TIES") {
		t.Fatalf("Print(%q) = %q, want WITH TIES", src, printed)
	}
	stmt2, err := Parse(printed)
	if err != nil {
		t.Fatalf("re-parse %q: %v", printed, err)
	}
	if !stmt2.FetchWithTies() {
		t.Fatalf("re-parsed %q lost FetchWithTies", printed)
	}
}

func TestMultiLevelCorrelationMetadata(t *testing.T) {
	src := `SELECT a.id FROM a WHERE EXISTS (
		SELECT 1 FROM b WHERE b.aid = a.id AND EXISTS (
			SELECT 1 FROM c WHERE c.bid = b.id AND c.aid = a.id
		)
	)`
	stmt, err := Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	b := stmt.Where.Subquery
	if b == nil || b.Correlation == nil || len(b.Correlation.Bindings) != 1 || b.Correlation.Bindings[0].Depth != 1 {
		t.Fatalf("level 1 correlation = %+v", b.Correlation)
	}
	c := b.Where.Kids[1].Subquery
	if c == nil || c.Correlation == nil || len(c.Correlation.Bindings) != 2 {
		t.Fatalf("level 2 correlation = %+v", c.Correlation)
	}
	var seen1, seen2 bool
	for _, bind := range c.Correlation.Bindings {
		if bind.Depth == 1 {
			seen1 = true
		}
		if bind.Depth == 2 {
			seen2 = true
		}
	}
	if !seen1 || !seen2 {
		t.Fatalf("level 2 bindings missing depth 1/2: %+v", c.Correlation.Bindings)
	}
}
