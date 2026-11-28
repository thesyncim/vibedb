package sql

import (
	"strings"
	"testing"
)

func TestSelectBareBooleanProjections(t *testing.T) {
	cases := []struct {
		name      string
		sql       string
		wantCols  int
		wantFrom  string
		wantAlias []string
	}{
		{
			name:     "and with literal",
			sql:      `SELECT id, flag AND true FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "or with literal",
			sql:      `SELECT id, flag OR false FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "not prefix",
			sql:      `SELECT id, NOT flag FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "compound comparison with and",
			sql:      `SELECT a > 1 AND b < 5 FROM t`,
			wantCols: 1,
			wantFrom: "t",
		},
		{
			name:     "all comparison operators",
			sql:      `SELECT a = b, a != b, a <> b, a < b, a <= b, a > b, a >= b FROM t`,
			wantCols: 7,
			wantFrom: "t",
		},
		{
			name:     "is null and is missing and boolean tests",
			sql:      `SELECT a IS NULL, a IS NOT NULL, a IS MISSING, a IS NOT MISSING, flag IS TRUE, flag IS NOT FALSE, flag IS UNKNOWN FROM t`,
			wantCols: 7,
			wantFrom: "t",
		},
		{
			name:     "is distinct from",
			sql:      `SELECT a IS DISTINCT FROM b, a IS NOT DISTINCT FROM b FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "in and not in",
			sql:      `SELECT a IN (1, 2, 3), a NOT IN (1, 2, 3) FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "between and not between",
			sql:      `SELECT a BETWEEN 1 AND 10, a NOT BETWEEN 1 AND 10 FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "parenthesized boolean expressions",
			sql:      `SELECT (a > 1) AND (b < 5), (NOT flag), (flag OR false) FROM t`,
			wantCols: 3,
			wantFrom: "t",
		},
		{
			name:      "aliases on boolean projections",
			sql:       `SELECT NOT (flag AND true) AS inv, flag OR false orig, a > 1 "gt1" FROM t`,
			wantCols:  3,
			wantFrom:  "t",
			wantAlias: []string{"inv", "orig", "gt1"},
		},
		{
			name:     "computed scalar comparisons in and between",
			sql:      `SELECT a + 1 > 10, a + 1 IN (2, 3), a + 1 BETWEEN 1 AND 5 FROM t`,
			wantCols: 3,
			wantFrom: "t",
		},
		{
			name:     "typed constant boolean projection",
			sql:      `SELECT BOOL 't' AND flag, TEXT 'a' = s FROM t`,
			wantCols: 2,
			wantFrom: "t",
		},
		{
			name:     "fromless boolean expressions",
			sql:      `SELECT true AND false, true OR false, NOT true, 1 < 2, NULL IS NULL, 1 IN (1, 2), 5 BETWEEN 1 AND 10`,
			wantCols: 7,
			wantFrom: "",
		},
		{
			name:     "boolean literal followed by NOT IN and NOT BETWEEN",
			sql:      `SELECT id, flag AND true NOT IN (false), flag AND true NOT BETWEEN false AND true FROM t`,
			wantCols: 3,
			wantFrom: "t",
		},
		{
			name:     "like not like ilike projections",
			sql:      `SELECT id, s LIKE 'a%', s NOT LIKE 'a%', s ILIKE 'A%' FROM t`,
			wantCols: 4,
			wantFrom: "t",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q) failed: %v", tc.sql, err)
			}
			if got := len(stmt.Columns); got != tc.wantCols {
				t.Fatalf("columns = %d, want %d", got, tc.wantCols)
			}
			if tc.wantFrom == "" {
				if len(stmt.From) != 0 {
					t.Fatalf("From = %+v, want empty", stmt.From)
				}
			} else if len(stmt.From) != 1 || stmt.From[0].Name != tc.wantFrom {
				t.Fatalf("From = %+v, want %q", stmt.From, tc.wantFrom)
			}
			for i, wantAlias := range tc.wantAlias {
				if stmt.Columns[i].Alias != wantAlias {
					t.Fatalf("column %d alias = %q, want %q", i, stmt.Columns[i].Alias, wantAlias)
				}
			}
			for i := range stmt.Columns {
				if tc.wantFrom != "" && i == 0 && stmt.Columns[i].Path != nil {
					continue
				}
				if stmt.Columns[i].Scalar == nil || stmt.Columns[i].Scalar.Kind != ScalarPredicate {
					t.Fatalf("column %d scalar = %+v, want ScalarPredicate", i, stmt.Columns[i].Scalar)
				}
				if stmt.Columns[i].Scalar.Predicate() == nil {
					t.Fatalf("column %d ScalarPredicate has nil Predicate()", i)
				}
			}
		})
	}
}

func TestSelectBooleanProjectionPreservesBareKeywordAliasAndFromlessRefusal(t *testing.T) {
	// Bare PostgreSQL BareColLabel keywords remain aliases when followed by a boundary.
	stmt, err := Parse(`SELECT 1 and, 2 or FROM t`)
	if err != nil {
		t.Fatalf("Parse bare keyword aliases failed: %v", err)
	}
	if len(stmt.From) != 1 || stmt.From[0].Name != "t" || len(stmt.Columns) != 2 ||
		stmt.Columns[0].Alias != "and" || stmt.Columns[1].Alias != "or" {
		t.Fatalf("unexpected bare keyword alias parse: From=%+v cols=%+v", stmt.From, stmt.Columns)
	}

	// A FROM-less SELECT with a path inside a boolean expression is still refused.
	_, err = Parse(`SELECT flag AND true`)
	if err == nil || !strings.Contains(err.Error(), "FROM-less SELECT") {
		t.Fatalf("expected FROM-less SELECT refusal, got: %v", err)
	}

	// DISTINCT / FILTER / STRING_AGG aggregates followed by boolean operators
	// must be refused explicitly rather than silently dropping modifiers.
	for _, src := range []string{
		`SELECT COUNT(DISTINCT a) > 1 FROM t`,
		`SELECT COUNT(*) FILTER (WHERE a > 0) > 1 FROM t`,
		`SELECT STRING_AGG(s, ',') = 'a,b' FROM t`,
	} {
		_, err = Parse(src)
		if err == nil || !strings.Contains(err.Error(), "not supported") {
			t.Fatalf("Parse(%q) = %v, want FeatureNotSupportedError", src, err)
		}
	}
}

func TestSelectBooleanProjectionWarmParseIsAllocationFree(t *testing.T) {
	const src = `SELECT id, flag AND true, flag OR false, NOT flag, a > 1 AND b < 5, a IS NULL, a IN (1, 2), a BETWEEN 1 AND 5 FROM t`
	var p Parser
	var out SelectStmt
	if err := p.Parse(&out, src); err != nil {
		t.Fatalf("warmup parse failed: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := p.Parse(&out, src); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm parse allocated %.2f times, want 0", allocs)
	}
}
