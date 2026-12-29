package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestPG18Wave7ParserParity(t *testing.T) {
	// 1. Paren boolean predicates with comparison and cast continuations.
	for _, src := range []string{
		`SELECT id FROM t WHERE (a = 1) = TRUE`,
		`SELECT id FROM t WHERE (a = 1) <> (b = 2)`,
		`SELECT id FROM t WHERE (a = 1)::text = 'true'`,
		`SELECT id FROM t WHERE TRUE LIKE 't%'`,
		`SELECT id FROM t WHERE FALSE NOT ILIKE 'x%'`,
		`SELECT id FROM t WHERE TRUE NOT SIMILAR TO 'a%'`,
	} {
		if stmt, err := Parse(src); err != nil || stmt.Where == nil {
			t.Fatalf("Parse(%q) = (%v, %v), want non-nil WHERE", src, stmt, err)
		}
	}

	// 2. pg_catalog-qualified table functions in FROM.
	for _, src := range []string{
		`SELECT * FROM pg_catalog.generate_series(1, 3) AS g(n)`,
		`SELECT * FROM pg_catalog.unnest(ARRAY[1, 2, 3]) AS u(x)`,
		`SELECT a FROM pg_catalog.parse_ident('foo.bar') AS a`,
	} {
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		if len(stmt.From) != 1 || stmt.From[0].Kind != RelationDerived {
			t.Fatalf("Parse(%q) FROM = %+v, want single RelationDerived", src, stmt.From)
		}
	}

	// 3. generate_series with whitespace after '-' for math.MinInt64.
	gs, err := Parse(`SELECT n FROM generate_series(- 9223372036854775808, - 9223372036854775807) AS g(n)`)
	if err != nil {
		t.Fatalf("parse generate_series MinInt64: %v", err)
	}
	if rows := gs.From[0].Query.Set.Root.Values.Rows; len(rows) != 2 || rows[0].Values[0].Operand.Text != "-9223372036854775808" {
		t.Fatalf("unexpected generate_series MinInt64 rows: %+v", rows)
	}

	// 4. VALUES unary +/- and pg_catalog. / "char" cast targets.
	vs, err := Parse(`SELECT * FROM (VALUES (- 1, +2, 3::pg_catalog.int4, 'a'::"char")) AS v(a, b, c, d)`)
	if err != nil {
		t.Fatalf("parse VALUES wave7: %v", err)
	}
	row := vs.From[0].Query.Set.Root.Values.Rows[0].Values
	if row[0].Operand.Text != "-1" || row[1].Operand.Text != "2" || row[2].Operand.Type != SQLTypeInt4 || row[3].Operand.Type != SQLTypeText {
		t.Fatalf("unexpected VALUES wave7 row: %+v", row)
	}

	// 5. CTE bodies accepting VALUES and TABLE.
	for _, src := range []string{
		`WITH v(x, y) AS (VALUES (1, 2), (3, 4)) SELECT x, y FROM v`,
		`WITH v AS (TABLE docs) SELECT * FROM v`,
	} {
		stmt, err := Parse(src)
		if err != nil {
			t.Fatalf("Parse(%q): %v", src, err)
		}
		if stmt.With == nil || len(stmt.With.CTEs) != 1 || stmt.With.CTEs[0].Query.Set == nil {
			t.Fatalf("Parse(%q) CTE = %+v", src, stmt.With)
		}
	}

	// 6. Recursive CTE detects self-reference inside TABLE operand.
	_, err = Parse(`WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL TABLE r) SELECT n FROM r`)
	var unsupported *FeatureNotSupportedError
	if !errors.As(err, &unsupported) || !strings.Contains(unsupported.Msg, "recursive term must be exactly one SELECT") {
		t.Fatalf("WITH RECURSIVE TABLE r error = %T %v, want FeatureNotSupportedError", err, err)
	}
}
