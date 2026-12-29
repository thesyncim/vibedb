package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// TestRowSelectionSeparatesNoWhereFromUnfilteredWhere checks that a WHERE the
// row filter cannot evaluate is never reported as no WHERE, by RowSelection,
// Filter or FilterTerms.
func TestRowSelectionSeparatesNoWhereFromUnfilteredWhere(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want RowSelection
	}{
		{`DELETE FROM t`, SelectsEveryRow},
		{`UPDATE t SET n = 1`, SelectsEveryRow},
		{`DELETE FROM t WHERE n = 1`, SelectsByRowFilter},
		{`UPDATE t SET n = n + 1 WHERE id = 'a' AND n > 1`, SelectsByRowFilter},
		{`DELETE FROM t WHERE n % 2 = 1`, SelectsByStatement},
		{`DELETE FROM t WHERE id = 'a' AND n % 2 = 1`, SelectsByStatement},
		{`UPDATE t SET n = 1 WHERE abs(n) = 1 OR id = 'a'`, SelectsByStatement},
		{`DELETE FROM t WHERE n IN (SELECT m FROM u)`, SelectsByStatement},
		{`DELETE FROM t USING u WHERE t.n = u.m`, SelectsByStatement},
		{`UPDATE t SET n = u.m FROM u WHERE t.n = u.m`, SelectsByStatement},
		{`INSERT INTO t (id, n) VALUES ('a', 1)`, SelectsNoRows},
	} {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, tc.sql); err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		dml, err := PrepareParsedDML(tc.sql, &parsed)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got := dml.RowSelection(); got != tc.want {
			t.Errorf("%s: RowSelection = %s, want %s", tc.sql, got, tc.want)
		}
		filterable := tc.want == SelectsEveryRow || tc.want == SelectsByRowFilter
		exec := &Exec{}
		if _, err := dml.Filter(exec, nil, func(_, _ []byte) error { return nil }); (err == nil) != filterable {
			t.Errorf("%s: Filter error = %v, want an error: %v", tc.sql, err, !filterable)
		}
		terms, complete, err := dml.FilterTerms(nil, nil)
		if err != nil {
			t.Fatalf("%s: FilterTerms: %v", tc.sql, err)
		}
		if complete && len(terms) == 0 && tc.want != SelectsEveryRow {
			t.Errorf("%s: FilterTerms reports no filter", tc.sql)
		}
		exec.Release()
		dml.Release()
	}
}
