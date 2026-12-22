package driver

import "testing"

// A function that is not noticed would let replicas store different values.
func TestSelectDependenceEntersEveryClause(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want exprDependence
	}{
		{`SELECT 1`, 0},
		{`SELECT sum(a) OVER (ORDER BY gen_random_uuid()) FROM t`, dependsLocal},
		{`SELECT sum(extract(epoch FROM now())) OVER () FROM t`, dependsClock},
		{`SELECT sum(a) OVER w FROM t WINDOW w AS (PARTITION BY now())`, dependsClock},
		{`SELECT string_agg(b, ',' ORDER BY gen_random_uuid()) FROM t`, dependsLocal},
		{`SELECT count(*) FILTER (WHERE d < now()) FROM t`, dependsClock},
		{`SELECT DISTINCT ON (now()) a FROM t`, dependsClock},
		{`SELECT count(*) FROM t GROUP BY now()`, dependsClock},
	} {
		if got, _, err := selectDependence(tc.sql, 0); err != nil || got != tc.want {
			t.Errorf("%s: dependence %b, %v, want %b", tc.sql, got, err, tc.want)
		}
	}
}
