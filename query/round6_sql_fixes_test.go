package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestRound6DrivingPredicateBoundaries(t *testing.T) {
	cases := []struct {
		name      string
		sql       string
		wantNil   bool
		wantFused bool
	}{
		{
			name:    "plain_table_keeps_where",
			sql:     "SELECT id FROM t WHERE id = 1",
			wantNil: false,
		},
		{
			name:    "derived_limit_blocks_driving_predicate",
			sql:     "SELECT id FROM (SELECT id FROM t LIMIT 5) sub WHERE id = 1",
			wantNil: true,
		},
		{
			name:    "derived_window_blocks_driving_predicate",
			sql:     "SELECT id, lv FROM (SELECT id, LEAD(v, 80) OVER (ORDER BY id) AS lv FROM t) sub WHERE id IN (1, 2)",
			wantNil: true,
		},
		{
			name:    "derived_distinct_on_blocks_driving_predicate",
			sql:     "SELECT id FROM (SELECT DISTINCT ON (g) id, g FROM t ORDER BY g, id) sub WHERE id BETWEEN 1 AND 5",
			wantNil: true,
		},
		{
			name:      "cte_with_limit_not_fused_blocks_driving_predicate",
			sql:       "WITH c AS (SELECT id FROM t LIMIT 5) SELECT id FROM c WHERE id = 1",
			wantNil:   true,
			wantFused: false,
		},
		{
			name:      "cte_with_distinct_on_not_fused_blocks_driving_predicate",
			sql:       "WITH c AS (SELECT DISTINCT ON (g) id, g FROM t ORDER BY g, id) SELECT id FROM c WHERE id = 1",
			wantNil:   true,
			wantFused: false,
		},
		{
			name:      "cte_with_window_not_fused_blocks_driving_predicate",
			sql:       "WITH c AS (SELECT id, LEAD(v, 80) OVER (ORDER BY id) AS lv FROM t) SELECT id FROM c WHERE id IN (1, 2)",
			wantNil:   true,
			wantFused: false,
		},
		{
			name:      "cte_simple_identity_is_fused",
			sql:       "WITH c AS (SELECT id, v FROM t WHERE v > 10) SELECT * FROM c",
			wantNil:   false,
			wantFused: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tree, err := sqlast.ParseStatement(tc.sql)
			if err != nil {
				t.Fatalf("parse %q: %v", tc.sql, err)
			}
			stmt, err := PrepareParsedStatement(tc.sql, tree.Select)
			if err != nil {
				t.Fatalf("prepare %q: %v", tc.sql, err)
			}
			defer stmt.Release()

			if got := stmt.CanFuseCTE(); got != tc.wantFused {
				t.Fatalf("CanFuseCTE() = %v, want %v", got, tc.wantFused)
			}
			gotNil := stmt.DrivingPredicate() == nil
			if gotNil != tc.wantNil {
				t.Fatalf("DrivingPredicate()==nil is %v, want %v (pred=%+v)", gotNil, tc.wantNil, stmt.DrivingPredicate())
			}
		})
	}
}
