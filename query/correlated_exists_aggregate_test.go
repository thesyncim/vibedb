package query

import (
	"slices"
	"testing"
)

// An aggregate without GROUP BY always yields exactly one row, so EXISTS over
// it is TRUE for every outer row and NOT EXISTS is TRUE for none, whatever the
// correlated filter matches. Such a subquery is not a semi-join: it must not
// be decorrelated, and runs per outer row instead.
func TestCorrelatedExistsAggregateProjectionKeepsEmptyInputCardinality(t *testing.T) {
	all := []string{"bool_false", "bool_true", "decimal", "missing", "null", "string", "unmatched", "wide"}
	tests := []struct {
		name   string
		source string
		want   []string
	}{
		{
			name: "exists count empty inner",
			source: `SELECT o.id FROM ce_outer o WHERE EXISTS (` +
				`SELECT COUNT(*) FROM ce_inner i WHERE i.k = o.k AND i.id = -1) ORDER BY o.id`,
			want: all,
		},
		{
			name: "exists sum nonempty inner",
			source: `SELECT o.id FROM ce_outer o WHERE EXISTS (` +
				`SELECT SUM(i.score) FROM ce_inner i WHERE i.k = o.k) ORDER BY o.id`,
			want: all,
		},
		{
			name: "not exists min empty inner",
			source: `SELECT o.id FROM ce_outer o WHERE NOT EXISTS (` +
				`SELECT MIN(i.score) FROM ce_inner i WHERE i.k = o.k AND i.id = -1) ORDER BY o.id`,
		},
		{
			name: "not exists nested aggregate nonempty inner",
			source: `SELECT o.id FROM ce_outer o WHERE NOT EXISTS (` +
				`SELECT COUNT(*) + 1 FROM ce_inner i WHERE i.k = o.k) ORDER BY o.id`,
		},
	}
	db := correlatedExistsHeapDatabase(t, correlatedExistsOuterDocs, correlatedExistsInnerDocs, false)
	catalog := db.Snapshot()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statement, err := PrepareStatement(test.source)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer statement.Release()
			var exec Exec
			defer exec.Release()
			got := correlatedStatementIDs(t, statement, FromDatabase(catalog, "ce_outer"), &exec)
			if !slices.Equal(got, test.want) {
				t.Fatalf("ids = %v, want %v", got, test.want)
			}
		})
	}
}
