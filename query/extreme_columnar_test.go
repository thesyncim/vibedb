package query_test

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// TestFileColumnarTypedTextExtremes runs MIN and MAX over a typed text
// (VCSD bytes) column of a columnar file, ungrouped and grouped, serially
// and with workers. The columnar engine hands textual extremes to the row
// engine, which must answer exactly.
func TestFileColumnarTypedTextExtremes(t *testing.T) {
	const rows = 2500
	col, schema := buildTestColumnarTable(t, rows)
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	for _, tc := range []struct{ sql, want string }{
		{`SELECT MIN(region), MAX(region) FROM orders`, `"region-0"|"region-3"`},
		{`SELECT status, MIN(region), MAX(region) FROM orders GROUP BY status ORDER BY status`,
			`0|"region-0"|"region-3" ; 1|"region-0"|"region-3" ; 2|"region-0"|"region-3" ; 3|"region-0"|"region-3" ; 4|"region-0"|"region-3"`},
		{`SELECT MAX(region), MIN(region) FROM orders WHERE id = 5 OR id = 6`, `"region-2"|"region-1"`},
	} {
		for _, workers := range []int{1, 4} {
			tree, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if err := sqlast.BindColumnTypes(tree, func(_, pointer string) sqlast.SQLType {
				switch pointer {
				case "/region":
					return sqlast.SQLTypeText
				case "/id", "/status":
					return sqlast.SQLTypeInt8
				}
				return sqlast.SQLTypeUnknown
			}); err != nil {
				t.Fatal(err)
			}
			stmt, err := query.PrepareParsedStatement(tc.sql, tree)
			if err != nil {
				t.Fatal(err)
			}
			var exec query.Exec
			exec.Options.Workers = workers
			if _, err := stmt.RunInto(&exec, query.FromFileColumnar(snap, schema), nil); err != nil {
				t.Fatalf("%s: %v", tc.sql, err)
			}
			got := ""
			r := &exec.Result
			for row := 0; row < r.RowCount; row++ {
				if row > 0 {
					got += " ; "
				}
				for ci := range r.Columns {
					if ci > 0 {
						got += "|"
					}
					got += r.Columns[ci].Cells[row].String()
				}
			}
			exec.Release()
			stmt.Release()
			if got != tc.want {
				t.Errorf("%s workers=%d: got %s, want %s", tc.sql, workers, got, tc.want)
			}
		}
	}
}
