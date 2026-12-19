package driver

import (
	"database/sql"
	"slices"
	"testing"
)

// A full-text search combined with a primary-key equality or IN list plans a
// point or multi-point read of the key; the search still applies to the rows
// it fetches, in memory and on a file catalog.
func TestSearchWithPrimaryKeyPredicates(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)`)
		mustExecFK(t, db, `CREATE INDEX docs_body_tin ON docs(body) USING tin`)
		mustExecFK(t, db, `INSERT INTO docs (id, body) VALUES
			('d1', 'cheap hotel'), ('d2', 'luxury hotel'), ('d3', 'luxury car')`)
		for _, tc := range []struct {
			sql  string
			args []any
			want []string
		}{
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'd2'`, nil, []string{"d2"}},
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'd1'`, nil, nil},
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'nope'`, nil, nil},
			{`SELECT id FROM docs WHERE body ==> 'lux*' AND id IN ('d2', 'd3') ORDER BY id`, nil, []string{"d2", "d3"}},
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id = ?`, []any{"d3"}, []string{"d3"}},
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id IN ('d1', 'd2', 'd3') ORDER BY id`, nil, []string{"d2", "d3"}},
			{`SELECT id FROM docs WHERE id IN ('d1', 'd3') AND body ==> 'luxury OR cheap' ORDER BY id`, nil, []string{"d1", "d3"}},
			{`SELECT id, SCORE() > 0 FROM docs WHERE body ==> 'luxury' AND id = 'd2'`, nil, []string{"d2"}},
		} {
			rows, err := db.Query(tc.sql, tc.args...)
			if err != nil {
				t.Errorf("%s: %v", tc.sql, err)
				continue
			}
			var got []string
			for rows.Next() {
				cols, _ := rows.Columns()
				dest := make([]any, len(cols))
				var id string
				dest[0] = &id
				for i := 1; i < len(cols); i++ {
					dest[i] = new(any)
				}
				if err := rows.Scan(dest...); err != nil {
					t.Fatal(err)
				}
				got = append(got, id)
			}
			if err := rows.Err(); err != nil {
				t.Errorf("%s: %v", tc.sql, err)
			}
			rows.Close()
			if !slices.Equal(got, tc.want) {
				t.Errorf("%s = %v, want %v", tc.sql, got, tc.want)
			}
		}

		clean, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		var id string
		if err := clean.QueryRow(`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'd3'`).Scan(&id); err != nil || id != "d3" {
			t.Errorf("transaction without staged writes: %q, %v", id, err)
		}
		if err := clean.QueryRow(`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'd2' FOR UPDATE`).Scan(&id); err != nil || id != "d2" {
			t.Errorf("locking search by primary key: %q, %v", id, err)
		}
		_ = clean.Rollback()

		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`INSERT INTO docs (id, body) VALUES ('d4', 'luxury boat')`); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			sql  string
			want []string
		}{
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id = 'd2'`, []string{"d2"}},
			{`SELECT id FROM docs WHERE body ==> 'boat' AND id = 'd4'`, []string{"d4"}},
			{`SELECT id FROM docs WHERE body ==> 'luxury' AND id IN ('d1', 'd4') ORDER BY id`, []string{"d4"}},
		} {
			rows, err := tx.Query(tc.sql)
			if err != nil {
				t.Errorf("in transaction, %s: %v", tc.sql, err)
				continue
			}
			var got []string
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				got = append(got, id)
			}
			rows.Close()
			if !slices.Equal(got, tc.want) {
				t.Errorf("in transaction, %s = %v, want %v", tc.sql, got, tc.want)
			}
		}
	})
}
