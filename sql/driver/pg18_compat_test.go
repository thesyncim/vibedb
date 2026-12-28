package driver_test

import (
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestPG18CompatFixesEndToEnd(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	for _, stmt := range []string{
		`CREATE TABLE p (id INTEGER PRIMARY KEY, val INTEGER, grp INTEGER, payload JSONB, tags INTEGER[])`,
		`INSERT INTO p VALUES (1, 10, 1, '{"k":null,"arr":[1,2,3]}'::jsonb, ARRAY[1,2,3])`,
		`INSERT INTO p VALUES (2, NULL, 1, '{}'::jsonb, ARRAY[2,4])`,
		`INSERT INTO p VALUES (3, -5, 2, '{"k":"v"}'::jsonb, ARRAY[7])`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("exec %s: %v", stmt, err)
		}
	}

	// 1. 1-based array subscripting with NULL for 0 and out-of-bounds.
	t.Run("array_1based", func(t *testing.T) {
		rows, err := db.Query(`SELECT id, tags[1], tags[0], tags[4] FROM p ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []struct {
			id    int
			first sql.NullInt64
			zero  sql.NullInt64
			oob   sql.NullInt64
		}
		for rows.Next() {
			var r struct {
				id    int
				first sql.NullInt64
				zero  sql.NullInt64
				oob   sql.NullInt64
			}
			if err := rows.Scan(&r.id, &r.first, &r.zero, &r.oob); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if len(got) != 3 {
			t.Fatalf("rows = %d, want 3", len(got))
		}
		wantFirst := []int64{1, 2, 7}
		for i, r := range got {
			if !r.first.Valid || r.first.Int64 != wantFirst[i] {
				t.Fatalf("row %d tags[1] = %+v, want %d", i, r.first, wantFirst[i])
			}
			if r.zero.Valid || r.oob.Valid {
				t.Fatalf("row %d tags[0]/tags[4] = (%+v, %+v), want NULL", i, r.zero, r.oob)
			}
		}
	})

	// 2. JSON null inside JSONB is distinct from SQL NULL.
	t.Run("jsonb_typeof_null", func(t *testing.T) {
		rows, err := db.Query(`SELECT id, jsonb_typeof(payload->'k'), (payload->'k') IS NULL FROM p ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		type row struct {
			id     int
			kType  sql.NullString
			isNull bool
		}
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.id, &r.kType, &r.isNull); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		want := []row{
			{id: 1, kType: sql.NullString{String: "null", Valid: true}, isNull: false},
			{id: 2, kType: sql.NullString{Valid: false}, isNull: true},
			{id: 3, kType: sql.NullString{String: "string", Valid: true}, isNull: false},
		}
		if !slices.Equal(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	// 3. Parenthesized boolean expressions with IS [NOT] NULL/TRUE/FALSE on typed columnar table.
	t.Run("paren_bool_is_tests", func(t *testing.T) {
		cases := []struct {
			sql  string
			want []int
		}{
			{`SELECT id FROM p WHERE (val > 0) IS NULL ORDER BY id`, []int{2}},
			{`SELECT id FROM p WHERE (val > 0) IS NOT NULL ORDER BY id`, []int{1, 3}},
			{`SELECT id FROM p WHERE (val > 0) IS TRUE ORDER BY id`, []int{1}},
			{`SELECT id FROM p WHERE (val > 0) IS NOT TRUE ORDER BY id`, []int{2, 3}},
			{`SELECT id FROM p WHERE (val > 0) IS FALSE ORDER BY id`, []int{3}},
			{`SELECT id FROM p WHERE (val > 0) IS NOT FALSE ORDER BY id`, []int{1, 2}},
		}
		for _, tc := range cases {
			rows, err := db.Query(tc.sql)
			if err != nil {
				t.Fatalf("%s: %v", tc.sql, err)
			}
			var got []int
			for rows.Next() {
				var id int
				if err := rows.Scan(&id); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				got = append(got, id)
			}
			rows.Close()
			if !slices.Equal(got, tc.want) {
				t.Fatalf("%s = %v, want %v", tc.sql, got, tc.want)
			}
		}
	})

	// 4. Chained CTE referencing an earlier grouped CTE via JOIN.
	t.Run("cte_chained", func(t *testing.T) {
		q := `WITH grp_stats AS (
			SELECT grp, COUNT(*) AS cnt, SUM(val) AS sum_val FROM p GROUP BY grp
		), filtered AS (
			SELECT p.id, p.grp, p.val, gs.cnt, gs.sum_val FROM p p JOIN grp_stats gs ON p.grp = gs.grp WHERE gs.cnt >= 1
		) SELECT id, grp, val, cnt, sum_val FROM filtered ORDER BY id ASC`
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []int
		for rows.Next() {
			var id, grp, cnt int
			var val, sumVal sql.NullInt64
			if err := rows.Scan(&id, &grp, &val, &cnt, &sumVal); err != nil {
				t.Fatal(err)
			}
			got = append(got, id)
		}
		if !slices.Equal(got, []int{1, 2, 3}) {
			t.Fatalf("got ids %v, want [1 2 3]", got)
		}
	})

	// 5. Tableless WITH RECURSIVE sequence generator.
	t.Run("recursive_no_table", func(t *testing.T) {
		q := `WITH RECURSIVE seq(n, total) AS (
			SELECT 1, 1
			UNION ALL
			SELECT n + 1, total + n + 1 FROM seq WHERE n < 5
		) SELECT n, total FROM seq ORDER BY n ASC`
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		type pair struct{ n, total int }
		var got []pair
		for rows.Next() {
			var p pair
			if err := rows.Scan(&p.n, &p.total); err != nil {
				t.Fatal(err)
			}
			got = append(got, p)
		}
		want := []pair{{1, 1}, {2, 3}, {3, 6}, {4, 10}, {5, 15}}
		if !slices.Equal(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
}
