package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestDeclaredStar(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "file" {
				db = openTestDB(t)
			} else {
				db = OpenMemory()
				defer db.Close()
			}
			ctx := t.Context()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			for _, q := range []string{
				"CREATE TABLE products (z INTEGER, id INTEGER PRIMARY KEY, \"a/b\" INTEGER, note TEXT)",
				"INSERT INTO products (z, id, \"a/b\", note) VALUES (9, 1, 21, NULL)",
			} {
				if _, err := conn.ExecContext(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			p, err := conn.PrepareContext(ctx, "SELECT * FROM products AS p WHERE p.id = ?")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			for _, id := range []int{1, 2, 1} {
				rows, err := p.QueryContext(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				cols, err := rows.Columns()
				if err != nil || !slices.Equal(cols, []string{"z", "id", "a/b", "note"}) {
					t.Fatalf("columns %q, %v", cols, err)
				}
				if rows.Next() != (id == 1) {
					t.Fatal("wrong number of rows", rows.Err())
				}
				if id == 1 {
					var z, key, a int
					var note sql.NullString
					if err := rows.Scan(&z, &key, &a, &note); err != nil || z != 9 || key != 1 || a != 21 || note.Valid {
						t.Fatalf("row %d %d %d %v: %v", z, key, a, note, err)
					}
				}
				if rows.Next() || rows.Err() != nil {
					t.Fatal("extra row or error", rows.Err())
				}
				rows.Close()
			}
			var raw []byte
			if err := conn.QueryRowContext(ctx, `SELECT p."$doc" FROM products AS p`).Scan(&raw); err != nil || len(raw) == 0 || raw[0] != '{' {
				t.Fatalf("qualified document = %s, %v", raw, err)
			}
		})
	}
}

func TestDeclaredPositionalInsert(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var db *sql.DB
			if mode == "file" {
				db = openTestDB(t)
			} else {
				db = OpenMemory()
				defer db.Close()
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := conn.ExecContext(ctx, q, args...); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec("CREATE TABLE counter (z INTEGER, id INTEGER PRIMARY KEY, b INTEGER)")
			exec("INSERT INTO counter VALUES (?, ?, ?), (?, ?, ?)", 10, 1, 7, 11, 2, nil)
			for _, q := range []string{"INSERT INTO counter VALUES (1,3,4,5)", "INSERT INTO counter VALUES (1,3,4),(1,4)", "INSERT INTO counter VALUES (1,3),(1,4,5)"} {
				if _, err := conn.ExecContext(ctx, q); err == nil {
					t.Fatalf("accepted wrong arity: %s", q)
				}
			}
			for _, tc := range []struct {
				filter string
				want   int
			}{
				{"b IN (7, NULL)", 1}, {"b NOT IN (8, NULL)", 0}, {"b NOT IN (NULL)", 0}, {"NOT (b IN (NULL, 8))", 0}, {"b IN (8, NULL) OR b IS NULL", 1},
			} {
				var count int
				if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM counter WHERE "+tc.filter).Scan(&count); err != nil || count != tc.want {
					t.Fatalf("%s: got %d,%v, want %d", tc.filter, count, err, tc.want)
				}
			}
			exec("ALTER TABLE counter ADD COLUMN a INTEGER")
			exec("INSERT INTO counter VALUES (12,3,8,90)")
			var z, id, b, a int
			if err := conn.QueryRowContext(ctx, "SELECT * FROM counter WHERE id=3").Scan(&z, &id, &b, &a); err != nil || z != 12 || id != 3 || b != 8 || a != 90 {
				t.Fatalf("after ADD COLUMN got %d %d %d %d, %v", z, id, b, a, err)
			}
			exec("ALTER TABLE counter RENAME COLUMN z TO total")
			if err := conn.QueryRowContext(ctx, "SELECT * FROM counter WHERE id=3").Scan(&z, &id, &b, &a); err != nil || z != 12 || id != 3 || b != 8 || a != 90 {
				t.Fatalf("after RENAME COLUMN got %d %d %d %d, %v", z, id, b, a, err)
			}
			exec("ALTER TABLE counter DROP COLUMN b")
			exec("INSERT INTO counter VALUES (13,4,91)")
			if err := conn.QueryRowContext(ctx, "SELECT * FROM counter WHERE id=4").Scan(&z, &id, &a); err != nil || z != 13 || id != 4 || a != 91 {
				t.Fatalf("after DROP COLUMN got %d %d %d, %v", z, id, a, err)
			}
		})
	}
}

func TestDeclaredWideIndexReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wide.vdb")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	for _, q := range []string{
		"CREATE TABLE wide (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, d INTEGER, e INTEGER, f INTEGER, g INTEGER, h INTEGER)",
		"INSERT INTO wide (id,a,b,c,d,e,f,g,h) VALUES (1,1,2,3,4,5,6,7,8)",
		"CREATE UNIQUE INDEX wide_key ON wide(a,b,c,d,e,f,g,h)",
		"INSERT INTO wide (id,a,b,c,d,e,f,g,h) VALUES (2,1,2,3,4,5,6,7,9)",
		"UPDATE wide SET h=10 WHERE id=2",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	var first, last, aa, bb, cc, dd, ee, ff, gg int
	if err := db.QueryRow("SELECT * FROM wide WHERE id=1").Scan(&first, &aa, &bb, &cc, &dd, &ee, &ff, &gg, &last); err != nil || first != 1 || last != 8 {
		t.Fatalf("after reopen got first %d last %d, %v", first, last, err)
	}
	var id int
	if err := db.QueryRow("SELECT id FROM wide WHERE a=1 AND b=2 AND c=3 AND d=4 AND e=5 AND f=6 AND g=7 AND h=10").Scan(&id); err != nil || id != 2 {
		t.Fatalf("after reopen got id %d, %v", id, err)
	}
	if _, err := db.Exec("INSERT INTO wide (id,a,b,c,d,e,f,g,h) VALUES (3,1,2,3,4,5,6,7,10)"); err == nil {
		t.Fatal("duplicate key accepted after reopen")
	}
	if _, err := db.Exec("INSERT INTO wide VALUES (3,1,2,3,4,5,6,7,9)"); err != nil {
		t.Fatal("old index key retained after update", err)
	}
}

func TestDeclaredRenameDropTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rename.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	for _, stmt := range []string{"CREATE TABLE orders (z INTEGER NOT NULL, id INTEGER PRIMARY KEY, extra INTEGER)", "INSERT INTO orders VALUES (12,1,77)"} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	for _, commit := range []bool{false, true} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for _, q := range []string{"ALTER TABLE orders RENAME COLUMN z TO amount", "ALTER TABLE orders DROP COLUMN extra"} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				t.Fatal(q, err)
			}
		}
		var amount, id int
		if err := tx.QueryRowContext(ctx, "SELECT * FROM orders").Scan(&amount, &id); err != nil || amount != 12 || id != 1 {
			t.Fatalf("transactional row %d %d, %v", amount, id, err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = sql.Open("vibedb", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.QueryRowContext(ctx, "SELECT * FROM orders").Scan(&amount, &id); err != nil || amount != 12 || id != 1 {
				t.Fatalf("committed row %d %d, %v", amount, id, err)
			}
			var raw string
			if err := db.QueryRowContext(ctx, `SELECT o."$doc" FROM orders AS o`).Scan(&raw); err != nil || strings.Contains(raw, "\"extra\"") || strings.Contains(raw, "\"z\"") {
				t.Fatalf("dropped or renamed field retained: %q, %v", raw, err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			var extra int
			if err := db.QueryRowContext(ctx, "SELECT * FROM orders").Scan(&amount, &id, &extra); err != nil || amount != 12 || id != 1 || extra != 77 {
				t.Fatalf("rolled back row %d %d %d, %v", amount, id, extra, err)
			}
		}
	}
}

func TestDeclaredRenameBudgetRollback(t *testing.T) {
	db, session := openRuntimeSession(t)
	defer db.Close()
	defer session.Close()
	ctx := t.Context()
	for _, stmt := range []string{"CREATE TABLE costs (amount INTEGER, id INTEGER PRIMARY KEY)", "INSERT INTO costs VALUES (42,1)"} {
		if _, err := session.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := session.SetIntermediateLimit(1); err != nil {
		t.Fatal(err)
	}
	if err := session.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err := session.Exec(ctx, "ALTER TABLE costs RENAME COLUMN amount TO price")
	var budget *query.IntermediateBudgetError
	if !errors.As(err, &budget) || budget.Limit != 1 {
		t.Fatalf("expected a 1 byte budget rejection, got %v", err)
	}
	if err := session.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := session.SetIntermediateLimit(0); err != nil {
		t.Fatal(err)
	}
	var row Cursor
	if err := session.QueryInto(ctx, "SELECT amount FROM costs WHERE id=1", nil, &row); err != nil {
		t.Fatal(err)
	}
	defer row.Close()
	if !row.Next() {
		t.Fatal("missing row after failed ALTER")
	}
	if got, ok := row.Cell(0).Int64(); !ok || got != 42 {
		t.Fatalf("after rollback got %d,%v", got, ok)
	}
}

func TestDeclaredReturningRowAssignments(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var db *sql.DB
			if mode == "file" {
				db = openTestDB(t)
			} else {
				db = OpenMemory()
				defer db.Close()
			}
			if _, err := db.ExecContext(ctx, "CREATE TABLE tally (id INTEGER PRIMARY KEY, z INTEGER DEFAULT 10, a INTEGER, label TEXT)"); err != nil {
				t.Fatal(err)
			}
			check := func(src string, rows *sql.Rows, err error, wantID, wantZ, wantA int) {
				t.Helper()
				if err != nil {
					t.Fatal(src, err)
				}
				defer rows.Close()
				cols, err := rows.Columns()
				if err != nil || !slices.Equal(cols, []string{"id", "z", "a", "label"}) {
					t.Fatalf("%s: columns %v, %v", src, cols, err)
				}
				var id, z, a int
				var label string
				if !rows.Next() {
					t.Fatal(src, rows.Err())
				}
				if err := rows.Scan(&id, &z, &a, &label); err != nil || id != wantID || z != wantZ || a != wantA || label != "dog" {
					t.Fatalf("%s: %d %d %d %q %v", src, id, z, a, label, err)
				}
				if rows.Next() || rows.Err() != nil {
					t.Fatal(src, rows.Err())
				}
			}
			const insert = "INSERT INTO tally (id,z,a,label) VALUES (1,5,7,'dog') RETURNING *"
			rows, err := db.QueryContext(ctx, insert)
			check(insert, rows, err, 1, 5, 7)
			const change = "UPDATE tally AS x SET (z,a)=ROW(x.a+?,x.z) WHERE x.id=? RETURNING x.*"
			st, err := db.PrepareContext(ctx, change)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			rows, err = st.QueryContext(ctx, 2, 1)
			check(change, rows, err, 1, 9, 5)
			rows, err = st.QueryContext(ctx, 3, 1)
			check(change, rows, err, 1, 8, 9)
			const copySQL = "INSERT INTO tally SELECT id+1,z,a+1,label FROM tally WHERE id=1 RETURNING *"
			rows, err = db.QueryContext(ctx, copySQL)
			check(copySQL, rows, err, 2, 8, 10)
			const defaults = "UPDATE tally SET (z,a)=(DEFAULT,z) WHERE id=2 RETURNING *"
			rows, err = db.QueryContext(ctx, defaults)
			check(defaults, rows, err, 2, 10, 8)
			const del = "DELETE FROM tally WHERE id=2 RETURNING *"
			rows, err = db.QueryContext(ctx, del)
			check(del, rows, err, 2, 10, 8)
			{
				rows, err = db.QueryContext(ctx, "UPDATE tally AS t SET z=42 FROM (VALUES(9)) AS v(i) WHERE t.a=v.i RETURNING *")
				if err != nil {
					t.Fatal("UPDATE FROM RETURNING *:", err)
				}
				cols, err := rows.Columns()
				if err != nil || !slices.Equal(cols, []string{"id", "z", "a", "label", "i"}) {
					rows.Close()
					t.Fatalf("UPDATE FROM RETURNING * cols = %v, %v", cols, err)
				}
				var id, z, a, vi int
				var label string
				if !rows.Next() || rows.Scan(&id, &z, &a, &label, &vi) != nil || id != 1 || z != 42 || a != 9 || label != "dog" || vi != 9 {
					rows.Close()
					t.Fatalf("UPDATE FROM RETURNING * row = (%d,%d,%d,%q,%d), err=%v", id, z, a, label, vi, rows.Err())
				}
				rows.Close()

				var only int
				if err := db.QueryRowContext(ctx, "UPDATE tally AS t SET z=43 FROM (VALUES(9)) AS v(i) WHERE t.a=v.i RETURNING v.*").Scan(&only); err != nil || only != 9 {
					t.Fatalf("UPDATE FROM RETURNING v.* = %d, %v", only, err)
				}

				rows, err = db.QueryContext(ctx, "DELETE FROM tally AS t USING (VALUES(9)) AS v(i) WHERE t.a=v.i RETURNING *")
				if err != nil {
					t.Fatal("DELETE USING RETURNING *:", err)
				}
				cols, err = rows.Columns()
				if err != nil || !slices.Equal(cols, []string{"id", "z", "a", "label", "i"}) {
					rows.Close()
					t.Fatalf("DELETE USING RETURNING * cols = %v, %v", cols, err)
				}
				if !rows.Next() || rows.Scan(&id, &z, &a, &label, &vi) != nil || id != 1 || z != 43 || a != 9 || label != "dog" || vi != 9 {
					rows.Close()
					t.Fatalf("DELETE USING RETURNING * row = (%d,%d,%d,%q,%d), err=%v", id, z, a, label, vi, rows.Err())
				}
				rows.Close()
				// Re-insert so the rest of the test sees the original row.
				if _, err := db.ExecContext(ctx, "INSERT INTO tally (id,z,a,label) VALUES (1,42,9,'dog')"); err != nil {
					t.Fatal(err)
				}
			}
			const joined = "UPDATE tally AS t SET z=v.i+1 FROM (VALUES(9)) AS v(i) WHERE t.a=v.i RETURNING t.z, v.i, t.z+v.i"
			var z, source int
			var sum float64
			if err := db.QueryRowContext(ctx, joined).Scan(&z, &source, &sum); err != nil || z != 10 || source != 9 || sum != 19 {
				t.Fatal(z, source, sum, err)
			}
			const fromValues = "UPDATE tally AS t SET z=v.i FROM (VALUES(100,9),(105,7)) AS v(i,j) WHERE t.a=v.j RETURNING t.*"
			rows, err = db.QueryContext(ctx, fromValues)
			check(fromValues, rows, err, 1, 100, 9)
			// A value outside the integer column's width must not leave a
			// partial insert (PostgreSQL: 22003 integer out of range).
			if _, err := db.ExecContext(ctx, "INSERT INTO tally SELECT id+2,z,a+3000000000,label FROM tally"); err == nil {
				t.Fatal("accepted an int8 value for an integer column")
			}
			var count int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tally").Scan(&count); err != nil || count != 1 {
				t.Fatalf("rows after rejection = %d, %v", count, err)
			}
		})
	}
}

func BenchmarkDeclaredRowAssignment(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, sql := range []string{"CREATE TABLE tally (id INTEGER PRIMARY KEY, z INTEGER, a INTEGER)", "INSERT INTO tally (id,z,a) VALUES (1,5,7)"} {
		if _, err := s.Exec(ctx, sql); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, sql string }{
		{"columns", "UPDATE tally SET z=a,a=z WHERE id=?"},
		{"row", "UPDATE tally SET (z,a)=(a,z) WHERE id=?"},
		{"bound_columns", "UPDATE tally SET z=?,a=? WHERE id=?"},
		{"bound_row", "UPDATE tally SET (z,a)=(?,?) WHERE id=?"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			args := []any{int64(1)}
			if strings.HasPrefix(tc.name, "bound_") {
				args = []any{int64(5), int64(7), int64(1)}
			}
			if _, err := st.Exec(ctx, args); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				r, err := st.Exec(ctx, args)
				if err != nil || r.RowsAffected != 1 {
					b.Fatal(r, err)
				}
			}
		})
	}
}
