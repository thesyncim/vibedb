package driver

import (
	"database/sql"
	"slices"
	"testing"
)

func TestJoinedUpdateReturning(t *testing.T) {
	for _, mode := range []string{"memory", "file", "transaction", "temp_source"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			} else {
				db = openTestDB(t)
			}
			ctx := t.Context()
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			create := "CREATE TABLE "
			if mode == "temp_source" {
				create = "CREATE TEMP TABLE "
			}
			for _, q := range []string{
				"CREATE TABLE dst(id INTEGER PRIMARY KEY,n INTEGER)",
				create + "src(k INTEGER PRIMARY KEY, ref INTEGER,n INTEGER,label TEXT)",
				"INSERT INTO dst(id,n) VALUES (1,1),(2,2),(3,3)",
				"INSERT INTO src(k,ref,n,label) VALUES (1,1,7,'cat'),(2,1,8,'dog'),(3,2,9,NULL)",
			} {
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			const q = "UPDATE dst AS d SET n=s.n+1 FROM src AS s WHERE d.id=s.ref AND d.id <= ? RETURNING d.id,d.n,s.n AS prior,s.label,d.n+s.n AS total"
			prepare := c.PrepareContext
			if mode == "transaction" {
				tx, err := c.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				prepare = tx.PrepareContext
			}
			st, err := prepare(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			for _, limit := range []int{2, 0, 1} {
				rows, err := st.QueryContext(ctx, limit)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				names, err := rows.Columns()
				if err != nil || !slices.Equal(names, []string{"id", "n", "prior", "label", "total"}) {
					t.Fatal(names, err)
				}
				seen := map[int]bool{}
				for rows.Next() {
					var id, n, prior int
					var total float64
					var label sql.NullString
					if err := rows.Scan(&id, &n, &prior, &label, &total); err != nil {
						t.Fatal(err)
					}
					if seen[id] || id < 1 || id > limit || n != prior+1 || total != float64(n+prior) {
						t.Fatal(id, n, prior, total)
					}
					seen[id] = true
					if id == 1 && !((prior == 7 && label.String == "cat") || (prior == 8 && label.String == "dog")) || id == 2 && (prior != 9 || label.Valid) {
						t.Fatal(id, n, prior, label)
					}
				}
				if err := rows.Err(); err != nil || len(seen) != limit {
					t.Fatal(seen, err)
				}
			}
		})
	}
}

func BenchmarkJoinedUpdateReturning(b *testing.B) {
	for _, tc := range []struct{ name, projection string }{{"target", "d.n"}, {"source", "d.n, s.n, d.n+s.n AS total"}} {
		b.Run(tc.name, func(b *testing.B) {
			s := NewMemorySession()
			defer s.Close()
			memoryViewExec(b, s, "CREATE TABLE dst(id INTEGER PRIMARY KEY,n INTEGER)")
			memoryViewExec(b, s, "INSERT INTO dst(id,n) VALUES (1,1),(2,2)")
			st := runtimePrepare(b, s, "UPDATE dst AS d SET n=s.n+1 FROM (VALUES(1,7),(2,9)) AS s(id,n) WHERE d.id=s.id RETURNING "+tc.projection)
			var cur Cursor
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				for range 2 {
					if !cur.Next() {
						b.Fatal("expected two rows")
					}
				}
				if cur.Next() {
					b.Fatal("expected two rows")
				}
				if err := cur.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestJoinedUpdateReturningCapture(t *testing.T) {
	db, s := openRuntimeSession(t)
	defer db.Close()
	defer s.Close()
	for _, q := range []string{"CREATE TABLE dst(id INTEGER PRIMARY KEY, n INTEGER)", "INSERT INTO dst(id,n) VALUES (1,1)"} {
		if err := testRuntimeExec(s, q, nil); err != nil {
			t.Fatal(err)
		}
	}
	st := runtimePrepare(t, s, "UPDATE dst d SET n=s.n+1 FROM (VALUES(1,7,'cat')) AS s(id,n,label) WHERE d.id=s.id RETURNING d.n, s.label")
	want := canonicalCaptureTestDocument(t, []byte(`{"id":1,"n":8}`))
	count := 0
	if err := st.CaptureMutationImagesInto(t.Context(), nil, func(key, before, after []byte) error {
		count++
		if !slices.Equal(after, want) {
			t.Fatalf("expected plain target postimage %s, got %s", want, after)
		}
		return nil
	}); err != nil || count != 1 {
		t.Fatal(err, count)
	}
}
