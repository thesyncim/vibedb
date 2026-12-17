package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedureMutations(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "proc.vdb")
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer func() { db.Close() }()
			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT)")
			exec(`CREATE PROCEDURE seed(lo INTEGER, stop_at INTEGER, fail BOOLEAN) LANGUAGE plpgsql AS $$
 DECLARE text_value TEXT := 'a; $2';
 BEGIN
 FOR i IN lo..stop_at LOOP
  IF i > 5 THEN RETURN; END IF;
  INSERT INTO notes(id,label) VALUES (i,text_value);
 END LOOP;
 IF fail THEN RAISE EXCEPTION 'undo'; END IF;
 END; $$`)
			exec(`CREATE PROCEDURE revise(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 IF v IS NULL THEN DELETE FROM notes WHERE id=$1;
 ELSE UPDATE notes SET label=$2 WHERE id=$1;
 END IF;
 END; $$`)
			if mode == "file" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				db, err = sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.Exec("CALL seed(1,2,true)"); err == nil {
				t.Fatal("expected exception")
			}
			exec("CALL seed(1,2,false)")
			exec("CALL revise(1,'ok')")
			exec("CALL revise(2,NULL)")
			exec("CALL seed(5,9,false)")
			rows, err := db.Query("SELECT id,label FROM notes ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for _, want := range []struct {
				id    int
				label string
			}{{1, "ok"}, {5, "a; $2"}} {
				if !rows.Next() {
					t.Fatalf("missing row: %v", rows.Err())
				}
				var id int
				var label string
				if err := rows.Scan(&id, &label); err != nil || id != want.id || label != want.label {
					t.Fatalf("got %d %q %v, want %v", id, label, err, want)
				}
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatalf("extra row or error %v", rows.Err())
			}
		})
	}
}

func BenchmarkProcedureMutation(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE notes(id INTEGER PRIMARY KEY)", `CREATE PROCEDURE purge(k INTEGER) LANGUAGE plpgsql AS $$ BEGIN IF k > 0 THEN DELETE FROM notes WHERE id=$1; END IF; END; $$`} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	p, err := s.Prepare(ctx, "CALL purge($1)")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	args := []any{int64(1)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.Exec(ctx, args); err != nil {
			b.Fatal(err)
		}
	}
}
