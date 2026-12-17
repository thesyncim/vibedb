package driver

import (
	"database/sql"
	"path/filepath"
	"testing"

	ast "github.com/thesyncim/vibedb/sql"
)

func TestProcedureSharedPlan(t *testing.T) {
	parse := func(src string) *ast.Statement {
		t.Helper()
		tree, err := ast.ParseStatement(src)
		if err != nil {
			t.Fatal(err)
		}
		return tree
	}
	create := parse(`CREATE PROCEDURE log_change(k INTEGER, v TEXT) LANGUAGE SQL AS $$
		INSERT INTO log_entries(before_text, after_text, id) VALUES ($2, '$1', $1);
		UPDATE notes SET body = $2, title = $2 WHERE id = $1;
	$$`)
	def, err := ChangeProcedureDefinition(create, nil)
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := ChangeProcedureDefinition(parse("DROP PROCEDURE IF EXISTS log_change(TEXT)"), def)
	if err != nil || unchanged != def {
		t.Fatalf("mismatched IF EXISTS changed definition: %v, %v", unchanged, err)
	}
	p, err := CompileProcedure(*def)
	if err != nil {
		t.Fatal(err)
	}
	if p.Steps() != 2 || p.StepParams(0) != 2 || p.StepParams(1) != 3 {
		t.Fatal("unexpected procedure plan")
	}
	var values [8]any
	if err := p.BindCall(t.Context(), parse("CALL log_change(?, ?)").Call, []any{int64(42), "edited"}, &values); err != nil {
		t.Fatal(err)
	}
	var scratch [3]any
	if got := p.BindStep(0, &values, scratch[:]); len(got) != 2 || got[0] != "edited" || got[1] != int64(42) {
		t.Fatalf("insert bindings: %v", got)
	}
	if got := p.BindStep(1, &values, scratch[:]); len(got) != 3 || got[0] != "edited" || got[1] != "edited" || got[2] != int64(42) {
		t.Fatalf("update bindings: %v", got)
	}
	if allocs := testing.AllocsPerRun(100, func() { p.BindStep(1, &values, scratch[:]) }); allocs != 0 {
		t.Fatalf("binding allocated %g objects", allocs)
	}
}

func TestProcedure(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "proc.vdb")
			open := func() *sql.DB {
				if mode == "memory" {
					return OpenMemory()
				}
				db, err := sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() { db.Close() }()
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := db.Exec(q, args...); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			count := func(want int) {
				t.Helper()
				var n int
				if err := db.QueryRow("SELECT count(*) FROM items").Scan(&n); err != nil || n != want {
					t.Fatalf("count=%d want %d err=%v", n, want, err)
				}
			}
			exec("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
			exec("CREATE PROCEDURE add_item(IN k INTEGER, label TEXT) LANGUAGE SQL AS $$ INSERT INTO items (id,label) VALUES ($1,$2); $$")
			if mode == "file" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			exec("CALL public.add_item(1,'first')")
			count(1)
			call, err := db.Prepare("CALL add_item($1,$2)")
			if err != nil {
				t.Fatal(err)
			}
			defer call.Close()
			if _, err = call.Exec(2, "second"); err != nil {
				t.Fatal(err)
			}
			count(2)
			exec("CREATE OR REPLACE PROCEDURE add_item(IN k INTEGER, label TEXT) LANGUAGE SQL AS $$ INSERT INTO items (id,label) VALUES ($1,$2); INSERT INTO items (id,label) VALUES (1,'duplicate'); $$")
			if _, err = call.Exec(3, "third"); err == nil {
				t.Fatal("expected duplicate key")
			}
			count(2)
			exec("CREATE OR REPLACE PROCEDURE add_item(IN k INTEGER, label TEXT) LANGUAGE SQL AS $$ INSERT INTO items (id,label) VALUES ($1,$2); $$")
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec("SAVEPOINT __vibedb_procedure"); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if _, err = tx.Exec("CALL add_item(4,'fourth')"); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if _, err = tx.Exec("ROLLBACK TO SAVEPOINT __vibedb_procedure"); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if _, err = tx.Exec("CALL add_item(4,'fourth')"); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if err = tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			count(2)
			exec("DROP PROCEDURE IF EXISTS add_item(TEXT,TEXT)")
			exec("DROP PROCEDURE add_item(INTEGER,TEXT)")
			if _, err = call.Exec(5, "five"); err == nil {
				t.Fatal("stale plan executed")
			}
			count(2)
		})
	}
}
func BenchmarkProcedure(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE items (id INTEGER PRIMARY KEY)", "CREATE PROCEDURE remove_item(k INTEGER) LANGUAGE SQL AS $$ DELETE FROM items WHERE id=$1; $$"} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	p, err := s.Prepare(ctx, "CALL remove_item($1)")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	args := []any{int64(1)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err = p.Exec(ctx, args); err != nil {
			b.Fatal(err)
		}
	}
}

func TestProcedureVoidBlock(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	if _, err := s.Exec(ctx, `CREATE PROCEDURE guard(k INTEGER) AS $$ BEGIN IF k < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN; END; $$ LANGUAGE plpgsql`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "CALL guard(1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "CALL guard(-1)"); err == nil {
		t.Fatal("exception ignored")
	}
}
func BenchmarkProcedureBlock(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	ctx := b.Context()
	if _, err := s.Exec(ctx, "CREATE PROCEDURE guard(k INTEGER) LANGUAGE plpgsql AS $$ BEGIN IF k < 0 THEN RAISE EXCEPTION 'negative'; END IF; RETURN; END; $$"); err != nil {
		b.Fatal(err)
	}
	p, err := s.Prepare(ctx, "CALL guard($1)")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	args := []any{int64(1)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err = p.Exec(ctx, args); err != nil {
			b.Fatal(err)
		}
	}
}
