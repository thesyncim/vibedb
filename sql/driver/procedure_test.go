package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	ast "github.com/thesyncim/vibedb-ext/sql"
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
	run, host := new(ProcedureRun[*fakeStep]), new(fakeProcedureHost)
	if err := run.Prepare(t.Context(), host, p, parse("CALL log_change(?, ?)").Call); err != nil {
		t.Fatal(err)
	}
	args := []any{int64(42), "edited"}
	call := func(implicit bool) error {
		host.log = host.log[:0]
		if err := run.Bind(args); err != nil {
			t.Fatal(err)
		}
		return run.Execute(t.Context(), implicit, nil)
	}
	for _, tc := range []struct {
		implicit bool
		fail     string
		want     string
	}{
		{true, "", "begin,exec edited 42,exec edited edited 42,commit"},
		{false, "", "mark,exec edited 42,exec edited edited 42,release"},
		{true, "exec edited edited 42", "begin,exec edited 42,exec edited edited 42,rollback"},
		{false, "exec edited edited 42", "mark,exec edited 42,exec edited edited 42,undo,release"},
		{false, "release", "mark,exec edited 42,exec edited edited 42,release,failed"},
		{true, "begin", "begin"},
		{false, "mark", "mark"},
	} {
		host.fail = tc.fail
		if err := call(tc.implicit); (err != nil) != (tc.fail != "") {
			t.Errorf("implicit %v, failing %q: %v", tc.implicit, tc.fail, err)
		}
		if got := strings.Join(host.log, ","); got != tc.want {
			t.Errorf("implicit %v, failing %q:\ngot  %s\nwant %s", tc.implicit, tc.fail, got, tc.want)
		}
	}
	host.fail, host.quiet = "", true
	if allocs := testing.AllocsPerRun(100, func() { _ = call(true) }); allocs != 0 {
		t.Fatalf("a prepared CALL allocated %g objects", allocs)
	}
	if err := run.Close(); err != nil || host.open != 0 {
		t.Fatalf("closing left %d statements open: %v", host.open, err)
	}
}

type fakeStep struct{ host *fakeProcedureHost }

func (s *fakeStep) Close() error { s.host.open--; return nil }

// fakeProcedureHost records what a CALL asks of its session.
type fakeProcedureHost struct {
	log   []string
	fail  string
	quiet bool
	open  int
}

func (h *fakeProcedureHost) note(event string) error {
	if h.quiet {
		return nil
	}
	h.log = append(h.log, event)
	if event == h.fail {
		return errors.New(event)
	}
	return nil
}

func (h *fakeProcedureHost) PrepareStep(context.Context, string, int, bool) (*fakeStep, error) {
	h.open++
	return &fakeStep{h}, nil
}

func (h *fakeProcedureHost) ExecStep(_ context.Context, _ *fakeStep, args []any) error {
	if h.quiet {
		return nil
	}
	return h.note("exec " + strings.TrimSuffix(fmt.Sprintln(args...), "\n"))
}

func (h *fakeProcedureHost) QueryStep(context.Context, *fakeStep, []any, int) ([]string, ProcedureRows, error) {
	return nil, nil, errors.New("no queries")
}

func (h *fakeProcedureHost) ReusePlans() bool                               { return true }
func (h *fakeProcedureHost) Begin(context.Context, TxOptions) error         { return h.note("begin") }
func (h *fakeProcedureHost) Commit(context.Context) error                   { return h.note("commit") }
func (h *fakeProcedureHost) Rollback(context.Context) error                 { return h.note("rollback") }
func (h *fakeProcedureHost) Savepoint(context.Context, string) error        { return h.note("mark") }
func (h *fakeProcedureHost) RollbackTo(context.Context, string) error       { return h.note("undo") }
func (h *fakeProcedureHost) ReleaseSavepoint(context.Context, string) error { return h.note("release") }
func (h *fakeProcedureHost) MarkFailed()                                    { _ = h.note("failed") }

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

func TestProcedureInputIntForFloat(t *testing.T) {
	op := ast.Operand{Kind: ast.OperandParam, Ordinal: 0}
	for _, typ := range []string{"DOUBLE", "REAL"} {
		got, err := procedureInput(op, typ, []any{int(7)})
		if err != nil {
			t.Fatalf("procedureInput(%s, int(7)) err = %v", typ, err)
		}
		if f, ok := got.(float64); !ok || f != 7 {
			t.Fatalf("procedureInput(%s, int(7)) = %T %v, want float64(7)", typ, got, got)
		}
	}
}
