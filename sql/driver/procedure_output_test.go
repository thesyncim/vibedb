package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

const outputProcDDL = `CREATE PROCEDURE bump(IN delta BIGINT, INOUT total BIGINT, OUT label TEXT, OUT flag BOOLEAN, OUT missing TEXT) LANGUAGE plpgsql AS $$
BEGIN
 total := total + delta;
 label := 'hello "output"';
 flag := total > 2;
END; $$`

func TestProcedureOutputSQL(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			path := filepath.Join(t.TempDir(), "out.vdb")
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
			db = open()
			if _, err := db.Exec(outputProcDDL); err != nil {
				db.Close()
				t.Fatal(err)
			}
			if mode == "durable" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			defer db.Close()
			rows, err := db.Query("CALL bump(?, ?, NULL, NULL, NULL)", 3, 4)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			names, err := rows.Columns()
			if err != nil || !slices.Equal(names, []string{"total", "label", "flag", "missing"}) {
				t.Fatal(names, err)
			}
			if !rows.Next() {
				t.Fatal("missing row", rows.Err())
			}
			var n int64
			var label string
			var flag bool
			var missing sql.NullString
			if err := rows.Scan(&n, &label, &flag, &missing); err != nil || n != 7 || label != `hello "output"` || !flag || missing.Valid {
				t.Fatal(err, n, label, flag, missing)
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatal("extra row or error", rows.Err())
			}
			if _, err := db.Exec("DROP PROCEDURE bump(BIGINT, BIGINT)"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func outputStatement(t testing.TB) *Prepared {
	s := NewMemorySession()
	t.Cleanup(func() { s.Close() })
	if _, err := s.Exec(t.Context(), outputProcDDL); err != nil {
		t.Fatal(err)
	}
	p, err := s.Prepare(t.Context(), "CALL bump(2, 5, NULL, NULL, NULL)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	if !p.ReturnsRows() || len(p.Columns()) != 4 || len(p.AppendSchema(nil)) != 4 {
		t.Fatal("missing output metadata")
	}
	return p
}

func TestProcedureOutputNative(t *testing.T) {
	p := outputStatement(t)
	var c Cursor
	for i := 0; i < 2; i++ {
		if err := p.QueryInto(t.Context(), nil, &c); err != nil {
			t.Fatal(err)
		}
		if !c.Next() {
			t.Fatal("missing row")
		}
		if got, ok := c.Cell(0).Int64(); !ok || got != 7 {
			t.Fatal(got, ok)
		}
		if got, ok := c.Cell(1).Text(); !ok || got != `hello "output"` {
			t.Fatal(got, ok)
		}
		if !c.Cell(3).IsNull() || c.Next() {
			t.Fatal("wrong output shape")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcedureOutputRollback(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	for _, q := range []string{"CREATE TABLE posted(id INTEGER PRIMARY KEY)", `CREATE PROCEDURE post_row(OUT n INTEGER) LANGUAGE plpgsql AS $$ BEGIN
 INSERT INTO posted(id) VALUES(3);
 n:=3;
 END; $$`} {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	s.conn.exec.Options.ResultBytes = 1
	if _, err := s.Query(ctx, "CALL post_row(NULL)"); !errors.Is(err, query.ErrResultBudget) {
		t.Fatal(err)
	}
	s.conn.exec.Options.ResultBytes = 0
	c, err := s.Query(ctx, "CALL post_row(NULL)")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.Next() || string(c.Cell(0).JSON()) != "3" {
		t.Fatal("output missing")
	}
}

func BenchmarkProcedureOutputNative(b *testing.B) {
	p := outputStatement(b)
	ctx := b.Context()
	var c Cursor
	b.ReportAllocs()
	for b.Loop() {
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			b.Fatal(err)
		}
		if !c.Next() {
			b.Fatal("no row")
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
