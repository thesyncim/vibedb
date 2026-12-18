package driver

import (
	"fmt"
	"strings"
	"testing"
)

func columnarCursorSession(t testing.TB) *Session {
	t.Helper()
	s := pagedProcedureSession(t, true, 0)
	var insert strings.Builder
	insert.WriteString("INSERT INTO columnar_input(id,n) VALUES ")
	for i := range 1024 {
		if i > 0 {
			insert.WriteByte(',')
		}
		fmt.Fprintf(&insert, "(%d,%d)", i, i)
	}
	for _, sql := range []string{
		"CREATE TABLE columnar_input(id INTEGER PRIMARY KEY, n INTEGER) USING columnar",
		insert.String(),
		"CREATE PROCEDURE columnar_pages(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR SELECT id,n FROM columnar_input; END; $$",
	} {
		if _, err := s.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Begin(t.Context(), TxOptions{}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestProcedurePagedColumnarOpen(t *testing.T) {
	s := columnarCursorSession(t)
	ctx := t.Context()
	defer s.Rollback(ctx)
	for _, sql := range []string{"UPDATE columnar_input SET n=3000 WHERE id=2", "DELETE FROM columnar_input WHERE id=178", "INSERT INTO columnar_input(id,n) VALUES (1024,1024)"} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	pagedCall(t, s, "CALL columnar_pages('report')")
	if _, err := s.Exec(ctx, "DELETE FROM columnar_input WHERE id=10"); err != nil {
		t.Fatal(err)
	}
	c, err := s.Query(ctx, "FETCH ALL FROM report")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := range 1025 {
		if i == 178 {
			continue
		}
		if !c.Next() {
			t.Fatal("missing", i)
		}
		if got, _ := c.Cell(0).Int64(); got != int64(i) {
			t.Fatalf("id=%d want %d", got, i)
		}
		want := int64(i)
		if i == 2 {
			want = 3000
		}
		if got, _ := c.Cell(1).Int64(); got != want {
			t.Fatalf("n=%d want %d", got, want)
		}
	}
	if c.Next() {
		t.Fatal("extra row")
	}
}

func BenchmarkProcedurePagedColumnarOpen(b *testing.B) {
	for _, dirty := range []bool{false, true} {
		b.Run(fmt.Sprintf("dirty=%t", dirty), func(b *testing.B) {
			s := columnarCursorSession(b)
			ctx := b.Context()
			defer s.Rollback(ctx)
			if dirty {
				if _, err := s.Exec(ctx, "UPDATE columnar_input SET n=3000 WHERE id=2"); err != nil {
					b.Fatal(err)
				}
			}
			p, err := s.Prepare(ctx, "CALL columnar_pages('report')")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			closeStmt, err := s.Prepare(ctx, "CLOSE report")
			if err != nil {
				b.Fatal(err)
			}
			defer closeStmt.Close()
			var c Cursor
			b.ReportAllocs()
			for b.Loop() {
				if err = p.QueryInto(ctx, nil, &c); err != nil {
					b.Fatal(err)
				}
				if err = c.Close(); err != nil {
					b.Fatal(err)
				}
				if p := s.conn.portals.find("report"); p == nil || p.rowCount != 1024 {
					b.Fatal("missing result")
				}
				if _, err = closeStmt.Exec(ctx, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
