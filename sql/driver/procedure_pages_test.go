package driver

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func pagedProcedureSession(t testing.TB, durable bool, n int) *Session {
	t.Helper()
	ctx := t.Context()
	var s *Session
	if durable {
		d, err := Open(filepath.Join(t.TempDir(), "pages.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		s, err = d.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		s = NewMemorySession()
	}
	t.Cleanup(func() { s.Close() })
	for _, ddl := range []string{"CREATE TABLE cursor_input(id INTEGER PRIMARY KEY, n INTEGER)", `CREATE PROCEDURE paged(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR SELECT id,n FROM cursor_input; END; $$`, `CREATE PROCEDURE sorted_pages(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR EXECUTE 'SELECT id,n FROM cursor_input WHERE n>=2 ORDER BY n DESC LIMIT 70 OFFSET 7'; END; $$`} {
		if _, err := s.Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	ins, err := s.Prepare(ctx, "INSERT INTO cursor_input(id,n) VALUES (?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer ins.Close()
	var args [2]any
	for i := range n {
		if durable && i > 0 && i%32 == 0 {
			if err = s.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err = s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		args[0], args[1] = int64(i), int64(i)
		if _, err = ins.Exec(ctx, args[:]); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func pagedCall(t *testing.T, s *Session, sql string) {
	t.Helper()
	c, err := s.Query(t.Context(), sql)
	if err != nil {
		t.Fatal(err)
	}
	if c.prepared.statement.funcDDL.call.pages == nil {
		t.Fatal("materialized cursor")
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestProcedurePagedLocalOpen(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := pagedProcedureSession(t, disk, 181)
		ctx := t.Context()
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, sql := range []string{"UPDATE cursor_input SET n=999 WHERE id=2", "DELETE FROM cursor_input WHERE id=178", "INSERT INTO cursor_input(id,n) VALUES (195,195)"} {
			if _, err := s.Exec(ctx, sql); err != nil {
				t.Fatal(err)
			}
		}
		pagedCall(t, s, "CALL sorted_pages('report')")
		if _, err := s.Exec(ctx, "DELETE FROM cursor_input WHERE id=174"); err != nil {
			t.Fatal(err)
		}
		c, err := s.Query(ctx, "FETCH ALL FROM report")
		if err != nil {
			t.Fatal(err)
		}
		for i := range 70 {
			if !c.Next() {
				t.Fatal("missing", i)
			}
			if got, _ := c.Cell(1).Int64(); got != int64(174-i) {
				t.Fatalf("disk=%t row %d got %d", disk, i, got)
			}
		}
		if c.Next() {
			t.Fatal("extra row")
		}
		c.Close()
		if err = s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcedurePagedBeyondResultLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("large cursor")
	}
	const n = 100001
	s := pagedProcedureSession(t, false, n)
	ctx := t.Context()
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	opened, err := s.Query(ctx, "CALL paged('report')")
	if err != nil {
		t.Fatal(err)
	}
	if err = opened.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.conn.temps.readSnapshot.Table("cursor_input"); ok {
		t.Fatal("materialized source")
	}
	if p := s.conn.portals.find("report"); p == nil || p.spill == nil || !p.spill.Spilled() || p.rowCount != n {
		t.Fatal("expected large spilled cursor")
	}
	c, err := s.Query(ctx, "FETCH LAST FROM report")
	if err != nil {
		t.Fatal(err)
	}
	if !c.Next() {
		t.Fatal("missing last row")
	}
	if got, _ := c.Cell(1).Int64(); got != n-1 {
		t.Fatal(got)
	}
	c.Close()
	if err = s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkProcedurePagedOpen(b *testing.B) {
	for _, mode := range []string{"memory", "durable"} {
		b.Run(mode, func(b *testing.B) {
			s := pagedProcedureSession(b, mode == "durable", 1024)
			ctx := b.Context()
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				b.Fatal(err)
			}
			defer s.Rollback(ctx)
			p, err := s.Prepare(ctx, "CALL paged('report')")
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

func TestProcedurePagedExplicitQuota(t *testing.T) {
	s := pagedProcedureSession(t, false, 130)
	ctx := t.Context()
	if err := s.SetResultLimits(100, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	defer s.Rollback(ctx)
	if _, err := s.Query(ctx, "CALL paged('report')"); !errors.Is(err, query.ErrResultBudget) {
		t.Fatalf("expected cumulative result limit, got %v", err)
	}
	if len(s.conn.portals.entries) != 0 || s.conn.exec.Options.ResultRows != 100 || s.conn.exec.Options.ResultBytes != 0 {
		t.Fatal("failed OPEN leaked a cursor or changed the session limits")
	}
}

func TestProcedurePagedSmallSnapshot(t *testing.T) {
	ctx := t.Context()
	s := pagedProcedureSession(t, false, 64)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	defer s.Rollback(ctx)
	for _, cmd := range []string{"CALL sorted_pages('before_change')", "UPDATE cursor_input SET n=1000 WHERE id=2", "CALL sorted_pages('after_change')"} {
		if strings.HasPrefix(cmd, "CALL") {
			c, err := s.Query(ctx, cmd)
			if err != nil {
				t.Fatal(err)
			}
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			if _, ok := s.conn.temps.readSnapshot.Table("cursor_input"); ok {
				t.Fatal("small OPEN materialized a catalog snapshot")
			}
		} else if _, err := s.Exec(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		want int64
	}{{"before_change", 56}, {"after_change", 57}} {
		c, err := s.Query(ctx, "FETCH FIRST FROM "+tc.name)
		if err != nil {
			t.Fatal(err)
		}
		if !c.Next() {
			t.Fatal("empty result")
		}
		if n, ok := c.Cell(1).Int64(); !ok || n != tc.want {
			t.Fatalf("%s got %d want %d", tc.name, n, tc.want)
		}
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcedurePagedDescendingColumns(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, stmt := range []string{
		"CREATE TABLE messages(id INTEGER PRIMARY KEY, label TEXT)",
		"INSERT INTO messages(id,label) VALUES (-7,'first'),(3,'second'),(9,'third')",
		"CREATE PROCEDURE backwards(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR SELECT label,id,id FROM messages ORDER BY id DESC; END; $$",
	} {
		if _, err := s.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	defer s.Rollback(ctx)
	c, err := s.Query(ctx, "CALL backwards('saved')")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Exec(ctx, "UPDATE messages SET label='new' WHERE id=9"); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(ctx, "FETCH ALL FROM saved")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i, id := range []int64{9, 3, -7} {
		if !rows.Next() {
			t.Fatal("missing row", i)
		}
		if got, _ := rows.Cell(0).Text(); got != [3]string{"third", "second", "first"}[i] {
			t.Fatal(got)
		}
		for _, col := range []int{1, 2} {
			if n, ok := rows.Cell(col).Int64(); !ok || n != id {
				t.Fatal(i, n, id)
			}
		}
	}
	if rows.Next() {
		t.Fatal("extra rows")
	}
}
