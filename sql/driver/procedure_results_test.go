package driver

import (
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
)

var resultDDL = []string{
	"CREATE TABLE tickets(id INTEGER PRIMARY KEY, label TEXT)",
	"INSERT INTO tickets(id,label) VALUES (1,'one'),(2,'two')",
	`CREATE PROCEDURE list_tickets(INOUT ids REFCURSOR, OUT empty_set REFCURSOR, OUT details REFCURSOR) LANGUAGE plpgsql AS $$
 BEGIN
  OPEN details FOR SELECT id,label FROM tickets ORDER BY id;
  OPEN ids FOR SELECT id FROM tickets ORDER BY id;
  OPEN empty_set FOR SELECT label FROM tickets WHERE id=99;
 END; $$`,
}

const callTickets = "CALL list_tickets('ids_cursor',NULL,NULL)"

func TestProcedureMultipleResults(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "results.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			for _, ddl := range resultDDL {
				if _, err := db.Exec(ddl); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			rows, err := tx.Query(callTickets)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			cols := func(want ...string) {
				t.Helper()
				got, err := rows.Columns()
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("columns %v want %v: %v", got, want, err)
				}
				types, err := rows.ColumnTypes()
				if err != nil || len(types) != len(want) {
					t.Fatalf("types %v: %v", types, err)
				}
			}
			cols("ids", "empty_set", "details")
			var ids, empty, details string
			if !rows.Next() {
				t.Fatal("missing CALL row", rows.Err())
			}
			if err := rows.Scan(&ids, &empty, &details); err != nil || ids != "ids_cursor" || empty == "" || details == "" {
				t.Fatal(ids, empty, details, err)
			}
			if rows.Next() || !rows.NextResultSet() {
				t.Fatal("missing ids", rows.Err())
			}
			cols("id")
			var id int
			if !rows.Next() || rows.Scan(&id) != nil || id != 1 {
				t.Fatal(id, rows.Err())
			}
			if !rows.NextResultSet() {
				t.Fatal("skipping unread row", rows.Err())
			}
			cols("label")
			if rows.Next() || !rows.NextResultSet() {
				t.Fatal("lost empty set", rows.Err())
			}
			cols("id", "label")
			for i, want := range []string{"one", "two"} {
				var label string
				if !rows.Next() {
					t.Fatal(rows.Err())
				}
				if err := rows.Scan(&id, &label); err != nil || id != i+1 || label != want {
					t.Fatal(id, label, err)
				}
			}
			if rows.Next() || rows.NextResultSet() || rows.Err() != nil {
				t.Fatal(rows.Err())
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func resultsSession(t testing.TB) *Session {
	t.Helper()
	s := NewMemorySession()
	t.Cleanup(func() { s.Close() })
	for _, ddl := range resultDDL {
		if _, err := s.Exec(t.Context(), ddl); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestProcedureMultipleResultsNative(t *testing.T) {
	s := resultsSession(t)
	ctx := t.Context()
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	var c Cursor
	if err := s.QueryInto(ctx, callTickets, nil, &c); err != nil {
		t.Fatal(err)
	}
	for i, n := range []int{2, 0, 2} {
		if ok, err := c.NextResultSet(); !ok || err != nil {
			t.Fatal(i, err)
		}
		if len(c.Columns()) != len(c.AppendSchema(nil)) || len(c.Columns()) != len(c.AppendBorrowedSchema(nil)) {
			t.Fatal(c.Columns())
		}
		count := 0
		for c.Next() {
			count++
		}
		if count != n {
			t.Fatal(i, count)
		}
	}
	if ok, err := c.NextResultSet(); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.QueryInto(ctx, callTickets, nil, &c); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.QueryInto(ctx, "FETCH ALL FROM ids_cursor", nil, &c); err != nil {
		t.Fatal(err)
	}
	if !c.Next() {
		t.Fatal("early close moved the portal")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestProcedureMultipleResultsZeroAlloc(t *testing.T) {
	s := resultsSession(t)
	ctx := t.Context()
	p, err := s.Prepare(ctx, callTickets)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var c Cursor
	run := func() {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			t.Fatal(err)
		}
		for i, want := range [...]int{1, 2, 0, 2} {
			n := 0
			for c.Next() {
				n++
			}
			if n != want {
				t.Fatalf("set %d returned %d rows, want %d", i, n, want)
			}
			if ok, err := c.NextResultSet(); err != nil || ok != (i < 3) {
				t.Fatal(i, ok, err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// OPEN order differs from export order. Warm each recycled buffer
	// with every projection width before measuring steady-state reuse.
	for range 3 {
		run()
	}
	assertZeroAllocs(t, "prepared CALL with three exported cursors", 100, run)
}

func BenchmarkProcedureMultipleResults(b *testing.B) {
	s := resultsSession(b)
	ctx := b.Context()
	p, err := s.Prepare(ctx, callTickets)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var c Cursor
	b.ReportAllocs()
	for b.Loop() {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			b.Fatal(err)
		}
		for i := 0; i < 4; i++ {
			for c.Next() {
			}
			if ok, err := c.NextResultSet(); err != nil || ok != (i < 3) {
				b.Fatal(i, err)
			}
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
