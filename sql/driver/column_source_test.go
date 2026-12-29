package driver

import (
	"database/sql"
	"fmt"
	"testing"
)

func TestDeclaredJoinColumn(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
				t.Cleanup(func() { db.Close() })
			} else {
				db = openTestDB(t)
			}
			ctx := t.Context()
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			for _, q := range []string{
				"CREATE TABLE tickets (ticket INTEGER PRIMARY KEY, seat INTEGER, shared INTEGER)",
				"CREATE TABLE fares (fare INTEGER PRIMARY KEY, price INTEGER, shared INTEGER)",
				"INSERT INTO tickets (ticket, seat, shared) VALUES (10, 7, 9), (20, 6, 8)",
				"INSERT INTO fares (fare, price, shared) VALUES (10, 45, 9), (20, 50, 8)",
			} {
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			for _, q := range []string{
				"SELECT price+seat FROM tickets, fares WHERE ticket=fare AND ticket=?",
				"SELECT price+seat FROM fares AS f, tickets AS t WHERE fare=ticket AND ticket=?",
				"SELECT price+seat FROM tickets AS t JOIN fares AS f ON t.ticket=f.fare WHERE fare=?",
				"SELECT price+seat FROM tickets JOIN fares USING (shared) WHERE shared=9 AND ticket=?",
			} {
				p, err := c.PrepareContext(ctx, q)
				if err != nil {
					t.Fatal(q, err)
				}
				for range 2 {
					var sum float64
					if err := p.QueryRowContext(ctx, 10).Scan(&sum); err != nil || sum != 52 {
						t.Fatalf("%s: got %g,%v, want 52", q, sum, err)
					}
				}
				p.Close()
			}
			for _, q := range []string{
				"CREATE TABLE changes (item INTEGER PRIMARY KEY, discount INTEGER)",
				"INSERT INTO changes (item, discount) VALUES (10, 4), (30, NULL)",
			} {
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			for _, tc := range []struct {
				sql  string
				want int
			}{
				// Pushing IS NULL through the nullable side would invent an unmatched row.
				{"SELECT ticket FROM tickets t LEFT JOIN changes c ON t.ticket=c.item WHERE discount IS NULL", 20},
				{"SELECT item FROM changes c LEFT JOIN tickets t ON t.ticket=c.item WHERE seat IS NULL", 30},
				{"SELECT item FROM tickets, changes WHERE seat=7 AND (discount=4 OR discount=8)", 10},
				{"SELECT ticket FROM tickets, changes WHERE ticket=item OR (seat=6 AND item=30) ORDER BY ticket DESC LIMIT 1", 20},
				{"SELECT ticket FROM tickets, changes WHERE 6 < seat AND discount IN (3, 4, NULL)", 10},
			} {
				rows, err := c.QueryContext(ctx, tc.sql)
				if err != nil {
					t.Fatal(tc.sql, err)
				}
				defer rows.Close()
				var got int
				if !rows.Next() || rows.Scan(&got) != nil || got != tc.want || rows.Next() || rows.Err() != nil {
					t.Fatalf("%s: got %d, want one row %d, error %v", tc.sql, got, tc.want, rows.Err())
				}
				rows.Close()
			}
			// Multi-table SELECT * expands declared columns in FROM order, matching PostgreSQL.
			starRows, err := c.QueryContext(ctx, "SELECT * FROM tickets, fares")
			if err != nil {
				t.Fatalf("SELECT * FROM tickets, fares: %v", err)
			}
			starCols, err := starRows.Columns()
			starRows.Close()
			if err != nil || len(starCols) != 6 {
				t.Fatalf("SELECT * FROM tickets, fares columns = %v, err = %v; want 6 columns", starCols, err)
			}
			for _, q := range []string{
				"SELECT shared FROM tickets, fares",
				"SELECT missing FROM tickets, fares",
				"SELECT seat FROM tickets t, tickets u",
				"SELECT price FROM fares f, (SELECT seat FROM tickets) t",
			} {
				if rows, err := c.QueryContext(ctx, q); err == nil {
					rows.Close()
					t.Fatalf("unresolved or ambiguous column accepted in %s", q)
				}
			}
		})
	}
}

// Joining ten rows from each of six tables should visit matching keys.
// A cartesian intermediate would hit the session budget before filtering.
func TestDeclaredJoinBounded(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer s.Close()
	for i := 1; i <= 6; i++ {
		for _, q := range []string{
			fmt.Sprintf("CREATE TABLE t%d (id%d INTEGER PRIMARY KEY)", i, i),
			fmt.Sprintf("INSERT INTO t%d (id%d) VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)", i, i),
		} {
			if _, err := s.Exec(ctx, q); err != nil {
				t.Fatal(q, err)
			}
		}
	}
	const q = "SELECT id6 FROM t6,t3,t1,t5,t2,t4 WHERE id1=id2 AND id3=id2 AND id4=id3 AND id4=id5 AND id5=id6 AND id1=?"
	p, err := s.Prepare(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var row Cursor
	for _, v := range []int64{3, 0, 9} {
		if err := p.QueryInto(ctx, []any{v}, &row); err != nil {
			t.Fatal(err)
		}
		if !row.Next() {
			t.Fatal("missing row")
		}
		if got, ok := row.Cell(0).Int64(); !ok || got != v {
			t.Fatal(got, ok, v)
		}
		if row.Next() {
			t.Fatal("duplicate row")
		}
		if err := row.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Each independent predicate is selective, but the unfiltered product
	// would materialize one million rows. The order of paths, literals and
	// parameters must not affect filter pushdown or prepared reuse.
	if err := s.SetIntermediateLimit(128 << 10); err != nil {
		t.Fatal(err)
	}
	const filtered = "SELECT id3 FROM t6,t3,t1,t5,t2,t4 WHERE 1=id1 AND id2=2 AND id3=? AND (4=id4 OR id4=44) AND id5 IN (5,55) AND 6=id6"
	filter, err := s.Prepare(ctx, filtered)
	if err != nil {
		t.Fatal(err)
	}
	defer filter.Close()
	for _, v := range []int64{8, 1, 21, 0} {
		if err := filter.QueryInto(ctx, []any{v}, &row); err != nil {
			t.Fatal(err)
		}
		if row.Next() != (v < 10) {
			t.Fatalf("unexpected row count for %d", v)
		}
		if v < 10 {
			if got, ok := row.Cell(0).Int64(); !ok || got != v || row.Next() {
				t.Fatalf("got %v, want one row %d", got, v)
			}
		}
		if err := row.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkDeclaredJoinColumn(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, q := range []string{
		"CREATE TABLE a (ak INTEGER PRIMARY KEY, amount INTEGER)",
		"CREATE TABLE b (bk INTEGER PRIMARY KEY, rate INTEGER)",
		"INSERT INTO a (ak,amount) VALUES (1,10),(2,20)",
		"INSERT INTO b (bk,rate) VALUES (1,3),(2,4)",
	} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, sql string }{
		{"qualified", "SELECT a.amount+b.rate FROM a JOIN b ON a.ak=b.bk WHERE a.ak=1"},
		{"unqualified", "SELECT amount+rate FROM a JOIN b ON a.ak=b.bk WHERE ak=1"},
	} {
		b.Run(tc.name+"/prepare", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				st, err := s.Prepare(ctx, tc.sql)
				if err != nil {
					b.Fatal(err)
				}
				st.Close()
			}
		})
		b.Run(tc.name+"/query", func(b *testing.B) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			var row Cursor
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(ctx, nil, &row); err != nil {
					b.Fatal(err)
				}
				if !row.Next() {
					b.Fatal("no row")
				}
				if sum, ok := row.Cell(0).Float64(); !ok || sum != 13 {
					b.Fatal(sum, ok)
				}
				if err := row.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
