package driver

import (
	"context"
	stdsql "database/sql"
	"path/filepath"
	"slices"
	"testing"
)

func fetchInt64s(t *testing.T, ctx context.Context, s *Session, sql string) []int64 {
	t.Helper()
	cur, err := s.Query(ctx, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer cur.Close()
	var out []int64
	for cur.Next() {
		v, ok := cur.Cell(0).Int64()
		if !ok {
			t.Fatalf("%s: cell is not int64", sql)
		}
		out = append(out, v)
	}
	return out
}

func TestSessionSQLCursorLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) *Session
	}{
		{"memory", func(t *testing.T) *Session { return NewMemorySession() }},
		{"file", func(t *testing.T) *Session {
			db, err := Open(filepath.Join(t.TempDir(), "cur.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			s, err := db.NewSession(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			return s
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := tc.open(t)
			defer s.Close()

			if _, err := s.Exec(ctx, `CREATE TABLE nums (id INTEGER PRIMARY KEY)`); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `INSERT INTO nums (id) VALUES (1), (2), (3), (4), (5)`); err != nil {
				t.Fatal(err)
			}

			// Non-hold cursor outside tx -> 25P01.
			_, err := s.Exec(ctx, `DECLARE c CURSOR FOR SELECT id FROM nums ORDER BY id`)
			assertSQLState(t, err, "25P01")
			_, err = s.Exec(ctx, `DECLARE c CURSOR WITHOUT HOLD FOR SELECT id FROM nums ORDER BY id`)
			assertSQLState(t, err, "25P01")

			// Missing cursor -> 34000.
			_, err = s.Query(ctx, `FETCH NEXT FROM missing_c`)
			assertSQLState(t, err, "34000")
			_, err = s.Exec(ctx, `MOVE FORWARD 1 FROM missing_c`)
			assertSQLState(t, err, "34000")
			_, err = s.Exec(ctx, `CLOSE missing_c`)
			assertSQLState(t, err, "34000")

			// Full scroll cursor inside transaction.
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DECLARE sc SCROLL CURSOR FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			// Duplicate cursor -> 42P03 (guarded by savepoint so the tx stays usable).
			if err := s.Savepoint(ctx, "dup_sp"); err != nil {
				t.Fatal(err)
			}
			_, err = s.Exec(ctx, `DECLARE sc CURSOR FOR SELECT id FROM nums ORDER BY id`)
			assertSQLState(t, err, "42P03")
			if err := s.RollbackTo(ctx, "dup_sp"); err != nil {
				t.Fatal(err)
			}

			if got := fetchInt64s(t, ctx, s, `FETCH FIRST FROM sc`); !slices.Equal(got, []int64{1}) {
				t.Fatalf("FIRST = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT IN sc`); !slices.Equal(got, []int64{2}) {
				t.Fatalf("NEXT = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH 0 FROM sc`); len(got) != 0 {
				t.Fatalf("FETCH 0 = %v", got)
			}
			// FETCH 0 must not advance position.
			if got := fetchInt64s(t, ctx, s, `FETCH FORWARD 2 FROM sc`); !slices.Equal(got, []int64{3, 4}) {
				t.Fatalf("FORWARD 2 = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH LAST FROM sc`); !slices.Equal(got, []int64{5}) {
				t.Fatalf("LAST = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH PRIOR FROM sc`); !slices.Equal(got, []int64{4}) {
				t.Fatalf("PRIOR = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH BACKWARD 2 FROM sc`); !slices.Equal(got, []int64{3, 2}) {
				t.Fatalf("BACKWARD 2 = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH ABSOLUTE -2 FROM sc`); !slices.Equal(got, []int64{4}) {
				t.Fatalf("ABSOLUTE -2 = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH RELATIVE -2 FROM sc`); !slices.Equal(got, []int64{2}) {
				t.Fatalf("RELATIVE -2 = %v", got)
			}
			// MOVE returns exact count.
			res, err := s.Exec(ctx, `MOVE FORWARD 2 FROM sc`)
			if err != nil || res.RowsAffected != 2 {
				t.Fatalf("MOVE FORWARD 2 = (%+v, %v), want 2", res, err)
			}
			res, err = s.Exec(ctx, `MOVE 0 FROM sc`)
			if err != nil || res.RowsAffected != 0 {
				t.Fatalf("MOVE 0 = (%+v, %v), want 0", res, err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH ALL FROM sc`); !slices.Equal(got, []int64{5}) {
				t.Fatalf("ALL = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT FROM sc`); len(got) != 0 {
				t.Fatalf("past end NEXT = %v", got)
			}
			if err := s.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			// Non-hold cursor is closed on COMMIT.
			_, err = s.Query(ctx, `FETCH NEXT FROM sc`)
			assertSQLState(t, err, "34000")

			// NO SCROLL rejects backward directions with 55000.
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DECLARE ns NO SCROLL CURSOR FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT FROM ns`); !slices.Equal(got, []int64{1}) {
				t.Fatalf("ns NEXT = %v", got)
			}
			if err := s.Savepoint(ctx, "ns_sp"); err != nil {
				t.Fatal(err)
			}
			for _, back := range []string{
				`FETCH PRIOR FROM ns`,
				`FETCH FIRST FROM ns`,
				`FETCH LAST FROM ns`,
				`FETCH BACKWARD 1 FROM ns`,
				`FETCH BACKWARD ALL FROM ns`,
				`FETCH RELATIVE -1 FROM ns`,
				`FETCH ABSOLUTE 0 FROM ns`,
				`FETCH ABSOLUTE -1 FROM ns`,
				`MOVE PRIOR FROM ns`,
				`MOVE BACKWARD 1 FROM ns`,
			} {
				var qerr error
				if back[0] == 'F' {
					_, qerr = s.Query(ctx, back)
				} else {
					_, qerr = s.Exec(ctx, back)
				}
				assertSQLState(t, qerr, "55000")
				if err := s.RollbackTo(ctx, "ns_sp"); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.ReleaseSavepoint(ctx, "ns_sp"); err != nil {
				t.Fatal(err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH RELATIVE 0 FROM ns`); !slices.Equal(got, []int64{1}) {
				t.Fatalf("ns RELATIVE 0 = %v", got)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH FORWARD 2 FROM ns`); !slices.Equal(got, []int64{2, 3}) {
				t.Fatalf("ns FORWARD 2 = %v", got)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(ctx, `FETCH NEXT FROM ns`)
			assertSQLState(t, err, "34000")

			// WITH HOLD: survives COMMIT and later ROLLBACK, closed by its own ROLLBACK or SAVEPOINT rollback.
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DECLARE hc_rb CURSOR WITH HOLD FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(ctx, `FETCH NEXT FROM hc_rb`)
			assertSQLState(t, err, "34000")

			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DECLARE hc_keep CURSOR WITH HOLD FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT FROM hc_keep`); !slices.Equal(got, []int64{1}) {
				t.Fatalf("hc_keep before savepoint = %v", got)
			}
			if err := s.Savepoint(ctx, "sp1"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DECLARE hc_sp CURSOR WITH HOLD FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			if err := s.RollbackTo(ctx, "sp1"); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(ctx, `FETCH NEXT FROM hc_sp`)
			assertSQLState(t, err, "34000")
			if err := s.RollbackTo(ctx, "sp1"); err != nil {
				t.Fatal(err)
			}
			// Snapshot stays isolated from DML after DECLARE.
			if _, err := s.Exec(ctx, `DELETE FROM nums WHERE id = 2`); err != nil {
				t.Fatal(err)
			}
			if err := s.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			// hc_keep survived COMMIT with its position intact and its snapshot detached.
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT FROM hc_keep`); !slices.Equal(got, []int64{2}) {
				t.Fatalf("hc_keep after commit = %v, want [2]", got)
			}
			// Survives a later transaction's ROLLBACK.
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH NEXT FROM hc_keep`); !slices.Equal(got, []int64{3}) {
				t.Fatalf("hc_keep after later rollback = %v, want [3]", got)
			}

			// WITH HOLD declared outside tx works immediately.
			if _, err := s.Exec(ctx, `DECLARE "HeldOut" BINARY INSENSITIVE CURSOR WITH HOLD FOR SELECT id FROM nums ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			if got := fetchInt64s(t, ctx, s, `FETCH ALL FROM "HeldOut"`); !slices.Equal(got, []int64{1, 3, 4, 5}) {
				t.Fatalf("HeldOut = %v", got)
			}

			// CLOSE ALL closes held cursors too and releases portal bytes.
			if _, err := s.Exec(ctx, `CLOSE ALL`); err != nil {
				t.Fatal(err)
			}
			if s.conn.portals.bytes != 0 || len(s.conn.portals.entries) != 0 {
				t.Fatalf("portals not freed: bytes=%d entries=%d", s.conn.portals.bytes, len(s.conn.portals.entries))
			}

			// Syntax and overflow errors.
			_, err = s.Exec(ctx, `DECLARE bad SCROLL NO SCROLL CURSOR FOR SELECT 1`)
			assertSQLState(t, err, "42601")
			_, err = s.Exec(ctx, `DECLARE bad CURSOR SELECT 1`)
			assertSQLState(t, err, "42601")
			_, err = s.Exec(ctx, `DECLARE bad CURSOR WITH HOLD FOR INSERT INTO nums VALUES (9)`)
			assertSQLState(t, err, "42601")
			_, err = s.Query(ctx, `FETCH FORWARD 99999999999999999999999999 FROM hc_keep`)
			assertSQLState(t, err, "54000")
		})
	}
}

func TestSessionSQLCursorDatabaseSQLAndLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) *stdsql.DB
	}{
		{"memory", func(t *testing.T) *stdsql.DB { return OpenMemory() }},
		{"file", func(t *testing.T) *stdsql.DB {
			db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "cur_sql.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			return db
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := tc.open(t)
			defer db.Close()
			db.SetMaxOpenConns(1)

			if _, err := db.Exec(`CREATE TABLE citems (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO citems (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
				t.Fatal(err)
			}
			cn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer cn.Close()
			tx, err := cn.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(`DECLARE mc CURSOR WITH HOLD FOR SELECT id, name FROM citems ORDER BY id`); err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
			res, err := tx.Exec(`MOVE FORWARD 1 FROM mc`)
			if err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				_ = tx.Rollback()
				t.Fatalf("MOVE affected = %d, want 1", n)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			rows, err := cn.QueryContext(context.Background(), `FETCH ALL FROM mc`)
			if err != nil {
				t.Fatal(err)
			}
			var got []int64
			for rows.Next() {
				var id int64
				var name string
				if err := rows.Scan(&id, &name); err != nil {
					_ = rows.Close()
					t.Fatal(err)
				}
				got = append(got, id)
			}
			_ = rows.Close()
			if !slices.Equal(got, []int64{2, 3}) {
				t.Fatalf("after commit FETCH ALL = %v, want [2 3]", got)
			}
			if _, err := cn.ExecContext(context.Background(), `CLOSE mc`); err != nil {
				t.Fatal(err)
			}
		})
	}

	// Cursor limit -> 54000.
	ctx := context.Background()
	s := NewMemorySession()
	defer s.Close()
	for i := range maxSQLCursors {
		if _, err := s.Exec(ctx, "DECLARE c_"+intToStr(i)+" CURSOR WITH HOLD FOR SELECT 1"); err != nil {
			t.Fatalf("declare %d failed: %v", i, err)
		}
	}
	_, err := s.Exec(ctx, `DECLARE c_over CURSOR WITH HOLD FOR SELECT 1`)
	assertSQLState(t, err, "54000")

	// Zero-alloc miss path check.
	if a := testing.AllocsPerRun(50, func() {
		_ = matchSQLDeclareLead("SELECT id, name FROM orders WHERE id = $1")
	}); a != 0 {
		t.Fatalf("matchSQLDeclareLead miss allocs = %v, want 0", a)
	}
}
