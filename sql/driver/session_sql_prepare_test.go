package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func assertSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got nil error, want SQLSTATE %s", want)
	}
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		t.Fatalf("error %T (%v) does not expose SQLState(); want %s", err, err, want)
	}
	if got := st.SQLState(); got != want {
		t.Fatalf("SQLState = %s (%v), want %s", got, err, want)
	}
}

func TestSessionSQLPrepareLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) *Session
	}{
		{"memory", func(t *testing.T) *Session { return NewMemorySession() }},
		{"file", func(t *testing.T) *Session {
			db, err := Open(filepath.Join(t.TempDir(), "prep.vdb"))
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

			if _, err := s.Exec(ctx, `CREATE TABLE prep_docs (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
				t.Fatal(err)
			}

			// PREPARE + EXECUTE insert with declared types.
			if _, err := s.Exec(ctx, `PREPARE ins_doc (int, text) AS INSERT INTO prep_docs (id, name) VALUES ($1, $2)`); err != nil {
				t.Fatal(err)
			}
			res, err := s.Exec(ctx, `EXECUTE ins_doc(1, 'alpha')`)
			if err != nil {
				t.Fatal(err)
			}
			if res.RowsAffected != 1 {
				t.Fatalf("RowsAffected = %d, want 1", res.RowsAffected)
			}
			// Coercion from string literal to declared int.
			if _, err := s.Exec(ctx, `EXECUTE INS_DOC('2', 'beta')`); err != nil {
				t.Fatal(err)
			}
			// General expression arguments.
			if _, err := s.Exec(ctx, `EXECUTE ins_doc(1 + 2, 'gam' || 'ma')`); err != nil {
				t.Fatal(err)
			}

			// Duplicate name -> 42P05.
			_, err = s.Exec(ctx, `PREPARE ins_doc (int, text) AS INSERT INTO prep_docs (id, name) VALUES ($1, $2)`)
			assertSQLState(t, err, "42P05")

			// Wrong arg count -> 42601.
			_, err = s.Exec(ctx, `EXECUTE ins_doc(1)`)
			assertSQLState(t, err, "42601")

			// Invalid coercion -> 22P02.
			_, err = s.Exec(ctx, `EXECUTE ins_doc('nope', 'x')`)
			assertSQLState(t, err, "22P02")

			// Out-of-order and repeated numbered placeholders.
			if _, err := s.Exec(ctx, `PREPARE get_doc (text, int) AS SELECT id, name FROM prep_docs WHERE id = $2 OR (id = $2 AND name = $1)`); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				cur, err := s.Query(ctx, `EXECUTE get_doc('beta', 2)`)
				if err != nil {
					t.Fatal(err)
				}
				if !cur.Next() {
					_ = cur.Close()
					t.Fatal("expected row")
				}
				id, ok := cur.Cell(0).Int64()
				name, ok2 := cur.Cell(1).Text()
				if !ok || id != 2 || !ok2 || name != "beta" {
					_ = cur.Close()
					t.Fatalf("got (%v,%v), want (2,beta)", id, name)
				}
				if cur.Next() {
					_ = cur.Close()
					t.Fatal("unexpected extra row")
				}
				if err := cur.Close(); err != nil {
					t.Fatal(err)
				}
			}

			// No-param PREPARE + quoted mixed-case name.
			if _, err := s.Exec(ctx, `PREPARE "AllDocs" AS SELECT id FROM prep_docs ORDER BY id`); err != nil {
				t.Fatal(err)
			}
			cur, err := s.Query(ctx, `EXECUTE "AllDocs"`)
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			for cur.Next() {
				v, _ := cur.Cell(0).Int64()
				ids = append(ids, v)
			}
			_ = cur.Close()
			if len(ids) != 3 || ids[0] != 1 || ids[1] != 2 || ids[2] != 3 {
				t.Fatalf("ids = %v, want [1 2 3]", ids)
			}
			// Case-sensitive mismatch -> 26000.
			_, err = s.Query(ctx, `EXECUTE alldocs`)
			assertSQLState(t, err, "26000")

			// PREPARE and DEALLOCATE survive ROLLBACK (matching PostgreSQL).
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `PREPARE keep_after_rb AS SELECT id FROM prep_docs WHERE id = 1`); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, `DEALLOCATE PREPARE "AllDocs"`); err != nil {
				t.Fatal(err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			// keep_after_rb survived ROLLBACK.
			cur, err = s.Query(ctx, `EXECUTE keep_after_rb`)
			if err != nil {
				t.Fatalf("PREPARE did not survive ROLLBACK: %v", err)
			}
			_ = cur.Close()
			// "AllDocs" stayed deallocated after ROLLBACK.
			_, err = s.Query(ctx, `EXECUTE "AllDocs"`)
			assertSQLState(t, err, "26000")

			// Failed transaction -> 25P02.
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			_, err = s.Exec(ctx, `EXECUTE missing_stmt`)
			assertSQLState(t, err, "26000")
			if s.State() != SessionFailedTransaction {
				t.Fatalf("state = %v, want SessionFailedTransaction", s.State())
			}
			_, err = s.Exec(ctx, `PREPARE fail_tx_stmt AS SELECT 1`)
			if !errors.Is(err, ErrTransactionFailed) {
				t.Fatalf("got %v, want ErrTransactionFailed", err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}

			// PREPARE with unused trailing declared type.
			if _, err := s.Exec(ctx, `PREPARE trail_t (int, text) AS SELECT $1`); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(ctx, `EXECUTE trail_t(1)`)
			assertSQLState(t, err, "42601")
			cur, err = s.Query(ctx, `EXECUTE trail_t(7, 'unused')`)
			if err != nil {
				t.Fatal(err)
			}
			if !cur.Next() {
				_ = cur.Close()
				t.Fatal("expected row")
			}
			v, _ := cur.Cell(0).Int64()
			_ = cur.Close()
			if v != 7 {
				t.Fatalf("got %d, want 7", v)
			}

			// Statement literally named "transaction" is allowed; PREPARE TRANSACTION '...' is 0A000.
			if _, err := s.Exec(ctx, `PREPARE transaction AS SELECT 1`); err != nil {
				t.Fatal(err)
			}
			_, err = s.Exec(ctx, `PREPARE TRANSACTION 'gid1'`)
			assertSQLState(t, err, "0A000")

			// Syntax & type errors.
			for _, bad := range []struct {
				sql  string
				code string
			}{
				{`PREPARE p`, "42601"},
				{`PREPARE p () AS SELECT 1`, "42601"},
				{`PREPARE p AS`, "42601"},
				{`PREPARE p (no_such_type_xyz) AS SELECT $1`, "42704"},
				{`PREPARE p AS PREPARE q AS SELECT 1`, "42601"},
				{`EXECUTE keep_after_rb()`, "42601"},
				{`DEALLOCATE`, "42601"},
				{`DEALLOCATE a b`, "42601"},
				{`DEALLOCATE nope`, "26000"},
			} {
				_, err := s.Exec(ctx, bad.sql)
				assertSQLState(t, err, bad.code)
			}

			// DEALLOCATE ALL clears everything; second DEALLOCATE PREPARE ALL is a no-op.
			if _, err := s.Exec(ctx, `DEALLOCATE ALL`); err != nil {
				t.Fatal(err)
			}
			_, err = s.Query(ctx, `EXECUTE keep_after_rb`)
			assertSQLState(t, err, "26000")
			if _, err := s.Exec(ctx, `DEALLOCATE PREPARE ALL`); err != nil {
				t.Fatal(err)
			}

			// DiscardTemp also clears SQL-level prepared statements.
			if _, err := s.Exec(ctx, `PREPARE disc_s AS SELECT 1`); err != nil {
				t.Fatal(err)
			}
			s.DiscardTemp()
			_, err = s.Query(ctx, `EXECUTE disc_s`)
			assertSQLState(t, err, "26000")
		})
	}
}

func TestSessionSQLPrepareDatabaseSQLAndLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T) *stdsql.DB
	}{
		{"memory", func(t *testing.T) *stdsql.DB { return OpenMemory() }},
		{"file", func(t *testing.T) *stdsql.DB {
			db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "prep_sql.vdb"))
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

			if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)`); err != nil {
				t.Fatal(err)
			}
			cn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer cn.Close()
			if _, err := cn.ExecContext(context.Background(), `PREPARE put_item (int2, text) AS INSERT INTO items (id, label) VALUES ($1, $2)`); err != nil {
				t.Fatal(err)
			}
			// int2 overflow -> 22003.
			_, err = cn.ExecContext(context.Background(), `EXECUTE put_item(40000, 'big')`)
			assertSQLState(t, err, "22003")

			if _, err := cn.ExecContext(context.Background(), `EXECUTE put_item(10, 'ten')`); err != nil {
				t.Fatal(err)
			}
			if _, err := cn.ExecContext(context.Background(), `PREPARE get_item (int) AS SELECT id, label FROM items WHERE id = $1`); err != nil {
				t.Fatal(err)
			}
			var id int64
			var label string
			if err := cn.QueryRowContext(context.Background(), `EXECUTE get_item(10)`).Scan(&id, &label); err != nil {
				t.Fatal(err)
			}
			if id != 10 || label != "ten" {
				t.Fatalf("got (%d,%q), want (10,ten)", id, label)
			}
			if _, err := cn.ExecContext(context.Background(), `DEALLOCATE put_item`); err != nil {
				t.Fatal(err)
			}
			if _, err := cn.ExecContext(context.Background(), `DEALLOCATE ALL`); err != nil {
				t.Fatal(err)
			}
		})
	}

	// Zero-alloc miss path check.
	if a := testing.AllocsPerRun(50, func() {
		_, _ = matchSQLPrepareLead("SELECT id, name FROM orders WHERE id = $1")
	}); a != 0 {
		t.Fatalf("matchSQLPrepareLead miss allocs = %v, want 0", a)
	}
}

func TestSessionSQLPrepareLimit(t *testing.T) {
	ctx := context.Background()
	s := NewMemorySession()
	defer s.Close()
	for i := range maxSQLPrepares {
		if _, err := s.Exec(ctx, "PREPARE s_"+string(rune('a'+(i%26)))+"_"+intToStr(i)+" AS SELECT 1"); err != nil {
			t.Fatalf("prepare %d failed: %v", i, err)
		}
	}
	_, err := s.Exec(ctx, `PREPARE over_limit AS SELECT 1`)
	assertSQLState(t, err, "54000")
}

func intToStr(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
