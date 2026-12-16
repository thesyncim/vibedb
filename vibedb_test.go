package vibedb_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

func ExampleOpenMemory() {
	db := vibedb.OpenMemory()
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		panic(err)
	}
	if _, err := db.Exec("INSERT INTO scores (id,score) VALUES (?, ?)", 1, 42); err != nil {
		panic(err)
	}
	var score int
	if err := db.QueryRow("SELECT score FROM scores WHERE id = ?", 1).Scan(&score); err != nil {
		panic(err)
	}
	fmt.Println(score)
	// Output: 42
}

func TestEmbedded(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "scores.vdb")
			if mode == "memory" {
				path = ":memory:"
			}
			db, err := vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			exec := func(q string, args ...any) {
				t.Helper()
				if _, err := db.Exec(q, args...); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)")
			exec("INSERT INTO scores (id,score) VALUES (?, ?), (?, ?)", 1, 42, 2, 24)
			db.SetMaxIdleConns(0)
			read := func(db *sql.DB, want int) {
				t.Helper()
				var score int
				if err := db.QueryRow("SELECT score FROM scores WHERE id = ?", 1).Scan(&score); err != nil || score != want {
					t.Fatal(score, err)
				}
			}
			read(db, 42)
			sentinel := errors.New("stop")
			err = vibedb.WithTx(t.Context(), db, nil, func(tx *sql.Tx) error {
				if _, err := tx.Exec("UPDATE scores SET score = ? WHERE id = ?", 9, 1); err != nil {
					return err
				}
				return sentinel
			})
			if !errors.Is(err, sentinel) {
				t.Fatal(err)
			}
			read(db, 42)
			err = vibedb.WithTx(t.Context(), db, nil, func(tx *sql.Tx) error {
				for _, q := range []string{"UPDATE scores SET score = 7 WHERE id = 1", "SAVEPOINT here", "DELETE FROM scores WHERE id = 1", "ROLLBACK TO here", "RELEASE SAVEPOINT here"} {
					if _, err := tx.Exec(q); err != nil {
						return fmt.Errorf("%s: %w", q, err)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			read(db, 7)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = vibedb.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if mode == "file" {
				read(db, 7)
			} else {
				if _, err := db.Exec("INSERT INTO scores (id,score) VALUES (3,1)"); err == nil {
					t.Fatal("memory databases shared tables")
				}
			}
		})
	}
}

func TestMemory(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	var n int
	if err := db.QueryRow("SELECT 1").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	for _, q := range []string{"CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)", "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER)", "INSERT INTO users (id,name) VALUES (1,'Ada')", "INSERT INTO items (id,owner) VALUES (1,1)", "CREATE INDEX byowner ON items (owner)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var name string
	if err := db.QueryRow("SELECT u.name FROM users u JOIN items i ON i.owner = u.id WHERE i.id = ?", 1).Scan(&name); err != nil || name != "Ada" {
		t.Fatal(name, err)
	}
	for _, q := range []string{"CREATE VIEW names AS SELECT name FROM users", "DELETE FROM missing", "INSERT INTO users (id,name) VALUES (1,'duplicate')"} {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("accepted %s", q)
		}
	}
	if err := vibedb.WithTx(t.Context(), db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) error { _, err := tx.Exec("DELETE FROM users"); return err }); err == nil {
		t.Fatal("read-only write")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic swallowed")
			}
		}()
		_ = vibedb.WithTx(t.Context(), db, nil, func(tx *sql.Tx) error {
			if _, err := tx.Exec("DELETE FROM users"); err != nil {
				t.Fatal(err)
			}
			panic("stop")
		})
	}()
	if err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := db.PingContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func BenchmarkMemoryPoint(b *testing.B) {
	for _, opener := range []struct {
		name string
		open func() *sql.DB
	}{{"Root", vibedb.OpenMemory}, {"Driver", driver.OpenMemory}} {
		b.Run(opener.name, func(b *testing.B) {
			db := opener.open()
			defer db.Close()
			for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)", "INSERT INTO scores (id,score) VALUES (1,42)"} {
				if _, err := db.Exec(q); err != nil {
					b.Fatal(err)
				}
			}
			stmt, err := db.Prepare("SELECT score FROM scores WHERE id = ?")
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			var n int
			b.ReportAllocs()
			for b.Loop() {
				if err := stmt.QueryRow(1).Scan(&n); err != nil || n != 42 {
					b.Fatal(n, err)
				}
			}
		})
	}
}

func memoryPoint(t testing.TB) func() {
	t.Helper()
	ctx := context.Background()
	s := vibedb.NewMemorySession()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.SetCancelFlag(nil); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)", "INSERT INTO scores (id,score) VALUES (1,42)"} {
		p, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.Prepare(ctx, "SELECT score FROM scores WHERE id = ?")
	if err != nil {
		t.Fatal(err)
	}
	var cur vibedb.Cursor
	args := []any{int64(1)}
	return func() {
		if err := p.QueryInto(ctx, args, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing row")
		}
		if n, ok := cur.Cell(0).Int64(); !ok || n != 42 || cur.Next() {
			t.Fatal(n, ok)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkMemoryCursor(b *testing.B) {
	point := memoryPoint(b)
	point()
	b.ReportAllocs()
	for b.Loop() {
		point()
	}
}

func TestMemoryPointAndRollback(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	for _, q := range []string{"CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)", "INSERT INTO t (id,n) VALUES (1,10),(2,20)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	p, err := db.Prepare("SELECT n FROM t WHERE id = ? AND n > 8")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	check := func(id, want int) {
		t.Helper()
		var n int
		err := p.QueryRow(id).Scan(&n)
		if want == 0 && errors.Is(err, sql.ErrNoRows) {
			return
		}
		if n != want || err != nil {
			t.Fatal(n, want, err)
		}
	}
	check(1, 10)
	check(2, 20)
	check(3, 0)
	if _, err := db.Exec("INSERT INTO t (id,n) VALUES (3,30),(1,20)"); err == nil {
		t.Fatal("duplicate batch succeeded")
	}
	check(3, 0)
	if _, err := db.Exec("UPDATE t SET n = 2 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	check(1, 0)
	if _, err := db.Exec("CREATE UNIQUE INDEX un ON t (n)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t (id,n) VALUES (2,2) ON CONFLICT DO UPDATE SET n = EXCLUDED.n"); err == nil {
		t.Fatal("unique conflict accepted")
	}
	check(2, 20)
}

func TestOpenSession(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.vdb")
	ctx := t.Context()
	s, err := vibedb.OpenSession(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Exec(ctx, "CREATE TABLE test (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Exec(ctx, "INSERT INTO test (id) VALUES (?)", 1); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var id int
	if err := db.QueryRow("SELECT id FROM test").Scan(&id); err != nil || id != 1 {
		t.Fatal(id, err)
	}
}

func TestMemoryDriverReinsert(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0)
	for _, q := range []string{"CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t (id) VALUES (1),(2)", "DELETE FROM t WHERE id = 1", "INSERT INTO t (id) VALUES (1)"} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM t").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestMemoryCancelFlagKeepsTransaction(t *testing.T) {
	s := vibedb.NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	if err := s.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCancelFlag(nil); !errors.Is(err, driver.ErrTransactionActive) {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func memoryConflict(b testing.TB) func() {
	ctx := context.Background()
	s := vibedb.NewMemorySession()
	b.Cleanup(func() { s.Close() })
	if _, err := s.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		b.Fatal(err)
	}
	p, err := s.Prepare(ctx, "INSERT INTO scores (id,score) VALUES (?,?) ON CONFLICT DO NOTHING")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { p.Close() })
	args := []any{int64(1), int64(42)}
	for _, id := range []int64{1, 2} {
		args[0] = id
		if result, err := p.Exec(ctx, args); err != nil || result.RowsAffected != 1 {
			b.Fatal(result, err)
		}
	}
	args[0] = int64(1)
	return func() {
		if result, err := p.Exec(ctx, args); err != nil || result.RowsAffected != 0 {
			b.Fatal(result, err)
		}
	}
}

func BenchmarkMemoryConflict(b *testing.B) {
	conflict := memoryConflict(b)
	b.ReportAllocs()
	for b.Loop() {
		conflict()
	}
}

func TestMemoryPinnedRead(t *testing.T) {
	s := vibedb.NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	if _, err := s.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := s.BeginPinnedRead(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO t (id) VALUES (1)"); !errors.Is(err, driver.ErrReadOnlyTransaction) {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
