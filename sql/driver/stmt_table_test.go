package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// openAccess opens a file transaction over table t with rows a and b and
// hands its adapter to fn.
func openAccess(t *testing.T, fn func(*txAccess, *txTableAccess)) {
	t.Helper()
	ctx := t.Context()
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "access.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	one, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	for _, text := range []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)`,
		`INSERT INTO t (id, v) VALUES ('a', 1), ('b', 2)`,
	} {
		if _, err := one.ExecContext(ctx, text); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	txn, err := one.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Rollback()
	if _, err := txn.ExecContext(ctx, `INSERT INTO t (id, v) VALUES ('early', 0)`); err != nil {
		t.Fatal(err)
	}
	if err := one.Raw(func(raw any) error {
		access := (*txAccess)(raw.(*conn).tx)
		w, err := access.table("t")
		if err != nil {
			return err
		}
		fn(access, w)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func accessKey(t *testing.T, w *txTableAccess, id string) []byte {
	t.Helper()
	key, err := txTableDocumentKey(w.state, accessDoc(id), w.state.limits.MaxKeyBytes)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(key)
}

func accessDoc(id string) []byte { return fmt.Appendf(nil, `{"id":%q}`, id) }

func requireTxSpill(t *testing.T) {
	t.Helper()
	if !txSpillSupported {
		t.Skip("transaction spill is not supported on this platform")
	}
}

func TestFileTransactionAccess(t *testing.T) {
	for _, spilled := range []bool{false, true} {
		t.Run(fmt.Sprintf("spilled=%v", spilled), func(t *testing.T) {
			if spilled {
				requireTxSpill(t)
			}
			openAccess(t, func(access *txAccess, w *txTableAccess) {
				ctx := context.Background()
				if spilled {
					if err := w.t.spillWrites(w.state); err != nil {
						t.Fatal(err)
					}
				}
				key := func(id string) []byte { return accessKey(t, w, id) }
				exists := func(id string) bool {
					t.Helper()
					var rows tableaccess.RowBatch
					var found [1]bool
					if err := w.Get(ctx, [][]byte{key(id)}, &rows, found[:]); err != nil {
						t.Fatal(err)
					}
					return found[0]
				}
				touched := func(since tableaccess.Mark, id string) bool {
					t.Helper()
					var out [1]bool
					if err := w.Touched(ctx, since, [][]byte{key(id)}, out[:]); err != nil {
						t.Fatal(err)
					}
					return out[0]
				}
				depth := len(access.savepoints)
				mark, err := access.Mark(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if touched(mark, "early") || !touched(tableaccess.Mark{}, "early") || touched(mark, "a") {
					t.Fatal("wrong rows touched before the statement writes")
				}
				for range 2 {
					var c tableaccess.Changes
					c.Update(key("a"), accessDoc("a"), key("moved"), accessDoc("moved"))
					c.Insert(key("a"), accessDoc("a"))
					c.Delete(key("early"), accessDoc("early"))
					c.Update(key("b"), accessDoc("b"), key("b"), accessDoc("b"))
					c.Insert(key("new"), accessDoc("new"))
					if n, err := w.Apply(ctx, &c); err != nil || n != 5 {
						t.Fatalf("applied %d: %v", n, err)
					}
					for id, want := range map[string]bool{"a": true, "moved": true, "early": false, "b": true, "new": true} {
						if exists(id) != want || !touched(mark, id) {
							t.Fatalf("%s: exists %v, touched %v", id, exists(id), touched(mark, id))
						}
					}
					c.Reset()
					c.Insert(key("other"), accessDoc("other"))
					c.Insert(key("b"), accessDoc("b"))
					if n, err := w.Apply(ctx, &c); !errors.Is(err, ErrDuplicatePrimaryKey) || n != 1 || exists("other") {
						t.Fatalf("a stored key: applied %d: %v", n, err)
					}
					if err := access.RollbackTo(ctx, mark); err != nil {
						t.Fatal(err)
					}
					for id, want := range map[string]bool{"a": true, "moved": false, "early": true, "b": true, "new": false} {
						if exists(id) != want || touched(mark, id) {
							t.Fatalf("%s after rollback: exists %v, touched %v", id, exists(id), touched(mark, id))
						}
					}
				}
				if err := access.Release(ctx, mark); err != nil || len(access.savepoints) != depth {
					t.Fatalf("release leaves %d marks, want %d: %v", len(access.savepoints), depth, err)
				}
			})
		})
	}
}

// TestInsertStatementUndo checks on every local engine that a failed INSERT
// leaves nothing behind, also when earlier batches were written, and leaks no
// savepoint.
func TestInsertStatementUndo(t *testing.T) {
	for _, engine := range []struct {
		name, dsn string
		tx        bool
		rows      int // the largest statement
	}{
		{"file transaction", "file", true, 600},
		{"file", "file", false, 40},
		{"memory transaction", ":memory:", true, 600},
		{"memory", ":memory:", false, 600},
	} {
		t.Run(engine.name, func(t *testing.T) {
			dsn := engine.dsn
			if dsn == "file" {
				dsn = filepath.Join(t.TempDir(), "undo.vdb")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, text := range []string{
				`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000), p INTEGER REFERENCES t(id), u INTEGER UNIQUE)`,
				`INSERT INTO t (id, v) VALUES (7, 7)`,
				`CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000))`,
				`INSERT INTO plain (id, v) VALUES (7, 7), (8, 8)`,
			} {
				if _, err := db.Exec(text); err != nil {
					t.Fatalf("%s: %v", text, err)
				}
			}
			var run interface {
				Exec(string, ...any) (sql.Result, error)
				QueryRow(string, ...any) *sql.Row
			} = db
			if engine.tx {
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				run = tx
			}
			count := func(table string) (n, sum int) {
				t.Helper()
				if err := run.QueryRow(`SELECT count(*), sum(v) FROM `+table).Scan(&n, &sum); err != nil {
					t.Fatal(err)
				}
				return n, sum
			}
			rows := func(n int, last string) string {
				text := `INSERT INTO t (id, v, p, u) VALUES `
				for i := range n {
					text += fmt.Sprintf(`(%d, 1, NULL, NULL), `, 1000+i)
				}
				return text + last
			}
			for i := range 3 * maxSavepointFrames {
				n := 3
				if i < 8 {
					n = engine.rows
				}
				text := []string{
					rows(n, `(7, 1, NULL, NULL)`),
					rows(n, `(1, 1000, NULL, NULL)`),
					rows(n, `(1, 1, 99, NULL)`),
					rows(n, `(1, 1, NULL, 5), (2, 1, NULL, 5)`),
				}[i%4]
				if _, err := run.Exec(text); err == nil {
					t.Fatalf("statement %d succeeded", i)
				}
				if n, sum := count("t"); n != 1 || sum != 7 {
					t.Fatalf("%d rows, sum %d after failed statement %d", n, sum, i)
				}
			}
			// One batch and no steps after it: the statement takes no mark.
			for _, last := range []string{`(7, 1)`, `(9, 1)`, `(NULL, 1)`, `(1, 1000)`} {
				if _, err := run.Exec(`INSERT INTO plain (id, v) VALUES (9, 9), (10, 10), ` + last); err == nil {
					t.Fatalf("a row %s was stored", last)
				}
				if n, sum := count("plain"); n != 2 || sum != 15 {
					t.Fatalf("%d rows, sum %d after a row %s failed", n, sum, last)
				}
			}
			// RETURNING keeps a memory table of plain columns off its own path.
			var id int
			if err := run.QueryRow(`INSERT INTO plain (id, v) VALUES (9, 9), (7, 1) RETURNING id`).Scan(&id); err == nil {
				t.Fatal("a duplicate key was stored")
			}
			if n, sum := count("plain"); n != 2 || sum != 15 {
				t.Fatalf("%d rows, sum %d after a failed INSERT into plain", n, sum)
			}
			if err := run.QueryRow(`INSERT INTO plain (id, v) VALUES (9, 9) RETURNING id`).Scan(&id); err != nil || id != 9 {
				t.Fatalf("returned %d: %v", id, err)
			}
			// A row may refer to one that comes later in the same statement.
			if _, err := run.Exec(rows(engine.rows, `(1, 1, 2, 5), (2, 1, 1, 6)`)); err != nil {
				t.Fatal(err)
			}
			if n, _ := count("t"); n != engine.rows+3 {
				t.Fatalf("%d rows, want %d", n, engine.rows+3)
			}
			if tx, ok := run.(*sql.Tx); ok {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
