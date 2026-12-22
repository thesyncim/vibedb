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

// TestInsertStatementUndo checks that a failed INSERT leaves the transaction
// as it was, also when earlier batches were written, and leaks no savepoint.
func TestInsertStatementUndo(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "undo.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, text := range []string{
		`CREATE TABLE p (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000), p INTEGER REFERENCES t(id), u INTEGER UNIQUE)`,
		`INSERT INTO t (id, v) VALUES (7, 7)`,
	} {
		if _, err := db.Exec(text); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	rows := func(n int, last string) string {
		text := `INSERT INTO t (id, v, p, u) VALUES `
		for i := range n {
			text += fmt.Sprintf(`(%d, 1, NULL, NULL), `, 1000+i)
		}
		return text + last
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	count := func() (n int) {
		t.Helper()
		if err := tx.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for i := range 3 * maxSavepointFrames {
		n := 3
		if i < 6 {
			n = 600
		}
		text := []string{
			rows(n, `(7, 1, NULL, NULL)`),
			rows(n, `(1, 1000, NULL, NULL)`),
			rows(n, `(1, 1, 99, NULL)`),
			rows(n, `(1, 1, NULL, 5), (2, 1, NULL, 5)`),
		}[i%4]
		if _, err := tx.Exec(text); err == nil {
			t.Fatalf("statement %d succeeded", i)
		}
		if got := count(); got != 1 {
			t.Fatalf("%d rows after failed statement %d", got, i)
		}
	}
	// A row may refer to one that comes later in the same statement.
	if _, err := tx.Exec(rows(600, `(1, 1, 2, 5), (2, 1, 1, 6)`)); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 603 {
		t.Fatalf("%d rows, want 603", got)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
