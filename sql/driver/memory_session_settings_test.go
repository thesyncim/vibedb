package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func openParityDB(t *testing.T, mode string) *sql.DB {
	t.Helper()
	var db *sql.DB
	if mode == "memory" {
		db = OpenMemory()
	} else {
		var err error
		db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "parity.vdb"))
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return db
}

func parityExec(t *testing.T, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, queries ...string) {
	t.Helper()
	for _, q := range queries {
		if _, err := db.ExecContext(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// Expected values were read from PostgreSQL running the same statements.
func TestMemorySessionSettingsMatchFileCatalog(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openParityDB(t, mode)
			parityExec(t, db,
				"CREATE EXTENSION pg_trgm",
				"CREATE TABLE w(id INTEGER PRIMARY KEY, t TEXT)",
				"INSERT INTO w VALUES (1, 'abc')",
				"SET statement_timeout = 1000",
				"RESET statement_timeout",
				"SET search_path TO public",
				"SET LOCAL statement_timeout = 5",
			)
			if _, err := db.Exec("SET no_such_parameter = 1"); err == nil {
				t.Fatal("unknown parameter was accepted")
			}
			matches := func(q interface {
				QueryRowContext(context.Context, string, ...any) *sql.Row
			}) bool {
				t.Helper()
				var n int
				if err := q.QueryRowContext(context.Background(), "SELECT count(*) FROM w WHERE t % 'abd'").Scan(&n); err != nil {
					t.Fatal(err)
				}
				var constant bool
				if err := q.QueryRowContext(context.Background(), "SELECT 'abc' % 'abd'").Scan(&constant); err != nil {
					t.Fatal(err)
				}
				if constant != (n == 1) {
					t.Fatalf("constant comparison %v disagrees with the table scan %v", constant, n == 1)
				}
				return n == 1
			}
			if !matches(db) {
				t.Fatal("default threshold 0.3 should match similarity 0.333")
			}
			cn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer cn.Close()
			if _, err := cn.ExecContext(context.Background(), "SET pg_trgm.similarity_threshold = 0.5"); err != nil {
				t.Fatal(err)
			}
			if matches(cn) {
				t.Fatal("session threshold 0.5 was ignored")
			}
			for _, commit := range []bool{true, false} {
				tx, err := cn.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatal(err)
				}
				parityExec(t, tx, "SET LOCAL pg_trgm.similarity_threshold = 0.2")
				if !matches(tx) {
					t.Fatal("SET LOCAL threshold was ignored inside the transaction")
				}
				if commit {
					err = tx.Commit()
				} else {
					err = tx.Rollback()
				}
				if err != nil {
					t.Fatal(err)
				}
				if matches(cn) {
					t.Fatalf("SET LOCAL outlived its transaction (commit=%v)", commit)
				}
			}
			if _, err := cn.ExecContext(context.Background(), "RESET pg_trgm.similarity_threshold"); err != nil {
				t.Fatal(err)
			}
			if !matches(cn) {
				t.Fatal("RESET did not restore the default threshold")
			}
		})
	}
}

func TestMemorySessionAnalyzeAndCommentMatchFileCatalog(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openParityDB(t, mode)
			parityExec(t, db,
				"CREATE TABLE p(id INTEGER PRIMARY KEY, v INTEGER)",
				"INSERT INTO p VALUES (1, 10), (2, 20)",
				"CREATE VIEW pv AS SELECT id FROM p",
				"CREATE MATERIALIZED VIEW pm AS SELECT id FROM p WITH NO DATA",
				"COMMENT ON TABLE p IS 'rows'",
				"COMMENT ON COLUMN p.v IS 'value'",
				"ANALYZE p",
				"ANALYZE p (v)",
				"ANALYZE",
			)
			for _, c := range []struct {
				q    string
				want error
			}{
				{"ANALYZE nosuch", ErrTableNotFound},
				{"ANALYZE pm", ErrMaterializedViewNotPopulated},
			} {
				if _, err := db.Exec(c.q); !errors.Is(err, c.want) {
					t.Fatalf("%s: got %v, want %v", c.q, err, c.want)
				}
			}
			var wrongType *wrongObjectTypeError
			if _, err := db.Exec("ANALYZE pv"); !errors.As(err, &wrongType) {
				t.Fatalf("ANALYZE pv: got %v, want a wrong object type error", err)
			}
			if _, err := db.Exec("ANALYZE p (nosuch)"); err == nil {
				t.Fatal("ANALYZE of a missing column was accepted")
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("ANALYZE p"); !errors.Is(err, ErrDDLInTransaction) {
				t.Fatalf("ANALYZE in a transaction: got %v", err)
			}
			_ = tx.Rollback()
			var n int
			if err := db.QueryRow("SELECT count(*) FROM p").Scan(&n); err != nil || n != 2 {
				t.Fatalf("rows after ANALYZE: %d, %v", n, err)
			}
		})
	}
}
