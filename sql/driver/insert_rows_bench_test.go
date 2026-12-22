package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// BenchmarkInsertValues measures warmed multi-row INSERT ... VALUES on the
// memory and file engines, with and without row rules, in autocommit and in
// a transaction that stages the rows and rolls back.
func BenchmarkInsertValues(b *testing.B) {
	tables := []struct{ name, columns string }{
		{"plain", `id INTEGER PRIMARY KEY, qty INTEGER, note TEXT`},
		{"checked", `id INTEGER PRIMARY KEY, qty INTEGER NOT NULL CHECK (qty > 0), note TEXT, state TEXT DEFAULT 'new'`},
	}
	for _, engine := range []string{"memory", "file", "filetx"} {
		for _, table := range tables {
			for _, rows := range []int{1, 100} {
				b.Run(fmt.Sprintf("%s/%s/rows=%d", engine, table.name, rows), func(b *testing.B) {
					dsn := ":memory:"
					if engine != "memory" {
						dsn = filepath.Join(b.TempDir(), "insert.vdb")
					}
					db, err := sql.Open("vibedb", dsn)
					if err != nil {
						b.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE t (` + table.columns + `)`); err != nil {
						b.Fatal(err)
					}
					text := `INSERT INTO t (id, qty, note) VALUES ` + strings.TrimSuffix(strings.Repeat(`(?, ?, 'widget'),`, rows), ",")
					var exec func(args ...any) (sql.Result, error)
					if engine == "filetx" {
						// A transaction of 64 statements, rolled back so that the
						// table and its writes stay small. Nothing else runs.
						var tx *sql.Tx
						var stmt *sql.Stmt
						calls := 0
						exec = func(args ...any) (sql.Result, error) {
							if calls%64 == 0 {
								if tx != nil {
									if err := tx.Rollback(); err != nil {
										return nil, err
									}
								}
								if tx, err = db.Begin(); err != nil {
									return nil, err
								}
								if stmt, err = tx.Prepare(text); err != nil {
									return nil, err
								}
							}
							calls++
							return stmt.Exec(args...)
						}
						defer func() { tx.Rollback() }()
					} else {
						stmt, err := db.Prepare(text)
						if err != nil {
							b.Fatal(err)
						}
						exec = stmt.Exec
					}
					args := make([]any, 2*rows)
					next := int64(0)
					fill := func() {
						for i := range rows {
							args[2*i], args[2*i+1] = next, next%7+1
							next++
						}
					}
					fill()
					if _, err := exec(args...); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						fill()
						if _, err := exec(args...); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				})
			}
		}
	}
}
