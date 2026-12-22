package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// BenchmarkUpsertValues measures warmed INSERT ... VALUES ... ON CONFLICT on
// the memory and file engines, in autocommit and in a transaction that rolls
// back. The table holds 1000 rows; old rows conflict and new rows do not.
func BenchmarkUpsertValues(b *testing.B) {
	const update = ` DO UPDATE SET qty = t.qty + excluded.qty`
	shapes := []struct {
		name, columns, conflict string
		old                     bool
	}{
		{"update-old", `id INTEGER PRIMARY KEY, qty INTEGER, note TEXT`, `(id)` + update, true},
		{"update-new", `id INTEGER PRIMARY KEY, qty INTEGER, note TEXT`, `(id)` + update, false},
		{"nothing-old", `id INTEGER PRIMARY KEY, qty INTEGER, note TEXT`, `(id) DO NOTHING`, true},
		{"unique-old", `id INTEGER PRIMARY KEY, qty INTEGER, note TEXT UNIQUE`, `(note)` + update, true},
	}
	for _, engine := range []string{"memory", "file", "filetx"} {
		for _, shape := range shapes {
			for _, rows := range []int{1, 100} {
				b.Run(fmt.Sprintf("%s/%s/rows=%d", engine, shape.name, rows), func(b *testing.B) {
					dsn := ":memory:"
					if engine != "memory" {
						dsn = filepath.Join(b.TempDir(), "upsert.vdb")
					}
					db, err := sql.Open("vibedb", dsn)
					if err != nil {
						b.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE t (` + shape.columns + `)`); err != nil {
						b.Fatal(err)
					}
					for i := range 1000 {
						if _, err := db.Exec(`INSERT INTO t (id, qty, note) VALUES (?, 1, ?)`, i, fmt.Sprintf("widget %d", i)); err != nil {
							b.Fatal(err)
						}
					}
					text := `INSERT INTO t (id, qty, note) VALUES ` +
						strings.TrimSuffix(strings.Repeat(`(?, ?, ?),`, rows), ",") + ` ON CONFLICT ` + shape.conflict
					var exec func(args ...any) (sql.Result, error)
					if engine == "filetx" {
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
					notes := make([]any, 1000)
					for i := range notes {
						notes[i] = fmt.Sprintf("widget %d", i)
					}
					args := make([]any, 3*rows)
					next := int64(0)
					fill := func() {
						for i := range rows {
							id := next % 1000
							args[3*i+2] = notes[id]
							if !shape.old {
								id = 1000 + next
							} else if shape.name == "unique-old" {
								id += 1 << 30
							}
							args[3*i], args[3*i+1] = id, next%7+1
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
				})
			}
		}
	}
}
