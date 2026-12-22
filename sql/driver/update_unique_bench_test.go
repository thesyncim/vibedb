package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
)

// BenchmarkUpdateUnique updates rows of a 1000-row table with one unique
// index: by key, a hundred keys at once, and by a filter that reads the table.
func BenchmarkUpdateUnique(b *testing.B) {
	for _, engine := range []string{"memory", "file", "transaction"} {
		for _, bench := range []struct{ name, statement string }{
			{"key", `UPDATE t SET v = v + 1000000 WHERE id = 500`},
			{"keys-100", `UPDATE t SET v = v + 1000000 WHERE id >= 100 AND id < 200`},
			{"filter", `UPDATE t SET v = v + 1000000 WHERE n = 7`},
			{"filter-plain-column", `UPDATE t SET w = w + 1 WHERE n = 7`},
		} {
			b.Run(engine+"/"+bench.name, func(b *testing.B) {
				db := OpenMemory()
				if engine != "memory" {
					var err error
					if db, err = sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb")); err != nil {
						b.Fatal(err)
					}
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				exec := func(text string) {
					if _, err := db.Exec(text); err != nil {
						b.Fatal(err)
					}
				}
				exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER, w INTEGER)`)
				insert := []byte(`INSERT INTO t (id, v, n, w) VALUES (0, 0, 0, 0)`)
				for i := 1; i < 1000; i++ {
					insert = fmt.Appendf(insert, `, (%d, %d, %d, 0)`, i, i, i%100)
				}
				exec(string(insert))
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if engine != "transaction" {
						exec(bench.statement)
						continue
					}
					tx, err := db.Begin()
					if err != nil {
						b.Fatal(err)
					}
					if _, err := tx.Exec(bench.statement); err != nil {
						b.Fatal(err)
					}
					if err := tx.Commit(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkMemoryUpdateUniqueKey updates one row by key at growing table
// sizes. The cost must not follow the size.
func BenchmarkMemoryUpdateUniqueKey(b *testing.B) {
	for _, rows := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			db := OpenMemory()
			defer db.Close()
			db.SetMaxOpenConns(1)
			insert := []byte(`INSERT INTO t (id, v) VALUES (0, 0)`)
			for i := 1; i < rows; i++ {
				insert = fmt.Appendf(insert, `, (%d, %d)`, i, i)
			}
			for _, text := range []string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`, string(insert)} {
				if _, err := db.Exec(text); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := db.Exec(`UPDATE t SET v = v + 1000000 WHERE id = 50`); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMemoryInsertUniqueKey inserts and deletes one row at growing table
// sizes. The cost must not follow the size.
func BenchmarkMemoryInsertUniqueKey(b *testing.B) {
	for _, rows := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			db := OpenMemory()
			defer db.Close()
			db.SetMaxOpenConns(1)
			insert := []byte(`INSERT INTO t (id, v) VALUES (0, 0)`)
			for i := 1; i < rows; i++ {
				insert = fmt.Appendf(insert, `, (%d, %d)`, i, i)
			}
			for _, text := range []string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`, string(insert)} {
				if _, err := db.Exec(text); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for _, text := range []string{`INSERT INTO t (id, v) VALUES (1000000, 1000000)`, `DELETE FROM t WHERE id = 1000000`} {
					if _, err := db.Exec(text); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// BenchmarkMemoryUniqueStatement runs statements that change more than one
// row, or that copy the table for a transaction, with and without a unique
// column.
func BenchmarkMemoryUniqueStatement(b *testing.B) {
	for _, unique := range []string{"", " UNIQUE"} {
		for _, rows := range []int{10, 1000} {
			for _, tc := range []struct {
				name   string
				script []string
			}{
				{"load", nil},
				{"first update", []string{`UPDATE t SET v = v - 1000000 WHERE id = 5`}},
				{"point", []string{`UPDATE t SET v = v + 1000000 WHERE id = 5`}},
				{"ten rows", []string{`UPDATE t SET v = v + 1000000 WHERE id < 10`}},
				{"all rows", []string{`UPDATE t SET v = v - 1`}},
				{"rollback", []string{`UPDATE t SET v = v + 1000000 WHERE id = 5`}},
			} {
				b.Run(fmt.Sprintf("unique=%v/%d/%s", unique != "", rows, tc.name), func(b *testing.B) {
					insert := []byte(`INSERT INTO t (id, v) VALUES (0, 0)`)
					for i := 1; i < rows; i++ {
						insert = fmt.Appendf(insert, `, (%d, %d)`, i, i)
					}
					create := []string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER` + unique + `)`, string(insert)}
					fresh := tc.script == nil || tc.name == "first update"
					db := OpenMemory()
					defer db.Close()
					db.SetMaxOpenConns(1)
					run := func(script []string) {
						for _, text := range script {
							if _, err := db.Exec(text); err != nil {
								b.Fatal(err)
							}
						}
					}
					if !fresh {
						run(create)
					}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if fresh {
							run(create)
						}
						if tc.name == "rollback" {
							tx, err := db.Begin()
							if err != nil {
								b.Fatal(err)
							}
							if _, err := tx.Exec(tc.script[0]); err != nil {
								b.Fatal(err)
							}
							if err := tx.Rollback(); err != nil {
								b.Fatal(err)
							}
							continue
						}
						run(tc.script)
						if fresh {
							run([]string{`DROP TABLE t`})
						}
					}
				})
			}
		}
	}
}
