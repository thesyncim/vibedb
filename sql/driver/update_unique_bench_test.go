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
