package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// BenchmarkTransactionChange runs one UPDATE or DELETE on a
// 1000-row file table in a transaction that then rolls back.
func BenchmarkTransactionChange(b *testing.B) {
	for _, bench := range []struct{ name, setup, statement string }{
		{"begin-rollback", ``, ``},
		{"update-key", ``, `UPDATE t SET w = 1 WHERE id = 500`},
		{"update-unique-key", ``, `UPDATE t SET v = 5000 WHERE id = 500`},
		{"update-100", ``, `UPDATE t SET w = w + 1 WHERE id >= 100 AND id < 200`},
		{"update-unique-100", ``, `UPDATE t SET v = v + 5000 WHERE id >= 100 AND id < 200`},
		{"update-all", ``, `UPDATE t SET w = 1`},
		{"update-move", ``, `UPDATE t SET id = 5000 WHERE id = 500`},
		{"update-check", `ALTER TABLE t ADD CONSTRAINT c CHECK (w >= 0)`, `UPDATE t SET w = 1 WHERE id = 500`},
		{"update-join", `CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER); INSERT INTO s (id, n) VALUES (3, 4), (5, 6)`, `UPDATE t SET w = s.n FROM s WHERE t.id = s.id`},
		{"update-returning", ``, `UPDATE t SET w = 1 WHERE id = 500 RETURNING v`},
		{"delete-key", ``, `DELETE FROM t WHERE id = 500`},
		{"delete-100", ``, `DELETE FROM t WHERE id >= 100 AND id < 200`},
		{"delete-all", ``, `DELETE FROM t`},
		{"delete-join", `CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER); INSERT INTO s (id, n) VALUES (3, 4), (5, 6)`, `DELETE FROM t USING s WHERE t.id = s.id`},
		{"delete-parent", `CREATE TABLE c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES t(id)); INSERT INTO c (id, p) VALUES (1, 1)`, `DELETE FROM t WHERE id = 500`},
		{"delete-returning", ``, `DELETE FROM t WHERE id = 500 RETURNING v`},
	} {
		b.Run(bench.name, func(b *testing.B) {
			db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			insert := []byte(`INSERT INTO t (id, v, n, w) VALUES (0, 0, 0, 0)`)
			for i := 1; i < 1000; i++ {
				insert = fmt.Appendf(insert, `, (%d, %d, %d, 0)`, i, i, i%100)
			}
			for _, text := range append([]string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER, w INTEGER)`, string(insert)}, splitBench(bench.setup)...) {
				if _, err := db.Exec(text); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tx, err := db.Begin()
				if err != nil {
					b.Fatal(err)
				}
				if strings.Contains(bench.statement, "RETURNING") {
					rows, err := tx.Query(bench.statement)
					if err != nil {
						b.Fatal(err)
					}
					for rows.Next() {
					}
					if err := rows.Close(); err != nil {
						b.Fatal(err)
					}
				} else if bench.statement != "" {
					if _, err := tx.Exec(bench.statement); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Rollback(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkTransactionChangeUnique changes the unique value of every row of a
// file table, 100 rows at a time or all at once, and rolls back.
func BenchmarkTransactionChangeUnique(b *testing.B) {
	for _, rows := range []int{1000, 10000} {
		for _, step := range []int{100, rows} {
			b.Run(fmt.Sprintf("rows=%d/step=%d", rows, step), func(b *testing.B) {
				db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "bench.vdb"))
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`); err != nil {
					b.Fatal(err)
				}
				for i := 0; i < rows; i += 1000 {
					insert := fmt.Appendf(nil, `INSERT INTO t (id, v) VALUES (%d, %d)`, i, i)
					for j := i + 1; j < i+1000; j++ {
						insert = fmt.Appendf(insert, `, (%d, %d)`, j, j)
					}
					if _, err := db.Exec(string(insert)); err != nil {
						b.Fatal(err)
					}
				}
				b.ResetTimer()
				for range b.N {
					tx, err := db.Begin()
					if err != nil {
						b.Fatal(err)
					}
					for i := 0; i < rows; i += step {
						if _, err := tx.Exec(fmt.Sprintf(`UPDATE t SET v = v + 100000 WHERE id >= %d AND id < %d`, i, i+step)); err != nil {
							b.Fatal(err)
						}
					}
					if err := tx.Rollback(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func splitBench(text string) (out []string) {
	for part := range strings.SplitSeq(text, "; ") {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
