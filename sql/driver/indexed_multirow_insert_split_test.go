package driver

import (
	stdsql "database/sql"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestIndexedMultiRowInsertSplitsLeaf loads an indexed table with small
// multi-row INSERT statements. Each statement publishes as one batch, so the
// rows reach the primary leaf through the row overlay, and the statement that
// carries the leaf past its 256 stable slots has to split it while that overlay
// is pending. Every statement must succeed, and the index must then answer
// every equality probe with exactly the inserted rows, before and after a
// reopen.
func TestIndexedMultiRowInsertSplitsLeaf(t *testing.T) {
	const (
		total = 448
		kinds = 37
	)
	for _, order := range []string{"ascending", "descending", "random"} {
		for _, rowsPer := range []int{2, 4} {
			t.Run(fmt.Sprintf("%s/rows=%d", order, rowsPer), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "catalog.vdb")
				db, err := stdsql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				closed := false
				defer func() {
					if !closed {
						_ = db.Close()
					}
				}()
				if _, err := db.Exec(`
					CREATE TABLE docs (
						id INTEGER PRIMARY KEY,
						kind STRING NOT NULL
					)`); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec(`CREATE INDEX by_kind ON docs(kind)`); err != nil {
					t.Fatal(err)
				}

				ids := make([]int, total)
				for at := range ids {
					ids[at] = at
				}
				switch order {
				case "descending":
					slices.Reverse(ids)
				case "random":
					rand.New(rand.NewSource(1)).Shuffle(
						total, func(i, j int) { ids[i], ids[j] = ids[j], ids[i] },
					)
				}
				for start := 0; start < total; start += rowsPer {
					var statement strings.Builder
					statement.WriteString(`INSERT INTO docs (id, kind) VALUES `)
					for at, id := range ids[start : start+rowsPer] {
						if at != 0 {
							statement.WriteString(", ")
						}
						fmt.Fprintf(&statement, "(%d, 'k%02d')", id, id%kinds)
					}
					if _, err := db.Exec(statement.String()); err != nil {
						t.Fatalf("statement %d after %d rows: %v",
							start/rowsPer+1, start, err)
					}
				}

				check := func(db *stdsql.DB, when string) {
					t.Helper()
					var count int
					if err := db.QueryRow(
						`SELECT COUNT(*) FROM docs`,
					).Scan(&count); err != nil {
						t.Fatalf("%s: count: %v", when, err)
					}
					if count != total {
						t.Fatalf("%s: table holds %d rows, want %d", when, count, total)
					}
					for kind := 0; kind < kinds; kind++ {
						rows, err := db.Query(
							`SELECT id FROM docs WHERE kind = ? ORDER BY id`,
							fmt.Sprintf("k%02d", kind),
						)
						if err != nil {
							t.Fatalf("%s: kind %d: %v", when, kind, err)
						}
						var got []int
						for rows.Next() {
							var id int
							if err := rows.Scan(&id); err != nil {
								t.Fatal(err)
							}
							got = append(got, id)
						}
						if err := rows.Err(); err != nil {
							t.Fatalf("%s: kind %d: %v", when, kind, err)
						}
						_ = rows.Close()
						var want []int
						for id := kind; id < total; id += kinds {
							want = append(want, id)
						}
						if !slices.Equal(got, want) {
							t.Fatalf("%s: kind %d resolves %d rows, want %d",
								when, kind, len(got), len(want))
						}
					}
				}
				check(db, "live")
				closed = true
				if err := db.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}
				reopened, err := stdsql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				check(reopened, "reopen")
			})
		}
	}
}
