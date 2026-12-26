package driver

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

// An UPDATE or DELETE that selects its rows by an expression reads the key and
// the new values from stored columns. It changes the rows a per-row model
// changes, for every kind of key, in and outside a transaction, and over the
// transaction's own writes.
func TestBulkChangesMatchModel(t *testing.T) {
	const rows = 3000
	for _, key := range []struct{ name, columns, primary, value string }{
		{"integer", "id INTEGER", "id", "%d"},
		{"text", "id TEXT", "id", `'k"\%05d/~é'`},
		{"composite", "id INTEGER, part TEXT", "id, part", "%d, 'p'"},
	} {
		for _, inTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%v", key.name, inTx), func(t *testing.T) {
				db := openTestDB(t)
				db.SetMaxOpenConns(1)
				mustExecFK(t, db, "CREATE TABLE b ("+key.columns+", n INTEGER, v BIGINT, s TEXT, PRIMARY KEY ("+key.primary+"))")
				type row struct {
					v int64
					s string
				}
				model := map[int]row{}
				var values strings.Builder
				for i := range rows {
					if i != 0 {
						values.WriteByte(',')
					}
					s := fmt.Sprintf("s%d", i%7)
					fmt.Fprintf(&values, "("+key.value+", %d, %d, '%s')", i, i, i*3, s)
					model[i] = row{int64(i * 3), s}
				}
				mustExecFK(t, db, "INSERT INTO b VALUES "+values.String())

				mustExecFK(t, db, "CREATE TABLE e ("+key.columns+", v BIGINT, PRIMARY KEY ("+key.primary+"))")
				for _, query := range []string{"UPDATE e SET v = v + 1", "UPDATE e SET v = 1 WHERE v % 2 = 1", "DELETE FROM e WHERE v % 2 = 1"} {
					if _, err := db.Exec(query); err != nil {
						t.Fatalf("%s: %v", query, err)
					}
				}

				var x interface {
					prefixExec
					Query(string, ...any) (*sql.Rows, error)
				} = db
				if inTx {
					tx, err := db.Begin()
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback()
					x = tx
				}
				step := func(query string, change func(n int, r row) (row, bool, bool), args ...any) {
					t.Helper()
					want := int64(0)
					for n, r := range model {
						next, hit, keep := change(n, r)
						if !hit {
							continue
						}
						want++
						if keep {
							model[n] = next
						} else {
							delete(model, n)
						}
					}
					result, err := x.Exec(query, args...)
					if err != nil {
						t.Fatalf("%s: %v", query, err)
					}
					if got, _ := result.RowsAffected(); got != want {
						t.Fatalf("%s: %d rows, want %d", query, got, want)
					}
					stored, err := x.Query("SELECT n, v, s FROM b")
					if err != nil {
						t.Fatal(err)
					}
					defer stored.Close()
					seen := 0
					for stored.Next() {
						var n int
						var r row
						if err := stored.Scan(&n, &r.v, &r.s); err != nil {
							t.Fatal(err)
						}
						if model[n] != r {
							t.Fatalf("%s: row %d is %v, want %v", query, n, r, model[n])
						}
						seen++
					}
					if err := stored.Err(); err != nil || seen != len(model) {
						t.Fatalf("%s: %d rows left, want %d (%v)", query, seen, len(model), err)
					}
				}
				for range 2 {
					step("UPDATE b SET v = v + n WHERE n % 17 = 3", func(n int, r row) (row, bool, bool) {
						return row{r.v + int64(n), r.s}, n%17 == 3, true
					})
					step("UPDATE b SET v = v * 2, s = s || 'x' WHERE v % 5 = $1", func(n int, r row) (row, bool, bool) {
						return row{r.v * 2, r.s + "x"}, r.v%5 == 1, true
					}, 1)
					step("UPDATE b SET v = v + 1", func(n int, r row) (row, bool, bool) {
						return row{r.v + 1, r.s}, true, true
					})
					step("DELETE FROM b WHERE n % 19 = 4 AND n > 100", func(n int, r row) (row, bool, bool) {
						return r, n%19 == 4 && n > 100, false
					})
					step("DELETE FROM b WHERE length(s) > 3 AND n < 50", func(n int, r row) (row, bool, bool) {
						return r, len(r.s) > 3 && n < 50, false
					})
				}
				step("DELETE FROM b WHERE n % 1 = 0 AND n >= 700", func(n int, r row) (row, bool, bool) {
					return r, n >= 700, false
				})
			})
		}
	}
}
