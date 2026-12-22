//go:build !race

package driver

import (
	"fmt"
	"testing"
)

// A warmed UPDATE allocates per statement, not per row.
func TestTransactionUpdateAllocatesNothingPerRow(t *testing.T) {
	db := openParityDB(t, "file")
	insert := []byte(`INSERT INTO t (id, v, w) VALUES (0, 0, 1000)`)
	for i := 1; i < 200; i++ {
		insert = fmt.Appendf(insert, `, (%d, %d, 1000)`, i, i)
	}
	parityExec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, w INTEGER)`, string(insert))
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	allocs := func(rows int) float64 {
		update, err := tx.Prepare(fmt.Sprintf(`UPDATE t SET w = 2000 WHERE v < %d`, rows))
		if err != nil {
			t.Fatal(err)
		}
		defer update.Close()
		return testing.AllocsPerRun(50, func() {
			if _, err := update.Exec(); err != nil {
				t.Fatal(err)
			}
		})
	}
	few, many := allocs(90), allocs(190)
	if perRow := (many - few) / 100; perRow > 0.05 {
		t.Fatalf("90 rows allocate %v times and 190 rows %v: %v per row", few, many, perRow)
	}
}
