package driver

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"testing"
)

// lowerIngestSortRuns forces the constraint sorts to spill and merge runs.
func lowerIngestSortRuns(t *testing.T) {
	old := txspill.IngestSortRunLimit
	txspill.IngestSortRunLimit = 32 << 10
	t.Cleanup(func() { txspill.IngestSortRunLimit = old })
}

func expectStreamed(t *testing.T, before int64, what string) {
	t.Helper()
	if insertSelectStreamed.Load() == before {
		t.Fatalf("%s did not stream", what)
	}
}

// TestInsertSelectStreamUnique streams into tables with unique indexes and
// checks every way a tuple can collide: within the source, with the store,
// with an earlier statement of the transaction, and a tuple freed by a
// delete earlier in the transaction.
func TestInsertSelectStreamUnique(t *testing.T) {
	const rows = 20_000
	lowerIngestSortRuns(t)
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			db := openInsertStreamDB(t, spill)
			seedInsertStreamSource(t, db, rows)
			mustExecStream(t, db, "CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT)")
			before := insertSelectStreamed.Load()
			if n := mustExecStream(t, db, "INSERT INTO u SELECT id, id, v FROM src"); n != rows {
				t.Fatalf("affected %d, want %d", n, rows)
			}
			expectStreamed(t, before, "unique copy")
			// A collision with the store on the last row.
			_, err := db.Exec("INSERT INTO u SELECT id + ?, id, v FROM src WHERE id >= ?", rows, rows-100)
			if !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("store collision: %v", err)
			}
			// A collision within the source.
			mustExecStream(t, db, "CREATE TABLE u2 (id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT)")
			if _, err := db.Exec("INSERT INTO u2 SELECT id, grp, v FROM src"); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("source collision: %v", err)
			}
			if c, _ := insertStreamSummary(t, db, "u2"); c != 0 {
				t.Fatalf("failed statement left %d rows", c)
			}
			// NULL tuples never collide.
			if n := mustExecStream(t, db, "INSERT INTO u2 SELECT id, NULL, v FROM src"); n != rows {
				t.Fatalf("null tuples affected %d", n)
			}

			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			mustExecStream(t, tx, "INSERT INTO u VALUES (?, ?, 'x')", -1, -5)
			// A collision with an earlier statement of the transaction.
			if _, err := tx.Exec("INSERT INTO u SELECT id - ?, id - 5, v FROM src WHERE id < 10", rows); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("overlay collision: %v", err)
			}
			// A tuple freed by a delete earlier in the transaction is free.
			mustExecStream(t, tx, "DELETE FROM u WHERE id < 100")
			if n := mustExecStream(t, tx, "INSERT INTO u SELECT id + ?, id, v FROM src WHERE id < 100", 2*rows); n != 100 {
				t.Fatalf("reclaimed tuples affected %d", n)
			}
			// The large write set is rechecked at commit by sorting.
			if n := mustExecStream(t, tx, "INSERT INTO u SELECT id + ?, id + ?, v FROM src", 3*rows, 3*rows); n != rows {
				t.Fatalf("second copy affected %d", n)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if c, _ := insertStreamSummary(t, db, "u"); c != 2*rows {
				t.Fatalf("committed %d rows, want %d", c, 2*rows)
			}
			// A later small statement on a large write set sorts too.
			tx, err = db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			mustExecStream(t, tx, "INSERT INTO u SELECT id + ?, id + ?, v FROM src", 5*rows, 5*rows)
			if _, err := tx.Exec("INSERT INTO u VALUES (?, ?, 'y')", -2, 5*rows+7); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("later statement collision: %v", err)
			}
			if _, err := tx.Exec("INSERT INTO u VALUES (?, ?, 'y')", -2, 7); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("later statement store collision: %v", err)
			}
			mustExecStream(t, tx, "INSERT INTO u VALUES (?, ?, 'y')", -2, -2)
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestInsertSelectStreamForeignKeys streams into child tables. References
// are checked by sorted probes once the source is drained, so a
// self-referencing table may name a parent that comes later in the source.
func TestInsertSelectStreamForeignKeys(t *testing.T) {
	const rows = 20_000
	lowerIngestSortRuns(t)
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			db := openInsertStreamDB(t, spill)
			seedInsertStreamSource(t, db, rows)
			mustExecStream(t, db, "CREATE TABLE parent (id INTEGER PRIMARY KEY)")
			mustExecStream(t, db, "INSERT INTO parent (id) SELECT id FROM src WHERE id % 2 = 0")
			mustExecStream(t, db, "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), v TEXT)")
			before := insertSelectStreamed.Load()
			if n := mustExecStream(t, db, "INSERT INTO child SELECT id, id - id % 2, v FROM src"); n != rows {
				t.Fatalf("affected %d", n)
			}
			expectStreamed(t, before, "child copy")
			if _, err := db.Exec("INSERT INTO child SELECT id + ?, id, v FROM src", rows); !errors.Is(err, ErrForeignKeyViolation) {
				t.Fatalf("missing parent: %v", err)
			}
			if c, _ := insertStreamSummary(t, db, "child"); c != rows {
				t.Fatalf("failed statement left %d rows, want %d", c, rows)
			}
			// A parent written earlier in the transaction counts.
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			mustExecStream(t, tx, "INSERT INTO parent (id) VALUES (?)", -1)
			if n := mustExecStream(t, tx, "INSERT INTO child SELECT id + ?, -1, v FROM src", rows); n != rows {
				t.Fatalf("overlay parent affected %d", n)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}

			mustExecStream(t, db, "CREATE TABLE tree (id INTEGER PRIMARY KEY, up INTEGER REFERENCES tree(id), v TEXT)")
			if n := mustExecStream(t, db, "INSERT INTO tree SELECT id, (id + 1) % ?, v FROM src", rows); n != rows {
				t.Fatalf("forward references affected %d", n)
			}
			if _, err := db.Exec("INSERT INTO tree SELECT id + ?, id + ? + 1, v FROM src", rows, rows); !errors.Is(err, ErrForeignKeyViolation) {
				t.Fatalf("dangling self reference: %v", err)
			}
		})
	}
}
