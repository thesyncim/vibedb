package driver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/txspill"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func openInsertStreamDB(t *testing.T, spill bool) *stdsql.DB {
	t.Helper()
	if spill {
		old := txspill.Threshold
		txspill.Threshold = 0
		t.Cleanup(func() { txspill.Threshold = old })
	}
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "stream.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustExecStream(t *testing.T, db interface {
	Exec(string, ...any) (stdsql.Result, error)
}, query string, args ...any) int64 {
	t.Helper()
	res, err := db.Exec(query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	n, _ := res.RowsAffected()
	return n
}

func seedInsertStreamSource(t *testing.T, db *stdsql.DB, rows int) {
	t.Helper()
	mustExecStream(t, db, "CREATE TABLE src (id INTEGER PRIMARY KEY, grp INTEGER, v TEXT)")
	mustExecStream(t, db, "CREATE TABLE dst (id INTEGER PRIMARY KEY, grp INTEGER, v TEXT)")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare("INSERT INTO src VALUES (?, ?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("v", 100)
	for i := 0; i < rows; i++ {
		if _, err := stmt.Exec(i, i%7, pad); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func insertStreamSummary(t *testing.T, q interface {
	QueryRow(string, ...any) *stdsql.Row
}, table string) (count, sum int64) {
	t.Helper()
	if err := q.QueryRow("SELECT count(*), coalesce(sum(id), 0) FROM "+table).Scan(&count, &sum); err != nil {
		t.Fatal(err)
	}
	return count, sum
}

// TestInsertSelectStreamsPastResultLimit copies more rows than one query
// result may hold (100,000) in autocommit and in a transaction, through the
// in-memory write set and the spilled one.
func TestInsertSelectStreamsPastResultLimit(t *testing.T) {
	const rows = 120_000
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			db := openInsertStreamDB(t, spill)
			seedInsertStreamSource(t, db, rows)
			if n := mustExecStream(t, db, "INSERT INTO dst SELECT id, grp, v FROM src"); n != rows {
				t.Fatalf("autocommit affected %d, want %d", n, rows)
			}
			wantSum := int64(rows) * (rows - 1) / 2
			if c, s := insertStreamSummary(t, db, "dst"); c != rows || s != wantSum {
				t.Fatalf("autocommit copy = (%d, %d), want (%d, %d)", c, s, rows, wantSum)
			}
			mustExecStream(t, db, "DELETE FROM dst")
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if n := mustExecStream(t, tx, "INSERT INTO dst SELECT id, grp, v FROM src WHERE id % 2 = 0"); n != rows/2 {
				t.Fatalf("transaction affected %d, want %d", n, rows/2)
			}
			if c, _ := insertStreamSummary(t, tx, "dst"); c != rows/2 {
				t.Fatalf("transaction sees %d rows, want %d", c, rows/2)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if c, _ := insertStreamSummary(t, db, "dst"); c != rows/2 {
				t.Fatalf("committed %d rows, want %d", c, rows/2)
			}
		})
	}
}

// TestInsertSelectStreamStatementAtomicity checks that a failure after
// several MiB were written leaves none of them visible, that the transaction
// keeps working, and that duplicates are classified as before. With a heap
// write set the statement also moves it to disk part way through.
func TestInsertSelectStreamStatementAtomicity(t *testing.T) {
	const rows = 30_000
	for _, spill := range []bool{false, true} {
		t.Run(fmt.Sprintf("spill=%v", spill), func(t *testing.T) {
			db := openInsertStreamDB(t, spill)
			seedInsertStreamSource(t, db, rows)
			mustExecStream(t, db, "INSERT INTO dst VALUES (?, 0, 'existing'), (-5, 0, 'deleted')", rows-1)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			mustExecStream(t, tx, "DELETE FROM dst WHERE id = -5")
			mustExecStream(t, tx, "INSERT INTO dst VALUES (-1, 0, 'before')")
			// The last source row collides with an existing row.
			_, err = tx.Exec("INSERT INTO dst SELECT id, grp, v FROM src")
			if !errors.Is(err, ErrDuplicatePrimaryKey) || strings.Contains(err.Error(), "twice") {
				t.Fatalf("existing duplicate = %v, want ErrDuplicatePrimaryKey against an existing row", err)
			}
			if c, s := insertStreamSummary(t, tx, "dst"); c != 2 || s != rows-2 {
				t.Fatalf("after failed statement = (%d, %d), want (2, %d)", c, s, rows-2)
			}
			// A projection that repeats a key within the source.
			_, err = tx.Exec("INSERT INTO dst SELECT id % 20000 + 100000, grp, v FROM src")
			if !errors.Is(err, ErrDuplicatePrimaryKey) || !strings.Contains(err.Error(), "appears twice in one SELECT source") {
				t.Fatalf("source duplicate = %v, want a within-source duplicate", err)
			}
			if c, _ := insertStreamSummary(t, tx, "dst"); c != 2 {
				t.Fatalf("after source duplicate = %d rows, want 2", c)
			}
			// DO NOTHING skips both kinds and reinserts the deleted key.
			n := mustExecStream(t, tx, "INSERT INTO dst SELECT id - 5, grp, v FROM src ON CONFLICT DO NOTHING")
			if n != rows-1 {
				t.Fatalf("DO NOTHING affected %d, want %d", n, rows-1)
			}
			mustExecStream(t, tx, "SAVEPOINT s")
			mustExecStream(t, tx, "INSERT INTO dst SELECT id + 100000, grp, v FROM src")
			mustExecStream(t, tx, "ROLLBACK TO SAVEPOINT s")
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if c, _ := insertStreamSummary(t, db, "dst"); c != rows+1 {
				t.Fatalf("committed %d rows, want %d", c, rows+1)
			}
			var v string
			if err := db.QueryRow("SELECT v FROM dst WHERE id = ?", rows-1).Scan(&v); err != nil || v != "existing" {
				t.Fatalf("existing row = %q, %v", v, err)
			}
		})
	}
}

// TestInsertSelectStreamMatchesStatementLocal runs the same statements
// streamed and on the statement-local path and compares the results.
func TestInsertSelectStreamMatchesStatementLocal(t *testing.T) {
	db := openInsertStreamDB(t, false)
	seedInsertStreamSource(t, db, 3000)
	mustExecStream(t, db, "CREATE TABLE side (id INTEGER PRIMARY KEY, w INTEGER)")
	mustExecStream(t, db, "INSERT INTO side SELECT id, id * 3 FROM src WHERE id % 5 = 0")
	for _, query := range []string{
		"SELECT id, grp, v FROM src WHERE id % 3 = 1",
		"SELECT id * 2, grp + 1, upper(v) FROM src ORDER BY id DESC LIMIT 700 OFFSET 11",
		"SELECT grp, count(*), max(v) FROM src GROUP BY grp",
		"SELECT src.id, side.w, src.v FROM src JOIN side ON src.id = side.id",
		"SELECT src.id, side.w, src.v FROM src LEFT JOIN side ON src.id = side.id",
	} {
		var got [2][3]int64
		for i, streaming := range []bool{true, false} {
			insertSelectStreaming = streaming
			mustExecStream(t, db, "DROP TABLE IF EXISTS out")
			mustExecStream(t, db, "CREATE TABLE out (id INTEGER PRIMARY KEY, grp INTEGER, v TEXT)")
			mustExecStream(t, db, "INSERT INTO out "+query)
			if err := db.QueryRow("SELECT count(*), coalesce(sum(id), 0), coalesce(sum(grp), 0) FROM out").Scan(
				&got[i][0], &got[i][1], &got[i][2]); err != nil {
				t.Fatal(err)
			}
		}
		insertSelectStreaming = true
		if got[0] != got[1] || got[0][0] == 0 {
			t.Fatalf("%s: streamed %v, statement-local %v", query, got[0], got[1])
		}
	}
}

// TestInsertSelectStreamShapes covers ordered, grouped, joined and
// self-referencing sources; the last keeps its statement snapshot.
func TestInsertSelectStreamShapes(t *testing.T) {
	db := openInsertStreamDB(t, true)
	seedInsertStreamSource(t, db, 3000)
	mustExecStream(t, db, "CREATE TABLE grp (id INTEGER PRIMARY KEY, n INTEGER)")
	if n := mustExecStream(t, db, "INSERT INTO grp SELECT grp, count(*) FROM src GROUP BY grp"); n != 7 {
		t.Fatalf("grouped affected %d, want 7", n)
	}
	if c, s := insertStreamSummary(t, db, "grp"); c != 7 || s != 21 {
		t.Fatalf("grouped = (%d, %d)", c, s)
	}
	if n := mustExecStream(t, db, "INSERT INTO dst SELECT id, grp, v FROM src ORDER BY id DESC LIMIT 10"); n != 10 {
		t.Fatalf("ordered affected %d, want 10", n)
	}
	if c, s := insertStreamSummary(t, db, "dst"); c != 10 || s != 29945 {
		t.Fatalf("ordered = (%d, %d)", c, s)
	}
	mustExecStream(t, db, "DELETE FROM dst")
	n := mustExecStream(t, db, "INSERT INTO dst SELECT src.id, grp.n, src.v FROM src JOIN grp ON src.grp = grp.id")
	if n != 3000 {
		t.Fatalf("join affected %d, want 3000", n)
	}
	if n := mustExecStream(t, db, "INSERT INTO dst SELECT id + 3000, grp, v FROM dst"); n != 3000 {
		t.Fatalf("self insert affected %d, want 3000", n)
	}
	if c, _ := insertStreamSummary(t, db, "dst"); c != 6000 {
		t.Fatalf("self insert left %d rows, want 6000", c)
	}
}

// TestInsertSelectStreamAllocations bounds the per-row cost of a streamed
// copy: no allocation per row and no heap growth proportional to rows.
func TestInsertSelectStreamAllocations(t *testing.T) {
	const rows = 50_000
	db := openInsertStreamDB(t, true)
	seedInsertStreamSource(t, db, rows)
	stmt, err := db.Prepare("INSERT INTO dst SELECT id, grp, v FROM src")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	if _, err := stmt.Exec(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if !raceDetectorEnabled() {
		if perRow := float64(after.Mallocs-before.Mallocs) / rows; perRow > 0.05 {
			t.Fatalf("allocations per row = %.3f, want ~0", perRow)
		}
		if grown := after.TotalAlloc - before.TotalAlloc; grown > 32<<20 {
			t.Fatalf("allocated %d bytes for %d rows", grown, rows)
		}
	}
}

// pinStatementLocalInsertSelect disables streaming for a test that checks
// the statement-local path's exact budget accounting.
func pinStatementLocalInsertSelect(t testing.TB) {
	t.Helper()
	insertSelectStreaming = false
	t.Cleanup(func() { insertSelectStreaming = true })
}
