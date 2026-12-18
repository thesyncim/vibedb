package driver

import (
	"bufio"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

func openStagedTestDB(t *testing.T, path string) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(2)
	return db
}

func stagedCount(t *testing.T, db *stdsql.DB, query string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

func stagedInsertRows(t *testing.T, tx *stdsql.Tx, table string, from, to int) {
	t.Helper()
	stmt, err := tx.Prepare(fmt.Sprintf("INSERT INTO %s VALUES (?, ?)", table))
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for i := from; i < to; i++ {
		if _, err := stmt.Exec(int64(i), fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("insert %s row %d: %v", table, i, err)
		}
	}
}

func TestStagedCommitLargeMultiTableTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	const tables, rows = 20, 3000
	for i := 0; i < tables; i++ {
		if _, err := db.Exec(fmt.Sprintf("CREATE TABLE t%d (id INTEGER PRIMARY KEY, v TEXT)", i)); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < tables; i++ {
		stagedInsertRows(t, tx, fmt.Sprintf("t%d", i), 0, rows)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for i := 0; i < tables; i++ {
		if got := stagedCount(t, db, fmt.Sprintf("SELECT count(*) FROM t%d", i)); got != rows {
			t.Fatalf("t%d rows = %d, want %d", i, got, rows)
		}
	}
	if _, err := os.Stat(path + stagedCommitSuffix); !os.IsNotExist(err) {
		t.Fatalf("staging file remains after commit: %v", err)
	}

	// Rewrite and delete more than one batch in one transaction.
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE t0 SET v = 'rewritten'"); err != nil {
		t.Fatalf("update: %v", err)
	}
	if _, err := tx.Exec("DELETE FROM t1 WHERE id >= 1000"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit rewrite: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openStagedTestDB(t, path)
	defer db.Close()
	if got := stagedCount(t, db, "SELECT count(*) FROM t0 WHERE v = 'rewritten'"); got != rows {
		t.Fatalf("rewritten rows = %d, want %d", got, rows)
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM t1"); got != 1000 {
		t.Fatalf("t1 rows after delete = %d, want 1000", got)
	}
}

func TestStagedCommitRollbackLeavesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 0, 5000)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM t"); got != 0 {
		t.Fatalf("rows after rollback = %d", got)
	}
}

// TestStagedCommitUniqueSwapAcrossChunks permutes a unique column across
// many more rows than one batch holds. Applied naively in chunks, the
// intermediate states would collide.
func TestStagedCommitUniqueSwapAcrossChunks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE u (id INTEGER PRIMARY KEY, code INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE UNIQUE INDEX u_code ON u (code)"); err != nil {
		t.Fatal(err)
	}
	const rows = 2000
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < rows; i++ {
		if _, err := tx.Exec("INSERT INTO u VALUES (?, ?)", int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("seed: %v", err)
	}
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE u SET code = ? - code", int64(rows-1)); err != nil {
		t.Fatalf("permute: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit permutation: %v", err)
	}
	if got := stagedCount(t, db, fmt.Sprintf("SELECT count(*) FROM u WHERE id + code = %d", rows-1)); got != rows {
		t.Fatalf("permuted rows = %d, want %d", got, rows)
	}
	// The unique index still rejects a real duplicate.
	if _, err := db.Exec("INSERT INTO u VALUES (?, ?)", int64(rows), int64(0)); err == nil {
		t.Fatal("duplicate unique value accepted")
	}
}

// TestStagedCommitRollsForwardAfterInterruptedApply stops apply partway, as
// a crash would, and verifies that the database refuses service and that a
// reopen finishes the whole transaction.
func TestStagedCommitRollsForwardAfterInterruptedApply(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	if _, err := db.Exec("CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "a", 0, 2000)
	stagedInsertRows(t, tx, "b", 0, 2000)

	interrupt := errors.New("injected crash")
	chunks := 0
	stagedChunkAppliedHook = func() error {
		chunks++
		if chunks == 3 {
			return interrupt
		}
		return nil
	}
	err = tx.Commit()
	stagedChunkAppliedHook = nil
	if !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, interrupt) {
		t.Fatalf("commit error = %v, want unknown outcome", err)
	}
	if _, err := db.Exec("SELECT count(*) FROM a"); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("statement after interrupted apply = %v, want unknown outcome", err)
	}
	if _, err := os.Stat(path + stagedCommitSuffix); err != nil {
		t.Fatalf("staging file must survive an interrupted apply: %v", err)
	}
	_ = db.Close()

	db = openStagedTestDB(t, path)
	defer db.Close()
	for _, table := range []string{"a", "b"} {
		if got := stagedCount(t, db, "SELECT count(*) FROM "+table); got != 2000 {
			t.Fatalf("%s rows after roll forward = %d, want 2000", table, got)
		}
	}
	if _, err := os.Stat(path + stagedCommitSuffix); !os.IsNotExist(err) {
		t.Fatalf("staging file remains after roll forward: %v", err)
	}
}

// TestStagedCommitDiscardsUndecidedFile reopens over a staging file whose
// commit record never became durable: a torn tail, or no tail at all.
func TestStagedCommitDiscardsUndecidedFile(t *testing.T) {
	for _, tail := range []string{"none", "torn"} {
		t.Run(tail, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "catalog.vdb")
			db := openStagedTestDB(t, path)
			if _, err := db.Exec("CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("INSERT INTO a VALUES (1, 'kept')"); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			database, err := openDatabase(path)
			if err != nil {
				t.Fatal(err)
			}
			storage := database.tables["a"].meta.Storage
			if err := database.close(); err != nil {
				t.Fatal(err)
			}
			file, err := os.Create(path + stagedCommitSuffix)
			if err != nil {
				t.Fatal(err)
			}
			w := stagedWriter{buffer: bufio.NewWriter(file)}
			w.header()
			w.table("a", storage)
			w.delete(0, []byte("1"))
			for i := 2; i < 100; i++ {
				w.put(0, []byte(fmt.Sprint(i)), []byte(`{"id":1,"v":"lost"}`))
			}
			if tail == "torn" {
				w.commit()
			}
			if err := w.buffer.Flush(); err != nil {
				t.Fatal(err)
			}
			if tail == "torn" {
				info, _ := file.Stat()
				if err := file.Truncate(info.Size() - 3); err != nil {
					t.Fatal(err)
				}
			}
			_ = file.Close()

			db = openStagedTestDB(t, path)
			defer db.Close()
			if got := stagedCount(t, db, "SELECT count(*) FROM a"); got != 1 {
				t.Fatalf("rows = %d, want the single pre-existing row", got)
			}
			if _, err := os.Stat(path + stagedCommitSuffix); !os.IsNotExist(err) {
				t.Fatalf("undecided staging file was not removed: %v", err)
			}
		})
	}
}

// TestStagedCommitWithOpenReader commits a large transaction while another
// connection holds a cursor over the table's previous cut.
func TestStagedCommitWithOpenReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 0, 1000)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	reader, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cursor, err := reader.QueryContext(ctx, "SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.Next() {
		t.Fatal("reader saw no rows")
	}

	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "t", 1000, 30000)
	if _, err := tx.Exec("UPDATE t SET v = 'new' WHERE id < 1000"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit beside open reader: %v", err)
	}
	seen := 1
	for cursor.Next() {
		seen++
	}
	if err := cursor.Close(); err != nil {
		t.Fatal(err)
	}
	if seen != 1000 {
		t.Fatalf("open reader saw %d rows, want its original 1000", seen)
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM t"); got != 30000 {
		t.Fatalf("rows = %d, want 30000", got)
	}
}

// BenchmarkStagedCommit measures a transaction of 10,000 rows, beyond one
// durable batch, from first INSERT to durable COMMIT.
func BenchmarkStagedCommit(b *testing.B) {
	const rows = 10000
	db, err := stdsql.Open("vibedb", filepath.Join(b.TempDir(), "catalog.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		stmt, err := tx.Prepare("INSERT INTO t VALUES (?, ?)")
		if err != nil {
			b.Fatal(err)
		}
		base := n * rows
		for i := 0; i < rows; i++ {
			if _, err := stmt.Exec(int64(base+i), "value"); err != nil {
				b.Fatal(err)
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "rows/s")
}

// TestStagedAutocommitStatements runs autocommit statements that each change
// more rows than one durable batch holds.
func TestStagedAutocommitStatements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE src (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE dst (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, code INTEGER NOT NULL)",
		"CREATE UNIQUE INDEX u_code ON u (code)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	values := make([]byte, 0, 64<<10)
	values = append(values, "INSERT INTO src VALUES "...)
	for i := 0; i < 1000; i++ {
		if i > 0 {
			values = append(values, ',')
		}
		values = fmt.Appendf(values, "(%d,'v%d')", i, i)
	}
	if res, err := db.Exec(string(values)); err != nil {
		t.Fatalf("multi-row INSERT: %v", err)
	} else if n, _ := res.RowsAffected(); n != 1000 {
		t.Fatalf("INSERT affected %d rows, want 1000", n)
	}
	if _, err := db.Exec("INSERT INTO dst SELECT id, v FROM src"); err != nil {
		t.Fatalf("INSERT SELECT: %v", err)
	}
	if res, err := db.Exec("UPDATE src SET v = 'changed'"); err != nil {
		t.Fatalf("UPDATE: %v", err)
	} else if n, _ := res.RowsAffected(); n != 1000 {
		t.Fatalf("UPDATE affected %d rows, want 1000", n)
	}
	if _, err := db.Exec("DELETE FROM dst WHERE id >= 100"); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if _, err := db.Exec("INSERT INTO u SELECT id, id FROM src"); err != nil {
		t.Fatalf("seed unique table: %v", err)
	}
	if _, err := db.Exec("UPDATE u SET code = 999 - code"); err != nil {
		t.Fatalf("unique permutation: %v", err)
	}
	for query, want := range map[string]int{
		"SELECT count(*) FROM src WHERE v = 'changed'": 1000,
		"SELECT count(*) FROM dst":                     100,
		"SELECT count(*) FROM u WHERE id + code = 999": 1000,
	} {
		if got := stagedCount(t, db, query); got != want {
			t.Fatalf("%s = %d, want %d", query, got, want)
		}
	}
	// A failing oversized statement still changes nothing.
	if _, err := db.Exec("UPDATE u SET code = 5"); err == nil {
		t.Fatal("unique violation across the whole table accepted")
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM u WHERE id + code = 999"); got != 1000 {
		t.Fatalf("failed statement changed %d rows", 1000-got)
	}
}
