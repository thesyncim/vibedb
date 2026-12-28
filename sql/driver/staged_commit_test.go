package driver

import (
	"bufio"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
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
	// One statement cannot permute the values: rows are checked one by one,
	// as in PostgreSQL. Two can, and only their final image commits.
	if _, err := tx.Exec("UPDATE u SET code = -1 - code"); err != nil {
		t.Fatalf("free every value: %v", err)
	}
	if _, err := tx.Exec("UPDATE u SET code = ? + code", int64(rows)); err != nil {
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
	pinHeapStagedCommit(t)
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
			storage := database.tables.get("a").meta.Storage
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
	// Every new value is free: one that another row still holds is refused.
	if _, err := db.Exec("UPDATE u SET code = 1999 - code"); err != nil {
		t.Fatalf("unique update: %v", err)
	}
	for query, want := range map[string]int{
		"SELECT count(*) FROM src WHERE v = 'changed'":  1000,
		"SELECT count(*) FROM dst":                      100,
		"SELECT count(*) FROM u WHERE id + code = 1999": 1000,
	} {
		if got := stagedCount(t, db, query); got != want {
			t.Fatalf("%s = %d, want %d", query, got, want)
		}
	}
	// A failing oversized statement still changes nothing.
	if _, err := db.Exec("UPDATE u SET code = 5"); err == nil {
		t.Fatal("unique violation across the whole table accepted")
	}
	if got := stagedCount(t, db, "SELECT count(*) FROM u WHERE id + code = 1999"); got != 1000 {
		t.Fatalf("failed statement changed %d rows", 1000-got)
	}
}

// copyDatabaseFiles copies every file of the catalog at path into dir while the
// database is live, as a crash with every write reaching the operating system
// would leave them. It returns the copy's catalog path.
func copyDatabaseFiles(t *testing.T, path, dir string) string {
	t.Helper()
	base := filepath.Base(path)
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	var copyPath func(src, dst string)
	copyPath = func(src, dst string) {
		info, err := os.Stat(src)
		if err != nil {
			t.Fatal(err)
		}
		if info.IsDir() {
			if err := os.MkdirAll(dst, 0o700); err != nil {
				t.Fatal(err)
			}
			children, err := os.ReadDir(src)
			if err != nil {
				t.Fatal(err)
			}
			for _, child := range children {
				copyPath(filepath.Join(src, child.Name()), filepath.Join(dst, child.Name()))
			}
			return
		}
		in, err := os.Open(src)
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		out, err := os.Create(dst)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			t.Fatal(err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, base) || strings.HasSuffix(name, ".lock") {
			continue
		}
		copyPath(filepath.Join(filepath.Dir(path), name), filepath.Join(dir, name))
	}
	return filepath.Join(dir, base)
}

// TestStagedCommitCrashImagesRollForward captures the live file set after
// every applied chunk, including the first write to a table created after
// BEGIN, and opens each image as a crash would leave it.
func TestStagedCommitCrashImagesRollForward(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, code INTEGER NOT NULL)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if _, err := tx.Exec("INSERT INTO u VALUES (?, ?)", int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE fresh (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}

	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stagedInsertRows(t, tx, "a", 0, 400)
	stagedInsertRows(t, tx, "fresh", 0, 400)
	if _, err := tx.Exec("UPDATE u SET code = 299 - code"); err != nil {
		t.Fatal(err)
	}
	// A unique index created after BEGIN still constrains the apply.
	if _, err := db.Exec("CREATE UNIQUE INDEX u_code ON u (code)"); err != nil {
		t.Fatal(err)
	}

	var images []string
	stagedChunkAppliedHook = func() error {
		images = append(images, copyDatabaseFiles(t, path, t.TempDir()))
		return nil
	}
	err = tx.Commit()
	stagedChunkAppliedHook = nil
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(images) < 3 {
		t.Fatalf("captured %d crash images, want several chunks", len(images))
	}
	for i, image := range images {
		crashed := openStagedTestDB(t, image)
		for query, want := range map[string]int{
			"SELECT count(*) FROM a":                       400,
			"SELECT count(*) FROM fresh":                   400,
			"SELECT count(*) FROM u WHERE id + code = 299": 300,
		} {
			if got := stagedCount(t, crashed, query); got != want {
				t.Fatalf("image %d: %s = %d, want %d", i, query, got, want)
			}
		}
		if _, err := crashed.Exec("INSERT INTO u VALUES (1000, 0)"); err == nil {
			t.Fatalf("image %d: unique index lost after roll forward", i)
		}
		if err := crashed.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(image + stagedCommitSuffix); !os.IsNotExist(err) {
			t.Fatalf("image %d: staging file survived recovery: %v", i, err)
		}
	}
}

// TestStagedCommitFullTextIndexAfterRollForward checks that a derived index
// built at open reflects a rolled-forward transaction.
func TestStagedCommitFullTextIndexAfterRollForward(t *testing.T) {
	pinHeapStagedCommit(t)
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL, fts TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)",
		"CREATE INDEX docs_fts ON docs USING gin (fts)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		body := "plain text"
		if i%5 == 0 {
			body = "staged needle"
		}
		if _, err := tx.Exec("INSERT INTO docs (id, body) VALUES (?, ?)", int64(i), body); err != nil {
			t.Fatal(err)
		}
	}
	var image string
	chunks := 0
	stagedChunkAppliedHook = func() error {
		if chunks++; chunks == 2 {
			image = copyDatabaseFiles(t, path, t.TempDir())
		}
		return nil
	}
	err = tx.Commit()
	stagedChunkAppliedHook = nil
	if err != nil {
		t.Fatal(err)
	}
	const search = "SELECT count(*) FROM docs WHERE fts @@ to_tsquery('english', 'needle')"
	if got := stagedCount(t, db, search); got != 100 {
		t.Fatalf("live search = %d, want 100", got)
	}
	crashed := openStagedTestDB(t, image)
	defer crashed.Close()
	if got := stagedCount(t, crashed, search); got != 100 {
		t.Fatalf("search after roll forward = %d, want 100", got)
	}
}

// TestStagedAutocommitCascadesAndTriggers runs oversized autocommit
// statements whose cascades and triggers write other tables.
func TestStagedAutocommitCascadesAndTriggers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE p (id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
		"CREATE TABLE child (id INTEGER PRIMARY KEY, code INTEGER REFERENCES p(code) ON UPDATE CASCADE ON DELETE CASCADE, amount INTEGER)",
		"CREATE TABLE removed (id INTEGER PRIMARY KEY, amount INTEGER)",
		"CREATE FUNCTION log_remove() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO removed(id,amount) VALUES (OLD.id,OLD.amount); RETURN NULL; END; $$",
		"CREATE TRIGGER log_remove AFTER DELETE ON child FOR EACH ROW EXECUTE FUNCTION log_remove()",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		if _, err := tx.Exec("INSERT INTO p VALUES (?, ?)", int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO child VALUES (?, ?, 1)", int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM p WHERE id >= 50"); err != nil {
		t.Fatalf("oversized cascading DELETE: %v", err)
	}
	for query, want := range map[string]int{
		"SELECT count(*) FROM p":       50,
		"SELECT count(*) FROM child":   50,
		"SELECT count(*) FROM removed": 150,
	} {
		if got := stagedCount(t, db, query); got != want {
			t.Fatalf("%s = %d, want %d", query, got, want)
		}
	}
}

// TestStagedAutocommitStatementForms covers oversized statement shapes beyond
// plain INSERT, UPDATE and DELETE.
func TestStagedAutocommitStatementForms(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db := openStagedTestDB(t, path)
	defer db.Close()
	for _, ddl := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
		"CREATE TABLE s (id INTEGER PRIMARY KEY, v INTEGER)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if _, err := tx.Exec("INSERT INTO s VALUES (?, ?)", int64(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	forms := []struct {
		name, sql string
		returned  int // rows RETURNING yields; -1 for Exec
	}{
		{"insert select on conflict", "INSERT INTO t SELECT id, v FROM s ON CONFLICT (id) DO UPDATE SET v = excluded.v", -1},
		{"update range", "UPDATE t SET v = v + 1 WHERE id < 200", -1},
		{"update returning", "UPDATE t SET v = v + 1 RETURNING id", 300},
		{"delete returning", "DELETE FROM t WHERE id >= 200 RETURNING id", 100},
		{"update from small", "UPDATE t SET v = s.v + 1 FROM s WHERE t.id = s.id AND s.id < 10", -1},
	}
	for _, form := range forms {
		if form.returned < 0 {
			if _, err := db.Exec(form.sql); err != nil {
				t.Fatalf("%s: %v", form.name, err)
			}
			continue
		}
		rows, err := db.Query(form.sql)
		if err != nil {
			t.Fatalf("%s: %v", form.name, err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatalf("%s: %v", form.name, err)
		}
		if n != form.returned {
			t.Fatalf("%s returned %d rows, want %d", form.name, n, form.returned)
		}
	}
	var count, sum int64
	if err := db.QueryRow("SELECT count(*), sum(v) FROM t").Scan(&count, &sum); err != nil {
		t.Fatal(err)
	}
	// 200 rows survive; ids < 200 got +1 (range) and +1 (RETURNING); ids < 10
	// were then reset to s.v + 1.
	want := int64(0)
	for i := int64(0); i < 200; i++ {
		if i < 10 {
			want += i + 1
		} else {
			want += i + 2
		}
	}
	if count != 200 || sum != want {
		t.Fatalf("t has %d rows summing to %d, want 200 and %d", count, sum, want)
	}
}

// TestStagedCommitIneligibleTargetsFailCleanly pins the targets that keep
// their single-step bounds: an oversized transaction against them fails at
// COMMIT and publishes nothing anywhere, even rows bound for eligible tables.
func TestStagedCommitIneligibleTargetsFailCleanly(t *testing.T) {
	for _, tc := range []struct{ name, ddl string }{
		{"columnar", "CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER) USING columnar"},
		{"pending ddl", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openStagedTestDB(t, filepath.Join(t.TempDir(), "catalog.vdb"))
			defer db.Close()
			db.SetMaxOpenConns(1)
			if _, err := db.Exec("CREATE TABLE r (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
				t.Fatal(err)
			}
			if tc.ddl != "" {
				if _, err := db.Exec(tc.ddl); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if tc.ddl == "" {
				if _, err := tx.Exec("CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
					t.Fatal(err)
				}
			}
			const n = 2000
			var failed error
			for i := 0; i < n && failed == nil; i++ {
				if _, err := tx.Exec("INSERT INTO r VALUES (?, ?)", int64(i), int64(i)); err != nil {
					failed = err
					break
				}
				if _, err := tx.Exec("INSERT INTO c VALUES (?, ?)", int64(i), int64(i)); err != nil {
					failed = err
				}
			}
			if failed == nil {
				failed = tx.Commit()
			} else {
				_ = tx.Rollback()
			}
			if failed == nil {
				t.Fatal("oversized transaction against an ineligible target committed")
			}
			if !errors.Is(failed, durable.ErrBatchTooLarge) && !errors.Is(failed, ErrTransactionTooLarge) {
				t.Fatalf("error = %v, want a batch or transaction size error", failed)
			}
			if n := stagedCount(t, db, "SELECT count(*) FROM r"); n != 0 {
				t.Fatalf("failed transaction published %d rows into r", n)
			}
			var exists int
			err = db.QueryRow("SELECT count(*) FROM c").Scan(&exists)
			if tc.ddl == "" && err == nil {
				t.Fatal("failed transaction published its CREATE TABLE")
			}
			if tc.ddl != "" && (err != nil || exists != 0) {
				t.Fatalf("columnar table: count=%d err=%v, want 0 rows", exists, err)
			}
		})
	}
}

func TestStagedColumnarStreamCrashAfterFirstChunk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Exec(ctx, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar"); err != nil {
		t.Fatal(err)
	}
	var tail JournalCursor
	if err := tail.Stage(ctx, s, filepath.Join(t.TempDir(), "seed")); err != nil {
		t.Fatal(err)
	}
	defer tail.Close()
	var q strings.Builder
	q.WriteString("INSERT INTO items (id,kind) VALUES ")
	// One row more than an atomic batch holds makes the insert staged.
	const rows = defaultSQLMaxBatchDocuments + 1
	for i := range rows {
		if i != 0 {
			q.WriteByte(',')
		}
		fmt.Fprintf(&q, "(%d,'row-%d')", i, i)
	}
	var image string
	interrupt := errors.New("stop after first chunk")
	stagedChunkAppliedHook = func() error {
		image = copyDatabaseFiles(t, path, t.TempDir())
		return interrupt
	}
	defer func() { stagedChunkAppliedHook = nil }()
	_, err = s.Exec(ctx, q.String())
	stagedChunkAppliedHook = nil
	if !errors.Is(err, durable.ErrCommitOutcomeUnknown) || !errors.Is(err, interrupt) {
		t.Fatalf("interrupted insert: %v", err)
	}
	if _, _, _, err := tail.Read(ctx); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("partial cut exposed: %v", err)
	}
	recovered := openStagedTestDB(t, image)
	defer recovered.Close()
	if got := stagedCount(t, recovered, "SELECT count(*) FROM items"); got != rows {
		t.Fatalf("recovered %d rows", got)
	}
	if got := stagedCount(t, recovered, fmt.Sprintf("SELECT count(*) FROM items WHERE id = %d AND kind = 'row-%[1]d'", rows-1)); got != 1 {
		t.Fatal("missing last row")
	}
	if _, err := os.Stat(image + stagedCommitSuffix); !os.IsNotExist(err) {
		t.Fatalf("stage retained: %v", err)
	}
}

// pinHeapStagedCommit keeps write sets past one durable batch on the heap,
// so a test exercises the staging-file commit and its chunk hooks.
func pinHeapStagedCommit(t testing.TB) {
	t.Helper()
	txSpillPastBatch = false
	t.Cleanup(func() { txSpillPastBatch = true })
}
