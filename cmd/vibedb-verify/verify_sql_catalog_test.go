package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

// sqlCatalogFixture writes a closed SQL catalog with one two-row table and
// returns the catalog path and the table's store file.
func sqlCatalogFixture(t *testing.T) (catalog, store string) {
	t.Helper()
	catalog = filepath.Join(t.TempDir(), "app.vdb")
	db, err := vibedb.Open(catalog)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)",
		"INSERT INTO notes (id, body) VALUES ('a', 'x'), ('b', 'y')",
	} {
		if _, err := db.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	matches, err := filepath.Glob(filepath.Join(catalog+".tables", "*.vjc"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("table stores = %v, %v", matches, err)
	}
	return catalog, matches[0]
}

// TestVerifySQLCatalogChecksEveryTable: the catalog file and its .tables
// directory both verify the table the catalog names; nothing is "unknown".
func TestVerifySQLCatalogChecksEveryTable(t *testing.T) {
	catalog, _ := sqlCatalogFixture(t)
	for _, path := range []string{catalog, catalog + ".tables"} {
		code, stdout, stderr := captureRun(t, "vibedb-verify", "verify", path)
		if code != 0 || !strings.Contains(stdout, `member table="notes"`) || !strings.Contains(stdout, "documents=2") ||
			!strings.Contains(stdout, "members=1 unknown=0 findings=0") || !strings.Contains(stdout, "result ok") {
			t.Fatalf("verify %s = %d\nstdout:\n%s\nstderr:\n%s", path, code, stdout, stderr)
		}
	}
}

// TestVerifyRefusesDirectoryWithNoTableStores: a directory holding nothing
// verifiable must not report ok.
func TestVerifyRefusesDirectoryWithNoTableStores(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := captureRun(t, "vibedb-verify", "verify", dir)
	if code == 0 || strings.Contains(stdout, "result ok") || !strings.Contains(stderr, "no table stores found") {
		t.Fatalf("verify empty dir = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

// TestVerifyReportsStoreBehindItsJournal damages the newest root of a table
// store so recovery falls back to an older one. SQL open then refuses the
// table ("recovery journal is ahead of the store root"); verify must report
// the same inconsistency for the file, the tables directory and the catalog.
func TestVerifyReportsStoreBehindItsJournal(t *testing.T) {
	catalog, store := sqlCatalogFixture(t)
	f, err := os.OpenFile(store, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xde, 0xad, 0xbe, 0xef}, 4096); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err := vibedb.Open(catalog); err == nil {
		_, qerr := db.Exec(context.Background(), "SELECT count(*) FROM notes")
		_ = db.Close()
		if qerr == nil {
			t.Fatal("the damaged table still opens; the fixture no longer exercises a store behind its journal")
		}
	}
	for _, path := range []string{store, catalog + ".tables", catalog} {
		code, stdout, stderr := captureRun(t, "vibedb-verify", "verify", path)
		if code == 0 || !strings.Contains(stdout, "journal_ahead") || strings.Contains(stdout, "result ok") {
			t.Fatalf("verify %s = %d\nstdout:\n%s\nstderr:\n%s", path, code, stdout, stderr)
		}
	}
}
