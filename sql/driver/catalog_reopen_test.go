package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// TestDeclaredTablesReopen runs in every build, the standalone one without
// replication included: each stores declared types, defaults and constraints
// in the catalog, and must read them back.
func TestDeclaredTablesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.db")
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	for _, statement := range []string{
		`CREATE TABLE parent (id BIGINT PRIMARY KEY, name VARCHAR(10) NOT NULL UNIQUE)`,
		`CREATE TABLE child (
			id BIGSERIAL PRIMARY KEY,
			parent BIGINT NOT NULL REFERENCES parent(id) ON DELETE CASCADE,
			price NUMERIC(8,2) DEFAULT 1.5 CHECK (price > 0),
			twice NUMERIC GENERATED ALWAYS AS (price * 2) STORED,
			note TEXT DEFAULT 'none')`,
		`CREATE INDEX child_note ON child (note)`,
		`CREATE VIEW notes AS SELECT note FROM child`,
		`INSERT INTO parent VALUES (1, 'one')`,
		`INSERT INTO child (parent) VALUES (1)`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for pass := range 2 {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = open()
		if _, err := db.Exec(`INSERT INTO child (parent) VALUES (1)
			ON CONFLICT (id) DO UPDATE SET note = DEFAULT`); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	defer db.Close()
	var rows int
	var twice float64
	if err := db.QueryRow(`SELECT COUNT(*), SUM(twice) FROM child WHERE note = 'none'`).Scan(&rows, &twice); err != nil {
		t.Fatal(err)
	}
	if rows != 3 || twice != 9 {
		t.Fatalf("got %d rows with sum %v, want 3 and 9", rows, twice)
	}
}
