package driver

import (
	stdsql "database/sql"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// TestNotNullRejectedOnEveryWritePath covers fixed-schema tables, whose rows
// reach the store as binary tuples instead of JSON.
func TestNotNullRejectedOnEveryWritePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	mustExec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	reject := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); !store.IsNotNullViolation(err) {
			t.Fatalf("%s %v = %v, want a NOT NULL violation", query, args, err)
		}
	}
	rows := func(want int) {
		t.Helper()
		var got int
		if err := db.QueryRow(`SELECT COUNT(*) FROM d`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("rows = %d, want %d", got, want)
		}
	}

	mustExec(`CREATE TABLE d (id INT PRIMARY KEY, name TEXT NOT NULL, age INT, hits INT NOT NULL)`)
	mustExec(`INSERT INTO d (id, name, hits) VALUES (1, 'a', 0)`)
	writes := func() {
		t.Helper()
		reject(`INSERT INTO d (id, hits) VALUES (2, 0)`)
		reject(`INSERT INTO d (id, hits) VALUES (?, ?)`, 2, 0)
		reject(`INSERT INTO d (id, name) VALUES (2, 'b')`)
		reject(`INSERT INTO d (id, name, hits) VALUES (2, NULL, 0)`)
		reject(`INSERT INTO d (id, name, hits) VALUES (?, ?, ?)`, 2, nil, 0)
		reject(`INSERT INTO d (id, name, hits) VALUES (2, 'b', 0), (3, NULL, 0)`)
		reject(`INSERT INTO d VALUES (?)`, `{"id":2,"hits":0}`)
		reject(`INSERT INTO d (id, name, hits) SELECT id + 10, NULL, 0 FROM d`)
		reject(`INSERT INTO d (id, name, hits) VALUES (1, 'a', 0) ON CONFLICT (id) DO UPDATE SET name = NULL`)
		reject(`UPDATE d SET name = NULL WHERE id = 1`)
	}
	writes()
	rows(1)

	// A transaction stages rows before they reach the store.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(`INSERT INTO d (id, hits) VALUES (2, 0)`)
	if err == nil {
		err = tx.Commit()
	} else {
		_ = tx.Rollback()
	}
	if !store.IsNotNullViolation(err) {
		t.Fatalf("transactional INSERT = %v, want a NOT NULL violation", err)
	}
	rows(1)

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = stdsql.Open("vibedb", path); err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	writes()
	rows(1)

	mustExec(`ALTER TABLE d ALTER COLUMN name DROP NOT NULL`)
	mustExec(`INSERT INTO d (id, hits) VALUES (4, 0)`)
	reject(`ALTER TABLE d ALTER COLUMN name SET NOT NULL`)
	mustExec(`DELETE FROM d WHERE id = 4`)
	mustExec(`ALTER TABLE d ALTER COLUMN name SET NOT NULL`)
	reject(`INSERT INTO d (id, hits) VALUES (4, 0)`)
	rows(1)
}
