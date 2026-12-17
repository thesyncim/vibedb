package driver

import (
	"errors"
	"testing"
)

func TestForeignKeyUniqueOverlayConflict(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE p (id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
		"CREATE TABLE c (id INTEGER PRIMARY KEY, code INTEGER REFERENCES p(code) ON UPDATE CASCADE)",
		"INSERT INTO p (id,code) VALUES (1,10),(2,20),(3,30)",
		"INSERT INTO c (id,code) VALUES (1,10),(2,20)",
	} {
		mustExecFK(t, db, q)
	}
	for i := 0; i < 8; i++ {
		if _, err := db.Exec("UPDATE p SET code=30 WHERE id=1"); !errors.Is(err, ErrUniqueConstraint) {
			t.Fatalf("expected collision with untouched row, got %v", err)
		}
		if _, err := db.Exec("UPDATE p SET code=40 WHERE id<3"); !errors.Is(err, ErrUniqueConstraint) {
			t.Fatalf("expected collision within edits, got %v", err)
		}
		mustExecFK(t, db, "UPDATE p SET code=40 WHERE id=1")
		var code int
		if err := db.QueryRow("SELECT code FROM c WHERE id=1").Scan(&code); err != nil || code != 40 {
			t.Fatalf("child after retry: %d %v", code, err)
		}
		mustExecFK(t, db, "UPDATE p SET code=10 WHERE id=1")
	}
}
