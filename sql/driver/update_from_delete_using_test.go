package driver_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func TestUpdateFromAndDeleteUsing(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	for _, stmt := range []string{
		`CREATE TABLE docs (id TEXT PRIMARY KEY, n INT, tag TEXT)`,
		`CREATE TABLE changes (id TEXT PRIMARY KEY, n INT, del BOOL)`,
		`INSERT INTO docs (id, n, tag) VALUES ('a', 1, 'keep'), ('b', 2, 'keep'), ('c', 3, 'keep')`,
		`INSERT INTO changes (id, n, del) VALUES ('a', 100, false), ('c', 300, true)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("setup %q: %v", stmt, err)
		}
	}

	// 1. UPDATE ... FROM with alias and RETURNING
	rows, err := db.Query(`UPDATE docs SET n = ch.n FROM changes AS ch WHERE docs.id = ch.id RETURNING id, n`)
	if err != nil {
		t.Fatalf("UPDATE FROM: %v", err)
	}
	updated := make(map[string]int)
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			t.Fatalf("scan update: %v", err)
		}
		updated[id] = n
	}
	rows.Close()
	if len(updated) != 2 || updated["a"] != 100 || updated["c"] != 300 {
		t.Fatalf("UPDATE FROM returned %v, want {a:100 c:300}", updated)
	}

	// 2. DELETE ... USING with RETURNING
	rows, err = db.Query(`DELETE FROM docs USING changes WHERE docs.id = changes.id AND changes.del = true RETURNING id`)
	if err != nil {
		t.Fatalf("DELETE USING: %v", err)
	}
	var deleted []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan delete: %v", err)
		}
		deleted = append(deleted, id)
	}
	rows.Close()
	if len(deleted) != 1 || deleted[0] != "c" {
		t.Fatalf("DELETE USING returned %v, want [c]", deleted)
	}

	// Verify final table state
	rows, err = db.Query(`SELECT id, n FROM docs ORDER BY id`)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	defer rows.Close()
	var ids []string
	var ns []int
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		ids = append(ids, id)
		ns = append(ns, n)
	}
	if len(ids) != 2 || ids[0] != "a" || ns[0] != 100 || ids[1] != "b" || ns[1] != 2 {
		t.Fatalf("final state (%v, %v), want ([a b], [100 2])", ids, ns)
	}
}

func TestKeylessJoinReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keyless.vdb")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	const update = `UPDATE items AS t SET n = t.n+v.delta FROM (VALUES (7,2),(7,2)) AS v(code,delta) WHERE t.code=v.code`
	const del = `DELETE FROM items USING changes WHERE items.code=changes.code`
	for _, q := range []string{
		`CREATE TABLE items (code INT,n INT)`,
		`CREATE TABLE changes (code INT)`,
		`INSERT INTO items VALUES (7,1),(7,1),(8,9)`,
		`INSERT INTO changes (code) VALUES (8),(8)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	checkCount := func(r sql.Result, err error, want int64) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if got, err := r.RowsAffected(); err != nil || got != want {
			t.Fatalf("count %d, want %d: %v", got, want, err)
		}
	}
	r, err := db.Exec(update)
	checkCount(r, err, 2)
	for _, commit := range []bool{false, true} {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		r, err = tx.Exec(update)
		checkCount(r, err, 2)
		r, err = tx.Exec(del)
		checkCount(r, err, 1)
		if commit {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	var total, sum int
	if err := db.QueryRow("SELECT COUNT(*), SUM(n) FROM items").Scan(&total, &sum); err != nil || total != 2 || sum != 10 {
		t.Fatalf("after reopen count %d sum %d: %v", total, sum, err)
	}
	r, err = db.Exec(`DELETE FROM items USING (VALUES (7),(7)) AS v(code) WHERE items.code=v.code`)
	checkCount(r, err, 2)
	if err := db.QueryRow("SELECT COUNT(*) FROM items").Scan(&total); err != nil || total != 0 {
		t.Fatalf("after delete count %d: %v", total, err)
	}
}
