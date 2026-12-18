package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedurePortal(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "p.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{"CREATE TABLE notes(id INTEGER PRIMARY KEY)", "INSERT INTO notes(id) VALUES(1),(2),(3)", `CREATE PROCEDURE list_notes(INOUT c REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN c FOR SELECT id FROM notes ORDER BY id; END; $$`} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var name string
			if err := tx.QueryRow("CALL list_notes('example')").Scan(&name); err != nil || name != "example" {
				t.Fatal(name, err)
			}
			var id int
			if err := tx.QueryRow("FETCH NEXT FROM example").Scan(&id); err != nil || id != 1 {
				t.Fatal(id, err)
			}
			if _, err := tx.Exec("SAVEPOINT s"); err != nil {
				t.Fatal(err)
			}
			if err := tx.QueryRow("CALL list_notes(NULL)").Scan(&name); err != nil || name == "" {
				t.Fatal(name, err)
			}
			if err := tx.QueryRow(`FETCH LAST FROM "` + name + `"`).Scan(&id); err != nil || id != 3 {
				t.Fatal(id, err)
			}
			if _, err := tx.Exec("ROLLBACK TO s"); err != nil {
				t.Fatal(err)
			}
			if err := tx.QueryRow("FETCH NEXT FROM example").Scan(&id); err != nil || id != 2 {
				t.Fatal(id, err)
			}
			if err := tx.QueryRow(`FETCH LAST FROM "` + name + `"`).Scan(&id); err == nil {
				t.Fatal("portal survived rollback")
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow("FETCH NEXT FROM example").Scan(&id); err == nil {
				t.Fatal("portal survived transaction")
			}
			tx, err = db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := tx.QueryRow("CALL list_notes('example')").Scan(&name); err != nil {
				t.Fatal(err)
			}
			if err := tx.QueryRow("FETCH ABSOLUTE -1 IN example").Scan(&id); err != nil || id != 3 {
				t.Fatal(id, err)
			}
			rows, err := tx.Query("FETCH BACKWARD ALL FROM example")
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []int{2, 1} {
				if !rows.Next() {
					t.Fatal(rows.Err())
				}
				if err := rows.Scan(&id); err != nil || id != want {
					t.Fatal(id, err)
				}
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatal("unexpected row", rows.Err())
			}
			if _, err := tx.Exec("CLOSE example"); err != nil {
				t.Fatal(err)
			}
			if err := tx.QueryRow("CALL list_notes('example')").Scan(&name); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow("FETCH ALL FROM example").Scan(&id); err == nil {
				t.Fatal("portal survived commit")
			}
		})
	}
}
