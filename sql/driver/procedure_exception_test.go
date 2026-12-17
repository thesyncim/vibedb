package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestProcedureException(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var e error
				db, e = sql.Open("vibedb", filepath.Join(t.TempDir(), "proc.vdb"))
				if e != nil {
					t.Fatal(e)
				}
			}
			defer db.Close()
			for _, q := range []string{
				"CREATE TABLE history (id INTEGER PRIMARY KEY)",
				`CREATE PROCEDURE recover_write() LANGUAGE plpgsql AS $$
 DECLARE n INTEGER := 1;
 BEGIN
 INSERT INTO history(id) VALUES (1);
 BEGIN
  n := n+2;
  INSERT INTO history(id) VALUES (2);
  INSERT INTO history(id) VALUES (1);
 EXCEPTION WHEN unique_violation THEN
  INSERT INTO history(id) VALUES (n);
 END;
 BEGIN
  INSERT INTO history(id) VALUES (4);
  BEGIN RAISE EXCEPTION 'undo'; EXCEPTION WHEN division_by_zero THEN NULL; END;
 EXCEPTION WHEN SQLSTATE 'P0001' OR check_violation THEN
  INSERT INTO history(id) VALUES (5);
 END;
 END; $$`,
				"CALL recover_write()",
			} {
				if _, e := db.Exec(q); e != nil {
					t.Fatalf("%s: %v", q, e)
				}
			}
			rows, e := db.Query("SELECT id FROM history ORDER BY id")
			if e != nil {
				t.Fatal(e)
			}
			defer rows.Close()
			for _, id := range []int{1, 3, 5} {
				var got int
				if !rows.Next() || rows.Scan(&got) != nil || got != id {
					t.Fatalf("expected %d, got %d: %v", id, got, rows.Err())
				}
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatal("unexpected rows", rows.Err())
			}
		})
	}
}
