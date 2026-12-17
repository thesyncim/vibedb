package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// EXIT and CONTINUE keep successful iterations. A rethrow outside the
// loop must roll back only the innermost matching protected region.
func TestProcedureExceptionFlow(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "flow.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			exec := func(q string) {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}
			exec("CREATE TABLE history(id INTEGER PRIMARY KEY)")
			exec(`CREATE PROCEDURE recover_jump() LANGUAGE plpgsql AS $$
 BEGIN
  FOR i IN 1..5 LOOP
   BEGIN
    BEGIN
     INSERT INTO history(id) VALUES(i);
     CONTINUE WHEN i=1;
     EXIT WHEN i=3;
    EXCEPTION WHEN OTHERS THEN RAISE; END;
    INSERT INTO history(id) VALUES(20);
   EXCEPTION WHEN OTHERS THEN RAISE; END;
  END LOOP;
  BEGIN
   INSERT INTO history(id) VALUES(40);
   BEGIN INSERT INTO history(id) VALUES(1);
   EXCEPTION WHEN unique_violation THEN
    INSERT INTO history(id) VALUES(41);
    RAISE;
   END;
  EXCEPTION WHEN unique_violation THEN
   INSERT INTO history(id) VALUES(42);
  END;
 END; $$`)
			exec("CALL recover_jump()")
			rows, err := db.Query("SELECT id FROM history ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for _, want := range []int{1, 2, 3, 20, 42} {
				var got int
				if !rows.Next() || rows.Scan(&got) != nil || got != want {
					t.Fatalf("expected %d, got %d: %v", want, got, rows.Err())
				}
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatal("unexpected rows", rows.Err())
			}
		})
	}
}
