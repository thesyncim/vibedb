package driver

import (
	"database/sql"
	"errors"
	"testing"
)

// All projections read the same UPDATE. Matching on team = probe gives a
// two-by-two match, three unmatched rows on each side and two NULL keys that
// SQL equality must keep separate.
func TestTriggerTransitionQueryIntegration(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			var path string
			if mode == "memory" {
				db = OpenMemory()
			} else {
				db, path = openFKTestDB(t)
			}
			defer func() { _ = db.Close() }()
			exec := func(q string) { t.Helper(); mustExecFK(t, db, q) }
			check := func(q string, want int) {
				t.Helper()
				var n int
				if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
					t.Fatalf("%s: got %d, want %d, err=%v", q, n, want, err)
				}
			}
			exec("CREATE TABLE source_rows(id INTEGER PRIMARY KEY,team INTEGER,probe INTEGER,qty INTEGER)")
			exec("INSERT INTO source_rows(id,team,probe,qty) VALUES (1,10,10,2),(2,10,20,7),(3,30,10,NULL),(4,NULL,NULL,12),(5,40,50,50)")

			// Prefix the names to ensure that the conflicting group write happens
			// after other transition effects that must also roll back.
			for _, q := range []struct{ name, projection string }{
				{"a_left", `SELECT o.id,n.id,n.qty,o.qty FROM gone o LEFT JOIN added n
 ON o.id=n.id AND o.team=n.probe`},
				{"b_right", `SELECT n.id,o.id,o.qty,n.qty FROM gone o RIGHT JOIN added n
 ON o.id=n.id AND (o.team=n.probe OR (o.team IS NULL AND n.probe IS NULL))`},
				{"c_full", `SELECT COUNT(*),COUNT(o.id),COUNT(n.id),SUM(n.qty) FROM gone o FULL JOIN added n
 ON o.team=n.probe`},
				{"d_compound", `SELECT o.id,COUNT(*),COUNT(n.qty),SUM(n.qty) FROM gone o JOIN added n
 ON o.team=n.probe AND (o.qty<n.qty OR n.qty IS NULL)
 GROUP BY o.id`},
				{"e_having", `SELECT o.id,COUNT(*),COUNT(n.id),SUM(n.qty) FROM gone o LEFT JOIN added n
 ON o.team=n.probe GROUP BY o.id HAVING SUM(n.qty)>0`},
				{"z_grouped", `SELECT o.id,COUNT(*),COUNT(n.qty),SUM(n.qty) FROM gone o LEFT JOIN added n
 ON o.team=n.probe GROUP BY o.id HAVING COUNT(*)>1`},
			} {
				exec("CREATE TABLE " + q.name + "(id INTEGER PRIMARY KEY,x INTEGER,y INTEGER,z INTEGER)")
				exec("CREATE FUNCTION save_" + q.name + "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO " + q.name + "(id,x,y,z) " + q.projection + "; RETURN NULL; END; $$")
				exec("CREATE TRIGGER " + q.name + " AFTER UPDATE ON source_rows REFERENCING OLD TABLE AS gone NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION save_" + q.name + "()")
			}
			if path != "" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				db = reopened
			}
			exec("UPDATE source_rows SET qty=1 WHERE id=99")
			check("SELECT COUNT(*) FROM c_full WHERE id=0 AND x=0 AND y=0 AND z IS NULL", 1)
			check("SELECT COUNT(*) FROM z_grouped", 0)
			exec("DELETE FROM c_full")
			exec("INSERT INTO z_grouped(id,x) VALUES(2,999)")
			p, err := db.Prepare("UPDATE source_rows SET qty=qty+3")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if _, err = p.Exec(); !errors.Is(err, ErrDuplicatePrimaryKey) {
				t.Fatalf("expected duplicate on nested insert, got %v", err)
			}
			check("SELECT qty FROM source_rows WHERE id=1", 2)
			for _, table := range []string{"a_left", "b_right", "c_full", "d_compound", "e_having"} {
				check("SELECT COUNT(*) FROM "+table, 0)
			}
			check("SELECT COUNT(*) FROM z_grouped", 1)
			check("SELECT x FROM z_grouped WHERE id=2", 999)
			exec("DELETE FROM z_grouped")
			if _, err = p.Exec(); err != nil {
				t.Fatal(err)
			}
			check("SELECT COUNT(*) FROM a_left", 5)
			check("SELECT COUNT(*) FROM a_left WHERE x IS NULL AND y IS NULL", 4)
			check("SELECT COUNT(*) FROM a_left WHERE id=1 AND x=1 AND y=5 AND z=2", 1)
			check("SELECT COUNT(*) FROM b_right", 5)
			check("SELECT COUNT(*) FROM b_right WHERE x IS NULL", 3)
			check("SELECT COUNT(*) FROM b_right WHERE id=4 AND x=4 AND y=12 AND z=15", 1)
			check("SELECT COUNT(*) FROM c_full WHERE id=10 AND x=7 AND y=7 AND z=88", 1)
			check("SELECT COUNT(*) FROM d_compound", 2)
			check("SELECT COUNT(*) FROM d_compound WHERE id=1 AND x=2 AND y=1 AND z=5", 1)
			check("SELECT COUNT(*) FROM d_compound WHERE id=2 AND x=1 AND y=0 AND z IS NULL", 1)
			check("SELECT COUNT(*) FROM e_having", 2)
			check("SELECT COUNT(*) FROM e_having WHERE x=2 AND y=2 AND z=5", 2)
			check("SELECT COUNT(*) FROM z_grouped", 2)
			check("SELECT COUNT(*) FROM z_grouped WHERE x=2 AND y=1 AND z=5", 2)
		})
	}
}
