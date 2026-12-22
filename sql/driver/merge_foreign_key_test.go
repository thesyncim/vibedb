package driver

import (
	"database/sql"
	"strings"
	"testing"
)

// A MERGE that changes a referenced key updates the referencing rows: ON
// UPDATE applies and UPDATE triggers fire, never ON DELETE or a DELETE
// trigger. The expected rows are PostgreSQL 16's.
func TestMergeKeyMoveIsAnUpdateForReferencingRows(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db, _ := openFKTestDB(t)
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			}
			for _, q := range []string{
				`CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)`,
				`CREATE TABLE cu (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON UPDATE CASCADE ON DELETE CASCADE)`,
				`CREATE TABLE cn (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON UPDATE SET NULL ON DELETE SET NULL)`,
				`CREATE TABLE cr (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON UPDATE CASCADE ON DELETE RESTRICT)`,
				`CREATE TABLE cd (id INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id) ON UPDATE CASCADE ON DELETE SET NULL)`,
				`CREATE TABLE log (t TEXT, op TEXT, o INTEGER, n INTEGER)`,
				`CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (t, op, o, n) VALUES (TG_TABLE_NAME, TG_OP, OLD.id, NEW.id); RETURN NULL; END; $$`,
				`INSERT INTO p (id, v) VALUES (1, 0), (2, 0), (3, 0), (4, 0)`,
				`INSERT INTO cu (id, p) VALUES (10, 1), (12, 2), (13, 3)`,
				`INSERT INTO cn (id, p) VALUES (10, 1), (12, 2), (13, 3)`,
				`INSERT INTO cr (id, p) VALUES (10, 1), (13, 3)`,
				`INSERT INTO cd (id, p) VALUES (10, 1), (12, 2), (13, 3)`,
				`CREATE TRIGGER t AFTER INSERT OR UPDATE OR DELETE ON p FOR EACH ROW EXECUTE FUNCTION f()`,
				`CREATE TRIGGER t AFTER INSERT OR UPDATE OR DELETE ON cu FOR EACH ROW EXECUTE FUNCTION f()`,
			} {
				mustExecFK(t, db, q)
			}
			check := func(query, want string) {
				t.Helper()
				if got := rowsText(t, db, query); got != want {
					t.Errorf("%s\n got %s\nwant %s", query, got, want)
				}
			}
			mustExecFK(t, db, `MERGE INTO p t USING (VALUES (1, 5, 'u'), (2, 0, 'd'), (3, 3, 'u'), (6, 6, 'i')) AS s(id, n, k) ON t.id = s.id WHEN MATCHED AND s.k = 'd' THEN DELETE WHEN MATCHED THEN UPDATE SET id = s.n, v = t.v + 1 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 0)`)
			check(`SELECT id, v FROM p ORDER BY id`, "3,1 4,0 5,1 6,0")
			check(`SELECT id, p FROM cu ORDER BY id`, "10,5 13,3")
			check(`SELECT id, p FROM cn ORDER BY id`, "10,NULL 12,NULL 13,3")
			check(`SELECT id, p FROM cr ORDER BY id`, "10,5 13,3")
			check(`SELECT id, p FROM cd ORDER BY id`, "10,5 12,NULL 13,3")
			check(`SELECT t, op, o, n FROM log ORDER BY t, op, o`,
				"cu,DELETE,12,NULL cu,UPDATE,10,10 p,DELETE,2,NULL p,INSERT,NULL,6 p,UPDATE,1,5 p,UPDATE,3,3")

			// One statement moves a parent to the key of a parent it deletes.
			mustExecFK(t, db, `MERGE INTO p t USING (VALUES (4, 0, 'd'), (5, 4, 'u')) AS s(id, n, k) ON t.id = s.id WHEN MATCHED AND s.k = 'd' THEN DELETE WHEN MATCHED THEN UPDATE SET id = s.n`)
			check(`SELECT id, v FROM p ORDER BY id`, "3,1 4,1 6,0")
			check(`SELECT id, p FROM cu ORDER BY id`, "10,4 13,3")
			check(`SELECT id, p FROM cr ORDER BY id`, "10,4 13,3")
			check(`SELECT id, p FROM cd ORDER BY id`, "10,4 12,NULL 13,3")

			if _, err := db.Exec(`MERGE INTO p t USING (VALUES (4)) AS s(id) ON t.id = s.id WHEN MATCHED THEN DELETE`); err == nil {
				t.Error("deleting a parent with a RESTRICT child succeeded")
			}
			check(`SELECT id, p FROM cr ORDER BY id`, "10,4 13,3")
		})
	}
}

func rowsText(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		cells := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range cells {
			dest[i] = &cells[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		text := make([]string, len(cols))
		for i, c := range cells {
			if text[i] = c.String; !c.Valid {
				text[i] = "NULL"
			}
		}
		out = append(out, strings.Join(text, ","))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}
