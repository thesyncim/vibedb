package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// MERGE writes each row action by the physical key of the target row it
// matched, in every catalog. A table with no primary key, even with
// byte-identical rows, is updated and deleted exactly where it matched.
// Expected results are PostgreSQL 16's.
func TestMergeAppliesByPhysicalKey(t *testing.T) {
	for _, mode := range []struct {
		name, dsn, create string
	}{
		{"file", "file", "CREATE TABLE"},
		{"memory", ":memory:", "CREATE TABLE"},
		{"temp", "file", "CREATE TEMP TABLE"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dsn := mode.dsn
			if dsn == "file" {
				dsn = filepath.Join(t.TempDir(), "merge.vdb")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			exec := func(statement string) {
				t.Helper()
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			exec(mode.create + ` nk (a INTEGER, v INTEGER)`)
			exec(`INSERT INTO nk VALUES (1, 10), (1, 10), (2, 20)`)
			exec(`MERGE INTO nk USING (VALUES (1, 5), (3, 7)) AS s(a, w) ON nk.a = s.a WHEN MATCHED THEN UPDATE SET v = nk.v + s.w WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.w)`)
			if got := mergeTestRows(t, db, `SELECT a, v FROM nk ORDER BY a, v`); got != "1 15,1 15,2 20,3 7" {
				t.Fatalf("after update and insert: %q", got)
			}
			exec(`MERGE INTO nk USING (VALUES (2), (3)) AS s(a) ON nk.a = s.a WHEN MATCHED AND s.a = 2 THEN DELETE`)
			if got := mergeTestRows(t, db, `SELECT a, v FROM nk ORDER BY a, v`); got != "1 15,1 15,3 7" {
				t.Fatalf("after delete: %q", got)
			}
			// A row matched twice is still a cardinality violation.
			if _, err := db.Exec(`MERGE INTO nk USING (VALUES (3), (3)) AS s(a) ON nk.a = s.a WHEN MATCHED THEN DELETE`); err == nil || !strings.Contains(err.Error(), "second time") {
				t.Fatalf("double match: %v", err)
			}

			exec(mode.create + ` pk (id INTEGER PRIMARY KEY, v INTEGER)`)
			exec(`INSERT INTO pk VALUES (1, 1)`)
			// Two inserted rows with one key, and an insert over a row the
			// ON condition did not match, violate the primary key and write
			// nothing.
			for _, merge := range []string{
				`MERGE INTO pk USING (VALUES (5, 1), (5, 2)) AS s(id, w) ON pk.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.w)`,
				`MERGE INTO pk USING (VALUES (1, 1)) AS s(id, w) ON FALSE WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.w)`,
			} {
				if _, err := db.Exec(merge); !errors.Is(err, ErrDuplicatePrimaryKey) {
					t.Fatalf("%s: %v, want a duplicate key", merge, err)
				}
			}
			// An UPDATE may change the primary key; a key deleted by one
			// action may be inserted by a later one.
			exec(`MERGE INTO pk USING (VALUES (1, 9)) AS s(id, w) ON pk.id = s.id WHEN MATCHED THEN UPDATE SET id = 7`)
			exec(`MERGE INTO pk USING (VALUES (7, 0), (8, 0)) AS s(id, w) ON pk.id = s.id AND s.id = 7 WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id - 1, s.w)`)
			if got := mergeTestRows(t, db, `SELECT id, v FROM pk ORDER BY id`); got != "7 0" {
				t.Fatalf("pk rows %q", got)
			}
		})
	}
}

// Row triggers fire per row in source order, whatever action each row takes,
// as in PostgreSQL 16.
func TestMergeRowTriggersFollowSourceOrder(t *testing.T) {
	for _, dsn := range []string{filepath.Join(t.TempDir(), "rows.vdb"), ":memory:"} {
		t.Run(filepath.Base(dsn), func(t *testing.T) {
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, statement := range []string{
				`CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)`,
				`CREATE TABLE l (n SERIAL PRIMARY KEY, ev TEXT, id INTEGER)`,
				`CREATE FUNCTION li() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO l(ev, id) VALUES ('INSERT', NEW.id); RETURN NULL; END; $$`,
				`CREATE FUNCTION lu() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO l(ev, id) VALUES ('UPDATE', NEW.id); RETURN NULL; END; $$`,
				`CREATE FUNCTION ld() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO l(ev, id) VALUES ('DELETE', OLD.id); RETURN NULL; END; $$`,
				`CREATE TRIGGER ri AFTER INSERT ON p FOR EACH ROW EXECUTE FUNCTION li()`,
				`CREATE TRIGGER ru AFTER UPDATE ON p FOR EACH ROW EXECUTE FUNCTION lu()`,
				`CREATE TRIGGER rd AFTER DELETE ON p FOR EACH ROW EXECUTE FUNCTION ld()`,
				`INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)`,
				`DELETE FROM l`,
				`MERGE INTO p USING (VALUES (1), (4), (2), (5), (3)) AS s(id) ON p.id = s.id WHEN MATCHED AND s.id = 2 THEN DELETE WHEN MATCHED THEN UPDATE SET v = p.v + 1 WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0)`,
			} {
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			if got := mergeTestRows(t, db, `SELECT ev, id FROM l ORDER BY n`); got != "UPDATE 1,INSERT 4,DELETE 2,INSERT 5,UPDATE 3" {
				t.Fatalf("row trigger order %q", got)
			}
		})
	}
}
