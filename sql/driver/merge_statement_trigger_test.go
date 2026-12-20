package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// MERGE is one statement: PostgreSQL fires each statement trigger once for
// every action type its WHEN clauses name, whether or not a row takes that
// action, BEFORE triggers in INSERT, UPDATE, DELETE order and AFTER triggers
// in the reverse order.
func TestPostgreSQLMergeFiresStatementTriggersOncePerAction(t *testing.T) {
	for _, dsn := range []string{filepath.Join(t.TempDir(), "merge.vdb"), ":memory:"} {
		t.Run(filepath.Base(dsn), func(t *testing.T) {
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			statements := []string{
				`CREATE TABLE mt (id INTEGER PRIMARY KEY, v INTEGER)`,
				`CREATE TABLE ms (id INTEGER PRIMARY KEY, v INTEGER)`,
				`CREATE TABLE events (n SERIAL PRIMARY KEY, ev TEXT)`,
				`INSERT INTO mt VALUES (1, 1), (2, 2), (3, 3)`,
				`INSERT INTO ms VALUES (1, 10), (2, 20), (4, 40), (5, 50)`,
			}
			for _, timing := range []string{"BEFORE", "AFTER"} {
				for _, event := range []string{"INSERT", "UPDATE", "DELETE"} {
					name := strings.ToLower(timing + "_" + event)
					statements = append(statements,
						`CREATE FUNCTION `+name+`() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO events(ev) VALUES ('`+timing+` `+event+`'); RETURN NULL; END; $$`,
						`CREATE TRIGGER `+name+` `+timing+` `+event+` ON mt FOR EACH STATEMENT EXECUTE FUNCTION `+name+`()`,
					)
				}
			}
			for _, statement := range statements {
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			for _, tc := range []struct {
				merge  string
				rows   int64
				events string
			}{
				{
					`MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED AND ms.id = 1 THEN UPDATE SET v = ms.v WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (ms.id, ms.v)`,
					4, "BEFORE INSERT,BEFORE UPDATE,BEFORE DELETE,AFTER DELETE,AFTER UPDATE,AFTER INSERT",
				},
				{
					`MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN UPDATE SET v = ms.v`,
					3, "BEFORE UPDATE,AFTER UPDATE",
				},
				{
					`MERGE INTO mt USING (SELECT 1 AS id WHERE FALSE) AS s ON mt.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0)`,
					0, "BEFORE INSERT,AFTER INSERT",
				},
			} {
				result, err := db.Exec(tc.merge)
				if err != nil {
					t.Fatalf("%s: %v", tc.merge, err)
				}
				if n, err := result.RowsAffected(); err != nil || n != tc.rows {
					t.Fatalf("%s: rows %d %v, want %d", tc.merge, n, err, tc.rows)
				}
				rows, err := db.Query(`SELECT ev FROM events ORDER BY n`)
				if err != nil {
					t.Fatal(err)
				}
				var events []string
				for rows.Next() {
					var ev string
					if err := rows.Scan(&ev); err != nil {
						t.Fatal(err)
					}
					events = append(events, ev)
				}
				rows.Close()
				if got := strings.Join(events, ","); got != tc.events {
					t.Fatalf("%s:\n got %s\nwant %s", tc.merge, got, tc.events)
				}
				if _, err := db.Exec(`DELETE FROM events`); err != nil {
					t.Fatal(err)
				}
			}

			// Inside a transaction MERGE runs under a savepoint and still
			// fires each statement trigger once.
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(`MERGE INTO mt USING ms ON mt.id = ms.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN DO NOTHING`); err != nil {
				t.Fatal(err)
			}
			var events string
			if err := tx.QueryRow(`SELECT string_agg(ev, ',' ORDER BY n) FROM events`).Scan(&events); err != nil {
				t.Fatal(err)
			}
			if events != "BEFORE DELETE,AFTER DELETE" {
				t.Fatalf("MERGE in a transaction fired %s", events)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Transition tables of a MERGE would have to collect every row action of
// the one statement; until they do, MERGE refuses such a target with 0A000
// and writes nothing.
func TestMergeRefusesTransitionTableTriggers(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, statement := range []string{
		`CREATE TABLE mt (id INTEGER PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE latest (id INTEGER PRIMARY KEY, v INTEGER)`,
		`INSERT INTO mt VALUES (1, 1)`,
		`CREATE FUNCTION save_new() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO latest(id, v) SELECT id, v FROM added; RETURN NULL; END; $$`,
		`CREATE TRIGGER copy_new AFTER UPDATE ON mt REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION save_new()`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	_, err = db.Exec(`MERGE INTO mt USING (SELECT 1 AS id, 5 AS v) AS s ON mt.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v`)
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("MERGE = %v, want 0A000", err)
	}
	var v int
	if err := db.QueryRow(`SELECT v FROM mt WHERE id = 1`).Scan(&v); err != nil || v != 1 {
		t.Fatalf("v = %d %v, want 1", v, err)
	}
}
