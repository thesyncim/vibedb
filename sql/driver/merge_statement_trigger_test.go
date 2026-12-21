package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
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

// Each action type of a MERGE collects its own transition rows, and its
// AFTER statement trigger reads them: DELETE first, then UPDATE, then INSERT.
// An action type no row took still fires, over empty transition tables.
// Results match PostgreSQL 16.
func TestMergeTransitionTables(t *testing.T) {
	for _, dsn := range []string{filepath.Join(t.TempDir(), "transition.vdb"), ":memory:"} {
		t.Run(filepath.Base(dsn), func(t *testing.T) {
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			statements := []string{
				`CREATE TABLE mt (id INTEGER PRIMARY KEY, v INTEGER)`,
				`CREATE SEQUENCE tseq`,
				`INSERT INTO mt VALUES (1, 1), (2, 2), (3, 3)`,
			}
			for _, e := range []struct{ name, event, table string }{
				{"ins", "INSERT", "NEW"}, {"upd", "UPDATE", "NEW"}, {"del", "DELETE", "OLD"},
			} {
				statements = append(statements,
					`CREATE TABLE `+e.name+`_count (n INTEGER DEFAULT nextval('tseq'), c BIGINT)`,
					`CREATE TABLE `+e.name+`_rows (id INTEGER, v INTEGER)`,
					`CREATE FUNCTION `+e.name+`_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO `+e.name+`_count(c) SELECT COUNT(*) FROM tt; RETURN NULL; END; $$`,
					`CREATE FUNCTION `+e.name+`_rows() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO `+e.name+`_rows(id, v) SELECT id, v FROM tt; RETURN NULL; END; $$`,
					`CREATE TRIGGER `+e.name+`_a AFTER `+e.event+` ON mt REFERENCING `+e.table+` TABLE AS tt FOR EACH STATEMENT EXECUTE FUNCTION `+e.name+`_count()`,
					`CREATE TRIGGER `+e.name+`_b AFTER `+e.event+` ON mt REFERENCING `+e.table+` TABLE AS tt FOR EACH STATEMENT EXECUTE FUNCTION `+e.name+`_rows()`,
				)
			}
			statements = append(statements,
				`MERGE INTO mt USING (VALUES (1, 10), (2, 20), (4, 40), (5, 50)) AS s(id, v) ON mt.id = s.id WHEN MATCHED AND s.id = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)`,
				`MERGE INTO mt USING (VALUES (9, 9)) AS s(id, v) ON mt.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED AND FALSE THEN INSERT VALUES (s.id, s.v)`,
			)
			for _, statement := range statements {
				if _, err := db.Exec(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			counts := `SELECT n, 'del', c FROM del_count UNION ALL SELECT n, 'upd', c FROM upd_count UNION ALL SELECT n, 'ins', c FROM ins_count ORDER BY 1`
			if got := mergeTestRows(t, db, counts); got != "1 del 1,2 upd 1,3 ins 2,4 del 0,5 ins 0" {
				t.Fatalf("transition counts %q", got)
			}
			for table, want := range map[string]string{"del_rows": "1 1", "upd_rows": "2 20", "ins_rows": "4 40,5 50"} {
				if got := mergeTestRows(t, db, `SELECT id, v FROM `+table+` ORDER BY id`); got != want {
					t.Fatalf("%s %q, want %q", table, got, want)
				}
			}
			if got := mergeTestRows(t, db, `SELECT id, v FROM mt ORDER BY id`); got != "2 20,3 3,4 40,5 50" {
				t.Fatalf("rows %q", got)
			}
		})
	}
}

func mergeTestRows(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, " "))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, ",")
}
