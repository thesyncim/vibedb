package driver

import (
	"database/sql"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// openBothCatalogs runs fn against a fresh in-memory session and a fresh file
// catalog so a behaviour is pinned in both storage modes.
func openBothCatalogs(t *testing.T, fn func(t *testing.T, db *sql.DB)) {
	t.Helper()
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			dsn := ":memory:"
			if mode == "file" {
				dsn = filepath.Join(t.TempDir(), "db")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			fn(t, db)
		})
	}
}

func TestSQLValueFunctionsAreKeywords(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		if _, err := db.Exec(`CREATE TABLE vf (id INT PRIMARY KEY, "current_date" TEXT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO vf (id, "current_date") VALUES (1, 'stored')`); err != nil {
			t.Fatal(err)
		}
		// Timestamps scan as time.Time, which database/sql renders in
		// RFC 3339 with trailing fractional zeros removed.
		canonicalTS := `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$`
		for _, tc := range []struct {
			query, column, pattern string
		}{
			{`SELECT current_date`, "current_date", `^\d{4}-\d{2}-\d{2}$`},
			{`SELECT CURRENT_DATE FROM vf`, "current_date", `^\d{4}-\d{2}-\d{2}$`},
			{`SELECT current_timestamp`, "current_timestamp", canonicalTS},
			{`SELECT current_timestamp(0)`, "current_timestamp", `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$`},
			{`SELECT localtimestamp FROM vf`, "localtimestamp", canonicalTS},
			{`SELECT localtimestamp(2)`, "localtimestamp", `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,2})?Z$`},
			{`SELECT current_time`, "current_time", `^\d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00$`},
			{`SELECT current_time(0) FROM vf`, "current_time", `^\d{2}:\d{2}:\d{2}\+00$`},
			{`SELECT localtime`, "localtime", `^\d{2}:\d{2}:\d{2}(\.\d{1,6})?$`},
			{`SELECT localtime(9)`, "localtime", `^\d{2}:\d{2}:\d{2}(\.\d{1,6})?$`},
			{`SELECT "current_date" FROM vf`, "current_date", `^stored$`},
		} {
			rows, err := db.Query(tc.query)
			if err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			cols, _ := rows.Columns()
			var got string
			if !rows.Next() {
				t.Fatalf("%s: no row (%v)", tc.query, rows.Err())
			}
			if err := rows.Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			_ = rows.Close()
			if len(cols) != 1 || cols[0] != tc.column {
				t.Errorf("%s: columns %v, want [%s]", tc.query, cols, tc.column)
			}
			if !regexp.MustCompile(tc.pattern).MatchString(got) {
				t.Errorf("%s = %q, want match %s", tc.query, got, tc.pattern)
			}
		}

		var ok bool
		if err := db.QueryRow(`SELECT current_date IS NOT NULL AND current_timestamp IS NOT NULL AND localtime IS NOT NULL FROM vf WHERE current_date IS NOT NULL`).Scan(&ok); err != nil || !ok {
			t.Fatalf("value functions in WHERE and in a boolean select list: %v, %v", ok, err)
		}
		var user, role, session, catalog, database string
		if err := db.QueryRow(`SELECT current_user, current_role, session_user, current_catalog, current_database()`).Scan(&user, &role, &session, &catalog, &database); err != nil {
			t.Fatal(err)
		}
		if role != user || session != user || catalog != database {
			t.Fatalf("current_role=%q session_user=%q current_user=%q current_catalog=%q current_database()=%q", role, session, user, catalog, database)
		}
		for _, q := range []string{`SELECT current_date()`, `SELECT current_user()`, `SELECT current_timestamp(x)`} {
			_, err := db.Exec(q)
			if err == nil || !strings.Contains(err.Error(), "syntax error") && !strings.Contains(err.Error(), "expected an integer precision") {
				t.Errorf("%s: err = %v, want a syntax error", q, err)
			}
		}
	})
}
