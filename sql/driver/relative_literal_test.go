package driver

import (
	stdsql "database/sql"
	"strings"
	"testing"
)

// TestRulesRefuseRelativeLiterals declares rules that compare a column with
// 'today' or 'now'. Every process that compiled one would read the word at
// its own time, so replicas could accept different rows and a restart could
// move the limit. The DDL fails, and the table stays writable.
func TestRulesRefuseRelativeLiterals(t *testing.T) {
	const refusal = "relative to now"
	refused := []string{
		`d <= 'today'`, `d <= 'today'::date`, `d <= DATE 'tomorrow'`, `ts < 'now'`, `ts < 'now'::timestamp`,
	}
	for _, path := range []string{":memory:", t.TempDir() + "/rules.vdb"} {
		db, err := stdsql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.SetMaxOpenConns(1)
		if _, err := db.Exec(`CREATE TABLE kept (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP)`); err != nil {
			t.Fatal(err)
		}
		for _, check := range refused {
			for _, ddl := range []string{
				`CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP, CHECK (` + check + `))`,
				`ALTER TABLE kept ADD CONSTRAINT c CHECK (` + check + `)`,
			} {
				if _, err := db.Exec(ddl); err == nil || !strings.Contains(err.Error(), refusal) {
					t.Fatalf("%s: %s: %v", path, ddl, err)
				}
			}
		}
		if _, err := db.Exec(`INSERT INTO kept (id, d) VALUES (1, 'today')`); err != nil {
			t.Fatalf("%s: a refused constraint stayed on the table: %v", path, err)
		}
		if _, err := db.Exec(`CREATE TABLE named (id INTEGER PRIMARY KEY, s TEXT CHECK (s <> 'today'), d DATE CHECK (d <= CURRENT_DATE))`); err != nil {
			t.Fatalf("%s: 'today' is ordinary text here: %v", path, err)
		}
	}
	for _, check := range refused {
		if _, err := CompileClusterTableConstraints(`CREATE TABLE t (id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP, CHECK (` + check + `))`); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("cluster: %s: %v", check, err)
		}
	}
}
