package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestViewDependenciesAndReplaceColumns(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			dsn := ":memory:"
			if mode == "file" {
				dsn = filepath.Join(t.TempDir(), "views_deps.vdb")
			}
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			for _, q := range []string{
				`CREATE TABLE base (id INTEGER PRIMARY KEY, val INTEGER)`,
				`INSERT INTO base VALUES (1, 10)`,
				`CREATE VIEW v1 AS SELECT id, val FROM base`,
				`CREATE VIEW v2 AS SELECT id FROM v1`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			// A21: DROP TABLE and DROP VIEW with dependents refused (2BP01).
			if _, err := db.Exec(`DROP TABLE base`); !errors.Is(err, ErrDependentObjects) {
				t.Fatalf("DROP TABLE base = %v, want ErrDependentObjects (2BP01)", err)
			}
			if _, err := db.Exec(`DROP VIEW v1`); !errors.Is(err, ErrDependentObjects) {
				t.Fatalf("DROP VIEW v1 = %v, want ErrDependentObjects (2BP01)", err)
			}

			// A22: CREATE OR REPLACE VIEW cannot drop or rename existing columns (42P16).
			if _, err := db.Exec(`CREATE OR REPLACE VIEW v2 AS SELECT val AS other FROM v1`); !errors.Is(err, ErrInvalidTableDefinition) {
				t.Fatalf("CREATE OR REPLACE VIEW rename = %v, want ErrInvalidTableDefinition (42P16)", err)
			}
			if _, err := db.Exec(`CREATE OR REPLACE VIEW v1 AS SELECT id FROM base`); !errors.Is(err, ErrInvalidTableDefinition) {
				t.Fatalf("CREATE OR REPLACE VIEW drop = %v, want ErrInvalidTableDefinition (42P16)", err)
			}
			// Adding a column at the end is allowed.
			if _, err := db.Exec(`CREATE OR REPLACE VIEW v2 AS SELECT id, id AS extra FROM v1`); err != nil {
				t.Fatalf("CREATE OR REPLACE VIEW append column: %v", err)
			}

			// DROP TABLE CASCADE removes transitive dependent views.
			if _, err := db.Exec(`DROP TABLE base CASCADE`); err != nil {
				t.Fatalf("DROP TABLE base CASCADE: %v", err)
			}
			for _, v := range []string{"v1", "v2"} {
				if _, err := db.Exec(`SELECT * FROM ` + v); err == nil {
					t.Fatalf("view %s still exists after DROP TABLE base CASCADE", v)
				}
			}
		})
	}
}

func TestCheckViewReplaceColumnsZeroAllocsWarm(t *testing.T) {
	oldCols := []string{"id", "val", "tag"}
	newCols := []string{"id", "val", "tag", "extra"}
	if err := CheckViewReplaceColumns("v", oldCols, newCols); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(200, func() {
		if err := CheckViewReplaceColumns("v", oldCols, newCols); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm CheckViewReplaceColumns allocs = %v, want 0", allocs)
	}
}
