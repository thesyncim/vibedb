//go:build !norepl

package driver

import (
	stdsql "database/sql"
	"path/filepath"
	"testing"
)

func TestPromotionDeclarationParity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE metrics (id TEXT PRIMARY KEY, label TEXT) USING columnar",
		"INSERT INTO metrics (id,label) VALUES ('m','value')",
		"CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT DEFAULT 'none')",
		"CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id) ON DELETE CASCADE, n INTEGER CHECK (n > 0), CONSTRAINT small CHECK (n < 100))",
		"INSERT INTO parent (id) VALUES ('a')",
		"INSERT INTO child (id, p, n) VALUES ('c', 'a', 5)",
	} {
		if _, err = db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	const child = "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id) ON DELETE CASCADE, n INTEGER CHECK (n > 0), CONSTRAINT small CHECK (n < 100))"
	cases := []struct {
		table, ddl string
		ok         bool
	}{
		{"metrics", "CREATE TABLE metrics (id TEXT PRIMARY KEY, label TEXT) USING columnar", true},
		{"metrics", "CREATE TABLE metrics (id TEXT PRIMARY KEY, label TEXT)", false},
		{"parent", "CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT DEFAULT 'none') USING columnar", false},
		{"parent", "CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT DEFAULT 'none')", true},
		{"parent", "CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT)", false},
		{"parent", "CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT DEFAULT 'other')", false},
		{"parent", "CREATE TABLE parent (id TEXT PRIMARY KEY, label TEXT DEFAULT 'none' CHECK (label <> ''))", false},
		{"child", child, true},
		// The parent key may be implied, as the cluster resolves it.
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent ON DELETE CASCADE, n INTEGER CHECK (n > 0), CONSTRAINT small CHECK (n < 100))", true},
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id), n INTEGER CHECK (n > 0), CONSTRAINT small CHECK (n < 100))", false},
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT, n INTEGER CHECK (n > 0), CONSTRAINT small CHECK (n < 100))", false},
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id) ON DELETE CASCADE, n INTEGER CHECK (n > 0))", false},
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id) ON DELETE CASCADE, n INTEGER CHECK (n > 1), CONSTRAINT small CHECK (n < 100))", false},
		{"child", "CREATE TABLE child (id TEXT PRIMARY KEY, p TEXT REFERENCES parent (id) ON DELETE CASCADE, n INTEGER CHECK (n > 0) DEFAULT 1, CONSTRAINT small CHECK (n < 100))", false},
	}
	var called bool
	err = WithLocalImage(path, "", func(tables map[string]ImageTable, _ ImageProcedures, _ map[string]string) error {
		called = true
		for _, c := range cases {
			err := tables[c.table].VerifyDeclaration(c.ddl, tables)
			if (err == nil) != c.ok {
				t.Errorf("%s: ok=%v err=%v", c.ddl, c.ok, err)
			}
		}
		return nil
	})
	if err != nil || !called {
		t.Fatal(called, err)
	}
}
