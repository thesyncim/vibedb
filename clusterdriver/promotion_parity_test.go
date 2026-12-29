package clusterdriver

import (
	stdsql "database/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
	err = sqldriver.WithLocalImage(path, "", func(tables map[string]sqldriver.ImageTable, _ sqldriver.ImageProcedures, _ map[string]string) error {
		called = true
		for _, c := range cases {
			err := ImageTableVerifyDeclaration(tables[c.table], c.ddl, tables)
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

func TestCompareDeclaredColumnsFlatSlice(t *testing.T) {
	if err := checkDeclaredColumns(nil, nil); err != nil {
		t.Fatalf("nil schemas: %v", err)
	}
	base := &schemaMeta{
		Fields: []schemaFieldMeta{
			{Path: "/z", DefaultSQL: " 'ok' "},
			{Path: "/a", SQLType: "jsonb"},
			{Path: "/dup", DefaultSQL: "1"},
			{Path: "/dup", DefaultSQL: "2"},
			{Path: "/plain", SQLType: "TEXT"},
		},
	}
	same := &schemaMeta{
		Fields: []schemaFieldMeta{
			{Path: "/dup", DefaultSQL: "2"},
			{Path: "/a", SQLType: "JSONB"},
			{Path: "/z", DefaultSQL: "'ok'"},
		},
	}
	if err := checkDeclaredColumns(base, same); err != nil {
		t.Fatalf("matching rules rejected: %v", err)
	}
	mismatch := &schemaMeta{
		Fields: []schemaFieldMeta{
			{Path: "/a", SQLType: "JSONB"},
			{Path: "/dup", DefaultSQL: "1"},
			{Path: "/z", DefaultSQL: "'ok'"},
		},
	}
	if err := checkDeclaredColumns(base, mismatch); err == nil {
		t.Fatal("expected duplicate-path last-write-wins mismatch error")
	}
	extra := &schemaMeta{
		Fields: append(append([]schemaFieldMeta(nil), same.Fields...), schemaFieldMeta{Path: "/b", Identity: "BY DEFAULT"}),
	}
	if err := checkDeclaredColumns(base, extra); err == nil {
		t.Fatal("expected extra-rule error")
	}
}

func BenchmarkPromotionCompareDeclaredColumns(b *testing.B) {
	src := &schemaMeta{
		Fields: []schemaFieldMeta{
			{Path: "/id", Identity: "BY DEFAULT", IdentitySequence: "t_id_seq"},
			{Path: "/created_at", SQLType: "TIMESTAMPTZ", DefaultSQL: "now()"},
			{Path: "/payload", SQLType: "JSONB"},
			{Path: "/name", SQLType: "TEXT"},
			{Path: "/updated_at", SQLType: "TIMESTAMP"},
			{Path: "/label", DefaultSQL: "'none'"},
		},
	}
	dst := &schemaMeta{
		Fields: []schemaFieldMeta{
			{Path: "/label", DefaultSQL: "'none'"},
			{Path: "/updated_at", SQLType: "TIMESTAMP"},
			{Path: "/name", SQLType: "TEXT"},
			{Path: "/payload", SQLType: "JSONB"},
			{Path: "/created_at", SQLType: "TIMESTAMPTZ", DefaultSQL: "now()"},
			{Path: "/id", Identity: "BY DEFAULT", IdentitySequence: "t_id_seq"},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := checkDeclaredColumns(src, dst); err != nil {
			b.Fatal(err)
		}
	}
}
