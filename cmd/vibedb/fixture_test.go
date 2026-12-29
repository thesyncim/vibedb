package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func promotionFixture(t testing.TB, dir string) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "local")
	schema := filepath.Join(dir, "schema")
	ddl := "CREATE TABLE dev_local (id TEXT PRIMARY KEY, kind TEXT NOT NULL)"
	idx := "CREATE INDEX by_kind ON dev_local (kind)"
	localExec(t, path, ddl, idx, "INSERT INTO dev_local (id,kind) VALUES ('a','b')")
	if err := os.WriteFile(schema, []byte(ddl+"; "+idx), 0600); err != nil {
		t.Fatal(err)
	}
	return path, schema
}

func localExec(t testing.TB, path string, sql ...string) {
	t.Helper()
	db, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range sql {
		if _, err = s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err = errors.Join(s.Close(), db.Close()); err != nil {
		t.Fatal(err)
	}
}

func benchmarkSource(b *testing.B, dir string) (string, string) {
	b.Helper()
	src, schema := promotionFixture(b, dir)
	return fillBenchmarkSource(b, src, schema)
}

func fillBenchmarkSource(b *testing.B, src, schema string) (string, string) {
	b.Helper()
	var inserts []string
	for i := 0; i < 10000; i += 50 {
		var values []string
		for k := i; k < i+50; k++ {
			values = append(values, fmt.Sprintf("('key%d','kind%d')", k, k%100))
		}
		inserts = append(inserts, "INSERT INTO dev_local (id,kind) VALUES "+strings.Join(values, ","))
	}
	localExec(b, src, inserts...)
	return src, schema
}
