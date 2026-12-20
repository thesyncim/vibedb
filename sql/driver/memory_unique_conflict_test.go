package driver

import (
	"errors"
	"testing"
)

func TestMemoryUniqueConflictTarget(t *testing.T) {
	db := openParityDB(t, "memory")
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	exec("CREATE TABLE u(id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)")
	exec("INSERT INTO u VALUES (1,'a',1),(2,'b',2)")
	exec("INSERT INTO u VALUES (3,'a',5) ON CONFLICT(code) DO UPDATE SET n=excluded.n")
	exec("INSERT INTO u VALUES (4,'b',9) ON CONFLICT(code) DO NOTHING")
	if _, err := db.Exec("INSERT INTO u VALUES (1,'c',5) ON CONFLICT(code) DO NOTHING"); err == nil {
		t.Fatal("unrelated primary conflict ignored")
	}
	if _, err := db.Exec("INSERT INTO u VALUES (5,'a',6),(6,'a',7) ON CONFLICT(code) DO UPDATE SET n=excluded.n"); !errors.Is(err, ErrUpsertCardinality) {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow("SELECT sum(id+n) FROM u").Scan(&n); err != nil || n != 10 {
		t.Fatal(n, err)
	}
}

func TestMemoryCompoundConflictNulls(t *testing.T) {
	db := openParityDB(t, "memory")
	for _, q := range []string{
		"CREATE TABLE u(id INTEGER PRIMARY KEY, code TEXT, n INTEGER, UNIQUE(code,n))",
		"INSERT INTO u VALUES (1,'a',1),(2,NULL,1)",
		"INSERT INTO u VALUES (3,'a',1),(4,NULL,1) ON CONFLICT(n,code) DO NOTHING",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	var n int
	if err := db.QueryRow("SELECT sum(id) FROM u").Scan(&n); err != nil || n != 7 {
		t.Fatal(n, err)
	}
}

func BenchmarkMemoryUniqueProbe(b *testing.B) {
	idx, err := compileSingleUniqueIndex(&indexMeta{Name: "code", Paths: []string{"/code"}})
	if err != nil {
		b.Fatal(err)
	}
	var rows memoryRows
	rows.insert("one", []byte(`{"code":"first"}`))
	doc := []byte(`{"code":"last"}`)
	rows.insert("two", doc)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if key, ok, err := rows.uniqueConflict(ctx, idx, doc); err != nil || !ok || key != "two" {
			b.Fatal(key, ok, err)
		}
	}
}
