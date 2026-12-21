package driver

import (
	"errors"
	"fmt"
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

// An INSERT checks each row's unique keys against one index of the table it
// builds for the statement, so its work grows with the rows, not with their
// square: 4,000 rows into a table with a UNIQUE column used to allocate a map
// of the whole table per row.
func TestMemoryUniqueInsertIsLinear(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	const n = 4000
	for _, q := range []string{
		"CREATE TABLE s(id INTEGER PRIMARY KEY, code INTEGER)",
		"CREATE TABLE u(id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
		"INSERT INTO s SELECT g, g FROM generate_series(1, 4000) AS g",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	allocs := testing.AllocsPerRun(2, func() {
		for _, q := range []string{
			"DELETE FROM u",
			"INSERT INTO u SELECT id, code FROM s ON CONFLICT (code) DO NOTHING",
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatal(q, err)
			}
		}
	})
	if perRow := allocs / n; perRow > 100 {
		t.Fatalf("INSERT ... SELECT of %d rows into a UNIQUE table allocated %.0f times per row", n, perRow)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM u").Scan(&count); err != nil || count != n {
		t.Fatal(count, err)
	}
}

// BenchmarkMemoryUniqueProbe looks up one key of a 10,000-row table.
func BenchmarkMemoryUniqueProbe(b *testing.B) {
	tbl := &tempTable{name: "u", meta: &tableMeta{Indexes: []indexMeta{{Name: "code", Paths: []string{"/code"}, Unique: true}}}}
	for i := range 10000 {
		tbl.rows.insert(fmt.Sprint(i), fmt.Appendf(nil, `{"code":"c%d"}`, i))
	}
	var probe memoryUniqueProbe
	if err := probe.open(b.Context(), tbl); err != nil {
		b.Fatal(err)
	}
	doc := []byte(`{"code":"c9999"}`)
	b.ReportAllocs()
	for b.Loop() {
		if key, ok, err := probe.lookup("code", doc); err != nil || !ok || key != "9999" {
			b.Fatal(key, ok, err)
		}
	}
}
