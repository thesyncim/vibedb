package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func BenchmarkSota6MutationPrefix(b *testing.B) {
	queries := []string{
		"SELECT id FROM orders WHERE id = $1",
		"  update orders set qty = $1 where id = $2",
		"DELETE FROM orders WHERE id = $1",
		"insert into orders values ($1, $2)",
	}
	b.ReportAllocs()
	for b.Loop() {
		hits := 0
		for _, q := range queries {
			if mutationPrefix(q) {
				hits++
			}
		}
		if hits != 3 {
			b.Fatal(hits)
		}
	}
}

func BenchmarkSota6FKCommitWritesLookup(b *testing.B) {
	db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "fk.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT)",
		"CREATE TABLE children (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(id) ON UPDATE CASCADE ON DELETE CASCADE)",
		"INSERT INTO parents VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')",
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	stmt, err := db.Prepare("INSERT INTO children VALUES ($1, $2)")
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var id int64
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		id++
		if _, err := stmt.Exec(id, (id%4)+1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota6FKChildInsertTx(b *testing.B) {
	db, err := sql.Open("vibedb", filepath.Join(b.TempDir(), "fktx.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT UNIQUE)",
		"CREATE TABLE children (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(id) ON DELETE CASCADE)",
		"INSERT INTO parents VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')",
	} {
		if _, err := db.Exec(q); err != nil {
			b.Fatal(q, err)
		}
	}
	var id int64
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		id++
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO children VALUES ($1, $2)", id, (id%4)+1); err != nil {
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota6FKPlanUniqueCheck1Row(b *testing.B) {
	p := newFKMutationPlan(nil, nil, ExprEnv{})
	defer p.close()
	tbl := &tempTable{
		name: "u",
		meta: &tableMeta{
			Indexes: []indexMeta{{Name: "u_code", Paths: []string{"/code"}, Unique: true}},
		},
	}
	p.recordEdit("u", "1", nil, []byte(`{"id":1,"code":"abc"}`), false, false)
	b.ReportAllocs()
	for b.Loop() {
		if err := p.validateUniqueOverlay(tbl); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota6FKPlanUniqueCheck4Rows(b *testing.B) {
	p := newFKMutationPlan(nil, nil, ExprEnv{})
	defer p.close()
	tbl := &tempTable{
		name: "u",
		meta: &tableMeta{
			Indexes: []indexMeta{{Name: "u_code", Paths: []string{"/code"}, Unique: true}},
		},
	}
	p.recordEdit("u", "1", nil, []byte(`{"id":1,"code":"a"}`), false, false)
	p.recordEdit("u", "2", nil, []byte(`{"id":2,"code":"b"}`), false, false)
	p.recordEdit("u", "3", nil, []byte(`{"id":3,"code":"c"}`), false, false)
	p.recordEdit("u", "4", nil, []byte(`{"id":4,"code":"d"}`), false, false)
	b.ReportAllocs()
	for b.Loop() {
		if err := p.validateUniqueOverlay(tbl); err != nil {
			b.Fatal(err)
		}
	}
}
