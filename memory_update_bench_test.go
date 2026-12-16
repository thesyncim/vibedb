package vibedb_test

import (
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb"
)

func BenchmarkMemoryUpdatePoint(b *testing.B) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)", "INSERT INTO scores (id,score) VALUES (1,42)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	p, err := db.Prepare(ctx, "UPDATE scores SET score=? WHERE id=?")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var score int64 = 42
	args := []any{&score, 1}
	if _, err = p.Exec(ctx, args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		score ^= 1
		if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
			b.Fatal(r, err)
		}
	}
}

func BenchmarkMemoryForeignKey(b *testing.B) {
	for _, op := range []string{"insert", "move"} {
		b.Run(op, func(b *testing.B) {
			ctx := b.Context()
			db := vibedb.OpenMemory()
			defer db.Close()
			for _, q := range []string{
				"CREATE TABLE legal_cases (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
				"CREATE TABLE case_items (id INTEGER PRIMARY KEY, case_id TEXT NOT NULL REFERENCES legal_cases(id) ON DELETE CASCADE)",
				"INSERT INTO legal_cases (id,name) VALUES ('case_a','one'),('case_b','two')",
				"INSERT INTO case_items (id,case_id) VALUES (0,'case_a'),(1,'case_b'),(2,'case_a')",
			} {
				if _, err := db.Exec(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
			var id int64 = 2
			q := "INSERT INTO case_items (id,case_id) VALUES (?,?)"
			args := []any{&id, "case_a"}
			if op == "move" {
				q = "UPDATE case_items SET case_id=? WHERE id=2"
				args = args[:1]
			}
			p, err := db.Prepare(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			run := func() {
				id++
				if op == "move" {
					if id&1 == 1 {
						args[0] = "case_b"
					} else {
						args[0] = "case_a"
					}
				}
				if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
					b.Fatal(r, err)
				}
			}
			run()
			b.ReportAllocs()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for b.Loop() {
				run()
			}
			runtime.ReadMemStats(&after)
			b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(b.N), "mallocs/row")
		})
	}
}
