package vibedb_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestDurableScanReductions(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "ranges")
	db, err := vibedb.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	exec := func(q string, args ...any) {
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE a (id INTEGER PRIMARY KEY, score INTEGER)")
	exec("CREATE TABLE b (id INTEGER PRIMARY KEY, score INTEGER)")
	exec("INSERT INTO b (id,score) VALUES (19,99),(20,-1),(499,18),(500,77)")
	for i := 0; i < 512; i += 64 {
		args := make([]any, 128)
		for j := 0; j < 64; j++ {
			args[2*j] = i + j
			args[2*j+1] = i + j - 32
		}
		exec("INSERT INTO a (id,score) VALUES (?,?)"+strings.Repeat(",(?,?)", 63), args...)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = vibedb.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	check := func(sql string, n int, total int64, args ...any) {
		t.Helper()
		p, err := db.Prepare(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		var rows vibedb.Cursor
		for range 3 {
			if err := p.QueryInto(ctx, args, &rows); err != nil {
				t.Fatal(err)
			}
			var count int
			var sum int64
			for rows.Next() {
				x, ok := rows.Cell(0).Int64()
				if !ok {
					t.Fatal(sql)
				}
				count++
				sum += x
			}
			if err := rows.Close(); err != nil || count != n || sum != total {
				t.Fatalf("%s got %d rows sum %d err %v", sql, count, sum, err)
			}
		}
	}
	check("SELECT score FROM a WHERE id>=20 AND id<500", 480, 480*(20+499-64)/2)
	check("SELECT SUM(score) FROM a", 1, 512*(511-64)/2)
	check("SELECT b.score FROM a JOIN b ON a.id=b.id WHERE a.id>=? AND b.id<?", 2, 17, 20, 500)
	check("SELECT b.score FROM a LEFT JOIN b ON a.id=b.id WHERE a.id>=19 AND a.id<=20", 2, 98)
	check("SELECT y.score FROM a x JOIN a y ON x.id=y.id WHERE x.id>20 AND x.id<=22", 2, -21)
	check("SELECT y.score,x.id FROM a x JOIN a y ON y.id=x.id WHERE y.id>=? AND x.id<?", 2, -21, 21, 23)
	check("SELECT y.score FROM a x JOIN a y ON x.id=y.id WHERE x.id>=? AND y.id<?", 0, 0, 23, 21)
	exec("INSERT INTO b (id,score) VALUES (21,-1)")
	check("SELECT y.id FROM b x JOIN b y ON x.score=y.score WHERE x.score>=-1 AND x.score<0", 4, 82)
	exec("UPDATE a SET score=NULL WHERE id=2")
	check("SELECT SUM(score) FROM a", 1, 512*(511-64)/2+30)

	// The prepared join must observe the replacement table's key contract.
	p, err := db.Prepare(ctx, "SELECT y.score FROM a x JOIN a y ON x.id=y.id WHERE x.id>=1 AND x.id<3")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	exec("DROP TABLE a")
	exec("CREATE TABLE a (id INTEGER, score INTEGER PRIMARY KEY)")
	exec("INSERT INTO a(id,score) VALUES (1,10),(1,20)")
	var rows vibedb.Cursor
	if err := p.QueryInto(ctx, nil, &rows); err != nil {
		t.Fatal(err)
	}
	var count int
	for rows.Next() {
		count++
	}
	if err := rows.Close(); err != nil || count != 4 {
		t.Fatalf("replacement table got %d rows: %v", count, err)
	}
}

func TestIndexedOverlaySplitReopen(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "indexed")
	db, err := vibedb.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE nums (id INTEGER PRIMARY KEY, label INTEGER NOT NULL)")
	exec("CREATE INDEX nums_label ON nums(label)")
	// Split the first bucket through its middle, so old slots move between buckets.
	const n = 512
	for start := 0; start < n; start += 64 {
		args := make([]any, 128)
		for j := 0; j < 64; j++ {
			id := (start+j)*73%n + 1
			args[2*j], args[2*j+1] = id, id*17%n
		}
		exec("INSERT INTO nums (id,label) VALUES (?,?)"+strings.Repeat(",(?,?)", 63), args...)
	}
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = vibedb.Open(file)
			if err != nil {
				t.Fatal(err)
			}
		}
		p, err := db.Prepare(ctx, "SELECT id FROM nums WHERE label=?")
		if err != nil {
			t.Fatal(err)
		}
		var rows vibedb.Cursor
		for id := 1; id <= n; id++ {
			if err := p.QueryInto(ctx, []any{id * 17 % n}, &rows); err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				t.Fatalf("pass %d missing %d", pass, id)
			}
			if got, ok := rows.Cell(0).Int64(); !ok || got != int64(id) || rows.Next() {
				t.Fatalf("pass %d expected only %d, got %d", pass, id, got)
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
		}
		p.Close()
	}
}
