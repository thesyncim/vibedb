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
	exec("UPDATE a SET score=NULL WHERE id=2")
	check("SELECT SUM(score) FROM a", 1, 512*(511-64)/2+30)
}
