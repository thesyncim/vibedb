// Command dense runs one isolated process per stage for RSS comparisons.
package main

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/thesyncim/vibedb"
)

const n = 16384

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: dense path base|indexed|read")
	}
	ctx := context.Background()
	db, err := vibedb.Open(os.Args[1])
	must(err)
	defer func() { must(db.Close()) }()
	labels := make([]string, n+1)
	shuffle := os.Getenv("DENSE_SHUFFLE") == "1"
	for i := 1; i <= n; i++ {
		x := i
		if shuffle {
			x = 1 + ((i-1)*10007)%n
		}
		labels[i] = fmt.Sprintf("%04x", x)
	}
	switch os.Args[2] {
	case "base", "indexed":
		_, err = db.Exec(ctx, "CREATE TABLE scores(id INTEGER PRIMARY KEY,score INTEGER NOT NULL,team TEXT NOT NULL)")
		must(err)
		if os.Args[2] == "indexed" {
			_, err = db.Exec(ctx, "CREATE INDEX scores_by_team ON scores(team)")
			must(err)
		}
		p, err := db.Prepare(ctx, "INSERT INTO scores(id,score,team) VALUES (?,?,?)"+strings.Repeat(",(?,?,?)", 63))
		must(err)
		defer p.Close()
		args := make([]any, 192)
		start := time.Now()
		for i := 1; i <= n; i += 64 {
			for k := 0; k < 64; k++ {
				id := i + k
				args[k*3], args[k*3+1], args[k*3+2] = id, id%997, labels[id]
			}
			res, err := p.Exec(ctx, args)
			must(err)
			if res.RowsAffected != 64 {
				panic(i)
			}
		}
		fmt.Println("load", time.Since(start))
	case "read":
		for _, key := range []string{"id", "team"} {
			p, err := db.Prepare(ctx, "SELECT score FROM scores WHERE "+key+"=?")
			must(err)
			var id int64
			var label string
			var rows vibedb.Cursor
			args := []any{&id}
			if key == "team" {
				args[0] = &label
			}
			var a, b runtime.MemStats
			var start time.Time
			for i := -n; i < n; i++ {
				if i == 0 {
					runtime.ReadMemStats(&a)
					start = time.Now()
				}
				id = (id+8190)%n + 1
				label = labels[id]
				must(p.QueryInto(ctx, args, &rows))
				if !rows.Next() {
					panic(id)
				}
				if x, ok := rows.Cell(0).Int64(); !ok || x != id%997 {
					panic(id)
				}
				must(rows.Close())
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&b)
			fmt.Println(key, elapsed/n, b.Mallocs-a.Mallocs, "mallocs", b.TotalAlloc-a.TotalAlloc, "allocated bytes")
			p.Close()
		}
	default:
		panic("use base, indexed or read")
	}
}
