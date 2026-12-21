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
		panic("usage: dense path idle|base|indexed|grouped|read|queries")
	}
	// Include process initialization in RSS even for the no-open baseline.
	if os.Args[2] == "idle" {
		return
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
	// Match the unsigned xorshift32 Fisher-Yates workload in sqlite-point.c.
	if os.Getenv("DENSE_SHUFFLE") == "random" {
		x := uint32(42)
		for i := n; i > 1; i-- {
			x ^= x << 13
			x ^= x >> 17
			x ^= x << 5
			j := 1 + int(x%uint32(i))
			labels[i], labels[j] = labels[j], labels[i]
		}
	}
	switch os.Args[2] {
	case "base", "indexed", "grouped":
		_, err = db.Exec(ctx, "CREATE TABLE scores(id INTEGER PRIMARY KEY,score INTEGER NOT NULL,team TEXT NOT NULL)")
		must(err)
		if os.Args[2] != "base" {
			_, err = db.Exec(ctx, "CREATE INDEX scores_by_team ON scores(team)")
			must(err)
		}
		grouped := os.Args[2] == "grouped"
		batch := 64
		if grouped {
			batch = 16
		}
		p, err := db.Prepare(ctx, "INSERT INTO scores(id,score,team) VALUES (?,?,?)"+strings.Repeat(",(?,?,?)", batch-1))
		must(err)
		defer p.Close()
		args := make([]any, 3*batch)
		measure := os.Getenv("DENSE_ALLOCS") == "1"
		var before, after runtime.MemStats
		var mallocs, allocated, zero uint64
		var commitMallocs, commitBytes, commitZero uint64
		start := time.Now()
		for i := 1; i <= n; i += batch {
			if grouped && (i-1)%64 == 0 {
				must(db.Begin(ctx, vibedb.TxOptions{}))
			}
			for k := 0; k < batch; k++ {
				id := i + k
				args[k*3], args[k*3+1], args[k*3+2] = id, id%997, labels[id]
			}
			if measure {
				runtime.ReadMemStats(&before)
			}
			res, err := p.Exec(ctx, args)
			if measure {
				runtime.ReadMemStats(&after)
				mallocs += after.Mallocs - before.Mallocs
				allocated += after.TotalAlloc - before.TotalAlloc
				if after.Mallocs == before.Mallocs {
					zero++
				}
			}
			must(err)
			if grouped && (i+batch-1)%64 == 0 {
				if measure {
					runtime.ReadMemStats(&before)
				}
				must(db.Commit(ctx))
				if measure {
					runtime.ReadMemStats(&after)
					commitMallocs += after.Mallocs - before.Mallocs
					commitBytes += after.TotalAlloc - before.TotalAlloc
					if after.Mallocs == before.Mallocs {
						commitZero++
					}
				}
			}
			if int(res.RowsAffected) != batch {
				panic(i)
			}
		}
		if measure {
			fmt.Printf("exec %d calls %d mallocs %d bytes %d zero-alloc calls\n", n/batch, mallocs, allocated, zero)
			if grouped {
				fmt.Printf("commit %d calls %d mallocs %d bytes %d zero-alloc calls\n", n/64, commitMallocs, commitBytes, commitZero)
			}
		} else {
			fmt.Println("load", time.Since(start))
		}
	case "queries":
		for _, q := range []struct {
			name, sql string
			count     int
		}{
			{"range", "SELECT score FROM scores WHERE id >= 4001 AND id < 4129", 128},
			{"join", "SELECT b.score FROM scores AS a JOIN scores AS b ON a.id=b.id WHERE a.id >= 4001 AND a.id < 4129", 128},
			{"sum", "SELECT SUM(score) FROM scores", 1},
		} {
			p, err := db.Prepare(ctx, q.sql)
			must(err)
			var rows vibedb.Cursor
			var a, b runtime.MemStats
			var start time.Time
			var want int64
			lo, hi := 4001, 4128
			if q.name == "sum" {
				lo, hi = 1, n
			}
			for i := lo; i <= hi; i++ {
				want += int64(i % 997)
			}
			runs := 32
			if os.Getenv("DENSE_LONG") == "1" {
				runs = 40000
				if q.name == "sum" {
					runs = 500
				}
			}
			for i := -2; i < runs; i++ {
				if i == 0 {
					runtime.ReadMemStats(&a)
					start = time.Now()
				}
				must(p.QueryInto(ctx, nil, &rows))
				var total int64
				count := 0
				for rows.Next() {
					x, ok := rows.Cell(0).Int64()
					if !ok {
						panic(q.name)
					}
					total += x
					count++
				}
				must(rows.Close())
				if count != q.count || total != want {
					panic(fmt.Sprintf("%s count=%d total=%d want=%d", q.name, count, total, want))
				}
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&b)
			fmt.Println(q.name, elapsed/time.Duration(runs), b.Mallocs-a.Mallocs, "mallocs", b.TotalAlloc-a.TotalAlloc, "allocated bytes in", runs, "queries")
			p.Close()
		}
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
		panic("use base, indexed, grouped, queries or read")
	}
}
