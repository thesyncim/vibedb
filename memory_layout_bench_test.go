package vibedb_test

import (
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

// BenchmarkMemoryBatchInsert measures one complete 16K-row load per op.
// Fixtures remain live at both heap samples. Use -cpu=1 and run in isolation.
func BenchmarkMemoryBatchInsert(b *testing.B) {
	const n, batch = 16384, 64
	for _, shape := range []string{"consecutive", "sparse", "text"} {
		b.Run(shape, func(b *testing.B) {
			db := vibedb.OpenMemory()
			defer db.Close()
			ctx := b.Context()
			typ := "INTEGER"
			if shape == "text" {
				typ = "TEXT"
			}
			if _, err := db.Exec(ctx, "CREATE TABLE scores (id "+typ+" PRIMARY KEY,score INTEGER NOT NULL,team TEXT NOT NULL)"); err != nil {
				b.Fatal(err)
			}
			stmt, err := db.Prepare(ctx, "INSERT INTO scores(id,score,team) VALUES (?,?,?)"+strings.Repeat(",(?,?,?)", batch-1))
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			args := make([]any, n*3)
			teams := [...]string{"blue", "gold", "teal", "pink"}
			for i := range n {
				id := i + 1
				switch shape {
				case "consecutive":
					args[i*3] = id
				case "sparse":
					args[i*3] = id * 997
				case "text":
					args[i*3] = "item-" + strconv.Itoa(id)
				}
				args[i*3+1], args[i*3+2] = id%997, teams[id%4]
			}
			sample := func() (int64, int64) {
				runtime.GC()
				runtime.GC()
				m := [...]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/scan/heap:bytes"}}
				metrics.Read(m[:])
				return int64(m[0].Value.Uint64()), int64(m[1].Value.Uint64())
			}
			heap, scan := sample()
			b.ReportAllocs()
			loaded := false
			for b.Loop() {
				if loaded {
					b.StopTimer()
					if _, err := db.Exec(ctx, "TRUNCATE TABLE scores"); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
				for at := 0; at < len(args); at += 3 * batch {
					if r, err := stmt.Exec(ctx, args[at:at+3*batch]); err != nil || r.RowsAffected != batch {
						b.Fatalf("insert %d: %v", r.RowsAffected, err)
					}
				}
				loaded = true
			}
			h, s := sample()
			runtime.KeepAlive(args)
			b.ReportMetric(float64(h-heap)/n, "heap-B/row")
			b.ReportMetric(float64(s-scan)/n, "scan-B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
			rows, err := db.Query(ctx, "SELECT COUNT(*) FROM scores")
			if err != nil {
				b.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next() {
				b.Fatal("no count")
			}
			if count, ok := rows.Cell(0).Int64(); !ok || count != n {
				b.Fatalf("loaded %d rows", count)
			}
		})
	}
}
