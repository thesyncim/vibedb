package vibedb_test

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

// BenchmarkNativeSQLRows separates per-operation allocations from memory
// retained by a populated session. Run one process at a time. Heap and scan
// deltas are process-wide estimates after GC, not total resident memory.
// File sizes include the catalog, journal and indexes after a clean close.
func BenchmarkNativeSQLRows(b *testing.B) {
	for _, mode := range []string{"memory", "file"} {
		for _, index := range []string{"primary", "team", "mutate", "text"} {
			for _, n := range []int{16384, 65536} {
				b.Run(fmt.Sprintf("%s/%s/%d", mode, index, n), func(b *testing.B) {
					ctx := b.Context()
					path := ":memory:"
					var dir string
					if mode == "file" {
						dir = b.TempDir()
						path = filepath.Join(dir, "scores.vdb")
					}
					db, err := vibedb.Open(path)
					if err != nil {
						b.Fatal(err)
					}
					defer func() {
						if db != nil {
							if err := db.Close(); err != nil {
								b.Error(err)
							}
						}
					}()
					keyType := "INTEGER"
					if index == "text" {
						keyType = "TEXT"
					}
					if _, err := db.Exec(ctx, "CREATE TABLE scores (id "+keyType+" PRIMARY KEY, score INTEGER NOT NULL, team TEXT NOT NULL)"); err != nil {
						b.Fatal(err)
					}
					if index == "team" || index == "mutate" {
						if _, err := db.Exec(ctx, "CREATE INDEX scores_by_team ON scores(team)"); err != nil {
							b.Fatal(err)
						}
					}
					empty := nativeRowMemory()
					loadNativeRows(b, db, n, index == "text")
					live := nativeRowMemory()
					var size int64
					if dir != "" {
						if err := db.Close(); err != nil {
							b.Fatal(err)
						}
						err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
							if err != nil || d.IsDir() {
								return err
							}
							info, err := d.Info()
							if err != nil {
								return err
							}
							size += info.Size()
							return nil
						})
						if err != nil {
							b.Fatal(err)
						}
						db, err = vibedb.Open(path)
						if err != nil {
							b.Fatal(err)
						}
					}
					c, err := db.Query(ctx, "SELECT COUNT(*) FROM scores")
					if err != nil {
						b.Fatal(err)
					}
					if !c.Next() {
						b.Fatal("missing count")
					}
					if got, ok := c.Cell(0).Int64(); !ok || got != int64(n) {
						b.Fatalf("loaded %d rows, want %d", got, n)
					}
					if err := c.Close(); err != nil {
						b.Fatal(err)
					}
					// Keep the caller's key fixture outside both the retained
					// memory measurement and the timed point operations.
					var keys []string
					if index == "text" {
						keys = make([]string, n+1)
						for i := 1; i <= n; i++ {
							keys[i] = "item-" + strconv.Itoa(i)
						}
					}
					b.Run("read", func(b *testing.B) {
						p, err := db.Prepare(ctx, "SELECT score FROM scores WHERE id=?")
						if err != nil {
							b.Fatal(err)
						}
						defer p.Close()
						var id int64
						var rows vibedb.Cursor
						args := []any{&id}
						var key string
						if keys != nil {
							args[0] = &key
						}
						read := func() {
							id = (id+8190)%int64(n) + 1
							if keys != nil {
								key = keys[id]
							}
							if err := p.QueryInto(ctx, args, &rows); err != nil {
								b.Fatal(err)
							}
							if !rows.Next() {
								b.Fatal("missing row")
							}
							if got, ok := rows.Cell(0).Int64(); !ok || got != id%997 {
								b.Fatalf("id %d got score %d", id, got)
							}
							if err := rows.Close(); err != nil {
								b.Fatal(err)
							}
						}
						read()
						b.ReportAllocs()
						for b.Loop() {
							read()
						}
						b.ReportMetric(float64(live.heap-empty.heap)/float64(n), "heap-B/row")
						b.ReportMetric(float64(live.scan-empty.scan)/float64(n), "scan-B/row")
						b.ReportMetric(float64(live.stacks), "stack-B")
						b.ReportMetric(float64(live.stacks-empty.stacks), "stack-delta-B")
						b.ReportMetric(float64(live.stackScan), "stack-scan-B")
						if dir != "" {
							b.ReportMetric(float64(size)/float64(n), "file-B/row")
						}
					})
					b.Run("update", func(b *testing.B) {
						sql := "UPDATE scores SET score=? WHERE id=?"
						if index == "mutate" {
							sql = "UPDATE scores SET team=? WHERE id=?"
						}
						p, err := db.Prepare(ctx, sql)
						if err != nil {
							b.Fatal(err)
						}
						defer p.Close()
						var id, score int64
						args := []any{&score, &id}
						teams := [...]string{"blue", "gold", "teal", "pink"}
						var label string
						if index == "mutate" {
							args[0] = &label
						}
						var pass, seen int
						var key string
						if keys != nil {
							args[1] = &key
						}
						update := func() {
							id = (id+8190)%int64(n) + 1
							if keys != nil {
								key = keys[id]
							}
							score = (score + 1) % 997
							if index == "mutate" {
								label = teams[(int(id)+1+pass)%len(teams)]
								seen++
								if seen == n {
									pass++
									seen = 0
								}
							}
							if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
								b.Fatalf("update %d: %v", r.RowsAffected, err)
							}
						}
						update()
						b.ReportAllocs()
						var before, after runtime.MemStats
						runtime.ReadMemStats(&before)
						for b.Loop() {
							update()
						}
						runtime.ReadMemStats(&after)
						b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(b.N), "mallocs/update")
						b.ReportMetric(float64(after.Mallocs-before.Mallocs), "total-mallocs")
						b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "total-alloc-B")
					})
				})
			}
		}
	}
}

type nativeMemorySample struct {
	heap, scan, stacks, stackScan int64
}

func nativeRowMemory() nativeMemorySample {
	runtime.GC()
	runtime.GC()
	s := [...]metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/scan/heap:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/gc/scan/stack:bytes"},
	}
	metrics.Read(s[:])
	return nativeMemorySample{
		heap: int64(s[0].Value.Uint64()), scan: int64(s[1].Value.Uint64()),
		stacks: int64(s[2].Value.Uint64()), stackScan: int64(s[3].Value.Uint64()),
	}
}

func loadNativeRows(b testing.TB, db *vibedb.Session, n int, text bool) {
	b.Helper()
	const batch = 64
	ctx := b.Context()
	stmt, err := db.Prepare(ctx, "INSERT INTO scores (id,score,team) VALUES (?,?,?)"+strings.Repeat(",(?,?,?)", batch-1))
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	teams := [...]string{"blue", "gold", "teal", "pink"}
	args := make([]any, batch*3)
	for start := 1; start <= n; start += batch {
		for i := range batch {
			id := start + i
			if text {
				args[3*i] = "item-" + strconv.Itoa(id)
			} else {
				args[3*i] = id
			}
			args[3*i+1], args[3*i+2] = id%997, teams[id%4]
		}
		if r, err := stmt.Exec(ctx, args); err != nil || r.RowsAffected != batch {
			b.Fatalf("load %d: %v", r.RowsAffected, err)
		}
	}
}
