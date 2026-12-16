package vibedb_test

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"runtime"
	"runtime/metrics"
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
		for _, index := range []string{"primary", "team"} {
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
					if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team TEXT NOT NULL)"); err != nil {
						b.Fatal(err)
					}
					if index == "team" {
						if _, err := db.Exec(ctx, "CREATE INDEX scores_by_team ON scores(team)"); err != nil {
							b.Fatal(err)
						}
					}
					emptyHeap, emptyScan := nativeRowHeap()
					loadNativeRows(b, db, n)
					liveHeap, liveScan := nativeRowHeap()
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
					b.Run("read", func(b *testing.B) {
						p, err := db.Prepare(ctx, "SELECT score FROM scores WHERE id=?")
						if err != nil {
							b.Fatal(err)
						}
						defer p.Close()
						var id int64
						var rows vibedb.Cursor
						args := []any{&id}
						read := func() {
							id = (id+8190)%int64(n) + 1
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
						b.ReportMetric(float64(liveHeap-emptyHeap)/float64(n), "heap-B/row")
						b.ReportMetric(float64(liveScan-emptyScan)/float64(n), "scan-B/row")
						if dir != "" {
							b.ReportMetric(float64(size)/float64(n), "file-B/row")
						}
					})
					b.Run("update", func(b *testing.B) {
						p, err := db.Prepare(ctx, "UPDATE scores SET score=? WHERE id=?")
						if err != nil {
							b.Fatal(err)
						}
						defer p.Close()
						var id, score int64
						args := []any{&score, &id}
						update := func() {
							id = (id+8190)%int64(n) + 1
							score = (score + 1) % 997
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
					})
				})
			}
		}
	}
}

func nativeRowHeap() (int64, int64) {
	runtime.GC()
	runtime.GC()
	s := [...]metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/scan/heap:bytes"}}
	metrics.Read(s[:])
	return int64(s[0].Value.Uint64()), int64(s[1].Value.Uint64())
}

func loadNativeRows(b *testing.B, db *vibedb.Session, n int) {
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
			args[3*i], args[3*i+1], args[3*i+2] = id, id%997, teams[id%4]
		}
		if r, err := stmt.Exec(ctx, args); err != nil || r.RowsAffected != batch {
			b.Fatalf("load %d: %v", r.RowsAffected, err)
		}
	}
}
