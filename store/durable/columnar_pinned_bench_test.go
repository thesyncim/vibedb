package durable

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// BenchmarkColumnarPinnedRewrite holds a snapshot across each block of 32
// physical commits. The first edit must detach the snapshot's router.
func BenchmarkColumnarPinnedRewrite(b *testing.B) {
	benchmarkPinnedRewrite(b, false)
}
func BenchmarkColumnarSnapshotReadback(b *testing.B) {
	benchmarkPinnedRewrite(b, true)
}
func benchmarkPinnedRewrite(b *testing.B, readback bool) {
	f, err := os.CreateTemp(b.TempDir(), "pinned")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	table, err := Create(f, Options{Durability: DurabilitySync})
	if err != nil {
		b.Fatal(err)
	}
	defer table.Close()
	keys, batch := buildColumnarTestBatch(0, 50)
	defer columnbatch.PutBatch(batch)
	write := func() {
		batch.Cols[1].I64[0]++
		if err := table.PutColumnarBatch(keys, batch); err != nil {
			b.Fatal(err)
		}
	}
	write()
	write()
	var snap Snapshot
	defer snap.Close()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var want int64
	before := table.cache.Stats().PageReads
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		if i%32 == 0 {
			want = batch.Cols[1].I64[0]
			if err := table.SnapshotInto(&snap); err != nil {
				b.Fatal(err)
			}
		}
		write()
		if readback {
			if found, err := snap.GetColumnarInto(keys[0], []int{1}, dst); err != nil || !found || dst.Cols[0].Int64(0) != want {
				b.Fatalf("snapshot found=%v err=%v", found, err)
			}
		}
		i++
	}
	if readback {
		b.ReportMetric(float64(table.cache.Stats().PageReads-before)/float64((i+31)/32), "reads/snapshot")
	}
}
