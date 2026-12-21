package durable

import (
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// BenchmarkColumnarPinnedRewrite holds a snapshot across each block of 32
// physical commits. The first edit must detach the snapshot's router.
func BenchmarkColumnarPinnedRewrite(b *testing.B) {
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
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		if i%32 == 0 {
			if err := table.SnapshotInto(&snap); err != nil {
				b.Fatal(err)
			}
		}
		write()
		i++
	}
}
