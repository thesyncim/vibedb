package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
	"os"
	"testing"
)

func TestColumnarImageCheckpoint(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{Durability: DurabilitySync, ColumnarCols: columnarBatchTestCols()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s := c.TrackImageSplits()
	defer c.StopImageSplits(s)
	p := c.ImagePosition()
	s.Acknowledge(p)
	if err = c.Update(func(b *WriteBatch) error { return b.Put([]byte("k"), []byte(`{"seq":1}`)) }); err != nil {
		t.Fatal(err)
	}
	if err = c.Flush(); err != nil {
		t.Fatal(err)
	}
	end := c.ImagePosition()
	if end.Offset != 0 || end.Header.BaseGeneration == p.Header.BaseGeneration {
		t.Fatalf("expected recycle before=%+v after=%+v", p, end)
	}
	var d storeio.ImageDelta
	got, err := c.AppendSplitImage(&d, "table", p, p, s, storeio.TxnMarkerHeader{})
	if err != nil || got.Sequence != end.Sequence || got.Generation != end.Generation || len(d) == 0 {
		t.Fatal(got, err)
	}
}

func TestParkedImageReleasedOnTableClose(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "park")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Create(f, Options{Durability: DurabilitySync, ColumnarCols: columnarBatchTestCols()})
	if err != nil {
		t.Fatal(err)
	}
	s := c.TrackImageSplits()
	key := [32]byte{1}
	if !s.Park(key) {
		t.Fatal("park")
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if s.Claim(key, key) || c.imageSplit.Load() != nil {
		t.Fatal("parked owner survived table close")
	}
}

// Compare identical standalone journals. Exclude file creation, writes and
// teardown so the measurement includes only catalog recovery and its fences.
func BenchmarkPublisherReplayWindow(b *testing.B) {
	for _, mode := range []string{"fold", "retain"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				dir := b.TempDir()
				f, err := os.Create(dir + "/" + collectionFilename(b, "items"))
				if err != nil {
					b.Fatal(err)
				}
				opts := Options{Durability: DurabilitySync}
				c, err := Create(f, opts)
				if err != nil {
					b.Fatal(err)
				}
				for i := range 16 {
					if err = c.Update(func(w *WriteBatch) error { return w.Put([]byte{byte('a' + i)}, []byte(`{"n":1}`)) }); err != nil {
						b.Fatal(err)
					}
				}
				pos := c.ImagePosition()
				if pos.Offset == 0 {
					b.Fatal("no live journal")
				}
				if err = c.closeResources(); err != nil {
					b.Fatal(err)
				}
				requests := []TransactionTableOpen{{File: f, Options: opts}}
				if mode == "retain" {
					requests[0].RetainJournal = func(id [16]byte, base, seq uint64) bool {
						return id == pos.Header.JournalID && base == pos.Header.BaseGeneration && seq == pos.Header.BaseSequence
					}
				}
				b.StartTimer()
				tables, log, err := OpenTablesWithTransactions(dir, TxnLogOptions{}, requests)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if tables[0].Generation() != pos.Generation || tables[0].LiveReplayWindow() != (mode == "retain") {
					b.Fatal("unexpected recovered window", tables[0].ImagePosition(), pos)
				}
				if err = tables[0].Close(); err != nil {
					b.Fatal(err)
				}
				if log != nil {
					if err = log.Close(); err != nil {
						b.Fatal(err)
					}
				}
				if err = f.Close(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}
