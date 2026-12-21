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
