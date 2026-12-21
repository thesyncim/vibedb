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
	for _, mode := range []string{"fold", "retain", "prefix-fold", "prefix-retain"} {
		b.Run(mode, func(b *testing.B) {
			prefix := mode == "prefix-fold" || mode == "prefix-retain"
			retain := mode == "retain" || mode == "prefix-retain"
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
					if prefix {
						if i == 8 {
							checkpointPublisherPrefix(b, c)
						}
						if _, err = c.Put([]byte{byte('a' + i)}, []byte(`{"n":1}`)); err != nil {
							b.Fatal(err)
						}
						continue
					}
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
				if retain {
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
				if tables[0].Generation() != pos.Generation || tables[0].LiveReplayWindow() != retain {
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

// Use the physical checkpoint path that leaves the journal intact
// when staging pressure forces a checkpoint during private replay.
func checkpointPublisherPrefix(t testing.TB, c *Table) {
	t.Helper()
	c.writer.Lock()
	defer c.writer.Unlock()
	c.journalReplaying = true
	defer func() { c.journalReplaying = false }()
	if err := c.checkpointBufferedLocked(); err != nil {
		t.Fatal(err)
	}
	if c.committer.DurableGeneration() <= c.journal.BaseGeneration() {
		t.Fatal("no durable prefix")
	}
}

// A crash can leave a pressure checkpoint partway through an intact
// journal. Only whole point generations can be skipped unconditionally.
func TestPublisherReplayPressurePrefix(t *testing.T) {
	for _, batch := range []bool{false, true} {
		name := "point"
		if batch {
			name = "batch"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := os.Create(dir + "/" + collectionFilename(t, "items"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			opts := Options{Durability: DurabilitySync}
			c, err := Create(f, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if c != nil {
					_ = c.Close()
				}
			}()
			put := func(k string) {
				if _, err := c.Put([]byte(k), []byte(`{"n":1}`)); err != nil {
					t.Fatal(err)
				}
			}
			if batch {
				if err := c.Update(func(w *WriteBatch) error { return w.Put([]byte("a"), []byte(`{"n":1}`)) }); err != nil {
					t.Fatal(err)
				}
			} else {
				put("a")
			}
			base := c.ImagePosition().Header
			checkpointPublisherPrefix(t, c)
			put("b")
			for i := range 2 {
				pos := c.ImagePosition()
				if pos.Header.BaseGeneration != base.BaseGeneration || pos.Offset == 0 {
					t.Fatal("window recycled", pos)
				}
				if err = c.closeResources(); err != nil {
					t.Fatal(err)
				}
				c = nil
				tables, log, err := OpenTablesWithTransactions(dir, TxnLogOptions{}, []TransactionTableOpen{{File: f, Options: opts, RetainJournal: func(id [16]byte, g, s uint64) bool {
					return id == base.JournalID && g == base.BaseGeneration && s == base.BaseSequence
				}}})
				if err != nil {
					t.Fatal(err)
				}
				if log != nil {
					defer log.Close()
				}
				c = tables[0]
				if c.LiveReplayWindow() == batch {
					t.Fatalf("restart %d live=%v pos=%+v", i, c.LiveReplayWindow(), c.ImagePosition())
				}
				for _, k := range []string{"a", "b", "c"}[:2+i] {
					if v, ok, err := c.AppendRaw(nil, []byte(k)); err != nil || !ok || string(v) != `{"n":1}` {
						t.Fatal(i, k, string(v), ok, err)
					}
				}
				if batch {
					return
				}
				if got := c.ImagePosition(); got.Offset != pos.Offset || got.Generation != pos.Generation || got.Header.BaseSequence != base.BaseSequence {
					t.Fatal("lost history", got, pos)
				}
				if i == 0 {
					put("c")
				}
			}
		})
	}
}
