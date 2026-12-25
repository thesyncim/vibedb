package durable

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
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
	for _, mode := range []string{"fold", "retain", "prefix-fold", "prefix-retain", "batch-fold", "batch-retain", "overlap-fold", "overlap-retain"} {
		b.Run(mode, func(b *testing.B) {
			prefix := mode == "prefix-fold" || mode == "prefix-retain"
			overlap := mode == "overlap-fold" || mode == "overlap-retain"
			batch := overlap || mode == "batch-fold" || mode == "batch-retain"
			retain := mode == "overlap-retain" || mode == "retain" || mode == "prefix-retain" || mode == "batch-retain"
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
					if (prefix || batch) && i == 8 {
						checkpointPublisherPrefix(b, c)
					}
					if prefix {
						if _, err = c.Put([]byte{byte('a' + i)}, []byte(`{"n":1}`)); err != nil {
							b.Fatal(err)
						}
						continue
					}
					if err = c.Update(func(w *WriteBatch) error {
						if overlap && i < 8 {
							if err := w.Put([]byte("extra"), []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
								return err
							}
						} else if batch && i == 7 {
							if err := w.Put([]byte("extra"), []byte(`{"n":2}`)); err != nil {
								return err
							}
						}
						return w.Put([]byte{byte('a' + i)}, []byte(`{"n":1}`))
					}); err != nil {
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
				// Full replay of covered puts can advance the physical generation.
				if batch && tables[0].Len() != 17 {
					b.Fatal("incomplete batch", tables[0].Len())
				}
				if (!(batch && !retain) && tables[0].Generation() != pos.Generation) || tables[0].LiveReplayWindow() != retain {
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
// journal. A single-entry batch is indivisible. A multi-entry batch
// at the root must match every entry before recovery may skip it.
func TestPublisherReplayPressurePrefix(t *testing.T) {
	for _, name := range []string{"point", "single", "multi", "overlap", "partial"} {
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
			switch name {
			case "single", "multi", "overlap":
				if err := c.Update(func(w *WriteBatch) error {
					if err := w.Put([]byte("a"), []byte(`{"n":1}`)); err != nil {
						return err
					}
					if name != "single" {
						return w.Put([]byte("z"), []byte(`{"n":2}`))
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if name == "overlap" {
					if err := c.Update(func(w *WriteBatch) error {
						if err := w.Delete([]byte("z")); err != nil {
							return err
						}
						return w.Put([]byte("a"), []byte(`{"n":3}`))
					}); err != nil {
						t.Fatal(err)
					}
					put("a")
				}
			case "partial":
				// Model a smaller process checkpointing just the first row
				// of a two-entry record during sequential recovery.
				entries := []storeio.RecoveryBatchEntry{
					{Kind: storeio.RecoveryRecordKindPut, Key: []byte("a"), Value: []byte(`{"n":1}`)},
					{Kind: storeio.RecoveryRecordKindPut, Key: []byte("z"), Value: []byte(`{"n":2}`)},
				}
				if _, err := c.journal.AppendBatch(c.Generation()+1, entries); err != nil {
					t.Fatal(err)
				}
				if err := c.journal.Sync(c.journalPowerSafe); err != nil {
					t.Fatal(err)
				}
				c.journalReplaying = true
				put("a")
				c.journalReplaying = false
			default:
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
				if c.LiveReplayWindow() == (name == "partial") {
					t.Fatalf("restart %d live=%v pos=%+v", i, c.LiveReplayWindow(), c.ImagePosition())
				}
				for _, k := range []string{"a", "b", "c"}[:2+i] {
					if v, ok, err := c.AppendRaw(nil, []byte(k)); err != nil || !ok || string(v) != `{"n":1}` {
						t.Fatal(i, k, string(v), ok, err)
					}
				}
				if name == "overlap" {
					if _, ok, err := c.AppendRaw(nil, []byte("z")); ok || err != nil {
						t.Fatal("deleted row visible", ok, err)
					}
				}
				if name == "multi" || name == "partial" {
					if v, ok, err := c.AppendRaw(nil, []byte("z")); err != nil || !ok || string(v) != `{"n":2}` {
						t.Fatal("missing second entry", i, string(v), ok, err)
					}
				}
				if name == "partial" {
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

func TestPublisherBatchRootVerification(t *testing.T) {
	c, _ := openBatchTable(t, Options{Durability: DurabilitySync})
	if _, err := c.Put([]byte("a"), []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	entries := []storeio.RecoveryBatchEntry{
		{Kind: storeio.RecoveryRecordKindPut, Key: []byte("a"), Value: []byte(`{"n":1}`)},
		{Kind: storeio.RecoveryRecordKindDelete, Key: []byte("z")},
	}
	matches := func(entries []storeio.RecoveryBatchEntry) bool {
		var d recoveryDifferences
		defer d.release()
		for _, e := range entries {
			if !c.verifyCoveredEntry(&d, e.Kind, e.Key, e.Value) {
				return false
			}
		}
		return d.count == 0
	}
	if !matches(entries) {
		t.Fatal("matching batch rejected")
	}
	entries[1].Key = []byte("a")
	if matches(entries[1:]) {
		t.Fatal("surviving delete accepted")
	}
	entries[0].Value = []byte(`{"n":2}`)
	if matches(entries[:1]) {
		t.Fatal("wrong value accepted")
	}
}

func TestRecoveryDifferencesCollisionAndCapacity(t *testing.T) {
	var d recoveryDifferences
	defer d.release()
	run := func() {
		// Force collisions, a repeated mismatch and removal from the
		// middle of the chain. Replay reuses the input bytes.
		key := [1]byte{'a'}
		for _, k := range []byte("abcb") {
			key[0] = k
			if !d.observe(0, key[:], false) {
				t.Fatal("unexpected pressure")
			}
		}
		if d.count != 3 {
			t.Fatal(d.count)
		}
		for i, k := range []byte("bac") {
			key[0] = k
			if !d.observe(0, key[:], true) || d.count != 2-i {
				t.Fatal(k, d.count)
			}
		}
		if d.used != 0 {
			t.Fatal("space not reclaimed")
		}
	}
	if n := alloctest.PerRun(100, run); n != 0 {
		t.Fatal(n)
	}
	full := make([]byte, len(d.data)-4)
	if !d.observe(0, full, false) || d.observe(1, []byte("x"), false) || d.count != 1 {
		t.Fatal("capacity")
	}
	if !d.observe(0, full, true) || d.count != 0 {
		t.Fatal("lost key on overflow")
	}
}
