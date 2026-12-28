package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openBufferedJournalWALRingTable(t *testing.T) (*Table, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "walring-buffered.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Durability:      DurabilityBufferedVisible,
		RecoveryJournal: true,
	}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		walRings.Delete(tbl)
		_ = tbl.Close()
		_ = f.Close()
	})
	return tbl, path
}

func TestWALRingBufferedVisibleAwaitsJournalTicket(t *testing.T) {
	tbl, _ := openBufferedJournalWALRingTable(t)

	for _, mode := range []string{"direct", "contended"} {
		t.Run(mode, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var hooked atomic.Bool
			var syncFinished atomic.Bool
			recoveryJournalGroupBeforeSyncHook = func(uint64) {
				if hooked.CompareAndSwap(false, true) {
					close(entered)
					<-release
					syncFinished.Store(true)
				}
			}
			defer func() { recoveryJournalGroupBeforeSyncHook = nil }()

			done := make(chan struct{})
			before := tbl.Stats().JournalSyncs
			go func() {
				defer close(done)
				if mode == "direct" {
					entries := []TypedInsertEntry{
						{Key: []byte("d-02"), Doc: []byte(`{"v":2}`), Before: tbl.Generation()},
						{Key: []byte("d-01"), Doc: []byte(`{"v":1}`), Before: tbl.Generation()},
					}
					pub := make([]bool, len(entries))
					errs := make([]error, len(entries))
					tbl.SubmitTypedInsertBatch(entries, pub, errs)
					for i := range entries {
						if !pub[i] || errs[i] != nil {
							t.Errorf("direct entry %d: pub=%v err=%v", i, pub[i], errs[i])
						}
					}
					return
				}
				// Force contended walRing leader/follower path by holding leaderState active.
				ring := tbl.getOrCreateWALRing()
				ring.leaderState.Store(-1)
				defer ring.leaderState.Store(0)
				var wg sync.WaitGroup
				for w := range 4 {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						entries := []TypedInsertEntry{
							{Key: fmt.Appendf(nil, "c-%02d-b", w), Doc: fmt.Appendf(nil, `{"w":%d}`, w), Before: tbl.Generation()},
							{Key: fmt.Appendf(nil, "c-%02d-a", w), Doc: fmt.Appendf(nil, `{"w":%d}`, w), Before: tbl.Generation()},
						}
						pub := make([]bool, len(entries))
						errs := make([]error, len(entries))
						tbl.SubmitTypedInsertBatch(entries, pub, errs)
						for i := range entries {
							if !pub[i] || errs[i] != nil {
								t.Errorf("worker %d entry %d: pub=%v err=%v", w, i, pub[i], errs[i])
							}
						}
					}(w)
				}
				wg.Wait()
			}()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("timed out waiting for journal group sync hook")
			}

			// SubmitTypedInsertBatch must NOT return while the journal sync is held.
			select {
			case <-done:
				close(release)
				t.Fatal("SubmitTypedInsertBatch returned before journalGroupAwait completed")
			case <-time.After(25 * time.Millisecond):
			}

			close(release)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for SubmitTypedInsertBatch after releasing sync")
			}
			if !syncFinished.Load() {
				t.Fatal("sync hook did not finish before return")
			}
			if after := tbl.Stats().JournalSyncs; after <= before {
				t.Fatalf("JournalSyncs did not advance: before=%d after=%d", before, after)
			}
		})
	}
}

func TestWALRingDuplicateKeysPreserveFIFOOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "walring-dup-fifo.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync, RecoveryJournal: true}
	tbl, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	dupKey := []byte("dup-target")
	// Mix out-of-order distinct keys around many duplicates of dupKey so
	// unstable slices.SortFunc would reorder duplicates before our tie-breaker fix.
	const dups = 24
	entries := make([]TypedInsertEntry, 0, dups+8)
	for i := range 4 {
		entries = append(entries, TypedInsertEntry{
			Key:    fmt.Appendf(nil, "z-%02d", 4-i),
			Doc:    fmt.Appendf(nil, `{"z":%d}`, i),
			Before: tbl.Generation(),
		})
	}
	for i := range dups {
		entries = append(entries, TypedInsertEntry{
			Key:    dupKey,
			Doc:    fmt.Appendf(nil, `{"seq":%d}`, i),
			Before: tbl.Generation(),
		})
		if i%3 == 0 {
			entries = append(entries, TypedInsertEntry{
				Key:    binary.BigEndian.AppendUint64([]byte("m-"), uint64(dups-i)),
				Doc:    fmt.Appendf(nil, `{"m":%d}`, i),
				Before: tbl.Generation(),
			})
		}
	}
	for i := range 4 {
		entries = append(entries, TypedInsertEntry{
			Key:    fmt.Appendf(nil, "a-%02d", 4-i),
			Doc:    fmt.Appendf(nil, `{"a":%d}`, i),
			Before: tbl.Generation(),
		})
	}

	want := fmt.Appendf(nil, `{"seq":%d}`, dups-1)

	// 1. Direct uncontended path.
	pub := make([]bool, len(entries))
	errs := make([]error, len(entries))
	tbl.SubmitTypedInsertBatch(entries, pub, errs)
	for i := range entries {
		if !pub[i] || errs[i] != nil {
			t.Fatalf("direct entry %d: pub=%v err=%v", i, pub[i], errs[i])
		}
	}
	got, found, err := tbl.AppendRaw(nil, dupKey)
	if err != nil || !found || !bytes.Equal(got, want) {
		t.Fatalf("direct dupKey = %q (found=%v err=%v), want %q", got, found, err, want)
	}

	// 2. Queued flushWALRingBatch path (use fresh key).
	dupKey2 := []byte("dup-queued")
	ring := tbl.getOrCreateWALRing()
	slots := make([]*walRingSlot, 0, len(entries))
	order := make([]int, len(entries))
	for i, e := range entries {
		k := e.Key
		if bytes.Equal(k, dupKey) {
			k = dupKey2
		}
		s := ring.acquireSlot()
		s.key = s.keyBuf[:copy(s.keyBuf[:], k)]
		s.doc = s.docBuf[:copy(s.docBuf[:], e.Doc)]
		s.typedCols = nil
		s.before = tbl.Generation()
		s.published = false
		s.err = nil
		slots = append(slots, s)
		order[i] = i
	}
	ok := tbl.flushWALRingBatch(slots, order)
	for i, s := range slots {
		if !s.published || s.err != nil {
			t.Fatalf("queued slot %d: pub=%v err=%v", i, s.published, s.err)
		}
	}
	ring.releaseSlots(slots)
	if !ok {
		t.Fatal("flushWALRingBatch returned ok=false on valid batch")
	}

	got, found, err = tbl.AppendRaw(nil, dupKey2)
	if err != nil || !found || !bytes.Equal(got, want) {
		t.Fatalf("queued dupKey2 = %q (found=%v err=%v), want %q", got, found, err, want)
	}

	walRings.Delete(tbl)
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	rf, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rf.Close() }()
	reopened, err := Open(rf, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	for _, k := range [][]byte{dupKey, dupKey2} {
		got, found, err = reopened.AppendRaw(nil, k)
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("reopened %q = %q (found=%v err=%v), want %q", k, got, found, err, want)
		}
	}
}
