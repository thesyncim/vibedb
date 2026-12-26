package durable

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// Snapshots taken all along stay exact while the writes behind them fill
// several windows, and a window goes once its last reader does.
func TestOverlayWindowsOutliveTheirReaders(t *testing.T) {
	const keys, batchRows = 3000, 64
	batches := 3000
	if testing.Short() {
		batches = 1700
	}
	key := func(at int) []byte { return fmt.Appendf(nil, "k%05d", at) }
	pad := strings.Repeat("window", 50)
	docs := map[string][]byte{}
	want := make([]int, keys)
	for at := range keys {
		docs[string(key(at))] = fmt.Appendf(nil, `{"id":%d,"version":0,"words":%q}`, at, pad)
	}
	table := buildIndexedPrimaryFile(t, t.TempDir(), "windows-*", docs, Options{Durability: DurabilitySync, MaxBatchDocuments: batchRows})
	defer table.Close()

	var stop atomic.Bool
	var readers sync.WaitGroup
	for seed := range 3 {
		readers.Go(func() {
			rng := rand.New(rand.NewPCG(7, uint64(seed)))
			seen := make([]int, keys)
			var buffer []byte
			for !stop.Load() {
				at := rng.IntN(keys)
				got, found, err := table.AppendRaw(buffer[:0], key(at))
				var id, version int
				if err == nil {
					_, err = fmt.Sscanf(string(got), `{"id":%d,"version":%d,`, &id, &version)
				}
				if err != nil || !found || id != at || version < seen[at] {
					t.Errorf("row %d = %q, %t, %v; it was at version %d", at, got, found, err, seen[at])
					return
				}
				seen[at], buffer = version, got
			}
		})
	}
	defer func() { stop.Store(true); readers.Wait() }()

	type held struct {
		snapshot Snapshot
		rows     []int
		until    int
	}
	check := func(h *held) {
		t.Helper()
		at := 0
		if err := h.snapshot.RangeRaw(func(k, v []byte) error {
			doc := fmt.Sprintf(`{"id":%d,"version":%d,"words":%q}`, at, h.rows[at], pad)
			if string(k) != string(key(at)) || string(v) != doc {
				return fmt.Errorf("row %q is %q, want %q", k, v, doc)
			}
			at++
			return nil
		}); err != nil || at != keys {
			t.Fatalf("%d rows of %d: %v", at, keys, err)
		}
		for at := range keys / 10 {
			got, _, err := h.snapshot.AppendRaw(nil, key(at*10))
			if doc := fmt.Sprintf(`{"id":%d,"version":%d,"words":%q}`, at*10, h.rows[at*10], pad); err != nil || string(got) != doc {
				t.Fatalf("AppendRaw = %q, %v; want %q", got, err, doc)
			}
		}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	var open []*held
	windows, most := map[uint64]bool{}, 0
	for batchAt := range batches {
		if err := table.Update(func(batch *WriteBatch) error {
			for _, at := range rng.Perm(keys)[:batchRows] {
				want[at]++
				if err := batch.Put(key(at), fmt.Appendf(nil, `{"id":%d,"version":%d,"words":%q}`, at, want[at], pad)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		windows[table.overlay().start] = true
		older := 0
		for o := table.overlay().older.Load(); o != nil; o = o.older.Load() {
			older++
		}
		most = max(most, older)
		if batchAt%20 == 0 {
			h := &held{rows: append([]int(nil), want...), until: batchAt + 5 + rng.IntN(400)}
			if err := table.SnapshotLiveInto(&h.snapshot); err != nil {
				t.Fatal(err)
			}
			open = append(open, h)
		}
		kept := open[:0]
		for _, h := range open {
			if batchAt < h.until {
				kept = append(kept, h)
				continue
			}
			check(h)
			if err := h.snapshot.Close(); err != nil {
				t.Fatal(err)
			}
		}
		open = kept
	}
	for _, h := range open {
		check(h)
		if err := h.snapshot.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(windows) < 3 || most == 0 {
		t.Fatalf("the writes used %d windows, at most %d of them older", len(windows), most)
	}
	stop.Store(true)
	readers.Wait()
	table.writer.Lock()
	table.releaseOverlayWindows()
	older := table.overlay().older.Load()
	table.writer.Unlock()
	if older != nil {
		t.Fatal("a window outlived its last reader")
	}
	t.Logf("%d windows, at most %d older", len(windows), most)
}
