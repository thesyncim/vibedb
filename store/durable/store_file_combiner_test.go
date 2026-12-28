package durable

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestCombinerAndJournalGroupSOTA(t *testing.T) {
	// 1. Verify submitPrimaryMutation borrows caller slices zero-copy (no
	// memcpy or clear on release) and runs at 0 allocs/run warm.
	combiner := newPrimaryMutationCombiner(64, 64, 1<<20)
	coll := &Table{mutationCombiner: combiner}
	combiner.mu.Lock()
	combiner.running = true
	combiner.mu.Unlock()

	key := []byte("zero-copy-key-01")
	val := []byte(`{"writer":1,"ok":true}`)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			combiner.mu.Lock()
			for len(combiner.queue) == 0 && !combiner.closed {
				combiner.mu.Unlock()
				select {
				case <-stop:
					return
				default:
					runtime.Gosched()
				}
				combiner.mu.Lock()
			}
			if combiner.closed {
				combiner.mu.Unlock()
				return
			}
			combiner.mu.Unlock()
			group := coll.takePrimaryMutationGroup()
			for i, r := range group {
				group[i] = nil
				if len(r.key) != len(key) || len(r.value) != len(val) || &r.key[0] != &key[0] || &r.value[0] != &val[0] {
					t.Errorf("expected borrowed request")
				}
				r.created = true
				r.signal()
			}
		}
	}()

	wantVal := bytes.Clone(val)
	if _, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(val, wantVal) {
		t.Fatalf("caller buffer mutated: got %q want %q", val, wantVal)
	}
	if !raceDetectorEnabled {
		if a := alloctest.PerRun(200, func() {
			created, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val)
			if err != nil || !created {
				t.Fatalf("submit failed: created=%v err=%v", created, err)
			}
		}); a != 0 {
			t.Fatalf("warm borrowed submitPrimaryMutation allocated %.2f, want 0", a)
		}
	}
	close(stop)
	for _, pending := range combiner.stop() {
		pending.err = ErrClosed
		pending.signal()
	}
	wg.Wait()

	// 2. Verify wait-free journalGroupAwait fast path allocates 0 warm and
	// concurrent depositBump + recycleAdvance + await stay race-free.
	var tbl Table
	g := &tbl.journalGroup
	g.cond.L = &g.mu
	t1 := g.depositBump(64, 1)
	g.recycleAdvance(nil)
	if err := tbl.journalGroupAwait(t1); err != nil {
		t.Fatalf("journalGroupAwait failed: %v", err)
	}
	if a := alloctest.PerRun(200, func() {
		if err := tbl.journalGroupAwait(t1); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("warm covered journalGroupAwait allocated %.2f, want 0", a)
	}

	var done atomic.Bool
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				_ = tbl.journalGroupAwait(t1)
			}
		}()
	}
	for range 200 {
		_ = g.depositBump(64, 1)
		g.recycleAdvance(nil)
	}
	done.Store(true)
	wg.Wait()
}

func BenchmarkJournalGroupAwaitCoveredParallel(b *testing.B) {
	var tbl Table
	g := &tbl.journalGroup
	g.cond.L = &g.mu
	t1 := g.depositBump(64, 1)
	g.recycleAdvance(nil)

	b.Run("LegacyMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				g.mu.Lock()
				if g.synced >= t1 {
					sink++
				}
				g.mu.Unlock()
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})

	b.Run("WaitFreeSyncedAtomic", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var sink uint64
			iters := 0
			for pb.Next() {
				iters++
				if err := tbl.journalGroupAwait(t1); err == nil {
					sink++
				}
			}
			if iters > 0 && sink == 0 {
				b.Fatal("empty sink")
			}
		})
	})
}
