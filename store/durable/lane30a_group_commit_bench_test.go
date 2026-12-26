package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pageio"
)

func setLane30AFsync(tb testing.TB) {
	tb.Helper()
	prev := pageio.EffectiveWALSyncMethod()
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsync); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_ = pageio.SetDefaultWALSyncMethod(prev)
	})
}

func BenchmarkLane30AGroupCommitHashKey(b *testing.B) {
	for _, size := range []int{8, 16, 32, 64} {
		b.Run(fmt.Sprintf("len=%d", size), func(b *testing.B) {
			key := make([]byte, size)
			for i := range key {
				key[i] = byte(i*31 + 7)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint32
			for range b.N {
				sink ^= groupCommitHashKey(key)
				key[size-1]++
			}
			if sink == 0xdeadbeef {
				b.Fatal(sink)
			}
		})
	}
}

func BenchmarkLane30ACombinerEligible(b *testing.B) {
	for _, clients := range []int{1, 16} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			setLane30AFsync(b)
			tbl, _ := openSyncGroupCommitTable(b, syncPrimaryJournalTestOptions())
			b.ReportAllocs()
			b.ResetTimer()
			if clients == 1 {
				var okCount int
				for range b.N {
					if tbl.primaryMutationCombinerEligible() {
						okCount++
					}
				}
				if b.N > 0 && okCount == 0 {
					b.Fatal("expected eligible")
				}
				return
			}
			b.SetParallelism(1)
			b.RunParallel(func(pb *testing.PB) {
				var iters, okCount int
				for pb.Next() {
					iters++
					if tbl.primaryMutationCombinerEligible() {
						okCount++
					}
				}
				if iters > 0 && okCount == 0 {
					b.Error("expected eligible")
				}
			})
		})
	}
}

func BenchmarkLane30ACombinerQueueWake(b *testing.B) {
	for _, clients := range []int{1, 16} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			combiner := newPrimaryMutationCombiner(256, 64, 1<<20)
			coll := &Table{mutationCombiner: combiner}
			combiner.mu.Lock()
			combiner.running = true
			combiner.mu.Unlock()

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
					for i, req := range group {
						group[i] = nil
						req.created = true
						req.signal()
					}
				}
			}()

			key := []byte("lane30a-combiner-key-0001")
			val := []byte(`{"writer":1,"status":"ok","seq":12345}`)
			for range 16 {
				if _, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			if clients == 1 {
				for range b.N {
					created, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val)
					if err != nil || !created {
						b.Fatalf("submit created=%v err=%v", created, err)
					}
				}
			} else {
				var start, done sync.WaitGroup
				ready := make(chan struct{})
				perClient := (max(b.N, clients) + clients - 1) / clients
				start.Add(clients)
				done.Add(clients)
				var firstErr atomic.Pointer[error]
				for range clients {
					go func() {
						defer done.Done()
						start.Done()
						<-ready
						for range perClient {
							created, _, err := coll.submitPrimaryMutation(primaryMutationPut, key, val)
							if err != nil || !created {
								if err == nil {
									err = fmt.Errorf("created=false")
								}
								firstErr.CompareAndSwap(nil, &err)
								return
							}
						}
					}()
				}
				start.Wait()
				close(ready)
				done.Wait()
				if ep := firstErr.Load(); ep != nil {
					b.Fatal(*ep)
				}
			}
			b.StopTimer()
			close(stop)
			combiner.stop()
			wg.Wait()
		})
	}
}

func BenchmarkLane30AAwaitCombinerWave(b *testing.B) {
	setLane30AFsync(b)
	var q atomic.Int32
	var closed atomic.Bool
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		awaitCombinerWave(&q, 8, &closed)
	}
}

func BenchmarkLane30AGroupCommitFsync(b *testing.B) {
	for _, clients := range []int{1, 16} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			setLane30AFsync(b)
			opts := syncPrimaryJournalTestOptions()
			opts.MaxBatchDocuments = 256
			tbl, _ := openSyncGroupCommitTable(b, opts)

			keys := make([][]byte, clients)
			vals := make([][][]byte, clients)
			for c := range clients {
				keys[c] = fmt.Appendf(nil, "l30a-key-%04d", c)
				vals[c] = make([][]byte, 64)
				for i := range vals[c] {
					vals[c][i] = fmt.Appendf(nil, `{"id":"%04d","seq":"%016d"}`, c, i+1)
				}
				if _, err := tbl.Put(keys[c], vals[c][0]); err != nil {
					b.Fatalf("seed put: %v", err)
				}
			}

			before := tbl.Stats()
			totalOps := max(b.N, clients)
			perClient := (totalOps + clients - 1) / clients
			var completed atomic.Uint64
			var errOnce sync.Once
			var firstErr error

			b.ReportAllocs()
			b.ResetTimer()
			started := time.Now()
			if clients == 1 {
				k := keys[0]
				v := vals[0]
				for i := range perClient {
					if _, err := tbl.Put(k, v[i&63]); err != nil {
						b.Fatal(err)
					}
					completed.Add(1)
				}
			} else {
				var startBarrier, done sync.WaitGroup
				ready := make(chan struct{})
				startBarrier.Add(clients)
				done.Add(clients)
				for c := range clients {
					go func(id int) {
						defer done.Done()
						k := keys[id]
						v := vals[id]
						startBarrier.Done()
						<-ready
						for i := range perClient {
							if _, err := tbl.Put(k, v[i&63]); err != nil {
								errOnce.Do(func() { firstErr = err })
								return
							}
							completed.Add(1)
						}
					}(c)
				}
				startBarrier.Wait()
				started = time.Now()
				close(ready)
				done.Wait()
			}
			elapsed := time.Since(started)
			b.StopTimer()
			if firstErr != nil {
				b.Fatal(firstErr)
			}
			after := tbl.Stats()
			ops := completed.Load()
			syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
			b.ReportMetric(float64(ops)/elapsed.Seconds(), "tx/s")
			b.ReportMetric(float64(ops)/float64(max(1, syncs)), "writes/fsync")
		})
	}
}

func BenchmarkLane30AWALRingSubmit(b *testing.B) {
	for _, clients := range []int{1, 16} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			setLane30AFsync(b)
			path := filepath.Join(b.TempDir(), "walring_l30a.db")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			tbl, err := Create(f, Options{Durability: DurabilitySync, RecoveryJournal: true})
			if err != nil {
				_ = f.Close()
				b.Fatal(err)
			}
			b.Cleanup(func() {
				_ = tbl.Close()
				_ = f.Close()
			})

			totalOps := max(b.N, clients)
			perClient := (totalOps + clients - 1) / clients
			var seq atomic.Int64
			var completed atomic.Uint64
			var errOnce sync.Once
			var firstErr error
			before := tbl.Stats()

			b.ReportAllocs()
			b.ResetTimer()
			started := time.Now()
			if clients == 1 {
				var kbuf [16]byte
				var dbuf [64]byte
				for range perClient {
					id := seq.Add(1)
					k := orderedkey.AppendInt64Ascending(kbuf[:0], id)
					payload := append(dbuf[:0], `{"id":`...)
					payload = strconv.AppendInt(payload, id, 10)
					payload = append(payload, `,"val":`...)
					payload = strconv.AppendInt(payload, id*2, 10)
					payload = append(payload, '}')
					pub, perr := tbl.SubmitTypedInsert(k, payload, nil, tbl.Generation())
					if perr != nil || !pub {
						b.Fatalf("id=%d pub=%v err=%v", id, pub, perr)
					}
					completed.Add(1)
				}
			} else {
				var startBarrier, done sync.WaitGroup
				ready := make(chan struct{})
				startBarrier.Add(clients)
				done.Add(clients)
				for range clients {
					go func() {
						defer done.Done()
						var kbuf [16]byte
						var dbuf [64]byte
						startBarrier.Done()
						<-ready
						for range perClient {
							id := seq.Add(1)
							k := orderedkey.AppendInt64Ascending(kbuf[:0], id)
							payload := append(dbuf[:0], `{"id":`...)
							payload = strconv.AppendInt(payload, id, 10)
							payload = append(payload, `,"val":`...)
							payload = strconv.AppendInt(payload, id*2, 10)
							payload = append(payload, '}')
							pub, perr := tbl.SubmitTypedInsert(k, payload, nil, tbl.Generation())
							if perr != nil || !pub {
								if perr == nil {
									perr = fmt.Errorf("pub=false")
								}
								errOnce.Do(func() { firstErr = perr })
								return
							}
							completed.Add(1)
						}
					}()
				}
				startBarrier.Wait()
				started = time.Now()
				close(ready)
				done.Wait()
			}
			elapsed := time.Since(started)
			b.StopTimer()
			if firstErr != nil {
				b.Fatal(firstErr)
			}
			after := tbl.Stats()
			ops := completed.Load()
			syncs := after.JournalStrictSyncs - before.JournalStrictSyncs
			b.ReportMetric(float64(ops)/elapsed.Seconds(), "tx/s")
			b.ReportMetric(float64(ops)/float64(max(1, syncs)), "writes/fsync")
		})
	}
}

func TestLane30AGroupCommitHashKeyAllBytes(t *testing.T) {
	if got := groupCommitHashKey(nil); got != 0 {
		t.Fatalf("nil key hash = %d, want 0", got)
	}
	for n := 1; n <= 64; n++ {
		key := make([]byte, n)
		for i := range key {
			key[i] = byte(i*17 + 3)
		}
		base := groupCommitHashKey(key)
		for i := range n {
			key[i] ^= 0x80
			mut := groupCommitHashKey(key)
			key[i] ^= 0x80
			if mut == base {
				t.Fatalf("len=%d byte=%d flip did not change hash (%#x)", n, i, base)
			}
		}
	}
}

func TestLane30ACombinerRingWraparoundAndWake(t *testing.T) {
	c := newPrimaryMutationCombiner(16, 8, 1<<20)
	if len(c.ring) != 16 || c.ringMask != 15 {
		t.Fatalf("unexpected ring cap=%d mask=%d", len(c.ring), c.ringMask)
	}
	// Wrap around the ring multiple times checking strict FIFO and length mirror.
	for round := range 5 {
		reqs := make([]*primaryMutationRequest, 12)
		for i := range reqs {
			r := acquirePrimaryMutationRequestBorrowed(primaryMutationPut, []byte{byte(round), byte(i)}, nil)
			reqs[i] = r
			c.push(r)
		}
		c.syncQueueLen()
		if len(c.queue) != 12 || c.queueLen.Load() != 12 {
			t.Fatalf("round %d: len(queue)=%d queueLen=%d, want 12", round, len(c.queue), c.queueLen.Load())
		}
		for i, want := range reqs {
			got := c.popFront()
			if got != want {
				t.Fatalf("round %d pop %d mismatch", round, i)
			}
			releasePrimaryMutationRequest(got)
		}
		c.syncQueueLen()
		if len(c.queue) != 0 || c.queueLen.Load() != 0 {
			t.Fatalf("round %d after drain: len(queue)=%d queueLen=%d, want 0", round, len(c.queue), c.queueLen.Load())
		}
		for idx, slot := range c.ring {
			if slot != nil {
				t.Fatalf("round %d ring[%d] retained pointer", round, idx)
			}
		}
	}

	// Verify signal/channel wake interleavings under -race.
	var wg sync.WaitGroup
	for range 200 {
		r := acquirePrimaryMutationRequestBorrowed(primaryMutationPut, []byte("k"), nil)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.signal()
		}()
		<-r.done
		wg.Wait()
		releasePrimaryMutationRequest(r)
	}
}

func TestLane30ASyncDurationEWMAAndAdaptiveWindow(t *testing.T) {
	setLane30AFsync(t)
	var ewma syncDurationEWMA
	if got := ewma.load(); got != 0 {
		t.Fatalf("initial ewma=%d, want 0", got)
	}
	ewma.record(25 * time.Microsecond)
	if got := ewma.load(); got != int64(25*time.Microsecond) {
		t.Fatalf("first sample ewma=%d, want %d", got, 25*time.Microsecond)
	}
	for range 32 {
		ewma.record(100 * time.Microsecond)
	}
	if got := time.Duration(ewma.load()); got < 90*time.Microsecond || got > 105*time.Microsecond {
		t.Fatalf("converged ewma=%v, want near 100us", got)
	}
	maxWait, quiet := adaptiveFastSyncWindow(ewma.load(), false)
	if maxWait < 50*time.Microsecond || quiet < 10*time.Microsecond {
		t.Fatalf("unexpected 100us window: maxWait=%v quiet=%v", maxWait, quiet)
	}
	// Fast NVMe sample produces tighter bounds.
	fastWait, fastQuiet := adaptiveFastSyncWindow(int64(20*time.Microsecond), false)
	if fastWait >= maxWait || fastQuiet >= quiet {
		t.Fatalf("fast window (%v, %v) should be tighter than slow (%v, %v)", fastWait, fastQuiet, maxWait, quiet)
	}
	// Switching sync method invalidates stale samples cleanly.
	if err := pageio.SetDefaultWALSyncMethod(pageio.WALSyncFsyncWritethrough); err != nil {
		t.Fatal(err)
	}
	if got := ewma.load(); got != 0 {
		t.Fatalf("expected ewma reset on mode change, got %d", got)
	}
}

func TestLane30AWALRingBitmapAndQueueWrap(t *testing.T) {
	tbl := &Table{}
	ring := getWALRing(tbl)
	t.Cleanup(func() {
		walRings.Delete(tbl)
	})

	// Exhaust all 64 inline slots + 20 pooled overflow slots.
	const total = walRingSize + 20
	slots := ring.acquireSlots(nil, total)
	if len(slots) != total {
		t.Fatalf("acquired %d slots, want %d", len(slots), total)
	}
	if got := ring.freeMask.Load(); got != 0 {
		t.Fatalf("expected freeMask=0 when exhausted, got %#x", got)
	}
	// Push all 84 slots to trigger dynamic ring expansion past walRingSize.
	ring.mu.Lock()
	ring.pushSlots(slots)
	if ring.ringLen != total || len(ring.ringBuf) < total {
		ring.mu.Unlock()
		t.Fatalf("ringLen=%d cap=%d, want >= %d", ring.ringLen, len(ring.ringBuf), total)
	}
	for i := range total {
		got := ring.popSlot()
		if got != slots[i] {
			ring.mu.Unlock()
			t.Fatalf("FIFO mismatch at %d", i)
		}
	}
	ring.mu.Unlock()
	ring.releaseSlots(slots)
	if got := ring.freeMask.Load(); got != ^uint64(0) {
		t.Fatalf("expected full freeMask after release, got %#x", got)
	}
}
