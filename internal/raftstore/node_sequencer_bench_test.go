package raftstore

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
)

func BenchmarkNodeSequencerContention(b *testing.B) {
	b.Run("submit_wait_parallel", func(b *testing.B) {
		store := &NodeStore{}
		q, err := NewNodeSubmissionSequencer(store, 1024)
		if err != nil {
			b.Fatal(err)
		}
		q.persist = func(ready []NodeReady) error { return nil }
		defer func() { _ = q.Close() }()

		var nextGID atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			gid := nextGID.Add(1)
			var sub Submission
			if err := sub.Initialize(); err != nil {
				b.Fatal(err)
			}
			ready := NodeReady{
				GroupID: gid,
				Batch:   raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1},
			}
			for pb.Next() {
				if err := sub.Prepare(ready); err != nil {
					b.Fatal(err)
				}
				for {
					if _, err := q.TrySubmit(&sub); err == nil {
						break
					} else if !errors.Is(err, ErrSubmissionBackpressure) {
						b.Fatal(err)
					}
				}
				if _, err := sub.Wait(); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("stats_snapshot_parallel", func(b *testing.B) {
		store := &NodeStore{}
		q, err := NewNodeSubmissionSequencer(store, 1024)
		if err != nil {
			b.Fatal(err)
		}
		q.persist = func(ready []NodeReady) error { return nil }
		defer func() { _ = q.Close() }()

		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sub Submission
			_ = sub.Initialize()
			ready := NodeReady{
				GroupID: 1,
				Batch:   raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1},
			}
			for {
				select {
				case <-stop:
					return
				default:
				}
				if sub.Prepare(ready) == nil {
					if _, err := q.TrySubmit(&sub); err == nil {
						_, _ = sub.Wait()
					}
				}
			}
		}()

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_ = q.Stats()
			}
		})
		b.StopTimer()
		close(stop)
		wg.Wait()
	})
}

func TestNodeSubmissionSequencerZeroAllocAnd16CoreStress(t *testing.T) {
	store := &NodeStore{}
	q, err := NewNodeSubmissionSequencer(store, 1024)
	if err != nil {
		t.Fatal(err)
	}
	q.persist = func(ready []NodeReady) error { return nil }

	var sub Submission
	if err := sub.Initialize(); err != nil {
		t.Fatal(err)
	}
	ready := NodeReady{
		GroupID: 1,
		Batch:   raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1},
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if err := sub.Prepare(ready); err != nil {
			t.Fatal(err)
		}
		if _, err := q.TrySubmit(&sub); err != nil {
			t.Fatal(err)
		}
		if _, err := sub.Wait(); err != nil {
			t.Fatal(err)
		}
		_ = q.Stats()
	}); allocs != 0 {
		t.Fatalf("sequencer submit/wait/stats allocated %.2f", allocs)
	}

	// 16-goroutine multi-group submit/wake/close stress (lost-wakeup & race check).
	const workers = 16
	const iters = 2000
	var wg sync.WaitGroup
	var total atomic.Uint64
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var ws Submission
			if err := ws.Initialize(); err != nil {
				t.Errorf("init: %v", err)
				return
			}
			var woken atomic.Uint64
			q.SetWakeFor(&ws, func() { woken.Add(1) })
			defer q.SetWakeFor(&ws, nil)
			r := NodeReady{
				GroupID: uint64(id + 1),
				Batch:   raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1},
			}
			for range iters {
				if err := ws.Prepare(r); err != nil {
					t.Errorf("prepare: %v", err)
					return
				}
				for {
					if _, err := q.TrySubmit(&ws); err == nil {
						break
					}
					time.Sleep(10 * time.Microsecond)
				}
				if _, err := ws.Wait(); err != nil {
					t.Errorf("wait: %v", err)
					return
				}
				total.Add(1)
			}
		}(w)
	}
	wg.Wait()
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	st := q.Stats()
	want := uint64(workers*iters) + 501 // 500 from AllocsPerRun + 1 warmup (101? AllocsPerRun runs 1+500)
	if st.AcceptedSubmissions < total.Load() || st.ReadySubmissions != st.AcceptedSubmissions {
		t.Fatalf("stats mismatch: accepted=%d ready=%d total=%d (want>=%d)", st.AcceptedSubmissions, st.ReadySubmissions, total.Load(), want)
	}
	if st.ReadySeriesHistogram[1] != st.ReadySubmissions {
		t.Fatalf("histogram[1]=%d != ready=%d", st.ReadySeriesHistogram[1], st.ReadySubmissions)
	}
}
