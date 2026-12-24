package distributedtxn

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func uniqueJournalID(seq uint64) ID {
	var id ID
	binary.LittleEndian.PutUint64(id[:8], seq+1)
	return id
}

func TestJournalPreallocAndGroupCommitWave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gc.journal")
	j, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}

	// OpenJournal preallocates without changing logical size reported by Stat.
	st, err := os.Stat(path)
	if err != nil {
		_ = j.Close()
		t.Fatal(err)
	}
	if st.Size() != 0 {
		_ = j.Close()
		t.Fatalf("expected logical size 0 after OpenJournal prealloc, got %d", st.Size())
	}

	const workers = 16
	const perWorker = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := range perWorker {
				id := uniqueJournalID(uint64(worker*perWorker + i))
				raw := journalCoordinator(t, id)
				if _, err := j.StageCoordinator(raw); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		_ = j.Close()
		t.Fatalf("StageCoordinator failed: %v", err)
	}

	stats := j.GroupCommitStats()
	if stats.Ops != workers*perWorker {
		_ = j.Close()
		t.Fatalf("Ops=%d want %d", stats.Ops, workers*perWorker)
	}
	if stats.Syncs == 0 || stats.Syncs >= stats.Ops {
		_ = j.Close()
		t.Fatalf("expected coalesced syncs < ops, got stats=%+v", stats)
	}
	t.Logf("group-commit 16x8: ops=%d batches=%d syncs=%d max_batch=%d syncs/tx=%.3f",
		stats.Ops, stats.Batches, stats.Syncs, stats.MaxBatch, float64(stats.Syncs)/float64(stats.Ops))

	if a := testing.AllocsPerRun(50, func() {
		_ = j.GroupCommitStats()
	}); a != 0 {
		_ = j.Close()
		t.Fatalf("GroupCommitStats allocs=%.2f want 0", a)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify every committed target survived durably.
	reopened, err := OpenJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	for i := range workers * perWorker {
		id := uniqueJournalID(uint64(i))
		if _, ok := reopened.CoordinatorStatus(id); !ok {
			t.Fatalf("missing coordinator %d after reopen", i)
		}
	}
}

func BenchmarkJournalGroupCommit(b *testing.B) {
	for _, tc := range []struct {
		name    string
		writers int
	}{
		{"1c", 1},
		{"8c", 8},
		{"16c", 16},
		{"32c", 32},
	} {
		b.Run(tc.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.journal")
			j, err := OpenJournal(path)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = j.Close() }()

			var seq atomic.Uint64
			if tc.writers == 1 {
				b.ResetTimer()
				for range b.N {
					id := uniqueJournalID(seq.Add(1))
					raw := journalCoordinator(b, id)
					if _, err := j.StageCoordinator(raw); err != nil {
						b.Fatal(err)
					}
				}
			} else {
				var remaining atomic.Int64
				remaining.Store(int64(b.N))
				var wg sync.WaitGroup
				start := make(chan struct{})
				errCh := make(chan error, tc.writers)
				for range tc.writers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						for remaining.Add(-1) >= 0 {
							id := uniqueJournalID(seq.Add(1))
							raw := journalCoordinator(b, id)
							if _, err := j.StageCoordinator(raw); err != nil {
								errCh <- err
								return
							}
						}
					}()
				}
				b.ResetTimer()
				close(start)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			stats := j.GroupCommitStats()
			if stats.Ops > 0 {
				b.ReportMetric(float64(stats.Syncs)/float64(stats.Ops), "syncs/tx")
				b.ReportMetric(float64(stats.Ops)/float64(max(stats.Batches, 1)), "avg_batch")
			}
		})
	}
}
