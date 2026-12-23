package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openMultiWriterBenchTable(b *testing.B, opts Options, keys int) (*Table, [][]byte) {
	b.Helper()
	dir := b.TempDir()
	path := filepath.Join(dir, "mw.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	coll, err := Create(file, opts)
	if err != nil {
		_ = file.Close()
		b.Fatal(err)
	}
	keyList := make([][]byte, keys)
	for first := 0; first < keys; first += coll.MaxBatchDocuments() {
		last := min(first+coll.MaxBatchDocuments(), keys)
		if err := coll.Update(func(batch *WriteBatch) error {
			for i := first; i < last; i++ {
				keyList[i] = fmt.Appendf(nil, "mw-key-%06d", i)
				val := fmt.Appendf(nil, `{"id":"%06d","seq":"%016d"}`, i, 0)
				if err := batch.Put(keyList[i], val); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := coll.Flush(); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_ = coll.Close()
		_ = file.Close()
	})
	return coll, keyList
}

func reportLatencyPercentiles(b *testing.B, samples []int64, elapsed time.Duration, writes uint64) {
	b.Helper()
	if len(samples) > 0 {
		slices.Sort(samples)
		p50 := samples[len(samples)/2]
		p99 := samples[(len(samples)*99)/100]
		b.ReportMetric(float64(p50)/1e3, "p50-us")
		b.ReportMetric(float64(p99)/1e3, "p99-us")
	}
	if elapsed > 0 {
		b.ReportMetric(float64(writes)/elapsed.Seconds(), "ops/s")
	}
}

func BenchmarkMultiWriterFsyncScaling(b *testing.B) {
	for _, mode := range []struct {
		name            string
		recoveryJournal bool
		coalesce        time.Duration
	}{
		{"fsync_group_default", true, 0},
		{"fsync_group_coalesce_100us", true, 100 * time.Microsecond},
		{"buffered_visible", false, 0},
	} {
		for _, writers := range []int{1, 8, 32, 64} {
			b.Run(fmt.Sprintf("%s/g=%d", mode.name, writers), func(b *testing.B) {
				opts := journalTestOptions(CheckpointFilesystem)
				opts.RecoveryJournal = mode.recoveryJournal
				opts.CommitCoalesce = mode.coalesce
				if !mode.recoveryJournal {
					opts.Indexes = nil
					opts.Table.Schema = nil
				}
				const totalKeys = 256
				coll, keys := openMultiWriterBenchTable(b, opts, totalKeys)

				// Pre-build fixed-width values matching each worker's key id length.
				vals := make([][][]byte, writers)
				for w := 0; w < writers; w++ {
					id := w % totalKeys
					vals[w] = make([][]byte, 64)
					for i := range vals[w] {
						vals[w][i] = fmt.Appendf(nil, `{"id":"%06d","seq":"%016d"}`, id, i+1)
					}
				}
				// Warm up each key slot so first-touch tracking is settled.
				for w := 0; w < writers; w++ {
					k := keys[w%totalKeys]
					if _, err := coll.Put(k, vals[w][0]); err != nil {
						b.Fatalf("warmup put: %v", err)
					}
				}
				before := coll.Stats()

				totalOps := b.N
				if totalOps < writers {
					totalOps = writers
				}
				perWorker := (totalOps + writers - 1) / writers
				// Cap per-worker sample slice to avoid memory spikes on high b.N.
				const maxSamplesPerWorker = 2048
				sampleSlices := make([][]int64, writers)
				for w := 0; w < writers; w++ {
					sampleSlices[w] = make([]int64, 0, min(perWorker, maxSamplesPerWorker))
				}

				var errOnce sync.Once
				var firstErr error
				var startBarrier, done sync.WaitGroup
				startBarrier.Add(writers)
				ready := make(chan struct{})
				done.Add(writers)

				var completed atomic.Uint64
				b.ResetTimer()
				startedAll := time.Now()
				for w := 0; w < writers; w++ {
					go func(id int) {
						defer done.Done()
						k := keys[id%totalKeys]
						if mode.recoveryJournal {
							// Same-size updates stay on the journaled in-place lane.
							k = keys[id%totalKeys]
						}
						local := sampleSlices[id]
						startBarrier.Done()
						<-ready
						for i := 0; i < perWorker; i++ {
							t0 := time.Now()
							_, err := coll.Put(k, vals[id][i&63])
							dt := time.Since(t0).Nanoseconds()
							if err != nil {
								errOnce.Do(func() { firstErr = err })
								return
							}
							if len(local) < maxSamplesPerWorker {
								local = append(local, dt)
							}
							completed.Add(1)
						}
						sampleSlices[id] = local
					}(w)
				}
				startBarrier.Wait()
				startedAll = time.Now()
				close(ready)
				done.Wait()
				elapsed := time.Since(startedAll)
				b.StopTimer()
				if firstErr != nil {
					b.Fatal(firstErr)
				}

				after := coll.Stats()
				allSamples := make([]int64, 0, writers*256)
				for w := 0; w < writers; w++ {
					allSamples = append(allSamples, sampleSlices[w]...)
				}
				nOps := completed.Load()
				reportLatencyPercentiles(b, allSamples, elapsed, nOps)
				if mode.recoveryJournal {
					syncs := after.JournalSyncs - before.JournalSyncs
					acks := after.JournalAcks - before.JournalAcks
					if syncs > 0 {
						b.ReportMetric(float64(acks)/float64(syncs), "writes/fsync")
					}
					b.ReportMetric(float64(syncs), "fsyncs")
				}
			})
		}
	}
}
