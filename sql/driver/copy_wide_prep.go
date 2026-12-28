package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func (w *wideColumnarCopyWriter) ensurePoolStarted() {
	if w.poolStarted || w.poolClosed {
		return
	}
	n := w.poolWorkers
	if n < 1 {
		n = 1
	}
	w.jobCh = make(chan *widePrepJob, n*2)
	w.poolStarted = true
	for range n {
		w.poolWG.Add(1)
		go func() {
			defer w.poolWG.Done()
			var bldr storeio.ColumnarWideLeafBuilder
			for job := range w.jobCh {
				bldr.Reset()
				prepared, err := durable.PrepareColumnarWideBlock(
					job.keys, &job.wb, job.clusterByCols, job.skipTextCols, job.blockBase, &bldr,
				)
				pb := job.pb
				blkIdx := job.blkIdx
				// Clear job buffers before recycling so stale slices are never retained.
				job.wb.Reset()
				job.keys = job.keys[:0]
				job.keySpans = job.keySpans[:0]
				job.keyArena = job.keyArena[:0]
				job.pb = nil

				w.resMu.Lock()
				pb.readyPrep = append(pb.readyPrep, widePrepResult{
					blkIdx:   blkIdx,
					prepared: prepared,
					err:      err,
				})
				if err != nil {
					if pb.prepErr == nil {
						pb.prepErr = err
					}
					if w.firstErr == nil {
						w.firstErr = err
					}
				}
				pb.inFlight--
				w.totFlight--
				w.freeJobs = append(w.freeJobs, job)
				w.resCond.Broadcast()
				w.resMu.Unlock()
			}
		}()
	}
}

func (w *wideColumnarCopyWriter) stopPool() {
	if !w.poolStarted || w.poolClosed {
		return
	}
	w.poolClosed = true
	close(w.jobCh)
	w.poolWG.Wait()
	w.resMu.Lock()
	w.freeJobs = nil
	w.resMu.Unlock()
}

func (w *wideColumnarCopyWriter) borrowJob(pb *widePartitionBuf) *widePrepJob {
	w.resMu.Lock()
	var job *widePrepJob
	if n := len(w.freeJobs); n > 0 {
		job = w.freeJobs[n-1]
		w.freeJobs[n-1] = nil
		w.freeJobs = w.freeJobs[:n-1]
	}
	w.resMu.Unlock()
	if job == nil {
		job = &widePrepJob{}
		job.wb.ResetSchema(w.specs...)
	}
	// Swap pb's populated batch/keys into job and give pb fresh/recycled buffers.
	job.pb = pb
	job.blkIdx = pb.nextBlkIdx
	pb.nextBlkIdx++
	job.wb, pb.wb = pb.wb, job.wb
	job.keys, pb.keys = pb.keys, job.keys
	job.keySpans, pb.keySpans = pb.keySpans, job.keySpans
	job.keyArena, pb.keyArena = pb.keyArena, job.keyArena
	// Build key slices referencing job's finalized keyArena.
	n := len(job.keySpans)
	if cap(job.keys) < n {
		job.keys = make([][]byte, n)
	} else {
		job.keys = job.keys[:n]
	}
	for i, sp := range job.keySpans {
		job.keys[i] = job.keyArena[sp.start:sp.end:sp.end]
	}
	job.blockBase = uint64(1) + pb.rowsFlushed
	job.clusterByCols = w.clusterByCols
	job.skipTextCols = w.skipTextCols
	pb.rowsFlushed += uint64(job.wb.Rows)
	return job
}

func (w *wideColumnarCopyWriter) enqueuePrep(job *widePrepJob) error {
	w.ensurePoolStarted()
	w.resMu.Lock()
	err := w.firstErr
	if err == nil {
		job.pb.inFlight++
		w.totFlight++
	}
	w.resMu.Unlock()
	if err != nil {
		// Return buffers without dispatching.
		job.wb.Reset()
		job.keys = job.keys[:0]
		job.keySpans = job.keySpans[:0]
		job.keyArena = job.keyArena[:0]
		job.pb = nil
		w.resMu.Lock()
		w.freeJobs = append(w.freeJobs, job)
		w.resMu.Unlock()
		return err
	}
	w.jobCh <- job
	return nil
}

func (w *wideColumnarCopyWriter) drainPartitionReadyLocked(pb *widePartitionBuf) error {
	w.resMu.Lock()
	if pb.prepErr != nil {
		err := pb.prepErr
		w.resMu.Unlock()
		return err
	}
	if len(pb.readyPrep) == 0 {
		w.resMu.Unlock()
		return nil
	}
	ready := pb.readyPrep
	pb.readyPrep = nil
	w.resMu.Unlock()

	if len(ready) > 1 {
		slices.SortFunc(ready, func(a, b widePrepResult) int {
			if a.blkIdx < b.blkIdx {
				return -1
			}
			if a.blkIdx > b.blkIdx {
				return 1
			}
			return 0
		})
	}
	for i := range ready {
		if ready[i].err != nil {
			return ready[i].err
		}
		pb.pendingBlocks = append(pb.pendingBlocks, ready[i].prepared)
		pb.pendingBytes += ready[i].prepared.ApproxBytes()
	}
	return nil
}

func (w *wideColumnarCopyWriter) waitPartitionPrep(pb *widePartitionBuf) error {
	w.resMu.Lock()
	for pb.inFlight > 0 {
		w.resCond.Wait()
	}
	err := pb.prepErr
	w.resMu.Unlock()
	if err != nil {
		return err
	}
	return w.drainPartitionReadyLocked(pb)
}

func (w *wideColumnarCopyWriter) waitAllPrep() error {
	w.resMu.Lock()
	for w.totFlight > 0 {
		w.resCond.Wait()
	}
	err := w.firstErr
	w.resMu.Unlock()
	if err != nil {
		return err
	}
	for _, pb := range w.bufs {
		if derr := w.drainPartitionReadyLocked(pb); derr != nil {
			return derr
		}
	}
	return nil
}
