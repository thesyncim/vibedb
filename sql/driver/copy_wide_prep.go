package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/store/durable"
)

// The pool holds up to eight idle groups. While a group is active the
// partition exclusively owns its slice and each job owns its reserved arena.
var wideCopyBlocks scratchlease.Pool[[]durable.PreparedWideBlock]

// releaseBlocks runs after all workers and consumers have finished. At most
// 256 descriptors and 8 MiB of arenas per group can survive a transaction.
func (pb *widePartitionBuf) releaseBlocks() {
	lease := pb.blockLease
	if lease == nil {
		return
	}
	blocks := pb.pendingBlocks
	pb.pendingBlocks, pb.blockLease, pb.pendingBytes = nil, nil, 0
	if cap(blocks) > 256 {
		return
	}
	left := 8 << 20
	for i := range blocks {
		left -= blocks[i].ResetBounded(left)
	}
	clear(blocks[len(blocks):cap(blocks)])
	*lease = blocks[:0]
	wideCopyBlocks.Put(lease)
}

func (job *widePrepJob) reset() {
	job.wb.Reset()
	clear(job.keys)
	job.keys = job.keys[:0]
	job.keySpans = job.keySpans[:0]
	job.keyArena = job.keyArena[:0]
	job.pb = nil
	job.clusterByCols = nil
	job.skipTextCols = nil
	job.prepared = durable.PreparedWideBlock{}
}

func (w *wideColumnarCopyWriter) ensurePoolStarted() {
	if w.poolStarted || w.poolClosed {
		return
	}
	n := w.poolWorkers
	if n < 1 {
		n = 1
	}
	w.jobCh = make(chan wideCopyTask, n*2)
	w.poolStarted = true
	for range n {
		w.poolWG.Add(1)
		go func() {
			defer w.poolWG.Done()
			// Scratch is private to this worker until shutdown. Prepared
			// output is owned separately and survives scratch reuse.
			var scratch durable.WideBlockScratch
			for task := range w.jobCh {
				if pb := task.commit; pb != nil {
					pb.commitErr = pb.table.collection.PutColumnarWideBlocks(pb.pendingBlocks)
					continue
				}
				job := task.prepare
				err := job.prepared.Prepare(
					job.keys, &job.wb, job.clusterByCols, job.skipTextCols, job.blockBase, &scratch,
				)
				pb, idx, block := job.pb, job.blkIdx, job.prepared
				job.reset()

				w.resMu.Lock()
				pb.pendingBlocks[idx] = block
				pb.pendingBytes += block.ApproxBytes()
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
	w.jobCh = nil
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
	job.wb, pb.wb = pb.wb, job.wb
	// Clustered jobs only need the row base. Duplicate checks and conflict
	// tracking have consumed the business keys before dispatch.
	if len(w.clusterByCols) == 0 {
		job.keys, pb.keys = pb.keys, job.keys
		job.keySpans, pb.keySpans = pb.keySpans, job.keySpans
		job.keyArena, pb.keyArena = pb.keyArena, job.keyArena
		job.keys = buildKeySlices(job.keys, job.keyArena, job.keySpans)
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
		// Transfer an idle output arena to the job by value. Holding a
		// pointer into the pending slice would race a concurrent Grow.
		pb := job.pb
		if pb.blockLease == nil {
			pb.blockLease = wideCopyBlocks.Get()
			if pb.blockLease == nil {
				pb.blockLease = new([]durable.PreparedWideBlock)
			}
			pb.pendingBlocks = *pb.blockLease
			*pb.blockLease = nil
		}
		idx := len(pb.pendingBlocks)
		pb.pendingBlocks = slices.Grow(pb.pendingBlocks, 1)[:idx+1]
		job.blkIdx = idx
		job.prepared = pb.pendingBlocks[idx]
		pb.pendingBlocks[idx] = durable.PreparedWideBlock{}
		pb.inFlight++
		w.totFlight++
	}
	w.resMu.Unlock()
	if err != nil {
		job.reset()
		w.resMu.Lock()
		w.freeJobs = append(w.freeJobs, job)
		w.resMu.Unlock()
		return err
	}
	w.jobCh <- wideCopyTask{prepare: job}
	return nil
}

func (w *wideColumnarCopyWriter) waitPartitionPrep(pb *widePartitionBuf) error {
	w.resMu.Lock()
	for pb.inFlight > 0 {
		w.resCond.Wait()
	}
	err := pb.prepErr
	w.resMu.Unlock()
	return err
}

func (w *wideColumnarCopyWriter) waitAllPrep() error {
	w.resMu.Lock()
	for w.totFlight > 0 {
		w.resCond.Wait()
	}
	err := w.firstErr
	w.resMu.Unlock()
	return err
}
