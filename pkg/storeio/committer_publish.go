package storeio

import "fmt"

// Begin acquires one reusable descriptor and pageCount+1 staging buffers. It
// applies bounded backpressure when the persistence worker owns all capacity.
func (c *Committer) Begin(pageCount int) (*Batch, error) {
	return c.begin(pageCount, pageCount)
}

// beginFrameNative acquires descriptors for cache-backed data pages and only
// one committer buffer for the alternate root.
func (c *Committer) beginFrameNative(pageCount int) (*Batch, error) {
	return c.begin(pageCount, 0)
}

func (c *Committer) bindFrameCache(cache *PageCache) error {
	if c == nil || cache == nil {
		return ErrInvalidWrite
	}
	current := c.frameCache.Load()
	if current == cache {
		return nil
	}
	if current != nil || !c.frameCache.CompareAndSwap(nil, cache) {
		if c.frameCache.Load() == cache {
			return nil
		}
		return fmt.Errorf("%w: committer page cache changed", ErrInvalidWrite)
	}
	return nil
}

// begin reserves buffers for the first bufferedPageCount page descriptors and
// leaves the remainder for cache-frame-native sources.
func (c *Committer) begin(
	pageCount, bufferedPageCount int,
) (*Batch, error) {
	if c == nil {
		return nil, ErrClosed
	}
	if failure := c.currentFailure(); failure != nil {
		return nil, failure
	}
	if c.closing.Load() {
		return nil, ErrClosed
	}
	if pageCount < 0 || pageCount > c.options.MaxPagesPerBatch ||
		bufferedPageCount < 0 || bufferedPageCount > pageCount ||
		bufferedPageCount+1 > c.bufferCount {
		return nil, ErrTooManyPages
	}
	batchIndex, err := c.acquire(c.freeBatches)
	if err != nil {
		return nil, err
	}
	batch := &c.batches[batchIndex]
	// Descriptor storage belongs to the claimed slot. Grow it before any
	// buffers are acquired and before the slot can become visible to the
	// worker; failed acquisition retains only bounded private high-water
	// capacity on this free slot.
	batch.ensureDescriptorStorage(pageCount, bufferedPageCount)
	clear(batch.pages)
	batch.dataBufferCount = uint16(bufferedPageCount)
	indexes := batch.bufferIndexes[:bufferedPageCount+1]
	if err := c.acquireN(c.freeBuffers, indexes); err != nil {
		batch.pages = batch.pages[:0]
		batch.dataBufferCount = 0
		c.freeBatches.push(batch.index)
		return nil, err
	}
	for i, buffer := range indexes {
		if i == bufferedPageCount {
			batch.root = Write{Buffer: uint16(buffer)}
		} else {
			batch.pages[i] = Write{Buffer: uint16(buffer)}
		}
	}
	if failure := c.currentFailure(); failure != nil {
		c.release(batch)
		return nil, failure
	}
	if c.closing.Load() {
		c.release(batch)
		return nil, ErrClosed
	}
	batch.state.Store(batchOwned)
	return batch, nil
}

// NeedsCheckpointFor reports whether a manual committer lacks the descriptors
// and Device staging buffers needed by a generic Batch.
func (c *Committer) NeedsCheckpointFor(pageCount int) bool {
	if c == nil || !c.options.ManualCheckpoint {
		return false
	}
	if pageCount < 0 || pageCount > c.options.MaxPagesPerBatch {
		return true
	}
	return c.freeBatches.availableCount() < 1 ||
		c.freeBuffers.availableCount() < int64(pageCount+1)
}

// NeedsFrameCheckpointFor is the cache-frame-native transaction preflight.
// Data capacity belongs to PageCache; only a descriptor and alternate-root
// buffer remain in the committer pool.
func (c *Committer) NeedsFrameCheckpointFor(pageCount int) bool {
	if c == nil || !c.options.ManualCheckpoint {
		return false
	}
	if pageCount < 0 || pageCount > c.options.MaxPagesPerBatch {
		return true
	}
	return c.freeBatches.availableCount() < 1 ||
		c.freeBuffers.availableCount() < 1
}

func (c *Committer) acquire(pool *indexPool) (uint32, error) {
	for {
		if failure := c.currentFailure(); failure != nil {
			return 0, failure
		}
		if c.closing.Load() {
			return 0, ErrClosed
		}
		if index, ok := pool.pop(); ok {
			return index, nil
		}
		if c.options.ManualCheckpoint {
			return 0, ErrCheckpointRequired
		}
		notify := pool.prepareWait()
		if index, ok := pool.pop(); ok {
			pool.finishWait()
			return index, nil
		}
		select {
		case <-notify:
		case <-c.failed:
			pool.finishWait()
			return 0, c.currentFailure()
		case <-c.stop:
			pool.finishWait()
			return 0, ErrClosed
		}
		pool.finishWait()
	}
}

// acquireN is acquire's exact bulk counterpart. The pool either transfers the
// complete reservation under one lock or transfers nothing before the caller
// parks, preserving bounded backpressure without a partially held buffer set.
func (c *Committer) acquireN(pool *indexPool, indexes []uint32) error {
	for {
		if failure := c.currentFailure(); failure != nil {
			return failure
		}
		if c.closing.Load() {
			return ErrClosed
		}
		if pool.popN(indexes) {
			return nil
		}
		if c.options.ManualCheckpoint {
			return ErrCheckpointRequired
		}
		notify := pool.prepareWait()
		if pool.popN(indexes) {
			pool.finishWait()
			return nil
		}
		select {
		case <-notify:
		case <-c.failed:
			pool.finishWait()
			return c.currentFailure()
		case <-c.stop:
			pool.finishWait()
			return ErrClosed
		}
		pool.finishWait()
	}
}

func (c *Committer) publish(
	batch *Batch,
	generation uint64,
	retired []PageRef,
) error {
	_, err := c.publishRetiring(
		batch, generation, retired, nil, nil,
	)
	return err
}

// publishRetiring is publish with a bounded, caller-owned result for exact
// retirements whose older pending writes this publication transitions to
// pendingWriteSuperseded. The result is produced under manualMu, in the same
// critical section that excludes checkpoint capture and worker dequeue.
func (c *Committer) publishRetiring(
	batch *Batch,
	generation uint64,
	retired []PageRef,
	retirements []FreeExtent,
	superseded []FreeExtent,
) ([]FreeExtent, error) {
	if batch == nil || batch.state.Load() != batchOwned {
		return superseded, ErrBatchState
	}
	if failure := c.currentFailure(); failure != nil {
		return superseded, failure
	}
	if !c.enterPublish() {
		if failure := c.currentFailure(); failure != nil {
			return superseded, failure
		}
		return superseded, ErrClosed
	}
	defer c.publishers.Add(^uint32(0))
	if failure := c.currentFailure(); failure != nil {
		return superseded, failure
	}
	if generation == 0 || generation <= c.published.Load() {
		return superseded, ErrGenerationOrder
	}
	if batch.conditionalPublication && c.published.Load() != batch.expectedPreviousGeneration {
		return superseded, ErrPublicationConflict
	}
	if batch.rootGeneration != 0 && batch.rootGeneration != generation {
		return superseded, ErrGenerationOrder
	}
	if batch.materialized {
		sequence, err := c.validateMaterializedBatch(batch, generation)
		if err != nil {
			return superseded, err
		}
		batch.journalSequence = sequence
	} else if err := validateCommit(
		c.bufferCount, c.bufferSize, c.producerSeen, batch.pages, batch.root,
	); err != nil {
		return superseded, err
	}
	if c.closing.Load() {
		return superseded, ErrClosed
	}
	if c.options.ManualCheckpoint {
		c.manualMu.Lock()
		defer c.manualMu.Unlock()
	}
	tail := c.tail.Load()
	if tail-c.head.Load() >= c.pendingCap {
		if c.options.ManualCheckpoint {
			return superseded, ErrCheckpointRequired
		}
		return superseded, ErrQueueFull
	}
	c.observerMu.RLock()
	observer := c.observer
	requiresDescriptor := c.observerRequiresDescriptor
	if requiresDescriptor && len(batch.publicationDescriptor) == 0 {
		c.observerMu.RUnlock()
		return superseded, fmt.Errorf("%w: publication descriptor required", ErrInvalidWrite)
	}
	if observer != nil {
		if err := observer(generation, batch.publicationDescriptor); err != nil {
			c.observerMu.RUnlock()
			return superseded, err
		}
	}
	c.observerMu.RUnlock()
	if batch.conditionalPublication &&
		!c.published.CompareAndSwap(batch.expectedPreviousGeneration, generation) {
		return superseded, ErrPublicationConflict
	}
	if batch.materialized {
		batch.journalSlot = c.materializationNextSlot.Load()
		c.materializationNextSequence.Store(batch.journalSequence + 1)
		c.materializationNextSlot.Store(batch.journalSlot ^ 1)
		c.materializationPublished.Store(true)
	}
	batch.generation = generation
	for index := range batch.pages {
		batch.pages[index].generation = generation
	}
	if c.options.ManualCheckpoint {
		superseded = c.coalesceManualPagesLocked(
			batch, generation, retired, retirements, superseded,
		)
		c.coalesceManualBatchLocked(batch, generation)
	}
	if c.options.ManualCheckpoint && c.mergeManualBatchLocked(batch, generation, tail) {
		conditional := batch.conditionalPublication
		c.recycleMergedBatchLocked(batch)
		c.mergedGenerations.Add(1)
		if !conditional {
			c.published.Store(generation)
		}
	} else {
		batch.state.Store(batchPublished)
		if c.options.ManualCheckpoint {
			c.pending[tail&c.pendingMask] = batch
		} else if !c.ingress.TryPush(batch) {
			batch.state.Store(batchOwned)
			return superseded, ErrQueueFull
		}
		if !batch.conditionalPublication {
			c.published.Store(generation)
		}
		c.tail.Store(tail + 1)
	}
	// A normal publication wakes the automatic worker. A manual publication
	// wakes it only when a concurrent Flush already captured this generation;
	// otherwise acknowledgement remains completely device-silent.
	authorized := !c.options.ManualCheckpoint ||
		generation <= c.checkpointThrough.Load()
	prewritePressure := c.prewritePressure()
	if (authorized || prewritePressure) && c.workerWait.CompareAndSwap(1, 2) {
		c.wakeWorker()
	}
	return superseded, nil
}

// requestCurrentCheckpoint captures and authorizes one exact publication cut.
// Manual publication and page/root supersession take the same mutex, so no
// later generation can recycle a write needed by the captured root between
// those two actions.
func (c *Committer) requestCurrentCheckpoint() uint64 {
	if c == nil {
		return 0
	}
	if !c.options.ManualCheckpoint {
		return c.published.Load()
	}
	c.manualMu.Lock()
	generation := c.published.Load()
	if c.checkpointThrough.Load() < generation {
		c.checkpointThrough.Store(generation)
	}
	c.manualMu.Unlock()
	if c.workerWait.CompareAndSwap(1, 2) {
		c.wakeWorker()
	}
	return generation
}

func (c *Committer) enterPublish() bool {
	if c.closing.Load() {
		return false
	}
	c.publishers.Add(1)
	if c.closing.Load() {
		c.publishers.Add(^uint32(0))
		return false
	}
	return true
}
