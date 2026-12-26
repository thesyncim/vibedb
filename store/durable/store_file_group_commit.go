package durable

import (
	"bytes"
	"errors"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/pageio"
)

// groupCommitMaxBatch bounds how many synchronous writers one leader coalesces
// into a single journal batch and F_FULLFSYNC barrier. Raising this from 64 to
// 256 lets high-concurrency bursts (64..256 writers) amortize one device
// fence across the entire arriving wave.
const groupCommitMaxBatch = 256

// groupCommitBurstHold is the brief post-batch window during which newly woken
// writers from a multi-writer wave still enter the leader-follower queue
// instead of stealing a solo F_FULLFSYNC while their siblings are returning
// from the previous barrier. It adds zero latency on uncontended 1-client
// workloads (lastBatchSize is 0).
const groupCommitBurstHold = 500 * time.Microsecond

// groupCommitBurstWait bounds how long a newly elected leader after a
// multi-writer wave waits for queued siblings to catch up before issuing the
// next F_FULLFSYNC (~3-4ms). Exits immediately once the wave refills or Close
// begins.
const groupCommitBurstWait = 450 * time.Microsecond

// On fsync/fdatasync (~20-30µs), sleeping 20µs wastes most of the barrier cost;
// instead use a zero-sleep adaptive quiet-gap spin capped at 15µs so active
// 16-connection waves coalesce fully while idle or sparse waves exit fast.
const (
	groupCommitBurstHoldFastSync     = 25 * time.Microsecond
	groupCommitBurstWaitFastSync     = 15 * time.Microsecond
	groupCommitQuietGapFastSync      = 3 * time.Microsecond
	groupCommitBatchHoldFastSync     = 75 * time.Microsecond
	groupCommitBatchWaitFastSync     = 55 * time.Microsecond
	groupCommitBatchQuietGapFastSync = 18 * time.Microsecond
)

func groupCommitBurstHoldForSync() time.Duration {
	return groupCommitBurstHoldForSyncMode(false)
}

func groupCommitBurstHoldForSyncMode(batchWave bool) time.Duration {
	if pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough {
		return groupCommitBurstHold
	}
	if batchWave {
		return groupCommitBatchHoldFastSync
	}
	return groupCommitBurstHoldFastSync
}

func groupCommitBurstWaitForSync() time.Duration {
	if pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough {
		return groupCommitBurstWait
	}
	return groupCommitBurstWaitFastSync
}

// groupCommitSeenBuckets is a power-of-two open-addressed hash table size
// (>= 2 * groupCommitMaxBatch) used by the leader for O(1) duplicate-key
// presence tracking inside one coalesced batch.
const groupCommitSeenBuckets = 512

// groupCommitHashKey hashes a key for the leader-local open-addressed table.
// FNV-1a is branch-free, allocation-free, and more than sufficient for <= 256
// entries in a 512-slot table.
func groupCommitHashKey(key []byte) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for _, b := range key {
		h ^= uint32(b)
		h *= prime32
	}
	return h
}

// initGroupCommitPresence clears any previously used slots before a new batch.
func (c *primaryMutationCombiner) initGroupCommitPresence() {
	if !c.seenReady {
		for i := range c.seenTable {
			c.seenTable[i] = -1
		}
		c.seenReady = true
	}
	c.seen = c.seen[:0]
	c.seenUsed = 0
}

// resetGroupCommitPresence clears only the hash slots touched by the batch and
// drops key slice references so pooled request buffers are never retained.
func (c *primaryMutationCombiner) resetGroupCommitPresence() {
	for i := 0; i < c.seenUsed; i++ {
		c.seenTable[c.seenKeys[i]] = -1
	}
	c.seenUsed = 0
	for i := range c.seen {
		c.seen[i].key = nil
	}
	c.seen = c.seen[:0]
}

// lookupOrInsertGroupCommitPresence looks up key in the batch-local presence
// table. If absent, it calls lookupBase to fetch presence from the writer view
// and records the slot for subsequent same-key operations in FIFO order.
func (c *primaryMutationCombiner) lookupOrInsertGroupCommitPresence(
	key []byte,
	lookupBase func([]byte) (bool, error),
) (idx int, present bool, err error) {
	mask := uint32(len(c.seenTable) - 1)
	slot := groupCommitHashKey(key) & mask
	for {
		entry := c.seenTable[slot]
		if entry < 0 {
			break
		}
		if bytes.Equal(c.seen[entry].key, key) {
			return int(entry), c.seen[entry].present, nil
		}
		slot = (slot + 1) & mask
	}
	present, err = lookupBase(key)
	if err != nil {
		return -1, false, err
	}
	idx = len(c.seen)
	c.seen = append(c.seen, primaryMutationPresence{
		key:     key,
		present: present,
	})
	if c.seenUsed < len(c.seenKeys) {
		c.seenTable[slot] = int16(idx)
		c.seenKeys[c.seenUsed] = uint16(slot)
		c.seenUsed++
	}
	return idx, present, nil
}

// runGroupCommitLeader executes one coalesced DurabilitySync group commit
// synchronously on the calling goroutine (no background goroutine, no sleep).
//
// Lock ordering is strictly c.writer -> combiner.mu (never combiner.mu ->
// c.writer). The leader acquires c.writer before draining combiner.queue so
// every waiter arriving during the previous F_FULLFSYNC joins this single
// batch. After releasing c.writer, the leader signals all followers in the
// batch and, if more waiters are already queued, transfers leadership and the
// mutationWait token directly to queue[0] before returning its own result.
// awaitCombinerWave waits briefly for queued followers to catch up before the
// leader acquires the writer lock. On F_FULLFSYNC (3-4ms barriers) it sleeps
// in 20µs slices up to 450µs; on fsync/fdatasync (~20-30µs barriers) it never
// sleeps and exits early once arrivals pause for groupCommitQuietGapFastSync.
func awaitCombinerWave(queueLen *atomic.Int32, target int, closed *atomic.Bool) {
	awaitCombinerWaveMode(queueLen, target, closed, false)
}

// awaitCombinerWaveMode tunes the fsync quiet-gap adaptive wait for pipelined
// batch waves (batchWave=true: 9us quiet gap / 40us cap to coalesce up to 256
// ops across concurrent pipe=16 clients) versus single-op waves (3us / 15us).
func awaitCombinerWaveMode(queueLen *atomic.Int32, target int, closed *atomic.Bool, batchWave bool) {
	if target <= 0 {
		return
	}
	if closed != nil && closed.Load() {
		return
	}
	if int(queueLen.Load()) >= target {
		return
	}
	if pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough {
		deadline := time.Now().Add(groupCommitBurstWait)
		for spin := 0; ; spin++ {
			if closed != nil && closed.Load() {
				return
			}
			if int(queueLen.Load()) >= target {
				return
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return
			}
			if spin < 32 || remaining <= 20*time.Microsecond {
				runtime.Gosched()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}
	maxWait := groupCommitBurstWaitFastSync
	quietGap := groupCommitQuietGapFastSync
	if batchWave {
		maxWait = groupCommitBatchWaitFastSync
		quietGap = groupCommitBatchQuietGapFastSync
	}
	multiCore := cores.Count() > 1
	now := time.Now()
	deadline := now.Add(maxWait)
	lastGrow := now
	lastLen := queueLen.Load()
	for {
		if closed != nil && closed.Load() {
			return
		}
		cur := queueLen.Load()
		if int(cur) >= target {
			return
		}
		now = time.Now()
		if !now.Before(deadline) {
			return
		}
		if cur > lastLen {
			lastLen = cur
			lastGrow = now
		} else if now.Sub(lastGrow) >= quietGap {
			return
		}
		if !multiCore {
			runtime.Gosched()
		}
	}
}

func (c *Table) waitGroupCommitBurst(targetFollowers int) {
	combiner := c.mutationCombiner
	awaitCombinerWave(&combiner.queueLen, targetFollowers, &combiner.closedFlag)
}

func (c *Table) runGroupCommitLeader(self *primaryMutationRequest) {
	combiner := c.mutationCombiner
	if prev := int(combiner.lastBatchSize.Load()); prev >= 2 {
		c.waitGroupCommitBurst(prev - 1)
	}
	c.writer.Lock()
	group, closed := c.takePrimaryMutationGroupWithLeader(self)
	if closed {
		c.writer.Unlock()
		c.finishGroupCommitLeader(nil, 0, true)
		return
	}
	batchSize := len(group)
	needsDirect := c.applyPrimaryMutationGroupLocked(group)
	c.writer.Unlock()

	if needsDirect {
		for _, req := range group {
			if req.needsDirect {
				req.needsDirect = false
				c.applyPrimaryMutationDirect(req)
			}
		}
	}

	c.finishGroupCommitLeader(group, batchSize, false)
}

// takePrimaryMutationGroupWithLeader drains up to groupMax-1 queued followers
// behind self (preserving exact FIFO order with self at group[0]). The caller
// must hold c.writer. On closed, self.err is set to ErrClosed and no group is
// returned.
func (c *Table) takePrimaryMutationGroupWithLeader(
	self *primaryMutationRequest,
) (group []*primaryMutationRequest, closed bool) {
	combiner := c.mutationCombiner
	combiner.mu.Lock()
	defer combiner.mu.Unlock()
	if combiner.closed {
		self.err = ErrClosed
		return nil, true
	}
	group = combiner.group[:0]
	group = append(group, self)
	bytesUsed := len(self.key) + len(self.value)
	taken := 0
	for len(group) < combiner.groupMax && taken < len(combiner.queue) {
		request := combiner.queue[taken]
		requestBytes := len(request.key) + len(request.value)
		if bytesUsed > combiner.byteMax-requestBytes {
			break
		}
		group = append(group, request)
		bytesUsed += requestBytes
		taken++
	}
	remaining := len(combiner.queue) - taken
	if remaining > 0 {
		copy(combiner.queue, combiner.queue[taken:])
	}
	clear(combiner.queue[remaining:])
	combiner.queue = combiner.queue[:remaining]
	combiner.queueLen.Store(int32(remaining))
	combiner.group = group
	if combiner.waiters > 0 {
		combiner.cond.Broadcast()
	}
	return group, false
}

// finishGroupCommitLeader signals all followers in group[1:], clears
// combiner.group, and either transfers leadership (and the mutationWait token)
// to queue[0] or ends the leader chain and releases mutationWait.
// Must be called without holding c.writer.
func (c *Table) finishGroupCommitLeader(
	group []*primaryMutationRequest,
	batchSize int,
	alreadyClosed bool,
) {
	combiner := c.mutationCombiner
	var nextLeader *primaryMutationRequest
	var closedPending []*primaryMutationRequest
	finishWait := false

	combiner.mu.Lock()
	// Signal followers before releasing combiner.group or promoting nextLeader
	// so no successor leader can overwrite combiner.group while we read it.
	// Follower done channels are buffered (cap 1) and never block.
	for i := 1; i < len(group); i++ {
		req := group[i]
		group[i] = nil
		req.signal()
	}
	if len(group) > 0 {
		group[0] = nil
		combiner.group = group[:0]
	}

	if alreadyClosed || combiner.closed {
		if len(combiner.queue) > 0 {
			closedPending = make([]*primaryMutationRequest, len(combiner.queue))
			copy(closedPending, combiner.queue)
			clear(combiner.queue)
			combiner.queue = combiner.queue[:0]
			combiner.queueLen.Store(0)
		}
		combiner.running = false
		combiner.lastBatchSize.Store(0)
		combiner.leaderState.Store(0)
		finishWait = true
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
	} else if len(combiner.queue) > 0 {
		// Hand leadership directly to the oldest queued waiter, popping it
		// from queue so stop() cannot also drain it. The mutationWait token
		// transfers logically to nextLeader.
		if batchSize >= 2 {
			combiner.lastBatchSize.Store(int32(batchSize))
		} else {
			combiner.lastBatchSize.Store(0)
		}
		nextLeader = combiner.queue[0]
		remaining := len(combiner.queue) - 1
		if remaining > 0 {
			copy(combiner.queue, combiner.queue[1:])
		}
		combiner.queue[remaining] = nil
		combiner.queue = combiner.queue[:remaining]
		combiner.queueLen.Store(int32(remaining))
		nextLeader.promoted = true
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
	} else {
		combiner.running = false
		if batchSize >= 2 {
			combiner.lastBatchSize.Store(int32(batchSize))
			combiner.leaderState.Store(time.Now().Add(groupCommitBurstHoldForSync()).UnixNano())
		} else {
			combiner.lastBatchSize.Store(0)
			combiner.leaderState.Store(0)
		}
		finishWait = true
	}
	combiner.mu.Unlock()

	for _, req := range closedPending {
		req.err = ErrClosed
		req.signal()
	}
	if nextLeader != nil {
		nextLeader.signal()
	}
	if finishWait {
		c.mutationWait.Done()
	}
}

func (c *Table) primaryMutationCombinerEligibleLocked() bool {
	if c == nil || c.mutationCombiner == nil || !c.syncJournalLane() ||
		c.onlineIndexBuild.Load() {
		return false
	}
	return c.primaryEpoch == nil
}

// applyPrimaryMutationGroupLocked executes group while holding c.writer.
// It returns needsDirect=true if one or more requests must be executed outside
// c.writer via applyPrimaryMutationDirect (for example, lane fallback or
// single-request isolation after a pre-publish batch failure).
func (c *Table) applyPrimaryMutationGroupLocked(
	group []*primaryMutationRequest,
) (needsDirect bool) {
	if len(group) == 0 {
		return false
	}
	if c.closed {
		for _, request := range group {
			request.err = ErrClosed
		}
		return false
	}
	if failure := c.PersistenceError(); failure != nil {
		for _, request := range group {
			request.err = failure
		}
		return false
	}
	if len(group) == 1 || !c.primaryMutationCombinerEligibleLocked() {
		for _, request := range group {
			request.needsDirect = true
		}
		return true
	}

	// Pre-validate key/value bounds and row encoding before touching the overlay
	// or WriteBatch so an invalid caller never fails valid siblings.
	validCount := 0
	for _, request := range group {
		if request.err = c.validatePrimaryMutationPayload(request); request.err == nil {
			validCount++
		}
	}
	if validCount == 0 {
		return false
	}

	if err := c.rejectCheckpointGroupOwner(); err != nil {
		for _, request := range group {
			if request.err == nil {
				request.err = err
			}
		}
		return false
	}
	if !c.deferredCanonicalLane() {
		for _, request := range group {
			if request.err == nil {
				request.needsDirect = true
				needsDirect = true
			}
		}
		return needsDirect
	}

	// Keep any pending resident overlay across coalesced sync-journal batches
	// when tryStagePrimaryBatchOrdinaryOverlayLocked can stage directly on top
	// of writerLogicalView(); folding here would force a multi-millisecond leaf
	// rewrite + FSST retrain before every group-commit batch.
	if !c.useSyncPointCut() && c.overlay().hasPending() {
		if foldErr := c.materializePrimaryOverlayPressureLocked(); foldErr != nil {
			for _, request := range group {
				if request.err == nil {
					request.err = foldErr
				}
			}
			return false
		}
	}

	batch := c.filePrivateWriteBatch()
	defer c.releasePrivateFileWriteBatch(batch)

	combiner := c.mutationCombiner
	combiner.initGroupCommitPresence()
	defer combiner.resetGroupCommitPresence()

	stagedCount := 0
	for _, request := range group {
		if request.err != nil {
			continue
		}
		// A typed row was already checked against the schema above.
		if (request.kind == primaryMutationPut || request.kind == primaryMutationPutIfAbsent) &&
			!c.options.OpaqueValues && !IsTypedTuple(request.value) {
			if request.err = c.validatePrimarySchema(request.value); request.err != nil {
				continue
			}
		}
		seenAt, present, presentErr := combiner.lookupOrInsertGroupCommitPresence(
			request.key, c.primaryKeyPresentLocked,
		)
		if presentErr != nil {
			request.err = presentErr
			continue
		}
		switch request.kind {
		case primaryMutationPut:
			err := batch.Put(request.key, request.value)
			if err != nil {
				if errors.Is(err, ErrBatchTooLarge) {
					// Caller issued a single-doc Put; never surface batch limits.
					request.needsDirect = true
					needsDirect = true
				} else {
					request.err = err
				}
				continue
			}
			request.created = !present
			combiner.seen[seenAt].present = true
			stagedCount++
		case primaryMutationPutIfAbsent:
			if present {
				request.created = false
				continue
			}
			err := batch.Put(request.key, request.value)
			if err != nil {
				if errors.Is(err, ErrBatchTooLarge) {
					request.needsDirect = true
					needsDirect = true
				} else {
					request.err = err
				}
				continue
			}
			request.created = true
			combiner.seen[seenAt].present = true
			stagedCount++
		case primaryMutationDelete:
			err := batch.Delete(request.key)
			if err != nil {
				if errors.Is(err, ErrBatchTooLarge) {
					request.needsDirect = true
					needsDirect = true
				} else {
					request.err = err
				}
				continue
			}
			request.deleted = present
			combiner.seen[seenAt].present = false
			stagedCount++
		default:
			request.err = errors.New("vibedb: invalid primary mutation kind")
		}
	}

	if stagedCount == 0 || len(batch.entries) == 0 {
		return needsDirect
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		c.failGroupCommitStaged(group, err)
		return needsDirect
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		c.failGroupCommitStaged(group, err)
		return needsDirect
	}

	published, _, applyErr := c.applyPrimaryBatch(batch)
	if applyErr == nil {
		return needsDirect
	}

	// Never replay after publication or after a persistence poison: recovery
	// may already accept the record.
	if published || c.PersistenceError() != nil {
		c.failGroupCommitStaged(group, applyErr)
		return needsDirect
	}

	// Pre-publish failure without poison: isolate each staged request on the
	// direct single-document path so valid siblings still commit cleanly.
	for _, request := range group {
		if request.err == nil && !request.needsDirect {
			request.created = false
			request.deleted = false
			request.needsDirect = true
			needsDirect = true
		}
	}
	return needsDirect
}

func (c *Table) failGroupCommitStaged(group []*primaryMutationRequest, err error) {
	for _, request := range group {
		if request.err == nil && !request.needsDirect {
			request.created = false
			request.deleted = false
			request.err = err
		}
	}
}

// putIfAbsentPrimaryDirect executes one atomic check-and-insert under c.writer
// (used for uncontended single-writer calls and batch fallback isolation).
func (c *Table) putIfAbsentPrimaryDirect(key, src []byte) (created bool, err error) {
	err = c.Update(func(batch *WriteBatch) error {
		present, checkErr := c.primaryKeyPresentLocked(key)
		if checkErr != nil {
			return checkErr
		}
		if present {
			return nil
		}
		if putErr := batch.Put(key, src); putErr != nil {
			return putErr
		}
		created = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return created, nil
}
