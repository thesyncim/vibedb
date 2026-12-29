package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibekit/cores"
	"github.com/thesyncim/vibekit/cpuwait"
	"github.com/thesyncim/vibekit/pageio"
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

func groupCommitBurstHoldForSyncMode(batchWave bool) time.Duration {
	if pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough {
		return groupCommitBurstHold
	}
	if batchWave {
		return groupCommitBatchHoldFastSync
	}
	return groupCommitBurstHoldFastSync
}

// syncDurationEWMA packs (WALSyncMethod, duration nanos) into a single
// atomic.Uint64 so mode transitions and EWMA updates are linearizable with zero
// torn reads. It uses alpha = 1/4 on sharp upward steps (sample >= 2*prev) and
// rounded alpha = 1/8 in steady state so coalescing waits and hold windows
// adapt quickly to both fast-sync and F_FULLFSYNC device latency.
const (
	ewmaModeShift = 56
	ewmaNanosMask = (uint64(1) << ewmaModeShift) - 1
)

type syncDurationEWMA struct {
	state atomic.Uint64
}

func packSyncEWMA(mode pageio.WALSyncMethod, nanos int64) uint64 {
	return (uint64(mode) << ewmaModeShift) | (uint64(nanos) & ewmaNanosMask)
}

func (e *syncDurationEWMA) record(d time.Duration) {
	e.recordForMode(pageio.EffectiveWALSyncMethod(), d)
}

func (e *syncDurationEWMA) recordForMode(mode pageio.WALSyncMethod, d time.Duration) {
	sample := d.Nanoseconds()
	if sample <= 0 {
		return
	}
	if uint64(sample) > ewmaNanosMask {
		sample = int64(ewmaNanosMask)
	}
	targetMode := uint64(mode)
	for {
		raw := e.state.Load()
		prevMode := raw >> ewmaModeShift
		prev := int64(raw & ewmaNanosMask)
		var next int64
		if prev <= 0 || prevMode != targetMode {
			next = sample
		} else {
			delta := sample - prev
			switch {
			case delta >= prev:
				// Sharp upward step: react faster (alpha = 1/4) to slower barriers.
				next = prev + (delta >> 2)
			case delta >= 0:
				next = prev + ((delta + 4) >> 3)
			default:
				next = prev - ((-delta + 4) >> 3)
			}
			if next <= 0 {
				next = sample
			}
		}
		if e.state.CompareAndSwap(raw, packSyncEWMA(mode, next)) {
			return
		}
	}
}

func (e *syncDurationEWMA) load() int64 {
	if e == nil {
		return 0
	}
	return e.loadForMode(pageio.EffectiveWALSyncMethod())
}

func (e *syncDurationEWMA) loadForMode(mode pageio.WALSyncMethod) int64 {
	if e == nil {
		return 0
	}
	raw := e.state.Load()
	if raw>>ewmaModeShift != uint64(mode) {
		return 0
	}
	return int64(raw & ewmaNanosMask)
}

func clampInt64(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func adaptiveFullSyncWait(ewmaNanos int64) time.Duration {
	if ewmaNanos <= 0 {
		return groupCommitBurstWait
	}
	return time.Duration(clampInt64(ewmaNanos/6, int64(80*time.Microsecond), int64(groupCommitBurstWait)))
}

func adaptiveFastSyncWindow(ewmaNanos int64, batchWave bool) (maxWait, quietGap time.Duration) {
	if ewmaNanos <= 0 {
		if batchWave {
			return groupCommitBatchWaitFastSync, groupCommitBatchQuietGapFastSync
		}
		return groupCommitBurstWaitFastSync, groupCommitQuietGapFastSync
	}
	if batchWave {
		maxWait = time.Duration(clampInt64(ewmaNanos*2, int64(20*time.Microsecond), int64(160*time.Microsecond)))
		quietGap = time.Duration(clampInt64(ewmaNanos*3/5, int64(6*time.Microsecond), int64(40*time.Microsecond)))
		return maxWait, quietGap
	}
	maxWait = time.Duration(clampInt64(ewmaNanos*3/5, int64(8*time.Microsecond), int64(80*time.Microsecond)))
	quietGap = time.Duration(clampInt64(ewmaNanos*3/20, int64(2*time.Microsecond), int64(20*time.Microsecond)))
	return maxWait, quietGap
}

func adaptiveFastSyncHold(ewmaNanos int64, batchWave bool) time.Duration {
	return adaptiveSyncHold(pageio.EffectiveWALSyncMethod(), ewmaNanos, batchWave)
}

func adaptiveSyncHold(mode pageio.WALSyncMethod, ewmaNanos int64, batchWave bool) time.Duration {
	if mode == pageio.WALSyncFsyncWritethrough {
		if ewmaNanos <= 0 {
			return groupCommitBurstHold
		}
		return time.Duration(clampInt64(ewmaNanos/5, int64(100*time.Microsecond), int64(groupCommitBurstHold)))
	}
	if ewmaNanos <= 0 {
		if batchWave {
			return groupCommitBatchHoldFastSync
		}
		return groupCommitBurstHoldFastSync
	}
	if batchWave {
		return time.Duration(clampInt64(ewmaNanos*2, int64(40*time.Microsecond), int64(250*time.Microsecond)))
	}
	return time.Duration(clampInt64(ewmaNanos, int64(15*time.Microsecond), int64(150*time.Microsecond)))
}

// groupCommitSeenBuckets is a power-of-two open-addressed hash table size
// (>= 2 * groupCommitMaxBatch) used by the leader for O(1) duplicate-key
// presence tracking inside one coalesced batch.
const groupCommitSeenBuckets = 512

// groupCommitHashKey hashes a key for the leader-local open-addressed table
// using 8-byte little-endian loads and 64x64->128 multiply-xor mixing (zero
// unsafe, zero allocations, covers every byte for all lengths).
func groupCommitHashKey(key []byte) uint32 {
	const (
		s0 uint64 = 0xa0761d6478bd642f
		s1 uint64 = 0xe7037ed1a0b428db
	)
	n := len(key)
	var h uint64
	switch {
	case n >= 8:
		a := binary.LittleEndian.Uint64(key[:8]) ^ s0
		b := binary.LittleEndian.Uint64(key[n-8:]) ^ s1 ^ uint64(n)
		hi, lo := bits.Mul64(a, b)
		h = hi ^ lo
		if n > 16 {
			for i := 8; i < n-8; i += 8 {
				w := binary.LittleEndian.Uint64(key[i:]) ^ s0
				hi, lo = bits.Mul64(h^w, s1)
				h = hi ^ lo
			}
		}
	case n >= 4:
		a := uint64(binary.LittleEndian.Uint32(key[:4])) ^ s0
		b := uint64(binary.LittleEndian.Uint32(key[n-4:])) ^ s1 ^ uint64(n)
		hi, lo := bits.Mul64(a, b)
		h = hi ^ lo
	case n > 0:
		a := uint64(key[0]) | uint64(key[n>>1])<<8 | uint64(key[n-1])<<16 | uint64(n)<<24
		hi, lo := bits.Mul64(a^s0, s1)
		h = hi ^ lo
	default:
		return 0
	}
	return uint32(h ^ (h >> 32))
}

// initGroupCommitPresence clears the batch-local seen slice before a new batch.
func (c *primaryMutationCombiner) initGroupCommitPresence() {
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
	awaitCombinerWaveAdaptive(queueLen, target, closed, false, 0)
}

// awaitCombinerWaveMode tunes the fsync quiet-gap adaptive wait for pipelined
// batch waves versus single-op waves.
func awaitCombinerWaveMode(queueLen *atomic.Int32, target int, closed *atomic.Bool, batchWave bool) {
	awaitCombinerWaveAdaptive(queueLen, target, closed, batchWave, 0)
}

// awaitCombinerWaveAdaptive uses ewmaNanos (when > 0) to adapt wait caps and
// quiet-gap windows to observed barrier latency for both fast-sync and
// F_FULLFSYNC, batching atomic queue polls to cut clock-read overhead.
func awaitCombinerWaveAdaptive(queueLen *atomic.Int32, target int, closed *atomic.Bool, batchWave bool, ewmaNanos int64) {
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
		deadline := time.Now().Add(adaptiveFullSyncWait(ewmaNanos))
		var backoff cpuwait.Backoff
		for spin := 0; ; spin++ {
			if closed != nil && closed.Load() {
				return
			}
			if int(queueLen.Load()) >= target {
				return
			}
			if spin < 32 {
				if spin&7 == 7 && !time.Now().Before(deadline) {
					return
				}
				backoff.Spin()
				continue
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return
			}
			if remaining <= 20*time.Microsecond {
				backoff.Spin()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}
	maxWait, quietGap := adaptiveFastSyncWindow(ewmaNanos, batchWave)
	multiCore := cores.Count() > 1
	now := time.Now()
	deadline := now.Add(maxWait)
	lastGrow := now
	lastLen := queueLen.Load()
	const pollBatch = 64
	var backoff cpuwait.Backoff
	for {
		grew := false
		for range pollBatch {
			if closed != nil && closed.Load() {
				return
			}
			cur := queueLen.Load()
			if int(cur) >= target {
				return
			}
			if cur > lastLen {
				lastLen = cur
				grew = true
				break
			}
			if !multiCore {
				backoff.Spin()
				break
			}
		}
		now = time.Now()
		if !now.Before(deadline) {
			return
		}
		if grew {
			lastGrow = now
		} else if now.Sub(lastGrow) >= quietGap {
			return
		}
	}
}

func (c *Table) waitGroupCommitBurst(targetFollowers int) {
	combiner := c.mutationCombiner
	awaitCombinerWaveAdaptive(&combiner.queueLen, targetFollowers, &combiner.closedFlag, false, combiner.syncEWMA.load())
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
	return c.drainPrimaryMutationGroupLocked(self)
}

func (c *Table) drainPrimaryMutationGroupLocked(
	self *primaryMutationRequest,
) (group []*primaryMutationRequest, closed bool) {
	combiner := c.mutationCombiner
	combiner.mu.Lock()
	defer combiner.mu.Unlock()
	if self != nil {
		if combiner.closed {
			self.err = ErrClosed
			return nil, true
		}
	} else if combiner.ringLen == 0 {
		combiner.running = false
		combiner.leaderState.Store(0)
		combiner.syncQueueLen()
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
		return nil, false
	}
	group = combiner.group[:0]
	bytesUsed := 0
	if self != nil {
		group = append(group, self)
		bytesUsed = len(self.key) + len(self.value)
	}
	for len(group) < combiner.groupMax && combiner.ringLen > 0 {
		request := combiner.peekFront()
		requestBytes := len(request.key) + len(request.value)
		if len(group) != 0 && bytesUsed > combiner.byteMax-requestBytes {
			break
		}
		combiner.popFront()
		group = append(group, request)
		bytesUsed += requestBytes
	}
	combiner.syncQueueLen()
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
	var wakeHead *primaryMutationRequest
	var nextLeader *primaryMutationRequest
	var closedPending []*primaryMutationRequest
	finishWait := false

	combiner.mu.Lock()
	// Unlink followers into a stack-local intrusive list before releasing
	// combiner.group or promoting nextLeader so no successor leader can
	// overwrite combiner.group while we signal outside combiner.mu.
	for i := len(group) - 1; i >= 1; i-- {
		req := group[i]
		group[i] = nil
		req.nextWake = wakeHead
		wakeHead = req
	}
	if len(group) > 0 {
		group[0] = nil
		combiner.group = group[:0]
	}

	if alreadyClosed || combiner.closed {
		if combiner.ringLen > 0 {
			closedPending = combiner.drainAll()
		}
		combiner.running = false
		combiner.lastBatchSize.Store(0)
		combiner.leaderState.Store(0)
		finishWait = true
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
	} else if combiner.ringLen > 0 {
		// Hand leadership directly to the oldest queued waiter, popping it
		// from the ring so stop() cannot also drain it. The mutationWait token
		// transfers logically to nextLeader.
		if batchSize >= 2 {
			combiner.lastBatchSize.Store(int32(batchSize))
		} else {
			combiner.lastBatchSize.Store(0)
		}
		nextLeader = combiner.popFront()
		combiner.syncQueueLen()
		nextLeader.promoted = true
		if combiner.waiters > 0 {
			combiner.cond.Broadcast()
		}
	} else {
		combiner.running = false
		if batchSize >= 2 {
			mode := pageio.EffectiveWALSyncMethod()
			hold := adaptiveSyncHold(mode, combiner.syncEWMA.loadForMode(mode), false)
			combiner.lastBatchSize.Store(int32(batchSize))
			combiner.leaderState.Store(time.Now().Add(hold).UnixNano())
		} else {
			combiner.lastBatchSize.Store(0)
			combiner.leaderState.Store(0)
		}
		finishWait = true
	}
	combiner.mu.Unlock()

	// Unlink before signaling because woken callers immediately recycle requests.
	for req := wakeHead; req != nil; {
		next := req.nextWake
		req.nextWake = nil
		req.signal()
		req = next
	}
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
	batchFull := false
	for _, request := range group {
		if request.err != nil {
			continue
		}
		if batchFull {
			request.needsDirect = true
			needsDirect = true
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
					// Defer this and all later requests so FIFO order (and
					// same-key visibility) is strictly preserved.
					request.needsDirect = true
					needsDirect = true
					batchFull = true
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
					batchFull = true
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
					batchFull = true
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

	syncStart := time.Now()
	published, _, applyErr := c.applyPrimaryBatch(batch)
	if applyErr == nil {
		if published {
			combiner.syncEWMA.record(time.Since(syncStart))
		}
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
