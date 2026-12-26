package driver

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	directWriteMaxBatch = 64

	// Cold-start coalescing defaults before the first observed ack.Wait() sample,
	// aligned with store/durable's sync-duration EWMA controller so the driver
	// combiner never stacks oversized fixed waits on top of store/durable.
	// Uncontended single-client callers bypass this completely (leaderState==0).
	directWriteHoldFastSyncDefault     = 40 * time.Microsecond
	directWriteWaitFastSyncDefault     = 25 * time.Microsecond
	directWriteQuietGapFastSyncDefault = 8 * time.Microsecond

	directWriteHoldFullDefault     = 500 * time.Microsecond
	directWriteWaitFullDefault     = 450 * time.Microsecond
	directWriteQuietGapFullDefault = 180 * time.Microsecond
)

// directSyncEWMA tracks an integer EWMA (alpha = 1/8) of observed ack.Wait()
// barrier durations per WAL sync mode so coalescing windows adapt smoothly to
// actual device fsync/F_FULLFSYNC latency without double-waiting.
type directSyncEWMA struct {
	mode  atomic.Int32
	nanos atomic.Int64
}

func (e *directSyncEWMA) record(d time.Duration) {
	sample := d.Nanoseconds()
	if sample <= 0 {
		return
	}
	mode := int32(pageio.EffectiveWALSyncMethod())
	if e.mode.Load() != mode {
		e.mode.Store(mode)
		e.nanos.Store(sample)
		return
	}
	for {
		prev := e.nanos.Load()
		var next int64
		if prev <= 0 {
			next = sample
		} else {
			next = prev - (prev >> 3) + (sample >> 3)
			if next <= 0 {
				next = sample
			}
		}
		if e.nanos.CompareAndSwap(prev, next) {
			return
		}
	}
}

func (e *directSyncEWMA) load() int64 {
	if e == nil || e.mode.Load() != int32(pageio.EffectiveWALSyncMethod()) {
		return 0
	}
	return e.nanos.Load()
}

func clampDurationNanos(v, lo, hi int64) time.Duration {
	if v < lo {
		return time.Duration(lo)
	}
	if v > hi {
		return time.Duration(hi)
	}
	return time.Duration(v)
}

func adaptiveDirectWriteWindow(ewmaNanos int64, fullSync, overlapped bool) (maxWait, quietGap time.Duration) {
	if fullSync {
		if ewmaNanos <= 0 {
			return directWriteWaitFullDefault, directWriteQuietGapFullDefault
		}
		maxWait = clampDurationNanos(ewmaNanos/3, int64(250*time.Microsecond), int64(2000*time.Microsecond))
		quietGap = clampDurationNanos(ewmaNanos/10, int64(100*time.Microsecond), int64(750*time.Microsecond))
		return maxWait, quietGap
	}
	if ewmaNanos <= 0 {
		maxWait = directWriteWaitFastSyncDefault
		quietGap = directWriteQuietGapFastSyncDefault
	} else {
		maxWait = clampDurationNanos(ewmaNanos, int64(15*time.Microsecond), int64(90*time.Microsecond))
		quietGap = clampDurationNanos(ewmaNanos*3/10, int64(6*time.Microsecond), int64(20*time.Microsecond))
	}
	// When a prior fast-sync wave is already in ack.Wait(), narrow the spin cap
	// gently so wave N+1 tracks wave N's barrier without crushing quietGap
	// below Go's goroutine-wakeup jitter (~5µs) and fragmenting waves.
	if overlapped {
		if ewmaNanos > 0 {
			maxWait = clampDurationNanos(ewmaNanos*4/5, int64(15*time.Microsecond), int64(60*time.Microsecond))
			quietGap = clampDurationNanos(ewmaNanos/4, int64(5*time.Microsecond), int64(15*time.Microsecond))
		} else {
			maxWait = 20 * time.Microsecond
			quietGap = 6 * time.Microsecond
		}
	}
	return maxWait, quietGap
}

func adaptiveDirectWriteHold(ewmaNanos int64, fullSync bool) time.Duration {
	if fullSync {
		if ewmaNanos <= 0 {
			return directWriteHoldFullDefault
		}
		return clampDurationNanos(ewmaNanos/3, int64(300*time.Microsecond), int64(2000*time.Microsecond))
	}
	if ewmaNanos <= 0 {
		return directWriteHoldFastSyncDefault
	}
	return clampDurationNanos(ewmaNanos*3/2, int64(25*time.Microsecond), int64(150*time.Microsecond))
}

type directWriteKind uint8

const (
	directWriteUpdate directWriteKind = iota + 1
	directWriteInsert
)

// directWriteReq carries one pre-validated, pre-encoded direct single-row
// UPDATE or literal INSERT into a table's leader-follower flat-combiner.
// Borrowed slices remain frozen because the submitting goroutine blocks on
// done until the wave leader has finished apply + fsync.
type directWriteReq struct {
	kind      directWriteKind
	tableName string
	epoch     *catalogLayoutEpoch

	// Common key (borrowed from caller's per-conn buffer while blocked).
	key []byte

	// UPDATE fields.
	fieldKey []byte
	op       durable.FieldDeltaOp
	operand  int64

	// INSERT fields.
	doc        []byte
	typedCols  []durable.ExactTypedColumn
	hasGen     bool
	genColPath string
	tsv        *pgfts.TSVector

	// Outcome populated by the leader before signaling done.
	handled  bool
	updated  bool
	retry    bool
	promoted bool
	err      error
	done     chan struct{}
	next     *directWriteReq
}

func (r *directWriteReq) signal() {
	r.done <- struct{}{}
}

func (r *directWriteReq) reset() {
	r.kind = 0
	r.tableName = ""
	r.epoch = nil
	r.key = nil
	r.fieldKey = nil
	r.op = 0
	r.operand = 0
	r.doc = nil
	r.typedCols = nil
	r.hasGen = false
	r.genColPath = ""
	r.tsv = nil
	r.handled = false
	r.updated = false
	r.retry = false
	r.promoted = false
	r.err = nil
	r.next = nil
}

var directWriteReqPool = sync.Pool{
	New: func() any {
		return &directWriteReq{
			done: make(chan struct{}, 1),
		}
	},
}

type directWriteWaveScratch struct {
	ops     [directWriteMaxBatch]durable.FieldDeltaBatchOp
	entries [directWriteMaxBatch]durable.TypedInsertEntry
	pub     [directWriteMaxBatch]bool
	errs    [directWriteMaxBatch]error
	reqs    [directWriteMaxBatch]*directWriteReq
	keys    [directWriteMaxBatch][]byte
	found   [directWriteMaxBatch]bool
}

var directWriteWaveScratchPool = sync.Pool{
	New: func() any { return new(directWriteWaveScratch) },
}

// directWriteCombiner coalesces concurrent single-row direct UPDATEs and
// literal INSERTs on one table into one claimTable acquisition, one
// PrepareBatch + pwrite, and one fsync barrier. Zero background goroutines.
//
// Uncontended single-client callers bypass this completely when
// leaderState==0 && queueLen==0 && t.claim.TryLock().
type directWriteCombiner struct {
	leaderState   atomic.Int64 // 0=idle, -1=active leader, >0=post-wave hold deadline ns
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	peakBatch     atomic.Int32
	inFlight      atomic.Int32 // waves currently awaiting a pending ack.Wait()
	syncEWMA      directSyncEWMA
	smallStreak   int32
	mu            sync.Mutex
	running       bool
	head          *directWriteReq
	tail          *directWriteReq
	queued        int
}

func (dc *directWriteCombiner) enqueueLocked(req *directWriteReq) {
	req.next = nil
	if dc.tail == nil {
		dc.head = req
		dc.tail = req
	} else {
		dc.tail.next = req
		dc.tail = req
	}
	dc.queued++
	dc.queueLen.Store(int32(dc.queued))
}

func (dc *directWriteCombiner) shouldQueue(t *table) bool {
	if st := dc.leaderState.Load(); st != 0 {
		if st < 0 || time.Now().UnixNano() < st {
			return true
		}
		if dc.leaderState.CompareAndSwap(st, 0) {
			dc.lastBatchSize.Store(0)
			dc.peakBatch.Store(0)
		}
	}
	if dc.queueLen.Load() > 0 {
		return true
	}
	if t.claim.TryLock() {
		return false
	}
	return true
}

func awaitDirectWriteWave(queueLen *atomic.Int32, target int, ewmaNanos int64, fullSync, overlapped bool) {
	if target <= 0 || int(queueLen.Load()) >= target {
		return
	}
	maxWait, quietGap := adaptiveDirectWriteWindow(ewmaNanos, fullSync, overlapped)
	if fullSync {
		now := time.Now()
		deadline := now.Add(maxWait)
		lastGrow := now
		lastLen := queueLen.Load()
		for spin := 0; ; spin++ {
			cur := queueLen.Load()
			if int(cur) >= target {
				return
			}
			if cur > lastLen {
				lastLen = cur
				lastGrow = time.Now()
			} else if spin < 32 && spin&7 != 7 {
				runtime.Gosched()
				continue
			} else {
				now = time.Now()
				if !now.Before(deadline) || now.Sub(lastGrow) >= quietGap {
					return
				}
			}
			if spin < 32 {
				runtime.Gosched()
				continue
			}
			remaining := deadline.Sub(time.Now())
			if remaining <= 0 {
				return
			}
			if remaining <= 20*time.Microsecond {
				runtime.Gosched()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}
	// Exit immediately once peak peer count (target) has arrived (zero dead
	// spin after the last peer), batching atomic polls to avoid per-iteration
	// monotonic clock calls.
	multiCore := cores.Count() > 1
	now := time.Now()
	deadline := now.Add(maxWait)
	lastGrow := now
	lastLen := queueLen.Load()
	const pollBatch = 16
	for {
		grew := false
		for range pollBatch {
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
				runtime.Gosched()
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

// submitDirectWrite enqueues req on t.directCombiner and waits for its durable
// result. The caller MUST hold d.mu.RLock(); submitDirectWrite ALWAYS releases
// d.mu.RLock() before returning.
func (d *database) submitDirectWrite(t *table, req *directWriteReq) (handled, updated, retry bool, err error) {
	dc := &t.directCombiner
	dc.mu.Lock()
	if !dc.running {
		dc.running = true
		dc.leaderState.Store(-1)
		dc.mu.Unlock()
		d.runDirectWriteLeader(t, dc, req)
	} else {
		dc.enqueueLocked(req)
		dc.mu.Unlock()
		d.mu.RUnlock()
		<-req.done
		if req.promoted {
			req.promoted = false
			d.mu.RLock()
			d.runDirectWriteLeader(t, dc, req)
		}
	}
	handled, updated, retry, err = req.handled, req.updated, req.retry, req.err
	req.reset()
	directWriteReqPool.Put(req)
	return handled, updated, retry, err
}

func (d *database) failDirectWriteQueueLocked(dc *directWriteCombiner, self *directWriteReq) {
	dc.mu.Lock()
	head := dc.head
	dc.head = nil
	dc.tail = nil
	dc.queued = 0
	dc.queueLen.Store(0)
	dc.running = false
	dc.leaderState.Store(0)
	dc.lastBatchSize.Store(0)
	dc.peakBatch.Store(0)
	dc.smallStreak = 0
	dc.mu.Unlock()
	d.mu.RUnlock()

	self.retry = true
	for r := head; r != nil; {
		next := r.next
		r.next = nil
		r.retry = true
		r.signal()
		r = next
	}
}

// runDirectWriteLeader executes one coalesced wave while holding d.mu.RLock(),
// always releases d.mu.RLock(), promotes the next queued leader (if any)
// BEFORE waiting on fsync so wave N+1 overlaps with wave N's barrier, and
// signals every follower strictly AFTER ack.Wait() completes.
func (d *database) runDirectWriteLeader(t *table, dc *directWriteCombiner, self *directWriteReq) {
	fullSync := pageio.EffectiveWALSyncMethod() == pageio.WALSyncFsyncWritethrough
	if prev := int(dc.lastBatchSize.Load()); prev >= 2 {
		peak := int(dc.peakBatch.Load())
		if peak > prev {
			prev = peak
		}
		target := min(prev-1, directWriteMaxBatch-1)
		awaitDirectWriteWave(&dc.queueLen, target, dc.syncEWMA.load(), fullSync, !fullSync && dc.inFlight.Load() > 0)
	}

	curEpoch := d.layoutEpoch.Load()
	if d.closed || d.catalogNeedsSettleLocked() ||
		curEpoch != self.epoch || d.tables[self.tableName] != t ||
		t.collection == nil {
		d.failDirectWriteQueueLocked(dc, self)
		return
	}

	var local [directWriteMaxBatch]*directWriteReq
	dc.mu.Lock()
	local[0] = self
	take := min(dc.queued, directWriteMaxBatch-1)
	if take > 0 {
		cur := dc.head
		for i := range take {
			next := cur.next
			cur.next = nil
			local[1+i] = cur
			cur = next
		}
		dc.head = cur
		if cur == nil {
			dc.tail = nil
		}
		dc.queued -= take
		dc.queueLen.Store(int32(dc.queued))
	}
	dc.mu.Unlock()
	n := 1 + take

	// Validate epoch/table match per request before claiming the table.
	eligible := 0
	for i := range n {
		r := local[i]
		if r.epoch != curEpoch || r.tableName != self.tableName {
			r.retry = true
			continue
		}
		eligible++
	}

	var ack durable.WriteAck
	drainNow := false
	if eligible > 0 {
		d.claimTable(t)
		if eligible == 1 && !self.retry {
			drainNow = d.applySingleDirectWriteLocked(t, self)
		} else {
			scratch := directWriteWaveScratchPool.Get().(*directWriteWaveScratch)
			// Execute contiguous runs of identical kind to preserve strict FIFO
			// ordering for mixed concurrent INSERT+UPDATE on the same row.
			i := 0
			for i < n {
				r0 := local[i]
				if r0.retry {
					i++
					continue
				}
				j := i + 1
				for j < n && !local[j].retry && local[j].kind == r0.kind {
					j++
				}
				if j-i == 1 {
					if d.applySingleDirectWriteLocked(t, local[i]) {
						drainNow = true
					}
				} else if r0.kind == directWriteUpdate {
					if d.applyDirectUpdateRunLocked(t, &local, i, j, scratch) {
						drainNow = true
					}
				} else {
					if d.applyDirectInsertRunLocked(t, &local, i, j, scratch) {
						drainNow = true
					}
				}
				i = j
			}
			clear(scratch.reqs[:])
			clear(scratch.keys[:])
			clear(scratch.ops[:])
			clear(scratch.entries[:])
			clear(scratch.errs[:])
			directWriteWaveScratchPool.Put(scratch)
		}
		ack = t.releaseTable()
	}
	d.mu.RUnlock()

	if drainNow {
		d.mu.Lock()
		d.drainPendingConflictsLocked()
		d.mu.Unlock()
	}

	// On fast sync (~22µs), hand off leadership before waiting on fsync so
	// wave N+1 overlaps prepare + pwrite with wave N's barrier.
	// On F_FULLFSYNC (~3-5ms), wait for ack.Wait() and wake followers BEFORE
	// releasing leadership or starting the hold timer so 16 concurrent writers
	// never split into two out-of-phase 8-writer barriers.
	if !fullSync {
		nextLeader := finishDirectWriteWave(dc, n, false)
		pending := ack.Pending()
		if pending {
			dc.inFlight.Add(1)
		}
		if nextLeader != nil {
			nextLeader.signal()
		}
		// ZERO durability compromise: wait for fsync covering the entire wave
		// BEFORE signaling any follower or returning self.
		var ackErr error
		if pending {
			start := time.Now()
			ackErr = ack.Wait()
			dc.inFlight.Add(-1)
			if ackErr == nil {
				dc.syncEWMA.record(time.Since(start))
			}
		} else {
			ackErr = ack.Wait()
		}
		signalDirectWriteWave(&local, n, ackErr)
		return
	}

	// ZERO durability compromise: wait for F_FULLFSYNC covering the entire wave
	// BEFORE signaling any follower, returning self, or promoting wave N+1.
	pending := ack.Pending()
	var start time.Time
	if pending {
		start = time.Now()
	}
	ackErr := ack.Wait()
	if pending && ackErr == nil {
		dc.syncEWMA.record(time.Since(start))
	}
	signalDirectWriteWave(&local, n, ackErr)
	if nextLeader := finishDirectWriteWave(dc, n, true); nextLeader != nil {
		nextLeader.signal()
	}
}

func signalDirectWriteWave(local *[directWriteMaxBatch]*directWriteReq, n int, ackErr error) {
	for i := 1; i < n; i++ {
		r := local[i]
		if ackErr != nil && r.err == nil && !r.retry {
			r.err = ackErr
		}
		r.signal()
	}
	if ackErr != nil && local[0].err == nil && !local[0].retry {
		local[0].err = ackErr
	}
}

func finishDirectWriteWave(dc *directWriteCombiner, n int, fullSync bool) *directWriteReq {
	var nextLeader *directWriteReq
	dc.mu.Lock()
	if n >= 2 {
		updateDirectWriteBatchStats(dc, n)
	} else if qn := int32(dc.queued); qn > 0 {
		// Do not collapse batch hints when queued peers already arrived while
		// this wave was in flight.
		if dc.lastBatchSize.Load() < qn+1 {
			dc.lastBatchSize.Store(qn + 1)
		}
		if dc.peakBatch.Load() < qn+1 {
			dc.peakBatch.Store(qn + 1)
		}
	} else {
		dc.lastBatchSize.Store(0)
		dc.peakBatch.Store(0)
		dc.smallStreak = 0
	}
	if dc.queued > 0 {
		nextLeader = popDirectWriteLeaderLocked(dc)
	} else {
		dc.running = false
		if n >= 2 {
			hold := adaptiveDirectWriteHold(dc.syncEWMA.load(), fullSync)
			dc.leaderState.Store(time.Now().Add(hold).UnixNano())
		} else {
			dc.leaderState.Store(0)
		}
	}
	dc.mu.Unlock()
	return nextLeader
}

func updateDirectWriteBatchStats(dc *directWriteCombiner, n int) {
	if n >= 2 {
		dc.lastBatchSize.Store(int32(n))
		peak := int(dc.peakBatch.Load())
		if n >= peak {
			dc.peakBatch.Store(int32(n))
			dc.smallStreak = 0
		} else {
			dc.smallStreak++
			if dc.smallStreak >= 2 {
				dc.peakBatch.Store(int32(n))
				dc.smallStreak = 0
			}
		}
	} else {
		dc.lastBatchSize.Store(0)
		dc.peakBatch.Store(0)
		dc.smallStreak = 0
	}
}

func popDirectWriteLeaderLocked(dc *directWriteCombiner) *directWriteReq {
	nextLeader := dc.head
	dc.head = nextLeader.next
	if dc.head == nil {
		dc.tail = nil
	}
	nextLeader.next = nil
	dc.queued--
	dc.queueLen.Store(int32(dc.queued))
	nextLeader.promoted = true
	return nextLeader
}

func (d *database) applySingleDirectWriteLocked(t *table, r *directWriteReq) bool {
	if r.kind == directWriteUpdate {
		before := t.collection.LatestGeneration()
		h, updated, derr := t.collection.UpdateJSONIntFieldDirect(r.key, r.fieldKey, r.op, r.operand)
		r.handled = h
		r.updated = updated
		r.err = derr
		return h && ((updated && derr == nil) || (derr != nil && collectionMutationPublished(t.collection, before, derr))) &&
			!t.conflicts.recordWriteNoActiveAtomic() && enqueuePendingConflict(d, t, r.key, nil, 0)
	}
	col := t.collection
	found, err := col.LatestContainsKey(r.key)
	if err == nil && found {
		err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, r.key)
	}
	drainNow := false
	if err == nil {
		before := col.LatestGeneration()
		if len(r.typedCols) > 0 {
			_, err = col.PutWithTypedColumns(r.key, r.doc, r.typedCols)
		} else {
			_, err = col.Put(r.key, r.doc)
		}
		if collectionMutationPublished(col, before, err) {
			if !t.conflicts.recordWriteNoActiveAtomic() {
				drainNow = enqueuePendingConflict(d, t, r.key, nil, 0)
			}
			if r.hasGen {
				d.pgftsOnPutNewTSVLocked(r.tableName, t, r.key, r.genColPath, r.tsv, r.doc)
			} else {
				d.pgftsOnPutNewTSVLocked(r.tableName, t, r.key, "", nil, r.doc)
			}
		}
	}
	r.handled = true
	r.err = err
	return drainNow
}

func (d *database) applyDirectUpdateRunLocked(t *table, local *[directWriteMaxBatch]*directWriteReq, start, end int, scratch *directWriteWaveScratch) bool {
	k := end - start
	ops := scratch.ops[:k]
	for i := range k {
		r := local[start+i]
		ops[i] = durable.FieldDeltaBatchOp{
			Key:      r.key,
			FieldKey: r.fieldKey,
			Op:       r.op,
			Operand:  r.operand,
		}
	}
	before := t.collection.LatestGeneration()
	batchErr := t.collection.UpdateJSONIntFieldDirectBatch(ops)
	drainNow := false
	for i := range k {
		r := local[start+i]
		r.handled = ops[i].Handled
		r.updated = ops[i].Updated
		if ops[i].Err != nil {
			r.err = ops[i].Err
		} else if batchErr != nil && ops[i].Handled {
			r.err = batchErr
		}
		if ops[i].Handled && ((ops[i].Updated && r.err == nil) || (r.err != nil && collectionMutationPublished(t.collection, before, r.err))) &&
			!t.conflicts.recordWriteNoActiveAtomic() && enqueuePendingConflict(d, t, r.key, nil, 0) {
			drainNow = true
		}
	}
	return drainNow
}

func (d *database) applyDirectInsertRunLocked(t *table, local *[directWriteMaxBatch]*directWriteReq, start, end int, scratch *directWriteWaveScratch) bool {
	col := t.collection
	cand := scratch.reqs[:0]
	candKeys := scratch.keys[:0]
	for idx := start; idx < end; idx++ {
		r := local[idx]
		r.handled = true
		dup := false
		for _, prev := range candKeys {
			if bytes.Equal(prev, r.key) {
				dup = true
				break
			}
		}
		if dup {
			r.err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, r.key)
			continue
		}
		candKeys = append(candKeys, r.key)
		cand = append(cand, r)
	}
	if len(cand) == 0 {
		return false
	}
	foundBuf := scratch.found[:len(cand)]
	if err := col.LatestContainsKeys(candKeys, foundBuf); err != nil {
		for _, r := range cand {
			r.err = err
		}
		return false
	}
	entries := scratch.entries[:0]
	mapped := scratch.reqs[:0]
	for i, r := range cand {
		if foundBuf[i] {
			r.err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, r.key)
			continue
		}
		mapped = append(mapped, r)
		entries = append(entries, durable.TypedInsertEntry{
			Key:       r.key,
			Doc:       r.doc,
			TypedCols: r.typedCols,
		})
	}
	if len(entries) == 0 {
		return false
	}
	before := col.LatestGeneration()
	for i := range entries {
		entries[i].Before = before
	}
	pub := scratch.pub[:len(entries)]
	errs := scratch.errs[:len(entries)]
	col.SubmitTypedInsertBatch(entries, pub, errs)
	drainNow := false
	anyPub := false
	for i, r := range mapped {
		if err := errs[i]; err != nil {
			r.err = err
		}
		if !pub[i] {
			if errs[i] != nil && col.PersistenceError() != nil &&
				!t.conflicts.recordWriteNoActiveAtomic() &&
				enqueuePendingConflict(d, t, r.key, nil, 0) {
				drainNow = true
			}
			continue
		}
		anyPub = true
		if !t.conflicts.recordWriteNoActiveAtomic() &&
			enqueuePendingConflict(d, t, r.key, nil, 0) {
			drainNow = true
		}
	}
	if anyPub {
		d.pgftsOnPutNewTSVBatchLocked(mapped[0].tableName, t, mapped, pub)
	}
	return drainNow
}
