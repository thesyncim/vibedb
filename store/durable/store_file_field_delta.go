package durable

import (
	"bytes"
	"errors"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// FieldDeltaOp selects a direct top-level integer field mutation.
type FieldDeltaOp uint8

const (
	// FieldDeltaAddInt64 adds operand to the existing integer field using
	// checked int64 arithmetic. Overflow returns handled=false so callers fall
	// back to the general SQL path and report range error 22003.
	FieldDeltaAddInt64 FieldDeltaOp = iota
	// FieldDeltaSetInt64 replaces the existing integer field with operand.
	FieldDeltaSetInt64
)

const (
	fieldDeltaInlineKeyCap      = 64
	fieldDeltaInlineFieldKeyCap = 64
)

// UpdateJSONIntFieldDirect applies a single-key top-level canonical integer
// field mutation directly on an ordered-primary overlay table when the caller
// has proved the mutated column is not indexed, not part of the primary key,
// and not read by any generated column, check constraint, foreign key, EXCLUDE
// constraint, or trigger.
//
// Uncontended single-writer calls run inline with 0 allocs/op warm. Concurrent
// callers coalesce inside fieldDeltaCombiner — merging same-key deltas in FIFO
// order into one overlay record, one sorted VJW batch journal record via
// PrepareBatch, one DataSync, and one snapshotGate reader fence (including on
// tables with exact secondary indexes because key, stable posting slot, and all
// indexed columns remain byte-identical).
//
// Returns handled=false with zero side effects whenever any precondition is
// not met, letting the caller fall back cleanly to the general SQL path.
func (c *Table) UpdateJSONIntFieldDirect(
	key []byte,
	fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled bool, updated bool, err error) {
	if c == nil || len(key) == 0 || len(fieldKey) < 3 ||
		fieldKey[0] != '"' || fieldKey[len(fieldKey)-1] != ':' ||
		c.options.OpaqueValues || c.isColumnar() || c.onlineIndexBuild.Load() {
		return false, false, nil
	}
	if len(key) > c.options.MaxKeyBytes || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, false, nil
	}
	if !c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass {
		return false, false, nil
	}

	// Fast uncontended 1-client path: skip sync.Map lookup when no combiner exists.
	if len(key) <= fieldDeltaInlineKeyCap && len(fieldKey) <= fieldDeltaInlineFieldKeyCap {
		if fieldDeltaCombinerCount.Load() == 0 {
			if c.writer.TryLock() {
				defer c.writer.Unlock()
				return c.updateJSONIntFieldDirectLocked(key, fieldKey, op, operand)
			}
		} else if comb := lookupFieldDeltaCombiner(c); comb == nil || !comb.shouldQueue(c) {
			if c.writer.TryLock() {
				defer c.writer.Unlock()
				return c.updateJSONIntFieldDirectLocked(key, fieldKey, op, operand)
			}
		}
		return c.submitFieldDeltaGroup(key, fieldKey, op, operand)
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	return c.updateJSONIntFieldDirectLocked(key, fieldKey, op, operand)
}

func (c *Table) updateJSONIntFieldDirectLocked(
	key []byte,
	fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled bool, updated bool, err error) {
	if c.closed || c.PersistenceError() != nil || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass ||
		c.primaryUnifiedOverlay == nil || len(c.primaryPendingParents) != 0 {
		return false, false, nil
	}
	view, vok := c.writerLogicalView()
	if !vok || view.state == nil {
		return false, false, nil
	}
	planningState := view.planningState()
	state := &planningState
	router := c.primaryRouter.Load()
	if router == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, nil
	}
	route, routeErr := c.currentPrimaryResidentRoute(state, key)
	if routeErr != nil {
		return false, false, nil
	}
	if route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return false, false, nil
	}
	lease, acquireErr := router.AcquireLeaf(c.cache, route)
	if acquireErr != nil {
		return false, false, acquireErr
	}
	defer lease.Release()

	overlay := c.primaryUnifiedOverlay
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, nil
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, nil
	}

	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	baseRank, baseFound := stripe.FindKey(key)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed && baseFound {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupPendingWithWide(
		route.Bucket, route.Hash, key,
	)
	var oldRaw []byte
	stableSlot := baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		oldRaw = current
		stableSlot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		return true, false, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return true, false, nil
		}
		if largeUnindexed {
			stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(route.Bucket, route.Hash)
			if !slotOK {
				return false, false, nil
			}
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return false, false, nil
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(
			c.overflowValueScratch[:0], baseRank,
		)
		if !decoded {
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldRaw = c.overflowValueScratch
	default:
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	if cap(c.primaryUnifiedCanonical) < len(oldRaw)+24 {
		c.primaryUnifiedCanonical = make([]byte, 0, len(oldRaw)+24)
	}
	newDoc, unchanged, spliced := spliceCanonicalJSONIntField(
		c.primaryUnifiedCanonical[:0], oldRaw, fieldKey, op, operand,
	)
	if !spliced {
		return false, false, nil
	}
	c.primaryUnifiedCanonical = newDoc
	if unchanged {
		return true, true, nil
	}
	if len(newDoc) > c.options.InlineValueBytes {
		return false, false, nil
	}

	bInfo := overlay.pendingBucketInfo(route.Bucket)
	rawDelta := len(newDoc) - len(oldRaw)
	if stripe.EncodedPayloadBytes()+bInfo.rawBytes+rawDelta >
		storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize {
		return false, false, nil
	}
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, nil
	}
	hdr := c.journal.Header()
	maxCap := c.journal.MaxCapacity()
	padded := storeio.RecoveryRecordPaddedSize(hdr.SectorSize, len(key), len(newDoc))
	cursor := c.journal.Cursor()
	if padded <= 0 || cursor > maxCap || uint64(padded) > maxCap-cursor {
		return false, false, nil
	}

	generation := state.root.Generation + 1
	prepared, prepErr := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, newDoc,
		rawDelta, 0, primaryUnifiedOverlayPut, stableSlot,
		overlay.maxLeafBytes, true,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if prepErr != nil {
		return false, false, nil
	}
	if err := c.journalBeforePublishLocked(
		false, generation, key, newDoc,
	); err != nil {
		return false, false, err
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextState, cut := c.prepareOverlayPublication(state, nextRoot)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	router.AdvanceGeneration(generation)
	c.publishOverlayState(nextState, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, true, nil
}

type fieldDeltaReq struct {
	keyBuf      [fieldDeltaInlineKeyCap]byte
	fieldKeyBuf [fieldDeltaInlineFieldKeyCap]byte
	keyLen      uint8
	fieldKeyLen uint8
	op          FieldDeltaOp
	operand     int64
	handled     bool
	updated     bool
	err         error
	done        chan struct{}
	promoted    bool
}

func (r *fieldDeltaReq) key() []byte      { return r.keyBuf[:r.keyLen] }
func (r *fieldDeltaReq) fieldKey() []byte { return r.fieldKeyBuf[:r.fieldKeyLen] }
func (r *fieldDeltaReq) signal()          { r.done <- struct{}{} }

var fieldDeltaReqPool = sync.Pool{
	New: func() any {
		return &fieldDeltaReq{done: make(chan struct{}, 1)}
	},
}

type fieldDeltaStaged struct {
	key        []byte
	bucket     storeio.BucketID
	hash       uint64
	stableSlot uint8
	baseRawLen int
	docOff     uint32
	docLen     uint32
	req0       *fieldDeltaReq
	requests   []*fieldDeltaReq
	bucketIdx  int
}

type fieldDeltaBucketState struct {
	bucket storeio.BucketID
	delta  int
}

// fieldDeltaCombiner coalesces concurrent UpdateJSONIntFieldDirect calls into
// one overlay batch, one sorted VJW batch journal record (PrepareBatch), and
// one DataSync. Same-key updates within one wave fold in FIFO order before
// emitting a single overlay record and a single redo entry.
type fieldDeltaCombiner struct {
	leaderState   atomic.Int64 // 0=idle, -1=leader running, >0=hold deadline ns
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	mu            sync.Mutex
	queue         []*fieldDeltaReq
	group         []*fieldDeltaReq
	arena         []byte
	spliceScratch []byte
	staged        []fieldDeltaStaged
	buckets       []fieldDeltaBucketState
	seenTable     [groupCommitSeenBuckets]int16
	seenKeys      [groupCommitMaxBatch]uint16
	seenUsed      int
	seenReady     bool
	bTable        [groupCommitSeenBuckets]int16
	bKeys         [groupCommitMaxBatch]uint16
	bUsed         int
	running       bool
}

var (
	fieldDeltaCombiners     sync.Map // map[*Table]*fieldDeltaCombiner
	fieldDeltaCombinerCount atomic.Int32
)

func lookupFieldDeltaCombiner(c *Table) *fieldDeltaCombiner {
	if v, ok := fieldDeltaCombiners.Load(c); ok {
		return v.(*fieldDeltaCombiner)
	}
	return nil
}

func getOrCreateFieldDeltaCombiner(c *Table) *fieldDeltaCombiner {
	if v, ok := fieldDeltaCombiners.Load(c); ok {
		return v.(*fieldDeltaCombiner)
	}
	fresh := &fieldDeltaCombiner{
		queue:  make([]*fieldDeltaReq, 0, groupCommitMaxBatch),
		group:  make([]*fieldDeltaReq, 0, groupCommitMaxBatch),
		staged: make([]fieldDeltaStaged, 0, groupCommitMaxBatch),
	}
	actual, loaded := fieldDeltaCombiners.LoadOrStore(c, fresh)
	if !loaded {
		fieldDeltaCombinerCount.Add(1)
	}
	return actual.(*fieldDeltaCombiner)
}

func (fc *fieldDeltaCombiner) shouldQueue(c *Table) bool {
	if st := fc.leaderState.Load(); st != 0 {
		if st < 0 || time.Now().UnixNano() < st {
			return true
		}
		fc.leaderState.CompareAndSwap(st, 0)
		fc.lastBatchSize.Store(0)
	}
	if fc.queueLen.Load() > 0 {
		return true
	}
	if c.writer.TryLock() {
		c.writer.Unlock()
		return false
	}
	return true
}

func (fc *fieldDeltaCombiner) initScratch() {
	if !fc.seenReady {
		for i := range fc.seenTable {
			fc.seenTable[i] = -1
			fc.bTable[i] = -1
		}
		fc.seenReady = true
	}
	fc.arena = fc.arena[:0]
	fc.staged = fc.staged[:0]
	fc.buckets = fc.buckets[:0]
	fc.seenUsed = 0
	fc.bUsed = 0
}

func (fc *fieldDeltaCombiner) resetScratch() {
	for i := 0; i < fc.seenUsed; i++ {
		fc.seenTable[fc.seenKeys[i]] = -1
	}
	fc.seenUsed = 0
	for i := 0; i < fc.bUsed; i++ {
		fc.bTable[fc.bKeys[i]] = -1
	}
	fc.bUsed = 0
	for i := range fc.staged {
		fc.staged[i].key = nil
		fc.staged[i].req0 = nil
		fc.staged[i].requests = nil
	}
	fc.staged = fc.staged[:0]
	fc.buckets = fc.buckets[:0]
	fc.arena = fc.arena[:0]
}

func (fc *fieldDeltaCombiner) findStaged(key []byte) (idx int, slot uint32, found bool) {
	mask := uint32(len(fc.seenTable) - 1)
	slot = groupCommitHashKey(key) & mask
	for {
		entry := fc.seenTable[slot]
		if entry < 0 {
			return -1, slot, false
		}
		if bytes.Equal(fc.staged[entry].key, key) {
			return int(entry), slot, true
		}
		slot = (slot + 1) & mask
	}
}

func (fc *fieldDeltaCombiner) recordStaged(slot uint32, idx int) {
	if fc.seenUsed < len(fc.seenKeys) {
		fc.seenTable[slot] = int16(idx)
		fc.seenKeys[fc.seenUsed] = uint16(slot)
		fc.seenUsed++
	}
}

func (fc *fieldDeltaCombiner) bucketState(bucket storeio.BucketID) int {
	mask := uint32(len(fc.bTable) - 1)
	h := uint32(bucket) * 2654435761
	slot := (h >> (32 - 9)) & mask
	for {
		entry := fc.bTable[slot]
		if entry < 0 {
			idx := len(fc.buckets)
			fc.buckets = append(fc.buckets, fieldDeltaBucketState{bucket: bucket})
			if fc.bUsed < len(fc.bKeys) {
				fc.bTable[slot] = int16(idx)
				fc.bKeys[fc.bUsed] = uint16(slot)
				fc.bUsed++
			}
			return idx
		}
		if fc.buckets[entry].bucket == bucket {
			return int(entry)
		}
		slot = (slot + 1) & mask
	}
}

func (c *Table) submitFieldDeltaGroup(
	key, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled, updated bool, err error) {
	req := fieldDeltaReqPool.Get().(*fieldDeltaReq)
	req.keyLen = uint8(copy(req.keyBuf[:], key))
	req.fieldKeyLen = uint8(copy(req.fieldKeyBuf[:], fieldKey))
	req.op = op
	req.operand = operand
	req.handled = false
	req.updated = false
	req.err = nil
	req.promoted = false

	fc := getOrCreateFieldDeltaCombiner(c)
	fc.mu.Lock()
	if !fc.running {
		fc.running = true
		fc.leaderState.Store(-1)
		c.mutationWait.Add(1)
		fc.mu.Unlock()
		c.runFieldDeltaLeader(fc, req)
	} else {
		fc.queue = append(fc.queue, req)
		fc.queueLen.Store(int32(len(fc.queue)))
		fc.mu.Unlock()
		<-req.done
		if req.promoted {
			req.promoted = false
			c.runFieldDeltaLeader(fc, req)
		}
	}
	handled, updated, err = req.handled, req.updated, req.err
	req.keyLen = 0
	req.fieldKeyLen = 0
	req.err = nil
	fieldDeltaReqPool.Put(req)
	return handled, updated, err
}

func (c *Table) runFieldDeltaLeader(fc *fieldDeltaCombiner, self *fieldDeltaReq) {
	if prev := int(fc.lastBatchSize.Load()); prev >= 2 {
		target := prev - 1
		deadline := time.Now().Add(groupCommitBurstWaitForSync())
		for spin := 0; ; spin++ {
			if int(fc.queueLen.Load()) >= target {
				break
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			if spin < 32 || remaining <= 20*time.Microsecond {
				runtime.Gosched()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}

	c.writer.Lock()
	fc.mu.Lock()
	group := fc.group[:0]
	group = append(group, self)
	take := min(len(fc.queue), groupCommitMaxBatch-1)
	group = append(group, fc.queue[:take]...)
	rem := len(fc.queue) - take
	if rem > 0 {
		copy(fc.queue, fc.queue[take:])
	}
	clear(fc.queue[rem:])
	fc.queue = fc.queue[:rem]
	fc.queueLen.Store(int32(rem))
	fc.group = group
	fc.mu.Unlock()

	batchSize := len(group)
	if batchSize == 1 {
		self.handled, self.updated, self.err = c.updateJSONIntFieldDirectLocked(
			self.key(), self.fieldKey(), self.op, self.operand,
		)
	} else {
		c.applyFieldDeltaGroupLocked(fc, group)
	}
	c.writer.Unlock()

	c.finishFieldDeltaLeader(fc, group, batchSize)
}

func (c *Table) applyFieldDeltaGroupLocked(fc *fieldDeltaCombiner, group []*fieldDeltaReq) {
	if c.closed || c.PersistenceError() != nil || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass ||
		c.primaryUnifiedOverlay == nil || len(c.primaryPendingParents) != 0 {
		return
	}
	view, vok := c.writerLogicalView()
	if !vok || view.state == nil {
		return
	}
	planningState := view.planningState()
	state := &planningState
	router := c.primaryRouter.Load()
	if router == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.Generation >= fileLogicalCutGenerationMask {
		return
	}

	overlay := c.primaryUnifiedOverlay
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
	fc.initScratch()
	defer fc.resetScratch()

	for _, req := range group {
		reqKey := req.key()
		reqFieldKey := req.fieldKey()
		idx, slot, found := fc.findStaged(reqKey)
		if found {
			// Fold same-key updates in FIFO order before emitting one overlay
			// record and one journal redo entry.
			st := &fc.staged[idx]
			oldRaw := fc.arena[st.docOff : st.docOff+st.docLen]
			if cap(fc.spliceScratch) < len(oldRaw)+24 {
				fc.spliceScratch = make([]byte, 0, len(oldRaw)+24)
			}
			newDoc, unchanged, spliced := spliceCanonicalJSONIntField(
				fc.spliceScratch[:0], oldRaw, reqFieldKey, req.op, req.operand,
			)
			if !spliced {
				continue
			}
			fc.spliceScratch = newDoc
			if unchanged {
				req.handled = true
				req.updated = true
				continue
			}
			if len(newDoc) > c.options.InlineValueBytes {
				continue
			}
			stepDelta := len(newDoc) - len(oldRaw)
			bInfo := overlay.pendingBucketInfo(st.bucket)
			bs := &fc.buckets[st.bucketIdx]
			if st.baseRawLen+bInfo.rawBytes+bs.delta+stepDelta > maxPayload {
				continue
			}
			bs.delta += stepDelta
			off := uint32(len(fc.arena))
			fc.arena = append(fc.arena, newDoc...)
			st.docOff = off
			st.docLen = uint32(len(newDoc))
			st.requests = append(st.requests, req)
			req.handled = true
			req.updated = true
			continue
		}

		route, routeErr := c.currentPrimaryResidentRoute(state, reqKey)
		if routeErr != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
			continue
		}
		lease, acquireErr := router.AcquireLeaf(c.cache, route)
		if acquireErr != nil {
			req.err = acquireErr
			continue
		}
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			continue
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			lease.Release()
			req.err = storeio.ErrCommonPrimaryLeafCorrupt
			continue
		}
		largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
		if largeUnindexed {
			lease.Release()
			continue
		}
		baseRank, baseFound := stripe.FindKey(reqKey)
		baseSlot, slotOK := uint8(0), false
		if baseFound {
			baseSlot, slotOK = stripe.PostingSlot(baseRank)
			if !slotOK {
				lease.Release()
				req.err = storeio.ErrCommonPrimaryLeafCorrupt
				continue
			}
		}
		current, disposition, overlaySlot, _ := overlay.lookupPendingWithWide(
			route.Bucket, route.Hash, reqKey,
		)
		var oldRaw []byte
		stableSlot := baseSlot
		switch disposition {
		case primaryUnifiedOverlayValue:
			oldRaw = current
			stableSlot = overlaySlot
		case primaryUnifiedOverlayDeleted:
			lease.Release()
			req.handled = true
			req.updated = false
			continue
		case primaryUnifiedOverlayMissing:
			if !baseFound {
				lease.Release()
				req.handled = true
				req.updated = false
				continue
			}
			if _, overflow := stripe.OverflowRef(baseRank); overflow {
				lease.Release()
				continue
			}
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(
				c.overflowValueScratch[:0], baseRank,
			)
			if !decoded {
				lease.Release()
				req.err = storeio.ErrCommonPrimaryLeafCorrupt
				continue
			}
			oldRaw = c.overflowValueScratch
		default:
			lease.Release()
			req.err = storeio.ErrCommonPrimaryLeafCorrupt
			continue
		}
		encodedBase := stripe.EncodedPayloadBytes()
		lease.Release()

		if cap(fc.spliceScratch) < len(oldRaw)+24 {
			fc.spliceScratch = make([]byte, 0, len(oldRaw)+24)
		}
		newDoc, unchanged, spliced := spliceCanonicalJSONIntField(
			fc.spliceScratch[:0], oldRaw, reqFieldKey, req.op, req.operand,
		)
		if !spliced {
			continue
		}
		fc.spliceScratch = newDoc
		if unchanged {
			req.handled = true
			req.updated = true
			continue
		}
		if len(newDoc) > c.options.InlineValueBytes {
			continue
		}
		bIdx := fc.bucketState(route.Bucket)
		bs := &fc.buckets[bIdx]
		bInfo := overlay.pendingBucketInfo(route.Bucket)
		rawDelta := len(newDoc) - len(oldRaw)
		if encodedBase+bInfo.rawBytes+bs.delta+rawDelta > maxPayload {
			continue
		}
		bs.delta += rawDelta
		off := uint32(len(fc.arena))
		fc.arena = append(fc.arena, newDoc...)
		idx = len(fc.staged)
		fc.staged = append(fc.staged, fieldDeltaStaged{
			key:        reqKey,
			bucket:     route.Bucket,
			hash:       route.Hash,
			stableSlot: stableSlot,
			baseRawLen: encodedBase,
			docOff:     off,
			docLen:     uint32(len(newDoc)),
			req0:       req,
			bucketIdx:  bIdx,
		})
		fc.recordStaged(slot, idx)
		req.handled = true
		req.updated = true
	}

	if len(fc.staged) == 0 {
		return
	}
	failStaged := func(err error) {
		for i := range fc.staged {
			st := &fc.staged[i]
			if st.req0 != nil {
				st.req0.handled = false
				st.req0.updated = false
				st.req0.err = err
			}
			for _, r := range st.requests {
				r.handled = false
				r.updated = false
				r.err = err
			}
		}
	}
	if !c.primaryOverlayFoldFitsLocked(len(fc.buckets)) {
		failStaged(nil)
		return
	}

	// RecoveryRecordKindBatch requires strictly ascending keys and maximizes
	// VJW front-coding compression on the journal wire.
	if len(fc.staged) > 1 {
		slices.SortFunc(fc.staged, func(a, b fieldDeltaStaged) int {
			return bytes.Compare(a.key, b.key)
		})
	}

	c.batchOverlayMutations = c.batchOverlayMutations[:0]
	c.batchJournalEntries = c.batchJournalEntries[:0]
	c.batchJournalPlan = storeio.RecoveryBatchPlan{}
	defer func() {
		c.batchOverlayMutations = c.batchOverlayMutations[:0]
		c.batchJournalEntries = c.batchJournalEntries[:0]
		c.batchJournalPlan = storeio.RecoveryBatchPlan{}
	}()

	for i := range fc.staged {
		st := &fc.staged[i]
		doc := fc.arena[st.docOff : st.docOff+st.docLen]
		c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
			bucket:          st.bucket,
			hash:            st.hash,
			key:             st.key,
			value:           doc,
			rawDelta:        0, // populated once per bucket below
			countDelta:      0,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      st.stableSlot,
			fixedLeafBytes:  overlay.maxLeafBytes,
			reservationWide: true,
		})
		c.batchJournalEntries = append(c.batchJournalEntries, storeio.RecoveryBatchEntry{
			Kind:  storeio.RecoveryRecordKindPut,
			Key:   st.key,
			Value: doc,
		})
	}
	for i := range fc.buckets {
		first := true
		for j := range fc.staged {
			if fc.staged[j].bucketIdx == i {
				if first {
					c.batchOverlayMutations[j].rawDelta = fc.buckets[i].delta
					first = false
				}
			}
		}
	}

	plan, planErr := c.journal.PrepareBatch(c.batchJournalEntries)
	if planErr != nil || plan.PaddedSize() <= 0 {
		failStaged(nil)
		return
	}
	c.batchJournalPlan = plan
	maxCap := c.journal.MaxCapacity()
	cursor := c.journal.Cursor()
	if cursor > maxCap || uint64(plan.PaddedSize()) > maxCap-cursor {
		_ = c.ensurePrimaryBatchJournalRoom()
		failStaged(nil)
		return
	}

	generation := state.root.Generation + 1
	prepared, prepErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
	if prepErr != nil {
		if errors.Is(prepErr, storeio.ErrPageCachePinned) && overlay.hasPending() {
			_ = c.materializePrimaryOverlayPressureLocked()
		}
		failStaged(nil)
		return
	}
	if err := c.journalBatchBeforePublishLocked(generation); err != nil {
		overlay.abortBatch(&prepared)
		failStaged(err)
		return
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextState, cut := c.prepareOverlayPublication(state, nextRoot)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publishBatch(&prepared)
	router.AdvanceGeneration(generation)
	c.publishOverlayState(nextState, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
}

func (c *Table) finishFieldDeltaLeader(
	fc *fieldDeltaCombiner,
	group []*fieldDeltaReq,
	batchSize int,
) {
	var nextLeader *fieldDeltaReq
	fc.mu.Lock()
	for i := 1; i < len(group); i++ {
		req := group[i]
		group[i] = nil
		req.signal()
	}
	if len(group) > 0 {
		group[0] = nil
		fc.group = group[:0]
	}
	if len(fc.queue) > 0 {
		if batchSize >= 2 {
			fc.lastBatchSize.Store(int32(batchSize))
		} else {
			fc.lastBatchSize.Store(0)
		}
		nextLeader = fc.queue[0]
		rem := len(fc.queue) - 1
		if rem > 0 {
			copy(fc.queue, fc.queue[1:])
		}
		fc.queue[rem] = nil
		fc.queue = fc.queue[:rem]
		fc.queueLen.Store(int32(rem))
		nextLeader.promoted = true
		fc.mu.Unlock()
		nextLeader.signal()
		return
	}
	fc.running = false
	if batchSize >= 2 {
		fc.lastBatchSize.Store(int32(batchSize))
		fc.leaderState.Store(time.Now().Add(groupCommitBurstHoldForSync()).UnixNano())
	} else {
		fc.lastBatchSize.Store(0)
		fc.leaderState.Store(0)
	}
	fc.mu.Unlock()
	c.mutationWait.Done()
	if nextLeader != nil {
		nextLeader.signal()
	}
}

// spliceCanonicalJSONIntField locates top-level fieldKey (formatted `"name":`)
// inside a canonical JSON object, applies op to its base-10 signed int64 token,
// and appends the updated canonical object into dst with zero allocations.
// Returns spliced=false for any non-object, nested key collision, non-integer
// literal, malformed escape, or checked int64 overflow.
func spliceCanonicalJSONIntField(
	dst, doc, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (out []byte, unchanged bool, spliced bool) {
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return dst, false, false
	}
	i := 1
	for i < n-1 {
		if doc[i] != '"' {
			return dst, false, false
		}
		keyStart := i
		i++
		for i < n && doc[i] != '"' {
			if doc[i] == '\\' {
				i += 2
				continue
			}
			i++
		}
		if i+1 >= n || doc[i] != '"' || doc[i+1] != ':' {
			return dst, false, false
		}
		keyEnd := i + 2
		valStart := keyEnd
		matched := bytes.Equal(doc[keyStart:keyEnd], fieldKey)
		if matched {
			valEnd := valStart
			if valEnd >= n {
				return dst, false, false
			}
			if doc[valEnd] == '-' {
				valEnd++
			}
			digitsStart := valEnd
			for valEnd < n && doc[valEnd] >= '0' && doc[valEnd] <= '9' {
				valEnd++
			}
			if valEnd == digitsStart || valEnd >= n {
				return dst, false, false
			}
			// Reject floats, exponents, strings, booleans, nulls, or trailing tokens.
			if doc[valEnd] != ',' && doc[valEnd] != '}' {
				return dst, false, false
			}
			// Reject leading zeros (e.g. 00, -01).
			if valEnd-digitsStart > 1 && doc[digitsStart] == '0' {
				return dst, false, false
			}
			oldVal, ok := parseStrictInt64ASCII(doc[valStart:valEnd])
			if !ok {
				return dst, false, false
			}
			var newVal int64
			switch op {
			case FieldDeltaAddInt64:
				if (operand > 0 && oldVal > math.MaxInt64-operand) ||
					(operand < 0 && oldVal < math.MinInt64-operand) {
					return dst, false, false
				}
				newVal = oldVal + operand
			case FieldDeltaSetInt64:
				newVal = operand
			default:
				return dst, false, false
			}
			if newVal == oldVal {
				return dst, true, true
			}
			dst = append(dst, doc[:valStart]...)
			dst = strconv.AppendInt(dst, newVal, 10)
			dst = append(dst, doc[valEnd:]...)
			return dst, false, true
		}

		// Skip non-matching value cleanly (strings with escapes, nested objects/arrays, scalars).
		next, ok := skipCanonicalJSONValue(doc, valStart)
		if !ok || next >= n {
			return dst, false, false
		}
		if doc[next] == ',' {
			i = next + 1
			continue
		}
		if doc[next] == '}' && next == n-1 {
			return dst, false, false
		}
		return dst, false, false
	}
	return dst, false, false
}

func parseStrictInt64ASCII(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (maxNeg-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > maxNeg {
			return 0, false
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > maxPos {
		return 0, false
	}
	return int64(u), true
}

func skipCanonicalJSONValue(doc []byte, i int) (int, bool) {
	n := len(doc)
	if i >= n {
		return 0, false
	}
	switch doc[i] {
	case '"':
		i++
		for i < n {
			c := doc[i]
			if c == '"' {
				return i + 1, true
			}
			if c == '\\' {
				i += 2
				continue
			}
			i++
		}
		return 0, false
	case '{', '[':
		depth := 1
		i++
		for i < n && depth > 0 {
			c := doc[i]
			switch c {
			case '"':
				i++
				for i < n {
					sc := doc[i]
					if sc == '"' {
						i++
						break
					}
					if sc == '\\' {
						i += 2
						continue
					}
					i++
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		if depth != 0 {
			return 0, false
		}
		return i, true
	default:
		for i < n && doc[i] != ',' && doc[i] != '}' && doc[i] != ']' {
			i++
		}
		return i, true
	}
}
