package durable

import (
	"bytes"
	"errors"
	"math"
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

// Within limits what op may store to integers of the given width in bits. An
// op whose result does not fit is not handled.
func (op FieldDeltaOp) Within(bits int) FieldDeltaOp {
	if bits >= 64 {
		return op
	}
	return op | FieldDeltaOp(bits)<<fieldDeltaBitsShift
}

const fieldDeltaBitsShift = 1

// FieldDeltaBatchOp describes one integer field mutation executed inside
// Table.UpdateJSONIntFieldDirectBatch.
type FieldDeltaBatchOp struct {
	Key      []byte
	FieldKey []byte
	Op       FieldDeltaOp
	Operand  int64
	Handled  bool
	Updated  bool
	Err      error
}

// UpdateJSONIntFieldDirectBatch applies K single-key top-level canonical
// integer field mutations in one writer wave: one overlay prepareBatch, one
// sorted compact binary field-delta VRED batch journal record (PrepareBatch),
// one DataSync, and one snapshotGate reader fence.
//
// Each op's Handled, Updated, and Err fields are populated independently so
// ineligible ops fall back cleanly without aborting eligible siblings.
func (c *Table) UpdateJSONIntFieldDirectBatch(ops []FieldDeltaBatchOp) error {
	if len(ops) == 0 {
		return nil
	}
	if len(ops) == 1 {
		op := &ops[0]
		op.Handled, op.Updated, op.Err = c.UpdateJSONIntFieldDirect(
			op.Key, op.FieldKey, op.Op, op.Operand,
		)
		return op.Err
	}
	if c == nil || c.options.OpaqueValues || c.isColumnar() || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass {
		for i := range ops {
			ops[i].Handled = false
			ops[i].Updated = false
			ops[i].Err = nil
		}
		return nil
	}
	if len(ops) > groupCommitMaxBatch {
		c.writer.Lock()
		defer c.writer.Unlock()
		fc := getOrCreateFieldDeltaCombiner(c)
		c.applyFieldDeltaBatchOpsLocked(fc, ops)
		for i := range ops {
			if ops[i].Err != nil {
				return ops[i].Err
			}
		}
		return nil
	}
	eligible := 0
	lastEligible := -1
	needsDirect := false
	for i := range ops {
		op := &ops[i]
		op.Handled = false
		op.Updated = false
		op.Err = nil
		if len(op.Key) == 0 || len(op.FieldKey) < 3 ||
			op.FieldKey[0] != '"' || op.FieldKey[len(op.FieldKey)-1] != ':' ||
			len(op.Key) > c.options.MaxKeyBytes || len(op.Key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			continue
		}
		if len(op.Key) > fieldDeltaInlineKeyCap || len(op.FieldKey) > fieldDeltaInlineFieldKeyCap {
			needsDirect = true
			break
		}
		eligible++
		lastEligible = i
	}
	if needsDirect {
		c.writer.Lock()
		defer c.writer.Unlock()
		fc := getOrCreateFieldDeltaCombiner(c)
		c.applyFieldDeltaBatchOpsLocked(fc, ops)
		for i := range ops {
			if ops[i].Err != nil {
				return ops[i].Err
			}
		}
		return nil
	}
	if eligible == 0 {
		return nil
	}
	if eligible == 1 {
		op := &ops[lastEligible]
		op.Handled, op.Updated, op.Err = c.UpdateJSONIntFieldDirect(
			op.Key, op.FieldKey, op.Op, op.Operand,
		)
		return op.Err
	}
	// Fast uncontended 1-client path: skip sync.Pool and channel round-trip.
	fc := getOrCreateFieldDeltaCombiner(c)
	if st := fc.leaderState.Load(); st == 0 && fc.queueLen.Load() == 0 {
		if c.writer.TryLock() {
			c.applyFieldDeltaBatchOpsLocked(fc, ops)
			c.writer.Unlock()
			for i := range ops {
				if ops[i].Err != nil {
					return ops[i].Err
				}
			}
			return nil
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		fc.leaderState.CompareAndSwap(st, 0)
		fc.lastBatchSize.Store(0)
	}
	return c.submitFieldDeltaBatchGroup(ops, eligible)
}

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
		c.overlay() == nil {
		return false, false, nil
	}
	if err := c.settleUnheldLocked(); err != nil {
		return false, false, err
	}
	if len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, false, err
		}
		if len(c.primaryPendingParents) != 0 {
			return false, false, nil
		}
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
	overlay := c.overlay()
	vrtSchema := c.TypedTupleSchema()
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	var (
		oldRaw         []byte
		stableSlot     uint8
		previousWide   bool
		encodedBase    int
		overlayFastHit bool
	)
	if vrtSchema != nil {
		current, disposition, overlaySlot, prevWide := overlay.lookupPendingWithWide(
			route.Bucket, route.Hash, key,
		)
		switch disposition {
		case primaryUnifiedOverlayDeleted:
			return true, false, nil
		case primaryUnifiedOverlayValue:
			if IsTypedTuple(current) {
				oldRaw = current
				stableSlot = overlaySlot
				previousWide = prevWide
				overlayFastHit = true
			}
		}
	}
	if !overlayFastHit {
		lease, acquireErr := router.AcquireLeaf(c.cache, route)
		if acquireErr != nil {
			return false, false, acquireErr
		}
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return false, false, nil
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, route.Bucket,
		)
		if !ok {
			lease.Release()
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
		if largeUnindexed && primarySlotGeometryMaintained(state.root) {
			lease.Release()
			return false, false, nil
		}
		baseRank, baseFound := stripe.FindKey(key)
		baseSlot, slotOK := uint8(0), largeUnindexed
		if !largeUnindexed && baseFound {
			baseSlot, slotOK = stripe.PostingSlot(baseRank)
			if !slotOK {
				lease.Release()
				return false, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
		}
		current, disposition, overlaySlot, prevWide := overlay.lookupPendingWithWide(
			route.Bucket, route.Hash, key,
		)
		previousWide = prevWide
		stableSlot = baseSlot
		switch disposition {
		case primaryUnifiedOverlayValue:
			oldRaw = current
			stableSlot = overlaySlot
		case primaryUnifiedOverlayDeleted:
			lease.Release()
			return true, false, nil
		case primaryUnifiedOverlayMissing:
			if !baseFound {
				lease.Release()
				return true, false, nil
			}
			if largeUnindexed {
				stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(route.Bucket, route.Hash)
				if !slotOK {
					lease.Release()
					return false, false, nil
				}
			}
			if _, overflow := stripe.OverflowRef(baseRank); overflow {
				lease.Release()
				return false, false, nil
			}
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(
				c.overflowValueScratch[:0], baseRank,
			)
			if !decoded {
				lease.Release()
				return false, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			oldRaw = c.overflowValueScratch
		default:
			lease.Release()
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		encodedBase = stripe.EncodedPayloadBytes()
		lease.Release()
	}

	newDoc, newVal, unchanged, spliced := c.mutateIntFieldRow(
		c.primaryUnifiedCanonical[:0], oldRaw, fieldKey, op, operand, vrtSchema,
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
	if (!overlayFastHit || rawDelta != 0) &&
		encodedBase+bInfo.rawBytes+rawDelta >
			storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize {
		return false, false, nil
	}
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, nil
	}

	var fdBuf [80]byte
	recKind := uint16(storeio.RecoveryRecordKindPut)
	recVal := newDoc
	if len(fieldKey) <= 255 {
		if fdVal, fdErr := storeio.AppendRecoveryFieldDeltaValue(
			fdBuf[:0], storeio.RecoveryFieldDeltaOpSetInt64, newVal, fieldKey,
		); fdErr == nil {
			recKind = storeio.RecoveryRecordKindFieldDelta
			recVal = fdVal
		}
	}
	hdr := c.journal.Header()
	maxCap := c.journal.MaxCapacity()
	padded := storeio.RecoveryRecordPaddedSize(hdr.SectorSize, len(key), len(recVal))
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
	c.logRowChange(false, generation, key, newDoc)
	var held heldWrite
	if cut, ok := c.heldCut(c.state.Load(), generation, state.root.DocumentCount); ok {
		held, err = c.journalHeldLocked(cut, recKind, generation, key, recVal)
	} else {
		err = c.journalRecordBeforePublishLocked(recKind, generation, key, recVal)
	}
	if err != nil {
		return false, false, err
	}
	nextRoot := state.root
	nextRoot.Generation = generation

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	c.publishOverlayMutationLocked(held, 1, state, nextRoot)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, true, nil
}

type fieldDeltaBatchWaiter struct {
	rem     atomic.Int32
	done    chan struct{}
	promote chan *fieldDeltaReq
	reqs    []*fieldDeltaReq
}

var fieldDeltaBatchWaiterPool = sync.Pool{
	New: func() any {
		return &fieldDeltaBatchWaiter{
			done:    make(chan struct{}, 1),
			promote: make(chan *fieldDeltaReq, 1),
			reqs:    make([]*fieldDeltaReq, 0, 16),
		}
	},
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
	batchWaiter *fieldDeltaBatchWaiter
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
	fieldKey   []byte
	finalVal   int64
	deltaOK    bool
	bucket     storeio.BucketID
	hash       uint64
	stableSlot uint8
	baseRawLen int
	docOff     uint32
	docLen     uint32
	req0       *fieldDeltaReq
	requests   []*fieldDeltaReq
	batchIdx0  int
	batchIdxs  []int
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
	lastWaveBatch atomic.Bool
	mu            sync.Mutex
	queue         []*fieldDeltaReq
	group         []*fieldDeltaReq
	arena         []byte
	deltaArena    []byte
	spliceScratch []byte
	staged        []fieldDeltaStaged
	refused       [][]byte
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
		fc.lastWaveBatch.Store(false)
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
	fc.deltaArena = fc.deltaArena[:0]
	fc.staged = fc.staged[:0]
	clear(fc.refused)
	fc.refused = fc.refused[:0]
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
		fc.staged[i].fieldKey = nil
		fc.staged[i].finalVal = 0
		fc.staged[i].deltaOK = false
		fc.staged[i].req0 = nil
		fc.staged[i].requests = nil
		fc.staged[i].batchIdx0 = -1
		fc.staged[i].batchIdxs = nil
	}
	fc.staged = fc.staged[:0]
	clear(fc.refused)
	fc.refused = fc.refused[:0]
	fc.buckets = fc.buckets[:0]
	fc.arena = fc.arena[:0]
	fc.deltaArena = fc.deltaArena[:0]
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
	req.batchWaiter = nil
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
	req.batchWaiter = nil
	fieldDeltaReqPool.Put(req)
	return handled, updated, err
}

func (c *Table) submitFieldDeltaBatchGroup(ops []FieldDeltaBatchOp, eligible int) error {
	bw := fieldDeltaBatchWaiterPool.Get().(*fieldDeltaBatchWaiter)
	reqs := bw.reqs[:0]
	if cap(reqs) < eligible {
		reqs = make([]*fieldDeltaReq, 0, eligible)
	}
	for i := range ops {
		op := &ops[i]
		if len(op.Key) == 0 || len(op.FieldKey) < 3 ||
			op.FieldKey[0] != '"' || op.FieldKey[len(op.FieldKey)-1] != ':' ||
			len(op.Key) > c.options.MaxKeyBytes || len(op.Key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			continue
		}
		req := fieldDeltaReqPool.Get().(*fieldDeltaReq)
		req.keyLen = uint8(copy(req.keyBuf[:], op.Key))
		req.fieldKeyLen = uint8(copy(req.fieldKeyBuf[:], op.FieldKey))
		req.op = op.Op
		req.operand = op.Operand
		req.handled = false
		req.updated = false
		req.err = nil
		req.batchWaiter = bw
		req.promoted = false
		reqs = append(reqs, req)
	}
	bw.reqs = reqs
	bw.rem.Store(int32(len(reqs)))

	fc := getOrCreateFieldDeltaCombiner(c)
	fc.mu.Lock()
	if !fc.running {
		fc.running = true
		fc.leaderState.Store(-1)
		c.mutationWait.Add(1)
		fc.queue = append(fc.queue, reqs[1:]...)
		fc.queueLen.Store(int32(len(fc.queue)))
		fc.mu.Unlock()
		c.runFieldDeltaLeader(fc, reqs[0])
	} else {
		fc.queue = append(fc.queue, reqs...)
		fc.queueLen.Store(int32(len(fc.queue)))
		fc.mu.Unlock()
	}
	for {
		select {
		case promoted := <-bw.promote:
			c.runFieldDeltaLeader(fc, promoted)
		case <-bw.done:
			goto batchDone
		}
	}
batchDone:

	var firstErr error
	ri := 0
	for i := range ops {
		op := &ops[i]
		if len(op.Key) == 0 || len(op.FieldKey) < 3 ||
			op.FieldKey[0] != '"' || op.FieldKey[len(op.FieldKey)-1] != ':' ||
			len(op.Key) > c.options.MaxKeyBytes || len(op.Key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			continue
		}
		req := reqs[ri]
		ri++
		op.Handled = req.handled
		op.Updated = req.updated
		op.Err = req.err
		if firstErr == nil && req.err != nil {
			firstErr = req.err
		}
		req.keyLen = 0
		req.fieldKeyLen = 0
		req.err = nil
		req.batchWaiter = nil
		fieldDeltaReqPool.Put(req)
	}
	clear(reqs)
	if cap(reqs) <= 64 {
		bw.reqs = reqs[:0]
	} else {
		bw.reqs = nil
	}
	fieldDeltaBatchWaiterPool.Put(bw)
	return firstErr
}

func (c *Table) runFieldDeltaLeader(fc *fieldDeltaCombiner, self *fieldDeltaReq) {
	isBatch := self.batchWaiter != nil || fc.lastWaveBatch.Load()
	prev := int(fc.lastBatchSize.Load())
	if isBatch {
		if prev >= 2 || self.batchWaiter != nil {
			awaitCombinerWaveMode(&fc.queueLen, groupCommitMaxBatch-1, nil, true)
		}
	} else if prev >= 2 {
		awaitCombinerWaveMode(&fc.queueLen, prev-1, nil, false)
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
	c.applyFieldDeltaUnifiedLocked(fc, group, nil)
}

func (c *Table) applyFieldDeltaBatchOpsLocked(fc *fieldDeltaCombiner, ops []FieldDeltaBatchOp) {
	c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
}

func (c *Table) applyFieldDeltaUnifiedLocked(
	fc *fieldDeltaCombiner,
	group []*fieldDeltaReq,
	ops []FieldDeltaBatchOp,
) {
	if c.closed || c.PersistenceError() != nil || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass ||
		c.overlay() == nil || c.settleUnheldLocked() != nil {
		return
	}
	if len(c.primaryPendingParents) != 0 {
		// Fold pending split/insert parents once on the INSERT->UPDATE
		// transition so the entire UPDATE burst runs on the batched field-delta
		// fast path instead of falling back row-by-row.
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil || len(c.primaryPendingParents) != 0 {
			return
		}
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

	overlay := c.overlay()
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
	fc.initScratch()
	defer func() {
		fc.resetScratch()
		c.batchOverlayMutations = c.batchOverlayMutations[:0]
		c.batchJournalEntries = c.batchJournalEntries[:0]
		c.batchJournalPlan = storeio.RecoveryBatchPlan{}
	}()

	for attempt := range 2 {
		if attempt > 0 {
			fc.resetScratch()
			c.batchOverlayMutations = c.batchOverlayMutations[:0]
			c.batchJournalEntries = c.batchJournalEntries[:0]
			c.batchJournalPlan = storeio.RecoveryBatchPlan{}
			if len(c.primaryPendingParents) != 0 {
				if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil || len(c.primaryPendingParents) != 0 {
					return
				}
			}
			view, vok = c.writerLogicalView()
			if !vok || view.state == nil {
				return
			}
			planningState = view.planningState()
			state = &planningState
			router = c.primaryRouter.Load()
			if router == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
				state.root.Generation >= fileLogicalCutGenerationMask {
				return
			}
			overlay = c.overlay()
			if overlay == nil {
				return
			}
		}

		vrtSchema := c.TypedTupleSchema()
		var cachedFieldKey []byte
		cachedColIdx := -1
		total := len(group)
		if ops != nil {
			total = len(ops)
		}
		var reqKey []byte
		handled := true
		for ri := range total {
			// The caller runs an update that is not handled here after this wave, so
			// later ones of the same row have to wait for it.
			if !handled {
				fc.refused = append(fc.refused, reqKey)
			}
			handled = false
			var req *fieldDeltaReq
			var reqFieldKey []byte
			var reqOp FieldDeltaOp
			var reqOperand int64
			if ops != nil {
				op := &ops[ri]
				op.Handled = false
				op.Updated = false
				op.Err = nil
				reqKey = op.Key
				reqFieldKey = op.FieldKey
				reqOp = op.Op
				reqOperand = op.Operand
				if len(reqKey) == 0 || len(reqFieldKey) < 3 ||
					reqFieldKey[0] != '"' || reqFieldKey[len(reqFieldKey)-1] != ':' ||
					len(reqKey) > c.options.MaxKeyBytes || len(reqKey) > storeio.CommonPrimaryLeafMaxKeyBytes {
					continue
				}
			} else {
				req = group[ri]
				req.handled = false
				req.updated = false
				req.err = nil
				reqKey = req.key()
				reqFieldKey = req.fieldKey()
				reqOp = req.op
				reqOperand = req.operand
			}
			if len(fc.refused) != 0 && slices.ContainsFunc(fc.refused, func(key []byte) bool { return bytes.Equal(key, reqKey) }) {
				continue
			}
			mark := func(ok, updated bool, err error) {
				handled = ok
				if ops != nil {
					ops[ri].Handled = ok
					ops[ri].Updated = updated
					ops[ri].Err = err
				} else {
					req.handled = ok
					req.updated = updated
					req.err = err
				}
			}
			idx, slot, found := fc.findStaged(reqKey)
			if found {
				// Fold same-key updates in FIFO order before emitting one overlay
				// record and one journal redo entry.
				st := &fc.staged[idx]
				oldRaw := fc.arena[st.docOff : st.docOff+st.docLen]
				if vrtSchema != nil && IsTypedTuple(oldRaw) {
					// Fast 1-instruction fixed-offset in-place patch directly in fc.arena:
					// zero copy, zero length change, zero allocation.
					colIdx := cachedColIdx
					if !bytes.Equal(reqFieldKey, cachedFieldKey) {
						colIdx = vrtSchema.ColumnIndexBytes(fieldNameFromKeyToken(reqFieldKey))
						cachedFieldKey = reqFieldKey
						cachedColIdx = colIdx
					}
					if colIdx < 0 {
						continue
					}
					oldVal, isNull, rok := ReadTypedTupleInt64(oldRaw, vrtSchema, colIdx)
					if !rok || isNull {
						continue
					}
					newVal, ok := applyFieldDeltaInt64(oldVal, reqOp, reqOperand)
					if !ok {
						continue
					}
					if newVal == oldVal {
						mark(true, true, nil)
						continue
					}
					didPatch, patchErr := PatchTypedTupleInt64InPlace(oldRaw, vrtSchema, colIdx, newVal)
					if patchErr != nil || !didPatch {
						continue
					}
					if st.deltaOK && bytes.Equal(st.fieldKey, reqFieldKey) {
						st.finalVal = newVal
					} else {
						st.deltaOK = false
					}
					if ops != nil {
						st.batchIdxs = append(st.batchIdxs, ri)
					} else {
						st.requests = append(st.requests, req)
					}
					mark(true, true, nil)
					continue
				}
				newDoc, newVal, unchanged, spliced := c.mutateIntFieldRow(
					fc.spliceScratch[:0], oldRaw, reqFieldKey, reqOp, reqOperand, vrtSchema,
				)
				if !spliced {
					continue
				}
				fc.spliceScratch = newDoc
				if unchanged {
					mark(true, true, nil)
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
				if st.deltaOK && bytes.Equal(st.fieldKey, reqFieldKey) {
					st.finalVal = newVal
				} else {
					st.deltaOK = false
				}
				if ops != nil {
					st.batchIdxs = append(st.batchIdxs, ri)
				} else {
					st.requests = append(st.requests, req)
				}
				mark(true, true, nil)
				continue
			}

			route, routeErr := c.currentPrimaryResidentRoute(state, reqKey)
			if routeErr != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
				continue
			}
			var (
				oldRaw         []byte
				stableSlot     uint8
				encodedBase    int
				overlayFastHit bool
			)
			if vrtSchema != nil {
				current, disposition, overlaySlot, _ := overlay.lookupPendingWithWide(
					route.Bucket, route.Hash, reqKey,
				)
				switch disposition {
				case primaryUnifiedOverlayDeleted:
					mark(true, false, nil)
					continue
				case primaryUnifiedOverlayValue:
					if IsTypedTuple(current) {
						oldRaw = current
						stableSlot = overlaySlot
						overlayFastHit = true
					}
				}
			}
			if !overlayFastHit {
				lease, acquireErr := router.AcquireLeaf(c.cache, route)
				if acquireErr != nil {
					mark(false, false, acquireErr)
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
					mark(false, false, storeio.ErrCommonPrimaryLeafCorrupt)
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
						mark(false, false, storeio.ErrCommonPrimaryLeafCorrupt)
						continue
					}
				}
				current, disposition, overlaySlot, _ := overlay.lookupPendingWithWide(
					route.Bucket, route.Hash, reqKey,
				)
				stableSlot = baseSlot
				switch disposition {
				case primaryUnifiedOverlayValue:
					oldRaw = current
					stableSlot = overlaySlot
				case primaryUnifiedOverlayDeleted:
					lease.Release()
					mark(true, false, nil)
					continue
				case primaryUnifiedOverlayMissing:
					if !baseFound {
						lease.Release()
						mark(true, false, nil)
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
						mark(false, false, storeio.ErrCommonPrimaryLeafCorrupt)
						continue
					}
					oldRaw = c.overflowValueScratch
				default:
					lease.Release()
					mark(false, false, storeio.ErrCommonPrimaryLeafCorrupt)
					continue
				}
				encodedBase = stripe.EncodedPayloadBytes()
				lease.Release()
			}

			newDoc, newVal, unchanged, spliced := c.mutateIntFieldRow(
				fc.spliceScratch[:0], oldRaw, reqFieldKey, reqOp, reqOperand, vrtSchema,
			)
			if !spliced {
				continue
			}
			fc.spliceScratch = newDoc
			if unchanged {
				mark(true, true, nil)
				continue
			}
			if len(newDoc) > c.options.InlineValueBytes {
				continue
			}
			bIdx := fc.bucketState(route.Bucket)
			bs := &fc.buckets[bIdx]
			bInfo := overlay.pendingBucketInfo(route.Bucket)
			rawDelta := len(newDoc) - len(oldRaw)
			if overlayFastHit && (rawDelta != 0 || bs.delta != 0) {
				continue
			}
			if (!overlayFastHit) && encodedBase+bInfo.rawBytes+bs.delta+rawDelta > maxPayload {
				continue
			}
			bs.delta += rawDelta
			off := uint32(len(fc.arena))
			fc.arena = append(fc.arena, newDoc...)
			idx = len(fc.staged)
			st := fieldDeltaStaged{
				key:        reqKey,
				fieldKey:   reqFieldKey,
				finalVal:   newVal,
				deltaOK:    len(reqFieldKey) <= 255,
				bucket:     route.Bucket,
				hash:       route.Hash,
				stableSlot: stableSlot,
				baseRawLen: encodedBase,
				docOff:     off,
				docLen:     uint32(len(newDoc)),
				req0:       req,
				batchIdx0:  -1,
				bucketIdx:  bIdx,
			}
			if ops != nil {
				st.batchIdx0 = ri
			}
			fc.staged = append(fc.staged, st)
			fc.recordStaged(slot, idx)
			mark(true, true, nil)
		}

		if len(fc.staged) == 0 {
			return
		}
		failStaged := func(err error) {
			for i := range fc.staged {
				st := &fc.staged[i]
				if ops != nil {
					if st.batchIdx0 >= 0 {
						ops[st.batchIdx0].Handled = false
						ops[st.batchIdx0].Updated = false
						ops[st.batchIdx0].Err = err
					}
					for _, bi := range st.batchIdxs {
						ops[bi].Handled = false
						ops[bi].Updated = false
						ops[bi].Err = err
					}
					continue
				}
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

		for i := range fc.staged {
			st := &fc.staged[i]
			doc := fc.arena[st.docOff : st.docOff+st.docLen]
			rawDelta := fc.buckets[st.bucketIdx].delta
			if rawDelta != 0 {
				fc.buckets[st.bucketIdx].delta = 0
			}
			c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
				bucket:          st.bucket,
				hash:            st.hash,
				key:             st.key,
				value:           doc,
				rawDelta:        rawDelta,
				countDelta:      0,
				kind:            primaryUnifiedOverlayPut,
				stableSlot:      st.stableSlot,
				fixedLeafBytes:  overlay.maxLeafBytes,
				reservationWide: true,
			})
			if st.deltaOK {
				off := len(fc.deltaArena)
				var encErr error
				fc.deltaArena, encErr = storeio.AppendRecoveryFieldDeltaValue(
					fc.deltaArena, storeio.RecoveryFieldDeltaOpSetInt64, st.finalVal, st.fieldKey,
				)
				if encErr == nil {
					c.batchJournalEntries = append(c.batchJournalEntries, storeio.RecoveryBatchEntry{
						Kind:  storeio.RecoveryRecordKindFieldDelta,
						Key:   st.key,
						Value: fc.deltaArena[off:],
					})
					continue
				}
				fc.deltaArena = fc.deltaArena[:off]
			}
			c.batchJournalEntries = append(c.batchJournalEntries, storeio.RecoveryBatchEntry{
				Kind:  storeio.RecoveryRecordKindPut,
				Key:   st.key,
				Value: doc,
			})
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
			roomErr := c.ensurePrimaryBatchJournalRoom()
			if roomErr == nil && attempt == 0 {
				continue
			}
			failStaged(nil)
			return
		}

		generation := state.root.Generation + 1
		prepared, prepErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
		if prepErr != nil {
			if errors.Is(prepErr, storeio.ErrPageCachePinned) && overlay.hasPending() {
				if matErr := c.materializePrimaryOverlayPressureLocked(); matErr == nil && attempt == 0 {
					continue
				}
			}
			failStaged(nil)
			return
		}
		var held heldWrite
		var err error
		if cut, ok := c.heldCut(c.state.Load(), generation, state.root.DocumentCount); ok {
			held, err = c.journalHeldBatchLocked(cut, generation)
		} else {
			err = c.journalBatchBeforePublishLocked(generation)
		}
		if err != nil {
			overlay.abortBatch(&prepared)
			failStaged(err)
			return
		}
		for i := range c.batchOverlayMutations {
			mutation := &c.batchOverlayMutations[i]
			c.logRowChange(false, generation, mutation.key, mutation.value)
		}
		nextRoot := state.root
		nextRoot.Generation = generation

		c.snapshotGate.Lock()
		c.beginReaderFence()
		overlay.publishBatch(&prepared)
		c.publishOverlayMutationLocked(held, uint64(len(c.batchOverlayMutations)), state, nextRoot)
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return
	}
}

func (c *Table) finishFieldDeltaLeader(
	fc *fieldDeltaCombiner,
	group []*fieldDeltaReq,
	batchSize int,
) {
	var nextLeader *fieldDeltaReq
	hadBatch := false
	fc.mu.Lock()
	for i := range group {
		req := group[i]
		group[i] = nil
		if bw := req.batchWaiter; bw != nil {
			hadBatch = true
			if bw.rem.Add(-1) == 0 {
				bw.done <- struct{}{}
			}
		} else if i >= 1 {
			req.signal()
		}
	}
	if len(group) > 0 {
		fc.group = group[:0]
	}
	if len(fc.queue) > 0 {
		if batchSize >= 2 {
			fc.lastBatchSize.Store(int32(batchSize))
			fc.lastWaveBatch.Store(hadBatch)
		} else {
			fc.lastBatchSize.Store(0)
			fc.lastWaveBatch.Store(false)
		}
		nextLeader = fc.queue[0]
		rem := len(fc.queue) - 1
		if rem > 0 {
			copy(fc.queue, fc.queue[1:])
		}
		fc.queue[rem] = nil
		fc.queue = fc.queue[:rem]
		fc.queueLen.Store(int32(rem))
		if bw := nextLeader.batchWaiter; bw != nil {
			// Hand leadership directly to the next batch waiter's goroutine so
			// this leader returns its own client reply immediately.
			fc.mu.Unlock()
			bw.promote <- nextLeader
			return
		}
		nextLeader.promoted = true
		fc.mu.Unlock()
		nextLeader.signal()
		return
	}
	fc.running = false
	if batchSize >= 2 {
		fc.lastBatchSize.Store(int32(batchSize))
		fc.lastWaveBatch.Store(hadBatch)
		fc.leaderState.Store(time.Now().Add(groupCommitBurstHoldForSyncMode(hadBatch)).UnixNano())
	} else {
		fc.lastBatchSize.Store(0)
		fc.lastWaveBatch.Store(false)
		fc.leaderState.Store(0)
	}
	fc.mu.Unlock()
	c.mutationWait.Done()
}

func fieldNameFromKeyToken(fieldKey []byte) []byte {
	if len(fieldKey) >= 4 && fieldKey[0] == '"' && fieldKey[len(fieldKey)-1] == ':' && fieldKey[len(fieldKey)-2] == '"' {
		return fieldKey[1 : len(fieldKey)-2]
	}
	return nil
}

func applyFieldDeltaInt64(oldVal int64, op FieldDeltaOp, operand int64) (int64, bool) {
	newVal := operand
	if op&FieldDeltaSetInt64 == 0 {
		newVal += oldVal
		if (oldVal^newVal)&(operand^newVal) < 0 {
			return 0, false
		}
	}
	if bits := op >> fieldDeltaBitsShift; bits != 0 {
		if spare := 64 - bits; newVal<<spare>>spare != newVal {
			return 0, false
		}
	}
	return newVal, true
}

// mutateIntFieldRow applies op to fieldKey on either a pure native VRT1 binary
// tuple (via 1-instruction fixed-offset PatchTypedTupleInt64InPlace, zero length
// change) or a canonical JSON object (via spliceCanonicalJSONIntField).
func (c *Table) mutateIntFieldRow(
	dst, oldRaw, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
	schema *TypedTupleSchema,
) (out []byte, newVal int64, unchanged bool, ok bool) {
	if schema != nil && IsTypedTuple(oldRaw) {
		colIdx := schema.ColumnIndexBytes(fieldNameFromKeyToken(fieldKey))
		if colIdx < 0 {
			return dst, 0, false, false
		}
		oldVal, isNull, rok := ReadTypedTupleInt64(oldRaw, schema, colIdx)
		if !rok || isNull {
			return dst, 0, false, false
		}
		newVal, ok = applyFieldDeltaInt64(oldVal, op, operand)
		if !ok {
			return dst, 0, false, false
		}
		if newVal == oldVal {
			return dst, newVal, true, true
		}
		if cap(dst) < len(oldRaw) {
			dst = make([]byte, len(oldRaw))
		} else {
			dst = dst[:len(oldRaw)]
		}
		copy(dst, oldRaw)
		didPatch, patchErr := PatchTypedTupleInt64InPlace(dst, schema, colIdx, newVal)
		if patchErr != nil || !didPatch {
			return dst, 0, false, false
		}
		return dst, newVal, false, true
	}
	if cap(dst) < len(oldRaw)+24 {
		dst = make([]byte, 0, len(oldRaw)+24)
	}
	return spliceCanonicalJSONIntField(dst[:0], oldRaw, fieldKey, op, operand)
}

func parseCanonicalJSONIntFieldValue(doc, fieldKey []byte) (int64, bool) {
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return 0, false
	}
	i := 1
	for i < n-1 {
		if doc[i] != '"' {
			return 0, false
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
			return 0, false
		}
		keyEnd := i + 2
		valStart := keyEnd
		if bytes.Equal(doc[keyStart:keyEnd], fieldKey) {
			valEnd := valStart
			if valEnd >= n {
				return 0, false
			}
			if doc[valEnd] == '-' {
				valEnd++
			}
			digitsStart := valEnd
			for valEnd < n && doc[valEnd] >= '0' && doc[valEnd] <= '9' {
				valEnd++
			}
			if valEnd == digitsStart || valEnd >= n {
				return 0, false
			}
			if doc[valEnd] != ',' && doc[valEnd] != '}' {
				return 0, false
			}
			if valEnd-digitsStart > 1 && doc[digitsStart] == '0' {
				return 0, false
			}
			return parseStrictInt64ASCII(doc[valStart:valEnd])
		}
		next, ok := skipCanonicalJSONValue(doc, valStart)
		if !ok || next >= n {
			return 0, false
		}
		if doc[next] == ',' {
			i = next + 1
			continue
		}
		return 0, false
	}
	return 0, false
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
) (out []byte, newVal int64, unchanged bool, spliced bool) {
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return dst, 0, false, false
	}
	i := 1
	for i < n-1 {
		if doc[i] != '"' {
			return dst, 0, false, false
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
			return dst, 0, false, false
		}
		keyEnd := i + 2
		valStart := keyEnd
		matched := bytes.Equal(doc[keyStart:keyEnd], fieldKey)
		if matched {
			valEnd := valStart
			if valEnd >= n {
				return dst, 0, false, false
			}
			if doc[valEnd] == '-' {
				valEnd++
			}
			digitsStart := valEnd
			for valEnd < n && doc[valEnd] >= '0' && doc[valEnd] <= '9' {
				valEnd++
			}
			if valEnd == digitsStart || valEnd >= n {
				return dst, 0, false, false
			}
			// Reject floats, exponents, strings, booleans, nulls, or trailing tokens.
			if doc[valEnd] != ',' && doc[valEnd] != '}' {
				return dst, 0, false, false
			}
			// Reject leading zeros (e.g. 00, -01).
			if valEnd-digitsStart > 1 && doc[digitsStart] == '0' {
				return dst, 0, false, false
			}
			oldVal, ok := parseStrictInt64ASCII(doc[valStart:valEnd])
			if !ok {
				return dst, 0, false, false
			}
			if newVal, ok = applyFieldDeltaInt64(oldVal, op, operand); !ok {
				return dst, 0, false, false
			}
			if newVal == oldVal {
				return dst, newVal, true, true
			}
			dst = append(dst, doc[:valStart]...)
			dst = strconv.AppendInt(dst, newVal, 10)
			dst = append(dst, doc[valEnd:]...)
			return dst, newVal, false, true
		}

		// Skip non-matching value cleanly (strings with escapes, nested objects/arrays, scalars).
		next, ok := skipCanonicalJSONValue(doc, valStart)
		if !ok || next >= n {
			return dst, 0, false, false
		}
		if doc[next] == ',' {
			i = next + 1
			continue
		}
		if doc[next] == '}' && next == n-1 {
			return dst, 0, false, false
		}
		return dst, 0, false, false
	}
	return dst, 0, false, false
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
