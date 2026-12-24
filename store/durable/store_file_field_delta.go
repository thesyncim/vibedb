package durable

import (
	"bytes"
	"math"
	"runtime"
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

// UpdateJSONIntFieldDirect applies a single-key top-level canonical integer
// field mutation directly on an ordered-primary overlay table when the caller
// has proved the mutated column is not indexed, not part of the primary key,
// and not read by any generated column, check constraint, foreign key, EXCLUDE
// constraint, or trigger.
//
// It splices the decimal literal directly inside reusable table scratch with
// zero JSON AST construction and skips secondary-index posting diffs because
// key, stable posting slot, and every indexed column remain byte-identical.
// Durability matches ordinary Put: on the sync-journal lane it appends the
// standard canonical redo record to the RecoveryJournal and syncs using the
// table's configured WAL sync method (fsync or fsync_writethrough) before
// publishing the next immutable generation under the reader fence.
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

	// Fast uncontended 1-client path: zero extra queuing, map lookup, or allocs.
	if fieldDeltaCombinerCount.Load() == 0 {
		if c.writer.TryLock() {
			defer c.writer.Unlock()
			return c.applyJSONIntFieldDirectLocked(key, fieldKey, op, operand, true)
		}
	} else if comb := lookupFieldDeltaCombiner(c); comb == nil || !comb.activeOrWaiting() {
		if c.writer.TryLock() {
			defer c.writer.Unlock()
			return c.applyJSONIntFieldDirectLocked(key, fieldKey, op, operand, true)
		}
	}
	return c.submitFieldDeltaGroup(key, fieldKey, op, operand)
}

func (c *Table) applyJSONIntFieldDirectLocked(
	key []byte,
	fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
	syncNow bool,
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
	if syncNow {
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

	if _, err := c.journal.Append(storeio.RecoveryRecordKindPut, generation, key, newDoc); err != nil {
		return false, false, c.poisonJournalCommitOutcomeUnknown(err)
	}
	// Visible only after the caller finishes syncBeforePublishLocked and
	// advances state.root.Generation under snapshotGate.
	overlay.publish(prepared)
	return true, true, nil
}

// fieldDeltaCombiner coalesces concurrent UpdateJSONIntFieldDirect calls into
// one RecoveryJournal DataSync and one snapshotGate reader fence, including on
// tables with exact secondary indexes (primaryEpoch != nil) because key,
// stable posting slot, and all indexed columns remain byte-identical.
type fieldDeltaReq struct {
	keyBuf      [64]byte
	keyLen      uint8
	fieldKeyBuf [64]byte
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

var fieldDeltaReqPool = sync.Pool{
	New: func() any {
		return &fieldDeltaReq{done: make(chan struct{}, 1)}
	},
}

type fieldDeltaCombiner struct {
	mu            sync.Mutex
	queue         []*fieldDeltaReq
	group         []*fieldDeltaReq
	staged        []*fieldDeltaReq
	running       bool
	queueLen      atomic.Int32
	lastBatchSize atomic.Int32
	leaderState   atomic.Int64 // 0=idle, -1=leader running, >0=hold deadline ns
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
		staged: make([]*fieldDeltaReq, 0, groupCommitMaxBatch),
	}
	actual, loaded := fieldDeltaCombiners.LoadOrStore(c, fresh)
	if !loaded {
		fieldDeltaCombinerCount.Add(1)
	}
	return actual.(*fieldDeltaCombiner)
}

func (fc *fieldDeltaCombiner) activeOrWaiting() bool {
	if st := fc.leaderState.Load(); st != 0 {
		if st < 0 || time.Now().UnixNano() < st {
			return true
		}
		fc.leaderState.CompareAndSwap(st, 0)
		fc.lastBatchSize.Store(0)
	}
	return fc.queueLen.Load() > 0
}

func (c *Table) submitFieldDeltaGroup(
	key, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled, updated bool, err error) {
	if len(key) > len(fieldDeltaReq{}.keyBuf) || len(fieldKey) > len(fieldDeltaReq{}.fieldKeyBuf) {
		c.writer.Lock()
		defer c.writer.Unlock()
		return c.applyJSONIntFieldDirectLocked(key, fieldKey, op, operand, true)
	}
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
		fc.mu.Unlock()
		c.runFieldDeltaLeader(fc, req)
	} else {
		fc.queue = append(fc.queue, req)
		fc.queueLen.Store(int32(len(fc.queue)))
		fc.mu.Unlock()
		<-req.done
		if req.promoted {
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
		self.handled, self.updated, self.err = c.applyJSONIntFieldDirectLocked(
			self.key(), self.fieldKey(), self.op, self.operand, true,
		)
		c.writer.Unlock()
		c.finishFieldDeltaLeader(fc, group, batchSize)
		return
	}

	staged := fc.staged[:0]
	var beforeCursor uint64
	if c.journal != nil {
		beforeCursor = c.journal.Cursor()
	}
	var lastGen uint64
	var poisonedErr error
	var baseState fileStoreState
	var router *storeio.ResidentPrimaryRouter
	haveView := false
	for i := range group {
		req := group[i]
		if poisonedErr != nil {
			req.handled = false
			req.updated = false
			req.err = poisonedErr
			continue
		}
		if c.journal == nil {
			req.handled = false
			continue
		}
		if !haveView {
			view, vok := c.writerLogicalView()
			if !vok || view.state == nil {
				req.handled = false
				continue
			}
			baseState = view.planningState()
			router = c.primaryRouter.Load()
			if router == nil || baseState.root.PrimaryRoot == (storeio.PageRef{}) {
				req.handled = false
				continue
			}
			lastGen = baseState.root.Generation
			haveView = true
		}
		if lastGen >= fileLogicalCutGenerationMask {
			req.handled = false
			continue
		}
		h, upd, derr := c.stageFieldDeltaInGroupLocked(req, &baseState, router, lastGen+1)
		if derr != nil {
			if c.PersistenceError() != nil {
				poisonedErr = derr
				for j := range staged {
					staged[j].handled = false
					staged[j].updated = false
					staged[j].err = derr
				}
				req.handled = false
				req.updated = false
				req.err = derr
				staged = staged[:0]
				continue
			}
			req.handled = false
			req.updated = false
			req.err = derr
			continue
		}
		if !h {
			req.handled = false
			req.updated = false
			continue
		}
		if !upd {
			req.handled = true
			req.updated = false
			continue
		}
		lastGen++
		staged = append(staged, req)
	}

	if poisonedErr == nil && len(staged) > 0 {
		if syncErr := c.syncBeforePublishLocked(beforeCursor, uint64(len(staged))); syncErr != nil {
			for i := range staged {
				staged[i].handled = false
				staged[i].updated = false
				staged[i].err = syncErr
			}
		} else {
			nextRoot := baseState.root
			nextRoot.Generation = lastGen
			nextState, cut := c.prepareOverlayPublication(&baseState, nextRoot)
			c.snapshotGate.Lock()
			c.beginReaderFence()
			router.AdvanceGeneration(lastGen)
			c.publishOverlayState(nextState, cut, lastGen)
			c.endReaderFence()
			c.snapshotGate.Unlock()
			for i := range staged {
				staged[i].handled = true
				staged[i].updated = true
			}
		}
	}
	clear(staged)
	fc.staged = staged[:0]
	c.writer.Unlock()

	c.finishFieldDeltaLeader(fc, group, batchSize)
}

func (c *Table) stageFieldDeltaInGroupLocked(
	req *fieldDeltaReq,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	generation uint64,
) (handled, updated bool, err error) {
	if c.closed || c.PersistenceError() != nil || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass ||
		c.primaryUnifiedOverlay == nil || len(c.primaryPendingParents) != 0 {
		return false, false, nil
	}
	route, routeErr := c.currentPrimaryResidentRoute(state, req.key())
	if routeErr != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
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

	baseRank, baseFound := stripe.FindKey(req.key())
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed && baseFound {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupPendingWithWide(
		route.Bucket, route.Hash, req.key(),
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
		c.primaryUnifiedCanonical[:0], oldRaw, req.fieldKey(), req.op, req.operand,
	)
	if !spliced {
		return false, false, nil
	}
	c.primaryUnifiedCanonical = newDoc
	if unchanged {
		req.handled = true
		req.updated = true
		return true, false, nil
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
	padded := storeio.RecoveryRecordPaddedSize(hdr.SectorSize, len(req.key()), len(newDoc))
	cursor := c.journal.Cursor()
	if padded <= 0 || cursor > maxCap || uint64(padded) > maxCap-cursor {
		return false, false, nil
	}
	prepared, prepErr := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, req.key(), newDoc,
		rawDelta, 0, primaryUnifiedOverlayPut, stableSlot,
		overlay.maxLeafBytes, true,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if prepErr != nil {
		return false, false, nil
	}
	if _, err := c.journal.Append(storeio.RecoveryRecordKindPut, generation, req.key(), newDoc); err != nil {
		return false, false, c.poisonJournalCommitOutcomeUnknown(err)
	}
	overlay.publish(prepared)
	return true, true, nil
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
		req.done <- struct{}{}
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
	} else {
		fc.running = false
		if batchSize >= 2 {
			fc.lastBatchSize.Store(int32(batchSize))
			fc.leaderState.Store(time.Now().Add(groupCommitBurstHoldForSync()).UnixNano())
		} else {
			fc.lastBatchSize.Store(0)
			fc.leaderState.Store(0)
		}
	}
	fc.mu.Unlock()
	if nextLeader != nil {
		nextLeader.done <- struct{}{}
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
