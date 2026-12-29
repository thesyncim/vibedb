package durable

import (
	"bytes"
	"errors"
	"slices"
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
		fc := c.getOrCreateFieldDeltaCombiner()
		c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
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
		fc := c.getOrCreateFieldDeltaCombiner()
		c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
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
	fc := c.getOrCreateFieldDeltaCombiner()
	if st := fc.leaderState.Load(); st == 0 && fc.queueLen.Load() == 0 {
		if c.writer.TryLock() {
			c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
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
		} else if comb := c.lookupFieldDeltaCombiner(); comb == nil || !comb.shouldQueue(c) {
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
		current, disposition, overlaySlot, prevWide := overlay.lookupPending(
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
		current, disposition, overlaySlot, prevWide := overlay.lookupPending(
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

func (c *Table) resolveFieldDeltaTarget(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	overlay *primaryUnifiedOverlay,
	vrtSchema *TypedTupleSchema,
	reqKey []byte,
) (route storeio.ResidentPrimaryRoute, oldRaw []byte, stableSlot uint8, encodedBase int, overlayFastHit, deletedOrMissing, ok bool, err error) {
	route, routeErr := c.currentPrimaryResidentRoute(state, reqKey)
	if routeErr != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return route, nil, 0, 0, false, false, false, nil
	}
	if vrtSchema != nil {
		current, disposition, overlaySlot, _ := overlay.lookupPending(route.Bucket, route.Hash, reqKey)
		switch disposition {
		case primaryUnifiedOverlayDeleted:
			return route, nil, 0, 0, false, true, true, nil
		case primaryUnifiedOverlayValue:
			if IsTypedTuple(current) {
				return route, current, overlaySlot, 0, true, false, true, nil
			}
		}
	}
	lease, acquireErr := router.AcquireLeaf(c.cache, route)
	if acquireErr != nil {
		return route, nil, 0, 0, false, false, false, acquireErr
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return route, nil, 0, 0, false, false, false, nil
	}
	stripe, sok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !sok {
		return route, nil, 0, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		return route, nil, 0, 0, false, false, false, nil
	}
	baseRank, baseFound := stripe.FindKey(reqKey)
	baseSlot := uint8(0)
	if baseFound {
		var slotOK bool
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return route, nil, 0, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	current, disposition, overlaySlot, _ := overlay.lookupPending(route.Bucket, route.Hash, reqKey)
	stableSlot = baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		oldRaw = current
		stableSlot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		return route, nil, 0, 0, false, true, true, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return route, nil, 0, 0, false, true, true, nil
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return route, nil, 0, 0, false, false, false, nil
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(c.overflowValueScratch[:0], baseRank)
		if !decoded {
			return route, nil, 0, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldRaw = c.overflowValueScratch
	default:
		return route, nil, 0, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return route, oldRaw, stableSlot, stripe.EncodedPayloadBytes(), false, false, true, nil
}

func failStagedFieldDeltas(
	staged []fieldDeltaStaged,
	group []*fieldDeltaReq,
	ops []FieldDeltaBatchOp,
	err error,
) {
	clearIdx := func(bi int) {
		if ops != nil {
			ops[bi].Handled = false
			ops[bi].Updated = false
			ops[bi].Err = err
			return
		}
		r := group[bi]
		r.handled = false
		r.updated = false
		r.err = err
	}
	for i := range staged {
		st := &staged[i]
		if st.batchIdx0 >= 0 {
			clearIdx(st.batchIdx0)
		}
		for _, bi := range st.batchIdxs {
			clearIdx(bi)
		}
	}
}

func (c *Table) stageFieldDeltaRequests(
	fc *fieldDeltaCombiner,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	overlay *primaryUnifiedOverlay,
	group []*fieldDeltaReq,
	ops []FieldDeltaBatchOp,
	maxPayload int,
) {
	vrtSchema := c.TypedTupleSchema()
	var cachedFieldKey []byte
	cachedColIdx := -1
	total := len(group)
	if ops != nil {
		total = len(ops)
	}
	var reqKey []byte
	handled := true
	mark := func(ri int, ok, updated bool, err error) {
		handled = ok
		if ops != nil {
			ops[ri].Handled = ok
			ops[ri].Updated = updated
			ops[ri].Err = err
			return
		}
		group[ri].handled = ok
		group[ri].updated = updated
		group[ri].err = err
	}
	for ri := range total {
		if !handled {
			fc.refused = append(fc.refused, reqKey)
		}
		handled = false
		var reqFieldKey []byte
		var reqOp FieldDeltaOp
		var reqOperand int64
		if ops != nil {
			op := &ops[ri]
			op.Handled, op.Updated, op.Err = false, false, nil
			reqKey, reqFieldKey, reqOp, reqOperand = op.Key, op.FieldKey, op.Op, op.Operand
			if len(reqKey) == 0 || len(reqFieldKey) < 3 ||
				reqFieldKey[0] != '"' || reqFieldKey[len(reqFieldKey)-1] != ':' ||
				len(reqKey) > c.options.MaxKeyBytes || len(reqKey) > storeio.CommonPrimaryLeafMaxKeyBytes {
				continue
			}
		} else {
			req := group[ri]
			req.handled, req.updated, req.err = false, false, nil
			reqKey, reqFieldKey, reqOp, reqOperand = req.key(), req.fieldKey(), req.op, req.operand
		}
		if len(fc.refused) != 0 && slices.ContainsFunc(fc.refused, func(key []byte) bool { return bytes.Equal(key, reqKey) }) {
			continue
		}
		if idx, slot, found := fc.findStaged(reqKey); found {
			st := &fc.staged[idx]
			oldRaw := fc.arena[st.docOff : st.docOff+st.docLen]
			if vrtSchema != nil && IsTypedTuple(oldRaw) {
				if !bytes.Equal(reqFieldKey, cachedFieldKey) {
					cachedColIdx = vrtSchema.ColumnIndexBytes(fieldNameFromKeyToken(reqFieldKey))
					cachedFieldKey = reqFieldKey
				}
				if cachedColIdx < 0 {
					continue
				}
				oldVal, isNull, rok := ReadTypedTupleInt64(oldRaw, vrtSchema, cachedColIdx)
				if !rok || isNull {
					continue
				}
				newVal, ok := applyFieldDeltaInt64(oldVal, reqOp, reqOperand)
				if !ok {
					continue
				}
				if newVal == oldVal {
					mark(ri, true, true, nil)
					continue
				}
				if didPatch, patchErr := PatchTypedTupleInt64InPlace(oldRaw, vrtSchema, cachedColIdx, newVal); patchErr != nil || !didPatch {
					continue
				}
				if st.deltaOK && bytes.Equal(st.fieldKey, reqFieldKey) {
					st.finalVal = newVal
				} else {
					st.deltaOK = false
				}
				st.batchIdxs = append(st.batchIdxs, ri)
				mark(ri, true, true, nil)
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
				mark(ri, true, true, nil)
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
			st.batchIdxs = append(st.batchIdxs, ri)
			mark(ri, true, true, nil)
			continue
		} else {
			route, oldRaw, stableSlot, encodedBase, overlayFastHit, deletedOrMissing, ok, err := c.resolveFieldDeltaTarget(
				state, router, overlay, vrtSchema, reqKey,
			)
			if err != nil {
				mark(ri, false, false, err)
				continue
			}
			if !ok {
				continue
			}
			if deletedOrMissing {
				mark(ri, true, false, nil)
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
				mark(ri, true, true, nil)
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
			if !overlayFastHit && encodedBase+bInfo.rawBytes+bs.delta+rawDelta > maxPayload {
				continue
			}
			bs.delta += rawDelta
			off := uint32(len(fc.arena))
			fc.arena = append(fc.arena, newDoc...)
			fc.staged = append(fc.staged, fieldDeltaStaged{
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
				batchIdx0:  ri,
				bucketIdx:  bIdx,
			})
			fc.recordStaged(slot, len(fc.staged)-1)
			mark(ri, true, true, nil)
		}
	}
}

func (c *Table) buildFieldDeltaBatch(fc *fieldDeltaCombiner, overlay *primaryUnifiedOverlay) {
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
		fc.buckets[st.bucketIdx].delta = 0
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
		}
		if len(c.primaryPendingParents) != 0 {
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
		overlay := c.overlay()
		if router == nil || overlay == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
			state.root.Generation >= fileLogicalCutGenerationMask {
			return
		}

		c.stageFieldDeltaRequests(fc, state, router, overlay, group, ops, maxPayload)
		if len(fc.staged) == 0 {
			return
		}
		if !c.primaryOverlayFoldFitsLocked(len(fc.buckets)) {
			failStagedFieldDeltas(fc.staged, group, ops, nil)
			return
		}
		c.buildFieldDeltaBatch(fc, overlay)

		plan, planErr := c.journal.PrepareBatch(c.batchJournalEntries)
		if planErr != nil || plan.PaddedSize() <= 0 {
			failStagedFieldDeltas(fc.staged, group, ops, nil)
			return
		}
		c.batchJournalPlan = plan
		maxCap, cursor := c.journal.MaxCapacity(), c.journal.Cursor()
		if cursor > maxCap || uint64(plan.PaddedSize()) > maxCap-cursor {
			if c.ensurePrimaryBatchJournalRoom() == nil && attempt == 0 {
				continue
			}
			failStagedFieldDeltas(fc.staged, group, ops, nil)
			return
		}

		generation := state.root.Generation + 1
		prepared, prepErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
		if prepErr != nil {
			if errors.Is(prepErr, storeio.ErrPageCachePinned) && overlay.hasPending() {
				if c.materializePrimaryOverlayPressureLocked() == nil && attempt == 0 {
					continue
				}
			}
			failStagedFieldDeltas(fc.staged, group, ops, nil)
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
			failStagedFieldDeltas(fc.staged, group, ops, err)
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
