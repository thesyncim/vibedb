package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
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

func firstFieldDeltaErr(ops []FieldDeltaBatchOp) error {
	for i := range ops {
		if ops[i].Err != nil {
			return ops[i].Err
		}
	}
	return nil
}

func (c *Table) applyFieldDeltaBatchDirect(ops []FieldDeltaBatchOp) error {
	// Oversized input can bypass the eligibility loop. If the writer finds
	// the lane closed, no result from an earlier use of ops may survive.
	for i := range ops {
		ops[i].Handled, ops[i].Updated, ops[i].Err = false, false, nil
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if fc := c.getOrCreateFieldDeltaCombiner(); fc != nil {
		c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
	}
	return firstFieldDeltaErr(ops)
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
	// Only inspect the live journal under the writer lock. Close and sync
	// deferral can change its state while a caller is joining a wave.
	if c == nil || c.options.OpaqueValues || c.isColumnar() || c.onlineIndexBuild.Load() ||
		!c.synchronous() || c.fieldDeltas.Load() == stoppedFieldDeltas {
		for i := range ops {
			ops[i].Handled = false
			ops[i].Updated = false
			ops[i].Err = nil
		}
		return nil
	}
	if len(ops) > groupCommitMaxBatch {
		return c.applyFieldDeltaBatchDirect(ops)
	}
	eligible := 0
	lastEligible := -1
	for i := range ops {
		op := &ops[i]
		op.Handled = false
		op.Updated = false
		op.Err = nil
		if !c.validFieldDeltaOp(op.Key, op.FieldKey) {
			continue
		}
		if len(op.Key) > fieldDeltaInlineKeyCap || len(op.FieldKey) > fieldDeltaInlineFieldKeyCap {
			return c.applyFieldDeltaBatchDirect(ops)
		}
		eligible++
		lastEligible = i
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
	if fc == nil {
		return nil
	}
	if st := fc.leaderState.Load(); st == 0 && fc.queueLen.Load() == 0 {
		if c.writer.TryLock() {
			c.applyFieldDeltaUnifiedLocked(fc, nil, ops)
			c.writer.Unlock()
			return firstFieldDeltaErr(ops)
		}
	} else if st > 0 && time.Now().UnixNano() >= st {
		fc.leaderState.CompareAndSwap(st, 0)
		fc.lastBatchSize.Store(0)
	}
	return c.submitFieldDeltaBatchGroup(fc, ops, eligible)
}

const (
	fieldDeltaInlineKeyCap      = 64
	fieldDeltaInlineFieldKeyCap = 64
	fieldDeltaMaxFieldKey       = 255 // journal key length is one byte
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
	if c == nil || !c.validFieldDeltaOp(key, fieldKey) ||
		c.options.OpaqueValues || c.isColumnar() || c.onlineIndexBuild.Load() {
		return false, false, nil
	}
	comb := c.fieldDeltas.Load()
	if !c.synchronous() || comb == stoppedFieldDeltas {
		return false, false, nil
	}

	// Single-writer updates need no combiner until there is contention.
	if len(key) <= fieldDeltaInlineKeyCap && len(fieldKey) <= fieldDeltaInlineFieldKeyCap {
		if comb == nil || !comb.shouldQueue(c) {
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
	overlay := c.overlay()
	vrtSchema := c.TypedTupleSchema()
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	route, oldRaw, stableSlot, previousWide, encodedBase, overlayFastHit, deletedOrMissing, ok, resolveErr := c.resolveFieldDeltaTarget(
		state, router, overlay, vrtSchema, key, true,
	)
	if resolveErr != nil {
		return false, false, resolveErr
	}
	if !ok {
		return false, false, nil
	}
	if deletedOrMissing {
		return true, false, nil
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

	// Opcode, signed operand, key length and key. Direct updates can use the
	// entire key range even when they bypass the short-key combiner.
	var fdBuf [2 + binary.MaxVarintLen64 + fieldDeltaMaxFieldKey]byte
	recKind := uint16(storeio.RecoveryRecordKindPut)
	recVal := newDoc
	if len(fieldKey) <= fieldDeltaMaxFieldKey {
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
	allowLargeUnindexed bool,
) (route storeio.ResidentPrimaryRoute, oldRaw []byte, stableSlot uint8, previousWide bool, encodedBase int, overlayFastHit, deletedOrMissing, ok bool, err error) {
	route, routeErr := c.currentPrimaryResidentRoute(state, reqKey)
	if routeErr != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return route, nil, 0, false, 0, false, false, false, nil
	}
	if vrtSchema != nil {
		current, disposition, overlaySlot, prevWide := overlay.lookupPending(route.Bucket, route.Hash, reqKey)
		switch disposition {
		case primaryUnifiedOverlayDeleted:
			return route, nil, 0, false, 0, false, true, true, nil
		case primaryUnifiedOverlayValue:
			if IsTypedTuple(current) {
				return route, current, overlaySlot, prevWide, 0, true, false, true, nil
			}
		}
	}
	lease, acquireErr := router.AcquireLeaf(c.cache, route)
	if acquireErr != nil {
		return route, nil, 0, false, 0, false, false, false, acquireErr
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return route, nil, 0, false, 0, false, false, false, nil
	}
	stripe, sok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !sok {
		return route, nil, 0, false, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed && (!allowLargeUnindexed || primarySlotGeometryMaintained(state.root)) {
		return route, nil, 0, false, 0, false, false, false, nil
	}
	baseRank, baseFound := stripe.FindKey(reqKey)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed && baseFound {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return route, nil, 0, false, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	current, disposition, overlaySlot, prevWide := overlay.lookupPending(route.Bucket, route.Hash, reqKey)
	previousWide = prevWide
	stableSlot = baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		oldRaw = current
		stableSlot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		return route, nil, 0, false, 0, false, true, true, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return route, nil, 0, false, 0, false, true, true, nil
		}
		if largeUnindexed {
			stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(route.Bucket, route.Hash)
			if !slotOK {
				return route, nil, 0, false, 0, false, false, false, nil
			}
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return route, nil, 0, false, 0, false, false, false, nil
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(c.overflowValueScratch[:0], baseRank)
		if !decoded {
			return route, nil, 0, false, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldRaw = c.overflowValueScratch
	default:
		return route, nil, 0, false, 0, false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return route, oldRaw, stableSlot, previousWide, stripe.EncodedPayloadBytes(), false, false, true, nil
}

// Every changed request needs the same disposition if the batch fails.
// Keep these indexes in arrival order, independent of the sorted unique keys.
func (fc *fieldDeltaCombiner) failStaged(group []*fieldDeltaReq, ops []FieldDeltaBatchOp, err error) {
	for _, i := range fc.changed {
		if ops != nil {
			ops[i].Handled = false
			ops[i].Updated = false
			ops[i].Err = err
		} else {
			group[i].handled = false
			group[i].updated = false
			group[i].err = err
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
			if !c.validFieldDeltaOp(reqKey, reqFieldKey) {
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
			oldRaw := fc.arena[st.docOff : st.docOff+st.docLen : st.docOff+st.docLen]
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
				fc.changed = append(fc.changed, ri)
				mark(ri, true, true, nil)
				continue
			}
			next, newVal, unchanged, spliced := c.mutateIntFieldRow(
				fc.arena, oldRaw, reqFieldKey, reqOp, reqOperand, vrtSchema,
			)
			if !spliced {
				continue
			}
			if unchanged {
				mark(ri, true, true, nil)
				continue
			}
			newDoc := next[len(fc.arena):]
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
			fc.arena = next
			st.docOff = off
			st.docLen = uint32(len(newDoc))
			if st.deltaOK && bytes.Equal(st.fieldKey, reqFieldKey) {
				st.finalVal = newVal
			} else {
				st.deltaOK = false
			}
			fc.changed = append(fc.changed, ri)
			mark(ri, true, true, nil)
			continue
		} else {
			route, oldRaw, stableSlot, _, encodedBase, overlayFastHit, deletedOrMissing, ok, err := c.resolveFieldDeltaTarget(
				state, router, overlay, vrtSchema, reqKey, false,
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
			next, newVal, unchanged, spliced := c.mutateIntFieldRow(
				fc.arena, oldRaw, reqFieldKey, reqOp, reqOperand, vrtSchema,
			)
			if !spliced {
				continue
			}
			if unchanged {
				mark(ri, true, true, nil)
				continue
			}
			newDoc := next[len(fc.arena):]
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
			fc.arena = next
			fc.staged = append(fc.staged, fieldDeltaStaged{
				key:        reqKey,
				fieldKey:   reqFieldKey,
				finalVal:   newVal,
				deltaOK:    len(reqFieldKey) <= fieldDeltaMaxFieldKey,
				bucket:     route.Bucket,
				hash:       route.Hash,
				stableSlot: stableSlot,
				baseRawLen: encodedBase,
				docOff:     off,
				docLen:     uint32(len(newDoc)),
				bucketIdx:  bIdx,
			})
			fc.changed = append(fc.changed, ri)
			fc.recordStaged(slot, len(fc.staged)-1)
			mark(ri, true, true, nil)
		}
	}
}

func (fc *fieldDeltaCombiner) buildBatch(overlay *primaryUnifiedOverlay) {
	if len(fc.staged) > 1 {
		slices.SortFunc(fc.staged, func(a, b fieldDeltaStaged) int {
			return bytes.Compare(a.key, b.key)
		})
	}
	// Reserve before appending. A growth must not leave borrowed pointers in
	// the inline arrays when the active slices move to larger backing stores.
	if n := len(fc.staged); cap(fc.mutations) < n {
		clear(fc.mutationBuf[:])
		clear(fc.entryBuf[:])
		fc.mutations = make([]primaryUnifiedOverlayBatchMutation, 0, n)
		fc.entries = make([]storeio.RecoveryBatchEntry, 0, n)
	}
	for i := range fc.staged {
		st := &fc.staged[i]
		doc := fc.arena[st.docOff : st.docOff+st.docLen : st.docOff+st.docLen]
		rawDelta := fc.buckets[st.bucketIdx].delta
		fc.buckets[st.bucketIdx].delta = 0
		fc.mutations = append(fc.mutations, primaryUnifiedOverlayBatchMutation{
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
				fc.entries = append(fc.entries, storeio.RecoveryBatchEntry{
					Kind:  storeio.RecoveryRecordKindFieldDelta,
					Key:   st.key,
					Value: fc.deltaArena[off:len(fc.deltaArena):len(fc.deltaArena)],
				})
				continue
			}
			fc.deltaArena = fc.deltaArena[:off]
		}
		fc.entries = append(fc.entries, storeio.RecoveryBatchEntry{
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
	// Journal append borrows the entries for this writer wave only.
	previous := c.batchJournalEntries[:0]
	clearBatch := func() {
		c.batchJournalEntries = previous
		c.batchJournalPlan = storeio.RecoveryBatchPlan{}
		fc.resetScratch()
	}
	defer clearBatch()

	for attempt := range 2 {
		if attempt > 0 {
			clearBatch()
		}
		fc.initScratch()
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
			fc.failStaged(group, ops, nil)
			return
		}
		fc.buildBatch(overlay)
		c.batchJournalEntries = fc.entries

		plan, planErr := c.journal.PrepareBatch(c.batchJournalEntries)
		if planErr != nil || plan.PaddedSize() <= 0 {
			fc.failStaged(group, ops, nil)
			return
		}
		c.batchJournalPlan = plan
		maxCap, cursor := c.journal.MaxCapacity(), c.journal.Cursor()
		if cursor > maxCap || uint64(plan.PaddedSize()) > maxCap-cursor {
			if c.ensurePrimaryBatchJournalRoom() == nil && attempt == 0 {
				continue
			}
			fc.failStaged(group, ops, nil)
			return
		}

		generation := state.root.Generation + 1
		prepared, prepErr := overlay.prepareBatch(generation, fc.mutations)
		if prepErr != nil {
			if errors.Is(prepErr, storeio.ErrPageCachePinned) && overlay.hasPending() {
				if c.materializePrimaryOverlayPressureLocked() == nil && attempt == 0 {
					continue
				}
			}
			fc.failStaged(group, ops, nil)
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
			fc.failStaged(group, ops, err)
			return
		}
		nextRoot := state.root
		nextRoot.Generation = generation

		c.snapshotGate.Lock()
		c.beginReaderFence()
		overlay.publishBatch(&prepared)
		c.publishOverlayMutationLocked(held, uint64(len(fc.mutations)), state, nextRoot)
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return
	}
}
