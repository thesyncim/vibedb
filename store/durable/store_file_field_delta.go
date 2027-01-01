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
	// A long key or batch can bypass the eligibility loop. If the writer finds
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
// A caller can submit more than groupCommitMaxBatch operations on repeated
// keys. More than groupCommitMaxBatch distinct keys decline the whole wave
// before any results or mutations are published.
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
		// Keep the whole batch under one writer. Splitting it across
		// leaders could let a later ADD overtake a refused request.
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
	// Fast uncontended 1-client path: skip queue admission and the channel round trip.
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
	for attempt := 0; ; attempt++ {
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

		target, ok, resolveErr := c.resolveFieldDeltaTarget(state, router, overlay, vrtSchema, key)
		if resolveErr != nil {
			return false, false, resolveErr
		}
		if !ok {
			return false, false, nil
		}
		if target.missing {
			return true, false, nil
		}

		newDoc, newVal, unchanged, spliced := c.mutateIntFieldRow(
			c.primaryUnifiedCanonical[:0], target.oldRaw, fieldKey, op, operand, vrtSchema,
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

		bInfo := overlay.pendingBucketInfo(target.route.Bucket)
		rawDelta := len(newDoc) - len(target.oldRaw)
		if (!target.overlayFastHit || rawDelta != 0) &&
			target.encodedBase+bInfo.rawBytes+rawDelta >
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
		if !c.journal.Fits(len(key), len(recVal)) {
			if attempt != 0 {
				return false, false, nil
			}
			// A checkpoint can replace the router, input row and overlay. No
			// borrow or staged slot can cross that boundary. Only the original
			// request survives, so an ADD is applied exactly once.
			if _, err := c.ensureSyncJournalRecordRoomLocked(len(key), len(recVal)); err != nil {
				return false, false, err
			}
			continue
		}

		if target.needsSlot {
			target.stableSlot, ok = overlay.chooseLargeUnindexedSlot(target.route.Bucket, target.route.Hash)
			if !ok {
				return false, false, nil
			}
		}
		generation := state.root.Generation + 1
		prepared, prepErr := overlay.prepareWithResolvedBucket(
			target.route.Bucket, target.route.Hash, generation, key, newDoc,
			rawDelta, 0, primaryUnifiedOverlayPut, target.stableSlot,
			overlay.maxLeafBytes, true,
			storeio.CommonPrimaryUnifiedScalarPatch{},
			true, target.previousWide,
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
}

// A target is local to the writer. oldRaw borrows either a pending record
// or overflowValueScratch and must be consumed before resolving the next key.
// Resolving a key never reserves slots or publishes bucket state.
type fieldDeltaTarget struct {
	route                                            storeio.ResidentPrimaryRoute
	oldRaw                                           []byte
	encodedBase                                      int
	stableSlot                                       uint8
	previousWide, overlayFastHit, missing, needsSlot bool
}

func (c *Table) resolveFieldDeltaTarget(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	overlay *primaryUnifiedOverlay,
	vrtSchema *TypedTupleSchema,
	reqKey []byte,
) (fieldDeltaTarget, bool, error) {
	route, err := c.currentPrimaryResidentRoute(state, reqKey)
	if err != nil || route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return fieldDeltaTarget{}, false, nil
	}
	current, disposition, slot, prevWide := overlay.lookupPending(route.Bucket, route.Hash, reqKey)
	target := fieldDeltaTarget{route: route, stableSlot: slot, previousWide: prevWide}
	if vrtSchema != nil {
		switch disposition {
		case primaryUnifiedOverlayDeleted:
			return fieldDeltaTarget{missing: true}, true, nil
		case primaryUnifiedOverlayValue:
			if IsTypedTuple(current) {
				target.oldRaw, target.overlayFastHit = current, true
				return target, true, nil
			}
		}
	}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return fieldDeltaTarget{}, false, err
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return fieldDeltaTarget{}, false, nil
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return fieldDeltaTarget{}, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	wide := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if wide && (primarySlotGeometryMaintained(state.root) || c.primaryExactActive()) {
		return fieldDeltaTarget{}, false, nil
	}
	target.encodedBase = stripe.EncodedPayloadBytes()
	switch disposition {
	case primaryUnifiedOverlayValue:
		target.oldRaw = current
	case primaryUnifiedOverlayDeleted:
		return fieldDeltaTarget{missing: true}, true, nil
	case primaryUnifiedOverlayMissing:
		rank, found := stripe.FindKey(reqKey)
		if !found {
			return fieldDeltaTarget{missing: true}, true, nil
		}
		if _, overflow := stripe.OverflowRef(rank); overflow {
			return fieldDeltaTarget{}, false, nil
		}
		target.needsSlot = wide
		if !wide {
			target.stableSlot, ok = stripe.PostingSlot(rank)
			if !ok {
				return fieldDeltaTarget{}, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
		}
		c.overflowValueScratch, ok = stripe.AppendValue(c.overflowValueScratch[:0], rank)
		if !ok {
			return fieldDeltaTarget{}, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		target.oldRaw = c.overflowValueScratch
	default:
		return fieldDeltaTarget{}, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return target, true, nil
}

// Only oversized direct submissions need a distinct-key count. The sorted
// directory borrows at most one key per slot for this preflight only. Its
// size also bounds the number of buckets the writer can encounter.
func fieldDeltaBatchWidth(ops []FieldDeltaBatchOp) (int, bool) {
	var keys [groupCommitMaxBatch][]byte
	used := keys[:0]
	for i := range ops {
		key := ops[i].Key
		at, found := slices.BinarySearchFunc(used, key, bytes.Compare)
		if found {
			continue
		}
		if len(used) == len(keys) {
			return 0, false
		}
		used = slices.Insert(used, at, key)
	}
	return len(used), true
}

// Even a no-op can depend on an earlier change to the same key. On abort
// invalidate every optimistic hit, preserving misses and independent errors.
// The caller already owns these result slots through publication or abort.
func failFieldDeltaUpdates(group []*fieldDeltaReq, ops []FieldDeltaBatchOp, err error) {
	for i := range ops {
		if ops[i].Updated {
			ops[i].Handled, ops[i].Updated, ops[i].Err = false, false, err
		}
	}
	for _, req := range group {
		if req.updated {
			req.handled, req.updated, req.err = false, false, err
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
	rememberRefusal := false
	mark := func(ri int, ok, updated bool, err error) {
		rememberRefusal = !ok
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
		if rememberRefusal {
			fc.refused = append(fc.refused, reqKey)
		}
		rememberRefusal = true
		var reqFieldKey []byte
		var reqOp FieldDeltaOp
		var reqOperand int64
		if ops != nil {
			op := &ops[ri]
			op.Handled, op.Updated, op.Err = false, false, nil
			reqKey, reqFieldKey, reqOp, reqOperand = op.Key, op.FieldKey, op.Op, op.Operand
		} else {
			req := group[ri]
			req.handled, req.updated, req.err = false, false, nil
			reqKey, reqFieldKey, reqOp, reqOperand = req.key(), req.fieldKey(), req.op, req.operand
		}
		if len(fc.refused) != 0 && slices.ContainsFunc(fc.refused, func(key []byte) bool { return bytes.Equal(key, reqKey) }) {
			// This key is already in the refusal list.
			rememberRefusal = false
			continue
		}
		if ops != nil && !c.validFieldDeltaOp(reqKey, reqFieldKey) {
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
			off := len(fc.arena)
			fc.arena = next
			st.docOff = off
			st.docLen = len(newDoc)
			if st.deltaOK && bytes.Equal(st.fieldKey, reqFieldKey) {
				st.finalVal = newVal
			} else {
				st.deltaOK = false
			}
			mark(ri, true, true, nil)
			continue
		} else {
			target, ok, err := c.resolveFieldDeltaTarget(state, router, overlay, vrtSchema, reqKey)
			if err != nil {
				mark(ri, false, false, err)
				continue
			}
			if !ok {
				continue
			}
			if target.missing {
				mark(ri, true, false, nil)
				continue
			}
			next, newVal, unchanged, spliced := c.mutateIntFieldRow(
				fc.arena, target.oldRaw, reqFieldKey, reqOp, reqOperand, vrtSchema,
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
			bIdx := fc.bucketState(target.route.Bucket)
			bs := &fc.buckets[bIdx]
			bInfo := overlay.pendingBucketInfo(target.route.Bucket)
			rawDelta := len(newDoc) - len(target.oldRaw)
			if target.overlayFastHit && (rawDelta != 0 || bs.delta != 0) {
				continue
			}
			if !target.overlayFastHit && target.encodedBase+bInfo.rawBytes+bs.delta+rawDelta > maxPayload {
				continue
			}
			// A wide unindexed leaf has no posting slots. As in ordinary
			// batch writes, use the low hash byte as a hint and publish the
			// full-key comparison flag with the batch, never during staging.
			if target.needsSlot {
				target.stableSlot = uint8(target.route.Hash)
			}
			bs.delta += rawDelta
			off := len(fc.arena)
			fc.arena = next
			fc.staged = append(fc.staged, fieldDeltaStaged{
				key:        reqKey,
				fieldKey:   reqFieldKey,
				finalVal:   newVal,
				deltaOK:    len(reqFieldKey) <= fieldDeltaMaxFieldKey,
				bucket:     target.route.Bucket,
				hash:       target.route.Hash,
				stableSlot: target.stableSlot,
				sharedSlot: target.needsSlot,
				baseRawLen: target.encodedBase,
				docOff:     off,
				docLen:     len(newDoc),
				bucketIdx:  bIdx,
			})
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
		n = max(n, min(groupCommitMaxBatch, 2*cap(fc.mutations)))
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
			sharedSlot:      st.sharedSlot,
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
	width := max(len(group), len(ops))
	if len(ops) > groupCommitMaxBatch {
		var fits bool
		if width, fits = fieldDeltaBatchWidth(ops); !fits {
			return
		}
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
			// The first pass published nothing. Drop its optimistic results
			// even if the new router or logical view cannot be acquired.
			failFieldDeltaUpdates(group, ops, nil)
			clearBatch()
		}
		fc.initScratch(width)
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
			failFieldDeltaUpdates(group, ops, nil)
			return
		}
		fc.buildBatch(overlay)
		c.batchJournalEntries = fc.entries

		plan, planErr := c.journal.PrepareBatch(c.batchJournalEntries)
		if planErr != nil || plan.PaddedSize() <= 0 {
			failFieldDeltaUpdates(group, ops, nil)
			return
		}
		c.batchJournalPlan = plan
		if !c.journal.PreparedBatchFits(plan) {
			if attempt == 0 && c.ensurePrimaryBatchJournalRoom() == nil {
				continue
			}
			failFieldDeltaUpdates(group, ops, nil)
			return
		}

		generation := state.root.Generation + 1
		prepared, prepErr := overlay.prepareBatch(generation, fc.mutations)
		if prepErr != nil {
			if errors.Is(prepErr, storeio.ErrPageCachePinned) && overlay.hasPending() {
				if attempt == 0 && c.materializePrimaryOverlayPressureLocked() == nil {
					continue
				}
			}
			failFieldDeltaUpdates(group, ops, nil)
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
			failFieldDeltaUpdates(group, ops, err)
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
