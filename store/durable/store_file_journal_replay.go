package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func recoveryJournalDeltaReplayStart(
	rec storeio.RecoveryRecord, rootGeneration uint64,
) (int, error) {
	if rec.Kind != storeio.RecoveryRecordKindDeltaBatch {
		return 0, fmt.Errorf(
			"%w: expected delta batch, got kind %d",
			storeio.ErrRecoveryJournalRecord, rec.Kind,
		)
	}
	count := uint64(len(rec.Entries))
	if count == 0 || rec.Generation < count {
		return 0, fmt.Errorf(
			"%w: invalid delta-batch generation range target=%d entries=%d",
			storeio.ErrRecoveryJournalRecord, rec.Generation, count,
		)
	}
	firstGeneration := rec.Generation - count + 1
	if rootGeneration < firstGeneration {
		return 0, nil
	}
	covered := rootGeneration - firstGeneration + 1
	if covered >= count {
		return len(rec.Entries), nil
	}
	return int(covered), nil
}

// recoveryJournalDecisionResolver answers whether a kind-4 conditional batch
// should apply. Database recovery constructs it per table, closing over that
// table's (StoreID, JournalID) so a decision commits the record only when
// its target list names them. A nil resolver is standalone open.
type recoveryJournalDecisionResolver func(
	markerID [16]byte, epoch, txnID, preparedGeneration uint64,
) (committed bool, err error)

type recoveryConditionalOutcomeIdentity struct {
	markerID   [16]byte
	epoch      uint64
	txnID      uint64
	generation uint64
}

// recoveryJournalReplayResolverHook, when non-nil, supplies the decision
// resolver and marker epoch used by replayRecoveryJournalLocked. Production
// leaves it nil so standalone Open keeps nil-resolver semantics. Tests that
// need Open-driven resolved replay install a hook; database recovery threads the real
// resolver through replayRecoveryJournalResolvedLocked without this seam.
var recoveryJournalReplayResolverHook func(*Table) (
	resolve recoveryJournalDecisionResolver, markerEpoch uint64,
)

// replayRecoveryJournalLocked re-applies every journaled record newer than the
// recovered root's generation through the ordinary mutation path, then
// checkpoints and recycles so the journal is empty and the store's durable root
// covers every replayed acknowledgement. Replay suppresses its own journal
// appends: the records are already durable, and re-journaling them would be
// redundant work that the immediately-following recycle discards anyway.
//
// Standalone opens pass a nil resolver: any retained kind-4 fails closed with
// ErrTableInDoubt. Database opens call
// replayRecoveryJournalResolvedLocked with a target-binding resolver.
func (c *Table) replayRecoveryJournalLocked(rootGeneration uint64) error {
	if hook := recoveryJournalReplayResolverHook; hook != nil {
		resolve, epoch := hook(c)
		return c.replayRecoveryJournalResolvedLocked(rootGeneration, resolve, epoch)
	}
	return c.replayRecoveryJournalResolvedLocked(rootGeneration, nil, 0)
}

// preflightRecoveryJournalResolved validates every decision and the resulting
// atomic-generation simulation without mutating table state. It is the
// catalog phase-one primitive; phase two repeats the bounded scan and consumes
// the frozen, durable decision state only after every member passes.
func (c *Table) preflightRecoveryJournalResolved(
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
) error {
	if c == nil || !c.journalEnabled() || c.journal.Cursor() == 0 {
		return nil
	}
	_, err := c.scanRecoveryJournalPreflight(
		c.journal.BaseGeneration(), resolve, markerEpoch, nil,
	)
	return err
}

type recoveryJournalPreflightState struct {
	rootGeneration      uint64
	keep                bool
	firstMulti          uint64
	differences         recoveryDifferences
	conditionalOutcomes map[uint64]bool
	recycleOutcomes     map[recoveryConditionalOutcomeIdentity]bool
}

func (p *recoveryJournalPreflightState) verifyPrefix(c *Table, rec storeio.RecoveryRecord) {
	if !p.keep {
		return
	}
	if p.firstMulti == 0 && (rec.Kind == storeio.RecoveryRecordKindConditionalBatch || len(rec.Entries) > 1) {
		p.firstMulti = rec.Generation
	}
	if p.firstMulti == 0 || rec.Generation > p.rootGeneration {
		return
	}
	if rec.Kind == storeio.RecoveryRecordKindPut ||
		rec.Kind == storeio.RecoveryRecordKindDelete ||
		rec.Kind == storeio.RecoveryRecordKindFieldDelta {
		p.keep = c.verifyCoveredEntry(&p.differences, rec.Kind, rec.Key, rec.Value)
		return
	}
	for _, entry := range rec.Entries {
		if !c.verifyCoveredEntry(&p.differences, entry.Kind, entry.Key, entry.Value) {
			p.keep = false
			return
		}
	}
}

func (c *Table) scanRecoveryJournalPreflight(
	replayAfter uint64,
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
	pf *recoveryJournalPreflightState,
) (uint64, error) {
	logicalGeneration := replayAfter
	err := c.journal.Replay(replayAfter, func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindDeltaBatch {
			if pf != nil {
				pf.keep = false
			}
			return nil
		}
		if logicalGeneration == ^uint64(0) ||
			rec.Generation != logicalGeneration+1 {
			return fmt.Errorf(
				"%w: atomic generation %d after %d",
				storeio.ErrRecoveryJournalRecord,
				rec.Generation, logicalGeneration,
			)
		}
		if rec.Kind != storeio.RecoveryRecordKindConditionalBatch {
			if pf != nil {
				pf.verifyPrefix(c, rec)
			}
			logicalGeneration = rec.Generation
			return nil
		}
		if resolve == nil {
			return ErrTableInDoubt
		}
		if rec.Conditional.MarkerEpoch != markerEpoch {
			return fmt.Errorf(
				"%w: record epoch %d decision epoch %d",
				ErrTransactionMarkerEpochMismatch,
				rec.Conditional.MarkerEpoch, markerEpoch,
			)
		}
		committed, err := resolve(
			rec.Conditional.MarkerID,
			rec.Conditional.MarkerEpoch,
			rec.Conditional.TxnID,
			rec.Generation,
		)
		if err != nil {
			return err
		}
		if pf != nil {
			// Never carry an undecided prepare into a new writer session:
			// the marker can reuse its transaction ID.
			if !committed {
				pf.keep = false
			} else {
				pf.verifyPrefix(c, rec)
			}
			if pf.conditionalOutcomes == nil {
				pf.conditionalOutcomes = make(map[uint64]bool)
				pf.recycleOutcomes = make(map[recoveryConditionalOutcomeIdentity]bool)
			}
			pf.conditionalOutcomes[rec.Sequence] = committed
			pf.recycleOutcomes[recoveryConditionalOutcomeIdentity{
				markerID:   rec.Conditional.MarkerID,
				epoch:      rec.Conditional.MarkerEpoch,
				txnID:      rec.Conditional.TxnID,
				generation: rec.Generation,
			}] = committed
		}
		if committed {
			logicalGeneration = rec.Generation
		}
		return nil
	})
	return logicalGeneration, err
}

// replayRecoveryJournalResolvedLocked is the resolver-aware replay entry point.
// markerEpoch is the decision log's current epoch; a kind-4 record whose
// MarkerEpoch disagrees in either direction fails closed. The resolver is
// consulted for every retained kind-4 record, including one the selected root
// appears to cover. Resolver errors propagate unwrapped.
func (c *Table) replayRecoveryJournalResolvedLocked(
	rootGeneration uint64,
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
) error {
	return c.replayRecoveryJournalResolvedKeepLocked(
		rootGeneration, resolve, markerEpoch, false,
	)
}

type recoveryLeafAdmission struct{}

var defaultRecoveryLeafAdmission ReadAdmission = recoveryLeafAdmission{}

func (recoveryLeafAdmission) AdmitRead(n int) bool {
	return n <= storeio.CommonPrimaryLeafMaxExtentBytes
}

// A covered write can differ from the root when another covered write
// superseded it. Track only unresolved keys until the end of the prefix.
// Bucket heads and links are one-based byte offsets into a borrowed block.
// Each node holds a two-byte link, a two-byte length and the full key.
// Hash collisions never establish equality. Exhaustion forces full replay.
type recoveryDifferences struct {
	heads       [256]uint16
	data        *imageblock.Block
	used, count int
}

func (d *recoveryDifferences) release() {
	if d.data != nil {
		d.data.Release()
		d.data = nil
	}
}

func (d *recoveryDifferences) observe(hash uint64, key []byte, match bool) bool {
	bucket := byte(hash)
	prev := -1
	for link := d.heads[bucket]; link != 0; {
		at := int(link) - 1
		node := d.data[at:]
		next := binary.LittleEndian.Uint16(node)
		n := int(binary.LittleEndian.Uint16(node[2:]))
		if bytes.Equal(node[4:4+n], key) {
			if match {
				if prev < 0 {
					d.heads[bucket] = next
				} else {
					binary.LittleEndian.PutUint16(d.data[prev:], next)
				}
				d.count--
				if d.count == 0 {
					d.used = 0
				}
			}
			return true
		}
		prev, link = at, next
	}
	if match {
		return true
	}
	if len(key) > imageblock.Size-d.used-4 {
		return false
	}
	if d.data == nil {
		d.data = imageblock.Borrow()
	}
	node := d.data[d.used:]
	binary.LittleEndian.PutUint16(node, d.heads[bucket])
	binary.LittleEndian.PutUint16(node[2:], uint16(len(key)))
	copy(node[4:], key)
	d.heads[bucket] = uint16(d.used + 1)
	d.used += 4 + len(key)
	d.count++
	return true
}

// Read only the original root, before replay applies any pending write.
func (c *Table) verifyCoveredEntry(d *recoveryDifferences, kind uint16, key, value []byte) bool {
	if len(value) > len(c.primaryLeafScratch) {
		return false
	}
	raw, found, err := c.AppendRawAdmitted(c.primaryLeafScratch[:0], key, defaultRecoveryLeafAdmission)
	if err != nil {
		return false
	}
	var match bool
	switch kind {
	case storeio.RecoveryRecordKindPut:
		match = found && bytes.Equal(raw, value)
	case storeio.RecoveryRecordKindDelete:
		match = !found
	case storeio.RecoveryRecordKindFieldDelta:
		op, operand, fieldKey, ok := storeio.DecodeRecoveryFieldDeltaValue(value)
		if !ok || op != storeio.RecoveryFieldDeltaOpSetInt64 || !found {
			return false
		}
		if IsTypedTuple(raw) {
			schema := c.TypedTupleSchema()
			if schema == nil {
				return false
			}
			colIdx := schema.ColumnIndexBytes(fieldNameFromKeyToken(fieldKey))
			if colIdx < 0 {
				return false
			}
			curVal, isNull, rok := ReadTypedTupleInt64(raw, schema, colIdx)
			match = rok && !isNull && curVal == operand
		} else {
			curVal, parsed := parseCanonicalJSONIntFieldValue(raw, fieldKey)
			match = parsed && curVal == operand
		}
	default:
		return false
	}
	if match && d.count == 0 {
		return true
	}
	return d.observe(storeio.KeyHashBytes(c.storeID, key), key, match)
}

var errReplayedFieldGone = errors.New("the row has no integer in the field of a field delta")

func (c *Table) replayAtomicBatchLocked(rec storeio.RecoveryRecord, countAtomic bool, applied *int) error {
	if !c.atomicRecoveryBatchFitsUpdate(rec) {
		return c.replayAtomicBatchSequentialLocked(rec, applied)
	}
	batchErr := c.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
		for i := range rec.Entries {
			entry := rec.Entries[i]
			switch entry.Kind {
			case storeio.RecoveryRecordKindPut:
				if err := batch.appendRecovery(entry.Key, entry.Value, false); err != nil {
					return err
				}
			case storeio.RecoveryRecordKindDelete:
				if err := batch.appendRecovery(entry.Key, nil, true); err != nil {
					return err
				}
			case storeio.RecoveryRecordKindFieldDelta:
				newDoc, present, same, fdErr := c.replayFieldDeltaValueLocked(entry.Key, entry.Value)
				if fdErr != nil {
					return fdErr
				}
				if !present || same {
					continue
				}
				if err := batch.appendRecovery(entry.Key, newDoc, false); err != nil {
					return err
				}
			default:
				return fmt.Errorf("%w: unknown atomic batch kind %d", storeio.ErrRecoveryJournalRecord, entry.Kind)
			}
		}
		return nil
	})
	if errors.Is(batchErr, ErrBatchTooLarge) {
		return c.replayAtomicBatchSequentialLocked(rec, applied)
	}
	if batchErr != nil {
		return batchErr
	}
	if countAtomic {
		*applied++
	}
	if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
		for i := range rec.Entries {
			if hookErr := hook(c, rec, i); hookErr != nil {
				return hookErr
			}
		}
	}
	return nil
}

func (c *Table) replayRecoveryRecordLocked(
	rec storeio.RecoveryRecord,
	rootGeneration uint64,
	keep bool,
	conditionalOutcomes map[uint64]bool,
	replayCoveredAtomicSuffix *bool,
	applied *int,
) error {
	if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
		*applied++
		committed, ok := conditionalOutcomes[rec.Sequence]
		if !ok {
			return fmt.Errorf("%w: conditional sequence %d was not preflighted", storeio.ErrRecoveryJournalRecord, rec.Sequence)
		}
		if !committed {
			return nil
		}
		if rec.Generation <= rootGeneration {
			if keep {
				return nil
			}
			// The root may cover only a sequential replay prefix; reapply the
			// complete committed batch and every later covered record in order.
			*replayCoveredAtomicSuffix = true
		}
		prevWatermark := c.replayTxnWatermark
		c.replayTxnWatermark = storeio.TxnWatermark{
			MarkerID: rec.Conditional.MarkerID,
			Epoch:    rec.Conditional.MarkerEpoch,
			TxnID:    rec.Conditional.TxnID,
		}
		batchErr := c.replayAtomicBatchLocked(rec, false, applied)
		c.replayTxnWatermark = prevWatermark
		return batchErr
	}
	if rec.Generation <= rootGeneration && !*replayCoveredAtomicSuffix {
		if rec.Kind == storeio.RecoveryRecordKindBatch {
			if keep {
				return nil
			}
			*replayCoveredAtomicSuffix = true
		} else if rec.Kind != storeio.RecoveryRecordKindDeltaBatch {
			return nil
		}
	}
	if rec.Kind == storeio.RecoveryRecordKindBatch {
		return c.replayAtomicBatchLocked(rec, true, applied)
	}
	if rec.Kind == storeio.RecoveryRecordKindDeltaBatch {
		start := 0
		if !*replayCoveredAtomicSuffix {
			var startErr error
			if start, startErr = recoveryJournalDeltaReplayStart(rec, rootGeneration); startErr != nil {
				return startErr
			}
		}
		for i := start; i < len(rec.Entries); i++ {
			entry := rec.Entries[i]
			if err := c.replayRecoveryEntryLocked(entry.Kind, entry.Key, entry.Value, applied); err != nil {
				return err
			}
			if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
				if hookErr := hook(c, rec, i); hookErr != nil {
					return hookErr
				}
			}
		}
		return nil
	}
	return c.replayRecoveryEntryLocked(rec.Kind, rec.Key, rec.Value, applied)
}

func (c *Table) finishRecoveryJournalReplayLocked(
	logicalGeneration uint64,
	recycleOutcomes map[recoveryConditionalOutcomeIdentity]bool,
) error {
	// Fold the replayed acknowledgements into a durable root before emptying
	// the journal so a crash during replay or fold replays idempotently.
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.replayingPartialFold {
		c.replayingPartialFold = false
		if view, ok := c.writerLogicalView(); ok && c.overlay().hasPending() &&
			view.generation < logicalGeneration && c.packedLogicalCutEnabled() {
			if err := c.advanceLogicalCutLocked(view, logicalGeneration); err != nil {
				return err
			}
		}
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.journalReplaying = false
	physicalGeneration := c.committer.DurableGeneration()
	recycleResolver := func(header storeio.RecoveryConditionalHeader, generation uint64) (bool, error) {
		committed, ok := recycleOutcomes[recoveryConditionalOutcomeIdentity{
			markerID: header.MarkerID, epoch: header.MarkerEpoch,
			txnID: header.TxnID, generation: generation,
		}]
		if !ok {
			return false, fmt.Errorf("%w: conditional transaction %d generation %d was not preflighted", storeio.ErrRecoveryJournalRecord, header.TxnID, generation)
		}
		return committed, nil
	}
	if err := c.recycleRecoveryJournalResolvedLocked(physicalGeneration, recycleResolver); err != nil {
		return err
	}
	return c.punchNewPhysicalGenerationLocked(physicalGeneration)
}

func (c *Table) replayRecoveryJournalResolvedKeepLocked(
	rootGeneration uint64,
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
	keep bool,
) error {
	c.journalReplaying = true
	defer func() { c.journalReplaying = false }()
	if c.journal.Cursor() == 0 {
		if c.journal.BaseGeneration() < rootGeneration {
			if err := c.journal.Recycle(rootGeneration, c.journalPowerSafe); err != nil {
				return err
			}
		}
		c.journalReplaying = false
		return c.shrinkRecoveryJournalIfGrownLocked()
	}
	c.journal.BindReplayFold()
	replayAfter := c.journal.BaseGeneration()
	if state := c.state.Load(); state != nil && replayAfter < rootGeneration &&
		state.root.Options&storeio.StateOptionPartialFold != 0 {
		keep = false
		c.replayingPartialFold = true
		defer func() { c.replayingPartialFold = false }()
		if err := c.rebuildPrimaryExactLocked(); err != nil {
			return err
		}
	}
	pf := recoveryJournalPreflightState{
		rootGeneration: rootGeneration,
		keep:           keep,
	}
	defer pf.differences.release()
	logicalGeneration, err := c.scanRecoveryJournalPreflight(replayAfter, resolve, markerEpoch, &pf)
	if err != nil {
		return err
	}
	// Only a fully verified prefix may be skipped.
	keep = pf.keep && pf.differences.count == 0
	pf.differences.release()
	applied := 0
	replayCoveredAtomicSuffix := c.replayingPartialFold
	if err := c.journal.Replay(replayAfter, func(rec storeio.RecoveryRecord) error {
		return c.replayRecoveryRecordLocked(rec, rootGeneration, keep, pf.conditionalOutcomes, &replayCoveredAtomicSuffix, &applied)
	}); err != nil {
		return err
	}
	durable := c.committer.DurableGeneration()
	if keep && c.syncJournalLane() && durable >= rootGeneration && durable <= logicalGeneration &&
		(pf.firstMulti == 0 || durable < pf.firstMulti || durable == rootGeneration) &&
		c.Generation() == logicalGeneration && logicalGeneration == c.journal.LiveEndGeneration() {
		if err := c.journal.Sync(c.journalPowerSafe); err != nil {
			return err
		}
		c.journal.KeepReplayWindow()
		return nil
	}
	return c.finishRecoveryJournalReplayLocked(logicalGeneration, pf.recycleOutcomes)
}

func (c *Table) replayFieldDeltaValueLocked(key, value []byte) (newDoc []byte, present, unchanged bool, err error) {
	if c.replayingPartialFold {
		defer func() {
			if errors.Is(err, errReplayedFieldGone) {
				newDoc, present, unchanged, err = nil, false, true, nil
			}
		}()
	}
	op, operand, fieldKey, ok := storeio.DecodeRecoveryFieldDeltaValue(value)
	if !ok {
		return nil, false, false, fmt.Errorf("%w: corrupt field-delta payload", storeio.ErrRecoveryJournalRecord)
	}
	raw, found, readErr := c.AppendRawAdmitted(c.primaryLeafScratch[:0], key, defaultRecoveryLeafAdmission)
	if readErr != nil {
		return nil, false, false, readErr
	}
	if !found {
		return nil, false, true, nil
	}
	c.primaryLeafScratch = raw[:cap(raw)]
	var fdOp FieldDeltaOp
	switch op {
	case storeio.RecoveryFieldDeltaOpAddInt64:
		fdOp = FieldDeltaAddInt64
	case storeio.RecoveryFieldDeltaOpSetInt64:
		fdOp = FieldDeltaSetInt64
	default:
		return nil, false, false, fmt.Errorf("%w: unknown field-delta op %d", storeio.ErrRecoveryJournalRecord, op)
	}
	if IsTypedTuple(raw) {
		schema := c.TypedTupleSchema()
		if schema == nil {
			return nil, false, false, fmt.Errorf("%w: VRT1 field-delta missing schema", storeio.ErrRecoveryJournalRecord)
		}
		colIdx := schema.ColumnIndexBytes(fieldNameFromKeyToken(fieldKey))
		if colIdx < 0 {
			return nil, false, false, fmt.Errorf("%w: VRT1 field-delta unknown column", storeio.ErrRecoveryJournalRecord)
		}
		oldVal, isNull, rok := ReadTypedTupleInt64(raw, schema, colIdx)
		if !rok || isNull {
			return nil, false, false, fmt.Errorf("%w: %w", storeio.ErrRecoveryJournalRecord, errReplayedFieldGone)
		}
		newVal, ok := applyFieldDeltaInt64(oldVal, fdOp, operand)
		if !ok {
			return nil, false, false, fmt.Errorf("%w: VRT1 field-delta overflow", storeio.ErrRecoveryJournalRecord)
		}
		if newVal == oldVal {
			return nil, true, true, nil
		}
		if cap(c.primaryUnifiedCanonical) < len(raw) {
			c.primaryUnifiedCanonical = make([]byte, len(raw))
		}
		patched := c.primaryUnifiedCanonical[:len(raw)]
		copy(patched, raw)
		didPatch, patchErr := PatchTypedTupleInt64InPlace(patched, schema, colIdx, newVal)
		if patchErr != nil || !didPatch {
			return nil, false, false, fmt.Errorf("%w: VRT1 field-delta patch failed", storeio.ErrRecoveryJournalRecord)
		}
		c.primaryUnifiedCanonical = patched
		return patched, true, false, nil
	}
	if cap(c.primaryUnifiedCanonical) < len(raw)+24 {
		c.primaryUnifiedCanonical = make([]byte, 0, len(raw)+24)
	}
	splicedDoc, _, same, spliced := spliceCanonicalJSONIntField(
		c.primaryUnifiedCanonical[:0], raw, fieldKey, fdOp, operand,
	)
	c.primaryUnifiedCanonical = splicedDoc
	if !spliced {
		return nil, false, false, fmt.Errorf("%w: %w", storeio.ErrRecoveryJournalRecord, errReplayedFieldGone)
	}
	if same {
		return nil, true, true, nil
	}
	return splicedDoc, true, false, nil
}

func (c *Table) replayRecoveryEntryLocked(kind uint16, key, value []byte, applied *int) error {
	switch kind {
	case storeio.RecoveryRecordKindPut:
		_, putErr := c.Put(key, value)
		if putErr == nil {
			*applied++
		}
		return putErr
	case storeio.RecoveryRecordKindDelete:
		_, delErr := c.Delete(key)
		if delErr == nil {
			*applied++
		}
		return delErr
	case storeio.RecoveryRecordKindFieldDelta:
		newDoc, present, same, fdErr := c.replayFieldDeltaValueLocked(key, value)
		if fdErr != nil {
			return fdErr
		}
		if !present || same {
			*applied++
			return nil
		}
		owned := append([]byte(nil), newDoc...)
		_, putErr := c.Put(key, owned)
		if putErr == nil {
			*applied++
		}
		return putErr
	default:
		return fmt.Errorf("%w: unknown replay kind %d", storeio.ErrRecoveryJournalRecord, kind)
	}
}

func (c *Table) replayAtomicBatchSequentialLocked(rec storeio.RecoveryRecord, applied *int) error {
	for i := range rec.Entries {
		kind := rec.Entries[i].Kind
		if kind != storeio.RecoveryRecordKindPut &&
			kind != storeio.RecoveryRecordKindDelete &&
			kind != storeio.RecoveryRecordKindFieldDelta {
			return fmt.Errorf("%w: unknown replay kind %d", storeio.ErrRecoveryJournalRecord, kind)
		}
	}
	if !c.uniqueReplayed() {
		if err := c.validatePrimaryUniqueRecoveryBatch(rec.Entries); err != nil {
			return err
		}
	}
	bypassUnique := len(c.options.uniqueIndexIDs) != 0
	if bypassUnique {
		if !c.journalReplaying || c.primaryUniqueReplayValidated {
			return storeio.ErrInvalidWrite
		}
		c.primaryUniqueReplayValidated = true
		defer func() { c.primaryUniqueReplayValidated = false }()
	}
	for i := range rec.Entries {
		entry := rec.Entries[i]
		entryErr := error(nil)
		stableBatch := false
		currentFound := false
		if bypassUnique && entry.Kind != storeio.RecoveryRecordKindFieldDelta {
			state := c.state.Load()
			currentFound, entryErr = c.containsPrimaryGraph(state, entry.Key)
			stableBatch = entryErr == nil && currentFound
		}
		if entryErr == nil && bypassUnique && !currentFound && entry.Kind == storeio.RecoveryRecordKindDelete {
			*applied++
		} else if entryErr == nil && stableBatch {
			entryErr = c.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
				return batch.appendRecovery(entry.Key, entry.Value, entry.Kind == storeio.RecoveryRecordKindDelete)
			})
			if entryErr == nil {
				*applied++
			}
		} else if entryErr == nil {
			entryErr = c.replayRecoveryEntryLocked(entry.Kind, entry.Key, entry.Value, applied)
		}
		if entryErr != nil {
			return fmt.Errorf("vibedb: replay atomic batch entry %d kind %d: %w", i, entry.Kind, entryErr)
		}
		if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
			if err := hook(c, rec, i); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Table) atomicRecoveryBatchFitsUpdate(
	rec storeio.RecoveryRecord,
) bool {
	if len(rec.Entries) > c.options.MaxBatchDocuments {
		return false
	}
	remaining := c.options.MaxBatchBytes
	for i := range rec.Entries {
		entry := rec.Entries[i]
		bytes := len(entry.Key) + len(entry.Value)
		if bytes > remaining {
			return false
		}
		remaining -= bytes
	}
	return true
}

// recycleRecoveryJournalLocked advances the journal head past a checkpointed
// generation inside the checkpoint's root publication. It is a no-op when no
// journal is configured. The caller holds the writer and has already made the
// checkpointed generation durable.
