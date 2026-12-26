package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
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
	return c.preflightRecoveryJournalResolvedPolicy(resolve, markerEpoch, false)
}

// preflightRecoveryJournalCertifiedPrefix is the checkpoint-group variant.
// Unlike ordinary transaction recovery, an aborted prepare still consumes its
// physical prepare generation; all aborts must form one terminal suffix.
func (c *Table) preflightRecoveryJournalCertifiedPrefix(
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
) error {
	return c.preflightRecoveryJournalResolvedPolicy(resolve, markerEpoch, true)
}

func (c *Table) preflightRecoveryJournalResolvedPolicy(
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
	certifiedPrefix bool,
) error {
	if c == nil || !c.journalEnabled() || c.journal.Cursor() == 0 {
		return nil
	}
	logicalGeneration := c.journal.BaseGeneration()
	abortedSuffix := false
	return c.journal.Replay(logicalGeneration, func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindDeltaBatch {
			if certifiedPrefix {
				return fmt.Errorf(
					"%w: certified-prefix journal contains a delta record",
					storeio.ErrRecoveryJournalRecord,
				)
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
			if certifiedPrefix {
				return fmt.Errorf(
					"%w: certified-prefix journal contains record kind %d",
					storeio.ErrRecoveryJournalRecord, rec.Kind,
				)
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
		if certifiedPrefix {
			if committed && abortedSuffix {
				return fmt.Errorf(
					"%w: certified-prefix commit follows an aborted prepare",
					storeio.ErrRecoveryJournalRecord,
				)
			}
			if !committed {
				abortedSuffix = true
			}
			logicalGeneration = rec.Generation
		} else if committed {
			logicalGeneration = rec.Generation
		}
		return nil
	})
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
	return c.replayRecoveryJournalResolvedPolicyLocked(
		rootGeneration, resolve, markerEpoch, false, false,
	)
}

func (c *Table) replayRecoveryJournalCertifiedPrefixLocked(
	rootGeneration uint64,
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
) error {
	return c.replayRecoveryJournalResolvedPolicyLocked(
		rootGeneration, resolve, markerEpoch, true, false,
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

func (c *Table) replayRecoveryJournalResolvedPolicyLocked(
	rootGeneration uint64,
	resolve recoveryJournalDecisionResolver,
	markerEpoch uint64,
	certifiedPrefix, keep bool,
) error {
	c.journalReplaying = true
	defer func() { c.journalReplaying = false }()
	// OpenRecoveryJournal has just validated the complete live region and
	// derived this cursor before the table becomes reachable. Avoid a
	// second capacity-sized read when that authoritative scan found no record.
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
	// A checkpoint that a crash interrupted between two of its commits left
	// leaves without some of the journal's rows. Applying every record in order
	// gives each row its last value whichever of them the leaf has.
	if state := c.state.Load(); state != nil && replayAfter < rootGeneration &&
		state.root.Options&storeio.StateOptionPartialFold != 0 {
		keep = false
		c.replayingPartialFold = true
		defer func() { c.replayingPartialFold = false }()
		if err := c.rebuildPrimaryExactLocked(); err != nil {
			return err
		}
	}
	conditionalOutcomes := make(map[uint64]bool)
	recycleOutcomes := make(map[recoveryConditionalOutcomeIdentity]bool)
	var firstMulti uint64
	var differences recoveryDifferences
	defer differences.release()
	// Only committed effects participate in the comparison. From the
	// first prepare or multi-entry write onward a pressure checkpoint
	// can cover a partial transaction. Include subsequent point writes
	// so an overwrite can resolve an earlier difference.
	verifyPrefix := func(rec storeio.RecoveryRecord) {
		if !keep {
			return
		}
		if firstMulti == 0 && (rec.Kind == storeio.RecoveryRecordKindConditionalBatch || len(rec.Entries) > 1) {
			firstMulti = rec.Generation
		}
		if firstMulti == 0 || rec.Generation > rootGeneration {
			return
		}
		if rec.Kind == storeio.RecoveryRecordKindPut ||
			rec.Kind == storeio.RecoveryRecordKindDelete ||
			rec.Kind == storeio.RecoveryRecordKindFieldDelta {
			keep = c.verifyCoveredEntry(&differences, rec.Kind, rec.Key, rec.Value)
			return
		}
		for _, entry := range rec.Entries {
			if !c.verifyCoveredEntry(&differences, entry.Kind, entry.Key, entry.Value) {
				keep = false
				return
			}
		}
	}
	logicalGeneration := replayAfter
	abortedSuffix := false
	// Resolve the whole atomic window and simulate its decision-aware generation
	// chain before the first mutation. An aborted conditional does not consume
	// its prepared generation, so a following record may reuse it; a committed
	// conditional does consume it. This preflight prevents discovering an
	// impossible same-generation commit only after private replay has mutated or
	// pressure-checkpointed the table.
	if err := c.journal.Replay(replayAfter, func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindDeltaBatch {
			keep = false
			if certifiedPrefix {
				return fmt.Errorf(
					"%w: certified-prefix journal contains a delta record",
					storeio.ErrRecoveryJournalRecord,
				)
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
			if certifiedPrefix {
				return fmt.Errorf(
					"%w: certified-prefix journal contains record kind %d",
					storeio.ErrRecoveryJournalRecord, rec.Kind,
				)
			}
			verifyPrefix(rec)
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
		committed, resolveErr := resolve(
			rec.Conditional.MarkerID,
			rec.Conditional.MarkerEpoch,
			rec.Conditional.TxnID,
			rec.Generation,
		)
		if resolveErr != nil {
			return resolveErr
		}
		// Never carry an undecided prepare into a new writer session:
		// the marker can reuse its transaction ID.
		if !committed || certifiedPrefix {
			keep = false
		} else {
			verifyPrefix(rec)
		}
		conditionalOutcomes[rec.Sequence] = committed
		recycleOutcomes[recoveryConditionalOutcomeIdentity{
			markerID:   rec.Conditional.MarkerID,
			epoch:      rec.Conditional.MarkerEpoch,
			txnID:      rec.Conditional.TxnID,
			generation: rec.Generation,
		}] = committed
		if certifiedPrefix {
			if committed && abortedSuffix {
				return fmt.Errorf(
					"%w: certified-prefix commit follows an aborted prepare",
					storeio.ErrRecoveryJournalRecord,
				)
			}
			if !committed {
				abortedSuffix = true
			}
			logicalGeneration = rec.Generation
		} else if committed {
			logicalGeneration = rec.Generation
		}
		return nil
	}); err != nil {
		return err
	}
	applied := 0
	// Only a fully verified prefix may be skipped. An unmatched key
	// can indicate a checkpoint in the middle of sequential replay.
	keep = keep && differences.count == 0
	differences.release()
	// Inspect the complete live suffix from the journal's own base. Atomic
	// records use idempotent logical set/delete replay, while kind-5 delta batches
	// authenticate their consecutive-generation semantics and skip exactly the
	// prefix already covered by the selected root. Every kind-4 record is resolved:
	// a root at its generation may be a checkpoint of only a sequential replay
	// prefix under narrower reopen limits, so "covered" alone cannot prove the
	// complete conditional batch was applied.
	replayCoveredAtomicSuffix := c.replayingPartialFold
	applyFieldDelta := func(key, value []byte) (newDoc []byte, present, unchanged bool, err error) {
		if c.replayingPartialFold {
			// The leaf can have a later version of the row, without the field.
			// The record of that version follows.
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
	apply := func(kind uint16, key, value []byte) error {
		switch kind {
		case storeio.RecoveryRecordKindPut:
			_, putErr := c.Put(key, value)
			if putErr == nil {
				applied++
			}
			return putErr
		case storeio.RecoveryRecordKindDelete:
			_, delErr := c.Delete(key)
			if delErr == nil {
				applied++
			}
			return delErr
		case storeio.RecoveryRecordKindFieldDelta:
			newDoc, present, same, fdErr := applyFieldDelta(key, value)
			if fdErr != nil {
				return fdErr
			}
			if !present || same {
				applied++
				return nil
			}
			owned := append([]byte(nil), newDoc...)
			_, putErr := c.Put(key, owned)
			if putErr == nil {
				applied++
			}
			return putErr
		default:
			return fmt.Errorf("%w: unknown replay kind %d",
				storeio.ErrRecoveryJournalRecord, kind)
		}
	}
	applyAtomicBatchSequential := func(rec storeio.RecoveryRecord) error {
		for i := range rec.Entries {
			kind := rec.Entries[i].Kind
			if kind != storeio.RecoveryRecordKindPut &&
				kind != storeio.RecoveryRecordKindDelete &&
				kind != storeio.RecoveryRecordKindFieldDelta {
				return fmt.Errorf(
					"%w: unknown replay kind %d",
					storeio.ErrRecoveryJournalRecord, kind,
				)
			}
		}
		// Point-at-a-time fallback must preserve the historical compact leaf
		// replacement path: the smaller reopening process may be unable to expand
		// or structurally split a saturated compact leaf. Validate the complete
		// unique final image first, then suppress only per-point admission while
		// Open remains private. Exact-index deltas are still maintained normally.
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
			if entryErr == nil && bypassUnique && !currentFound &&
				entry.Kind == storeio.RecoveryRecordKindDelete {
				// A crash can checkpoint an earlier replay of this final Delete
				// while the complete atomic journal record remains live. Its next
				// certified replay consumes the now-absent Delete directly; routing
				// it through public Delete would needlessly expand a saturated
				// compact leaf merely to rediscover the same no-op.
				applied++
			} else if entryErr == nil && stableBatch {
				// The recovery-certified existing-row batch path preserves every
				// compact posting slot and emits targeted exact deltas. That avoids
				// raw point expansion for deletes/overflow replacements and avoids
				// a full-bucket exact rebase under a smaller reopening geometry.
				// New inserts retain the historical point path below.
				entryErr = c.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
					return batch.appendRecovery(
						entry.Key, entry.Value,
						entry.Kind == storeio.RecoveryRecordKindDelete,
					)
				})
				if entryErr == nil {
					applied++
				}
			} else if entryErr == nil {
				entryErr = apply(entry.Kind, entry.Key, entry.Value)
			}
			if entryErr != nil {
				return fmt.Errorf(
					"vibedb: replay atomic batch entry %d kind %d: %w",
					i, entry.Kind, entryErr,
				)
			}
			if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
				if err := hook(c, rec, i); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// applyAtomicBatch replays one one-generation batch through Update.
	// countAtomic adds the ambiguous no-op consume count used by kind-3 atomic
	// batches; kind-4 callers pass false because they already counted the
	// record as consumed-on-decode before resolving.
	applyAtomicBatch := func(rec storeio.RecoveryRecord, countAtomic bool) error {
		// MaxBatchDocuments/MaxBatchBytes are reopen-time admission policy,
		// not persisted journal semantics. When the current process sized its
		// batch arenas below this acknowledged record, replay the entries
		// sequentially while Open is still private. The journal remains intact
		// across any pressure checkpoint; a second recovery re-enters at the
		// first covered batch and restores its complete ordered suffix.
		if !c.atomicRecoveryBatchFitsUpdate(rec) {
			return applyAtomicBatchSequential(rec)
		}
		// An atomic/conditional batch is one transactional WriteBatch, not a
		// sequence of independently visible point mutations. Replaying through
		// Update keeps its primary rows and exact-index postings atomic in
		// memory and prevents a pressure checkpoint from persisting a prefix
		// that a second recovery could mistake for the whole one-generation
		// record.
		batchErr := c.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
			for i := range rec.Entries {
				entry := rec.Entries[i]
				switch entry.Kind {
				case storeio.RecoveryRecordKindPut:
					if err := batch.appendRecovery(
						entry.Key, entry.Value, false,
					); err != nil {
						return err
					}
				case storeio.RecoveryRecordKindDelete:
					if err := batch.appendRecovery(
						entry.Key, nil, true,
					); err != nil {
						return err
					}
				case storeio.RecoveryRecordKindFieldDelta:
					newDoc, present, same, fdErr := applyFieldDelta(entry.Key, entry.Value)
					if fdErr != nil {
						return fdErr
					}
					if !present || same {
						continue
					}
					if err := batch.appendRecovery(
						entry.Key, newDoc, false,
					); err != nil {
						return err
					}
				default:
					return fmt.Errorf(
						"%w: unknown atomic batch kind %d",
						storeio.ErrRecoveryJournalRecord, entry.Kind,
					)
				}
			}
			return nil
		})
		if errors.Is(batchErr, ErrBatchTooLarge) {
			return applyAtomicBatchSequential(rec)
		}
		if batchErr != nil {
			return batchErr
		}
		if countAtomic {
			// Count a successfully consumed atomic batch even when every entry
			// is already a no-op (notably a pure-delete batch checkpointed by an
			// earlier interrupted replay). The final checkpoint/recycle must still
			// consume that ambiguous record instead of replaying it on every Open.
			applied++
		}
		// Preserve the recovery fault seam, but only after the whole batch is
		// published. A hook may checkpoint or interrupt recovery here; it can
		// no longer observe or persist a torn prefix.
		if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
			for i := range rec.Entries {
				if hookErr := hook(c, rec, i); hookErr != nil {
					return hookErr
				}
			}
		}
		return nil
	}
	err := c.journal.Replay(replayAfter, func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
			// Even a presumed abort counts as consumed for recycling.
			applied++
			committed, ok := conditionalOutcomes[rec.Sequence]
			if !ok {
				return fmt.Errorf(
					"%w: conditional sequence %d was not preflighted",
					storeio.ErrRecoveryJournalRecord, rec.Sequence,
				)
			}
			if !committed {
				// Same-epoch undecided or decided-elsewhere: presumed abort.
				return nil
			}
			if rec.Generation <= rootGeneration {
				if keep {
					return nil
				}
				// The root may cover only a sequential replay prefix. Reapply the
				// complete committed batch and every later covered record in order.
				replayCoveredAtomicSuffix = true
			}
			// Committed: apply like an atomic one-generation batch.
			// Consumed-on-decode already counted this record.
			return applyAtomicBatch(rec, false)
		}
		if rec.Generation <= rootGeneration && !replayCoveredAtomicSuffix {
			if rec.Kind == storeio.RecoveryRecordKindBatch {
				if keep {
					return nil
				}
				// The recovered root may be a checkpoint of only a prefix of this
				// one-generation batch. Reapply it atomically, then preserve journal
				// order for every later covered record.
				replayCoveredAtomicSuffix = true
			} else if rec.Kind != storeio.RecoveryRecordKindDeltaBatch {
				return nil
			}
		}
		if rec.Kind == storeio.RecoveryRecordKindBatch {
			return applyAtomicBatch(rec, true)
		}
		if rec.Kind == storeio.RecoveryRecordKindDeltaBatch {
			start := 0
			if !replayCoveredAtomicSuffix {
				var startErr error
				start, startErr = recoveryJournalDeltaReplayStart(
					rec, rootGeneration,
				)
				if startErr != nil {
					return startErr
				}
			}
			// A delta batch is a consecutive sequence of point generations. A
			// pressure checkpoint may cover a prefix; start skips exactly that
			// durable prefix before applying the remainder.
			for i := start; i < len(rec.Entries); i++ {
				entry := rec.Entries[i]
				// The mutation path borrows the key; replay hands the record's
				// []byte straight back with no string round-trip.
				entryErr := apply(entry.Kind, entry.Key, entry.Value)
				if entryErr != nil {
					return entryErr
				}
				if hook := recoveryJournalReplayBatchEntryHook; hook != nil {
					if hookErr := hook(c, rec, i); hookErr != nil {
						return hookErr
					}
				}
			}
			return nil
		}
		return apply(rec.Kind, rec.Key, rec.Value)
	})
	if err != nil {
		return err
	}
	// A pressure checkpoint during replay can advance the root beyond
	// the verified prefix. Fold before exposing any such ambiguous batch.
	durable := c.committer.DurableGeneration()
	if keep && c.syncJournalLane() && durable >= rootGeneration && durable <= logicalGeneration &&
		(firstMulti == 0 || durable < firstMulti || durable == rootGeneration) &&
		c.Generation() == logicalGeneration && logicalGeneration == c.journal.LiveEndGeneration() {
		// Open may have accepted a complete record left in the OS cache
		// before its writer synced. Fence the window before exposing it.
		if err := c.journal.Sync(c.journalPowerSafe); err != nil {
			return err
		}
		c.journal.KeepReplayWindow()
		return nil
	}
	// Cursor was non-zero on entry, so Replay validated at least one record.
	// Fold and recycle even when every delta entry was already covered or every
	// atomic mutation was an idempotent no-op. An empty live window is what lets
	// a later writer select the other authenticated record family without
	// weakening the per-window family fence.
	// Fold the replayed acknowledgements into a durable root, then — and only
	// then — empty the journal, so a crash at any point during replay or the
	// fold finds every record still on disk and replays idempotently. Recycling
	// is suppressed while journalReplaying is set, so a mid-replay checkpoint
	// forced by staging pressure cannot consume records the replay cursor has
	// not reached.
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.replayingPartialFold {
		c.replayingPartialFold = false
		// The journal's last generation can be past that of the replayed rows,
		// and the root has to reach it to recycle the journal.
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
	recycleResolver := func(
		header storeio.RecoveryConditionalHeader, generation uint64,
	) (bool, error) {
		committed, ok := recycleOutcomes[recoveryConditionalOutcomeIdentity{
			markerID: header.MarkerID, epoch: header.MarkerEpoch,
			txnID: header.TxnID, generation: generation,
		}]
		if !ok {
			return false, fmt.Errorf(
				"%w: conditional transaction %d generation %d was not preflighted",
				storeio.ErrRecoveryJournalRecord, header.TxnID, generation,
			)
		}
		return committed, nil
	}
	var recycleErr error
	if certifiedPrefix {
		recycleErr = c.recycleRecoveryJournalCertifiedPrefixLocked(
			physicalGeneration, recycleResolver,
		)
	} else {
		recycleErr = c.recycleRecoveryJournalResolvedLocked(
			physicalGeneration, recycleResolver,
		)
	}
	if recycleErr != nil {
		return recycleErr
	}
	// Normal physical completion owns this hook. Recovery recycles directly
	// after its final fold, so it performs the same one bounded pass explicitly.
	return c.punchNewPhysicalGenerationLocked(physicalGeneration)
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
