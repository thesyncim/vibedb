package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// planSingleTargetApply is the one-consensus-round transaction kernel.
// The command identity, user mutations, deterministic result, and compact
// retry witness become durable in one state-machine transaction. Unlike the
// distributed lane it never installs intents or retained mutation payloads.
func (m *Machine) planSingleTargetApply(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	existing TransactionControl,
	found bool,
	scratch *commandPlanScratch,
) (transactionCommandPlan, error) {
	controlBytes, err := TransactionControlResidentBytes(len(control.Target.IntentScopes))
	if err != nil {
		return transactionCommandPlan{}, fmt.Errorf("%w: size direct control", err)
	}
	var payloads []TransactionRelationPayloadView
	if scratch == nil {
		payloads = make([]TransactionRelationPayloadView, 0, replication.MaxRelationsPerBundle)
	} else {
		if scratch.transactionPayloadsUsed > 0 {
			clear(scratch.transactionPayloads[:scratch.transactionPayloadsUsed])
			scratch.transactionPayloadsUsed = 0
		}
		payloads = scratch.transactionPayloads[:0]
	}
	blocked := false
	relations := command.RelationBatches()
	relationOrdinal := 0
	for relations.Next() {
		if relationOrdinal >= replication.MaxRelationsPerBundle {
			return transactionCommandPlan{}, ErrAdmissionBound
		}
		batch := relations.Batch()
		var (
			blockedNow bool
			blockErr   error
		)
		if batch.IsCompact() {
			blockedNow, blockErr = m.transactionBatchBlockedCompact(snapshot, batch)
		} else {
			blockedNow, blockErr = transactionBatchBlocked(snapshot, batch)
		}
		if blockErr != nil {
			return transactionCommandPlan{}, fmt.Errorf("%w: check direct intent", blockErr)
		} else if blockedNow {
			blocked = true
		}
		var payload TransactionRelationPayloadView
		if batch.IsCompact() {
			payload = TransactionRelationPayloadView{ID: control.ID, Relation: batch.Relation, Batch: batch}
		} else {
			var destination []byte
			if scratch != nil {
				destination = scratch.transactionRelationRecord[relationOrdinal][:0]
			}
			row, appendErr := AppendTransactionRelationPayload(destination, control.ID, batch)
			if appendErr != nil {
				return transactionCommandPlan{}, fmt.Errorf("%w: encode direct relation", appendErr)
			}
			if scratch != nil {
				scratch.transactionRelationRecord[relationOrdinal] = row
				if relationOrdinal+1 > scratch.transactionRelationUsed {
					scratch.transactionRelationUsed = relationOrdinal + 1
				}
			}
			var openErr error
			payload, openErr = OpenTransactionRelationPayload(row)
			if openErr != nil {
				return transactionCommandPlan{}, fmt.Errorf("%w: reopen direct relation", openErr)
			}
		}
		payloads = append(payloads, payload)
		if scratch != nil && len(payloads) > scratch.transactionPayloadsUsed {
			scratch.transactionPayloadsUsed = len(payloads)
		}
		relationOrdinal++
	}
	// A direct apply that arrives while the route gate is draining keeps
	// ResultIndexConflict, the no vote a prepare casts: it would publish rows
	// the drain has stopped admitting.
	resultCode := uint32(ResultIndexConflict)
	var affectedRows int64
	rangeCode := uint32(ResultApplied)
	if !blocked && !m.routeGate.Draining() && len(control.Payload) != 0 {
		// Range checks (read-span validation) decide before any mutation.
		if rangeCode, err = m.planTransactionRangeChecks(
			command, control.Payload, snapshot, relationSnapshots,
		); err != nil {
			return transactionCommandPlan{}, fmt.Errorf("%w: range check", err)
		}
	}
	if blocked {
		resultCode = ResultIntentBusy
	} else if m.routeGate.Draining() {
		plan.drainVote = true
	} else if rangeCode != ResultApplied {
		resultCode = rangeCode
	} else {
		changes, spans, digest, rows, code, planErr := m.planStoredTransactionMutations(
			command, payloads, plan.command.dataChainDigest, relationSnapshots, scratch,
		)
		if planErr != nil {
			return transactionCommandPlan{}, planErr
		}
		if code != ResultApplied && !transactionRejectedVote(code) && code != ResultWrongShard {
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: direct participant result %d", ErrTransactionStateCorrupt, code,
			)
		}
		resultCode = code
		if code == ResultApplied {
			plan.command.changes = changes
			plan.command.relations = spans
			plan.command.dataChainDigest = digest
			affectedRows = rows
		} else {
			plan.command.refusalDetail, plan.command.hasRefusalDetail = m.refusalDetailFrom(scratch)
		}
	}
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role,
		State: uint8(distributedtxn.TargetReleased), Revision: control.ExpectedRevision,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:   max(existing.BeginWall, control.BeginWall),
		PayloadKind: control.PayloadKind, PayloadDigest: control.Target.MutationDigest,
		// Range checks count as payload, so a check-only command has a
		// nonzero payload like any other target.
		PayloadBytes:                transactionCanonicalRelationBytes(command) + uint64(len(control.Payload)),
		PayloadCount:                uint64(command.MutationCount()) + uint64(rangeCheckCount(control.Payload)),
		PayloadRelationCount:        transactionPayloadRelationCount(command, control.Payload),
		CoordinatorGroup:            replication.ID128(control.Target.CoordinatorGroup),
		CoordinatorShardIncarnation: replication.ID128(control.Target.CoordinatorShardIncarnation),
		CoordinatorAllocation:       control.Target.CoordinatorAllocation,
		MutationDigest:              control.Target.MutationDigest,
		BucketBits:                  control.Target.BucketBits, IntentScopes: control.Target.IntentScopes,
		AffectedRows: affectedRows, AffectedRowsValid: resultCode == ResultApplied,
		PrepareResultCode: resultCode, PrepareCommandDigest: commandDigest,
		ResidentControlBytes: controlBytes,
		LastOperation:        control.Operation, LastExpectedRevision: control.ExpectedRevision,
		LastCommandDigest: commandDigest, LastResultCode: resultCode, LastAppliedIndex: applied,
	}
	var controlDestination []byte
	if scratch != nil {
		controlDestination = scratch.transactionControlRecord[:0]
	}
	encoded, err := AppendTransactionControl(controlDestination, durableControl)
	if err != nil {
		return transactionCommandPlan{}, fmt.Errorf("%w: encode direct result", err)
	}
	if scratch != nil {
		scratch.transactionControlRecord = encoded
		scratch.transactionControlKey = controlKey
		plan.rows = append(plan.rows, transactionRowMutation{
			key:   scratch.transactionControlKey[:],
			value: encoded,
		})
		scratch.transactionRows = plan.rows
	} else {
		plan.rows = append(plan.rows, newTransactionPut(controlKey[:], encoded))
	}
	plan.delta = transactionStateDelta{residentByte: int64(controlBytes)}
	if found {
		plan.delta.residentByte -= int64(existing.ResidentControlBytes)
	} else {
		plan.delta.controls = 1
	}
	plan.command.resultCode = resultCode
	return plan, nil
}

func (m *Machine) planTargetStagePrepared(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
) (transactionCommandPlan, error) {
	controlBytes, _ := TransactionControlResidentBytes(len(control.Target.IntentScopes))
	residentMutation, residentIntent := uint64(0), uint64(0)
	relationRows, intentRows := int64(0), int64(0)
	var payloadArena [replication.MaxRelationsPerBundle]TransactionRelationPayloadView
	payloads := payloadArena[:0]
	intents := plan.intentRows(command.MutationCount(), command.RelationCount())
	// A fused prepare that meets another transaction's intent votes no, as a
	// failed condition does. It never waits: the vote is decided here, at
	// apply, from the replicated intent rows alone. A prepare that arrives
	// while the group's route gate is draining votes no the same way, so a
	// drain never gains a prepared participant. A coordinator begin never
	// reaches here during a drain (planCoordinatorBeginPrepare).
	foreignIntent := m.routeGate.Draining()
	relations := command.RelationBatches()
relationLoop:
	for !foreignIntent && relations.Next() {
		batch := relations.Batch()
		relationRow, err := AppendTransactionRelationPayload(nil, control.ID, batch)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		relationKey, _ := TransactionRelationPayloadStorageKey(control.ID, batch.Relation)
		plan.rows = append(
			plan.rows, newTransactionPut(relationKey[:], relationRow),
		)
		payload, openErr := OpenTransactionRelationPayload(relationRow)
		if openErr != nil {
			return transactionCommandPlan{}, openErr
		}
		payloads = append(payloads, payload)
		relationResident, _ := TransactionRelationPayloadResidentBytes(len(batch.MutationBytes()))
		if residentMutation > MaxTransactionResidentBytes-relationResident {
			return transactionCommandPlan{}, ErrAdmissionBound
		}
		residentMutation += relationResident
		relationRows++
		mutations := batch.Mutations()
		for mutations.Next() {
			view := mutations.Mutation()
			intentKey, fresh, err := intents.reserve(plan.rows, batch.Relation, view.Key)
			if err != nil {
				return transactionCommandPlan{}, err
			}
			if !fresh {
				continue
			}
			if raw, found, err := snapshot.appendRaw(nil, intentKey.slice()); err != nil {
				return transactionCommandPlan{}, err
			} else if found {
				intent, openErr := OpenTransactionIntentForKey(raw, batch.Relation, view.Key)
				if openErr != nil {
					return transactionCommandPlan{}, openErr
				}
				if intent.ID != control.ID {
					foreignIntent = true
					break relationLoop
				}
				return transactionCommandPlan{}, ErrTransactionStateCorrupt
			}
			if err := intents.put(&plan, intentKey.slice(), control.ID, batch.Relation, view.Key); err != nil {
				return transactionCommandPlan{}, err
			}
			intentBytes, _ := TransactionIntentResidentBytes(len(view.Key))
			if residentIntent > MaxTransactionResidentBytes-intentBytes {
				return transactionCommandPlan{}, ErrAdmissionBound
			}
			residentIntent += intentBytes
			intentRows++
		}
	}
	if uint64(controlBytes)+residentMutation+residentIntent > MaxTransactionResidentBytes {
		return transactionCommandPlan{}, ErrAdmissionBound
	}
	var changes []finalMutation
	var spans []plannedRelationChanges
	var digest [sha256.Size]byte
	resultCode := uint32(ResultIndexConflict)
	if !foreignIntent {
		var err error
		changes, spans, digest, _, resultCode, err = m.planStoredTransactionMutations(
			command, payloads, plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if err != nil {
			return transactionCommandPlan{}, err
		}
	}
	if resultCode != ResultApplied && !transactionRejectedVote(resultCode) &&
		resultCode != ResultWrongShard {
		return transactionCommandPlan{}, fmt.Errorf(
			"%w: fused participant prepare result %d", ErrTransactionStateCorrupt, resultCode,
		)
	}
	var state distributedtxn.TargetState
	var revision uint64
	var finishPlan commandPlan
	if resultCode == ResultApplied {
		state, revision = distributedtxn.TargetPrepared, 2
		finishPlan = commandPlan{changes: changes, relations: spans, dataChainDigest: digest}
	} else {
		// A rejected vote, whether from a failed condition or a foreign
		// intent, retains only the compact control witness. No intent or
		// mutation row becomes durable, so cleanup needs no proposal.
		state, revision = distributedtxn.TargetReleased, 3
		plan.rows = plan.rows[:0]
		residentMutation, residentIntent = 0, 0
		relationRows, intentRows = 0, 0
	}
	durableControl := TransactionControl{
		ID: control.ID, Role: control.Role, State: uint8(state),
		Revision: revision, PayloadKind: control.PayloadKind,
		ControllerEpoch: control.ControllerEpoch, ExecutionPinDigest: control.ExecutionPinDigest,
		BeginWall:     control.BeginWall,
		PayloadDigest: control.Target.MutationDigest,
		PayloadBytes:  transactionCanonicalRelationBytes(command), PayloadCount: uint64(command.MutationCount()),
		PayloadRelationCount:        uint16(command.RelationCount()),
		CoordinatorGroup:            replication.ID128(control.Target.CoordinatorGroup),
		CoordinatorShardIncarnation: replication.ID128(control.Target.CoordinatorShardIncarnation),
		CoordinatorAllocation:       control.Target.CoordinatorAllocation,
		MutationDigest:              control.Target.MutationDigest,
		BucketBits:                  control.Target.BucketBits, IntentScopes: control.Target.IntentScopes,
		ResidentControlBytes: controlBytes, ResidentMutationBytes: residentMutation,
		ResidentIntentBytes:  residentIntent,
		PrepareResultCode:    resultCode,
		PrepareCommandDigest: commandDigest,
		LastOperation:        control.Operation, LastExpectedRevision: 0,
		LastCommandDigest: commandDigest, LastResultCode: resultCode,
		LastAppliedIndex: applied,
	}
	if resultCode == ResultApplied {
		durableControl.PrepareTimestamp = plan.entryClock
		plan.holdAdd = plan.entryClock
	}
	encoded, err := AppendTransactionControl(nil, durableControl)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	plan.rows = append(
		plan.rows, newTransactionPut(controlKey[:], encoded),
	)
	active := int64(1)
	if state == distributedtxn.TargetReleased {
		active = 0
	}
	plan.delta = transactionStateDelta{
		controls: 1, active: active, payloadRows: relationRows, intentRows: intentRows,
		residentByte: int64(uint64(controlBytes) + residentMutation + residentIntent),
	}
	plan.command.resultCode = resultCode
	if resultCode == ResultApplied {
		// Finishing publishes the user mutations and deletes their durable
		// intents/payloads atomically. A prepare that fits by itself can still
		// exceed the frozen transaction budget at finish. Refuse before storing
		// any prepared intent, while retaining the same exact apply limits.
		if err := m.checkPreparedRelease(command, plan, finishPlan); err != nil {
			return transactionCommandPlan{}, err
		}
	}
	return plan, nil
}

// checkPreparedRelease proves the eventual finish fits before voting yes.
// The control value has fixed width apart from its unchanged scope list.
func (m *Machine) checkPreparedRelease(command replication.CommandView, plan transactionCommandPlan, finish commandPlan) error {
	if len(plan.rows) == 0 {
		return ErrTransactionStateCorrupt
	}
	next, err := m.hypotheticalTransactionState(command, plan)
	if err != nil {
		return err
	}
	next.DataChainDigest = finish.dataChainDigest
	return m.checkPlannedCapacity(next, finish.changes, finish, capacityRows{rows: plan.rows, release: true})
}

func removePayloadIntents(plan *transactionCommandPlan, batches []TransactionRelationPayloadView, count int) (uint64, uint64, error) {
	intents := plan.intentRows(count, len(batches))
	var removedMutation, removedIntent uint64
	for _, payload := range batches {
		key, n, keyErr := payload.RowKey()
		if keyErr != nil {
			return 0, 0, keyErr
		}
		plan.rows = append(plan.rows, newTransactionDelete(key[:n]))
		removedMutation += uint64(n + len(payload.Bytes()))
		mutations := payload.Batch.Mutations()
		for mutations.Next() {
			removed, err := intents.remove(plan, payload.Relation, mutations.Mutation().Key)
			if err != nil {
				return 0, 0, err
			}
			removedIntent += removed
		}
	}
	return removedMutation, removedIntent, nil
}

func (m *Machine) planTargetTransition(
	plan transactionCommandPlan,
	command replication.CommandView,
	control distributedtxn.ReplicatedCommand,
	existing TransactionControl,
	applied uint64,
	commandDigest replication.Digest,
	controlKey [transactionControlStorageKeyBytes]byte,
	snapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
) (transactionCommandPlan, error) {
	// Apply-release and abort-release both finish a prepared yes vote and
	// release the target.
	applyRelease := control.Operation == distributedtxn.ReplicatedApplyReleaseTarget
	if distributedtxn.TargetState(existing.State) != distributedtxn.TargetPrepared ||
		existing.PrepareResultCode != ResultApplied {
		return transactionConflict(plan), nil
	}
	// Leaving the prepared state releases its hold, but only once the
	// transition is planned to publish: a refused plan keeps it.
	var releaseHold hlc.Timestamp
	if targetHoldsClosure(existing) {
		releaseHold = existing.PrepareTimestamp
	}
	if applyRelease && !control.CommitTimestamp.IsEmpty() {
		// A participant never publishes below its own prepare timestamp: that
		// commit would be visible at a time its prepare kept open.
		if existing.PrepareTimestamp.IsEmpty() ||
			control.CommitTimestamp.Less(existing.PrepareTimestamp) {
			// Admission refuses the proposal outright; a copy that reaches
			// the log through another leader leaves the participant unchanged.
			plan = transactionConflict(plan)
			plan.command.refusal = ErrCommitBelowPrepare
			return plan, nil
		}
		existing.CommitTimestamp = control.CommitTimestamp
		plan.commitTimestamp = control.CommitTimestamp
	}
	batches, err := loadTransactionRelationPayloads(
		snapshot, control.ID, existing.PayloadCount, existing.PayloadRelationCount,
	)
	if err != nil {
		return transactionCommandPlan{}, err
	}
	if applyRelease {
		changes, spans, digest, affectedRows, code, err := m.planStoredTransactionMutations(
			command, batches, plan.command.dataChainDigest, relationSnapshots, nil,
		)
		if err != nil {
			return transactionCommandPlan{}, err
		}
		if code != ResultApplied {
			return transactionCommandPlan{}, fmt.Errorf(
				"%w: prepared transaction apply result %d", ErrTransactionStateCorrupt, code,
			)
		}
		plan.command.changes, plan.command.relations = changes, spans
		plan.command.dataChainDigest = digest
		existing.AffectedRows, existing.AffectedRowsValid = affectedRows, true
	}
	existing.State = uint8(distributedtxn.TargetReleased)
	existing.Revision += 2
	if _, _, err := removePayloadIntents(&plan, batches, int(existing.PayloadCount)); err != nil {
		return transactionCommandPlan{}, err
	}
	relationRows := int64(len(batches))
	removed := existing.ResidentMutationBytes + existing.ResidentIntentBytes
	existing.ResidentMutationBytes, existing.ResidentIntentBytes = 0, 0
	plan.delta.active = -1
	plan.delta.payloadRows = -relationRows
	plan.delta.residentByte = -int64(removed)
	plan.holdRelease = releaseHold
	return putWitnessedControl(plan, existing, control, commandDigest, applied, controlKey)
}

func loadTransactionRelationPayloads(
	snapshot pointSnapshot,
	id distributedtxn.ID,
	wantMutations uint64,
	wantRelations uint16,
) ([]TransactionRelationPayloadView, error) {
	if snapshot.value == nil && snapshot.live == nil || snapshot.overlay != nil || wantMutations == 0 ||
		wantMutations > replication.MaxMutations || wantRelations == 0 ||
		wantRelations > replication.MaxRelationsPerBundle {
		return nil, ErrTransactionStateCorrupt
	}
	var prefix [17]byte
	prefix[0] = transactionMutationPrefix
	copy(prefix[1:], id[:])
	rows := make([]TransactionRelationPayloadView, 0, wantRelations)
	seen := uint64(0)
	err := snapshot.rangePrefixRaw(prefix[:], func(key, value []byte) error {
		owned := bytes.Clone(value)
		view, err := OpenTransactionRelationPayload(owned)
		if err != nil || view.ID != id {
			return errors.Join(err, ErrTransactionStateCorrupt)
		}
		wantKey, _ := view.StorageKey()
		if !bytes.Equal(key, wantKey[:]) {
			return ErrTransactionStateCorrupt
		}
		if len(rows) != 0 && rows[len(rows)-1].Relation >= view.Relation ||
			len(rows) == int(wantRelations) {
			return ErrTransactionStateCorrupt
		}
		rows = append(rows, view)
		seen += uint64(view.Count)
		return nil
	})
	if err != nil || seen != wantMutations || len(rows) != int(wantRelations) {
		return nil, errors.Join(err, fmt.Errorf("%w: payload scan read %d/%d mutations across %d/%d relations",
			ErrTransactionStateCorrupt, seen, wantMutations, len(rows), wantRelations))
	}
	return rows, nil
}

func (m *Machine) resetBundlePlan(command replication.CommandView) {
	clear(m.bundlePlan)
	m.bundlePlan = m.bundlePlan[:0]
	clear(m.bundleRelations)
	m.bundleRelations = m.bundleRelations[:0]
	if command.IsCompactBatches() {
		m.rmbKeyArena = m.rmbKeyArena[:0]
		m.rmbValArena = m.rmbValArena[:0]
		m.rmbTimesArena = m.rmbTimesArena[:0]
		if need := command.MutationCount(); cap(m.rmbTimesArena) < need {
			m.rmbTimesArena = make([]hlc.StatementTimes, 0, need)
		}
	}
}

func (m *Machine) appendPlannedRelation(
	ordinal int,
	changes []finalMutation,
	batchAffectedRows, affectedRows int64,
	dataChain [sha256.Size]byte,
	scratch *commandPlanScratch,
) (int64, [sha256.Size]byte, error) {
	relation := &m.relations[ordinal]
	if relation.kind == RelationJSON {
		next, err := addMutationAffectedRows(affectedRows, batchAffectedRows)
		if err != nil {
			return 0, dataChain, err
		}
		affectedRows = next
	}
	if len(changes) == 0 {
		return affectedRows, dataChain, nil
	}
	start := len(m.bundlePlan)
	m.bundlePlan = append(m.bundlePlan, changes...)
	m.bundleRelations = append(m.bundleRelations, plannedRelationChanges{
		ordinal: uint16(ordinal), start: uint32(start), end: uint32(len(m.bundlePlan)),
	})
	var descriptors []mutationValueDescriptor
	if scratch != nil {
		descriptors = scratch.descriptors
	}
	var err error
	dataChain, err = m.dataChainHash.transitionDigest(
		dataChain, relation.contract, m.bundlePlan[start:], descriptors,
	)
	return affectedRows, dataChain, err
}

func (m *Machine) planStoredTransactionMutations(
	command replication.CommandView,
	rows []TransactionRelationPayloadView,
	dataChain [sha256.Size]byte,
	snapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) ([]finalMutation, []plannedRelationChanges, [sha256.Size]byte, int64, uint32, error) {
	if scratch != nil {
		scratch.begin()
	}
	m.canonicalMutations.begin(command, rows)
	if snapshots.count != uint16(len(m.relations)) {
		return nil, nil, dataChain, 0, 0, ErrInconsistentSnapshot
	}
	m.resetBundlePlan(command)
	var affectedRows int64
	for _, row := range rows {
		batch := row.Batch
		ordinal := int(batch.Relation) - 1
		if ordinal < 0 || ordinal >= len(m.relations) {
			return nil, nil, dataChain, 0, ResultUnknownRelation, nil
		}
		changes, batchAffectedRows, code, err := m.planMutations(
			&m.relations[ordinal], batch, snapshots.values[ordinal], scratch, false,
		)
		if err != nil {
			return nil, nil, dataChain, 0, 0, fmt.Errorf(
				"%w: plan transaction relation %d", err, batch.Relation,
			)
		}
		if code == ResultInvalidDocument || code == ResultTargetBound {
			// Invalid or relation-bounded mutation bytes are caller-data
			// failures with no SQL class of their own, not corrupt transaction
			// state; normalize them to the conflict vote before the prepare
			// persists it. Data refusals (key present, NOT NULL,
			// type, unique index) keep their own vote.
			code = ResultIndexConflict
		}
		if code != ResultApplied {
			return nil, nil, dataChain, 0, code, nil
		}
		affectedRows, dataChain, err = m.appendPlannedRelation(
			ordinal, changes, batchAffectedRows, affectedRows, dataChain, scratch,
		)
		if err != nil {
			return nil, nil, dataChain, 0, 0, err
		}
	}
	return m.bundlePlan, m.bundleRelations, dataChain, affectedRows, ResultApplied, nil
}

func lookupTransactionIntentOwner(
	snapshot pointSnapshot,
	relation replication.RelationID,
	key []byte,
) (distributedtxn.ID, bool, error) {
	var keyBuf [maxTransactionIntentKeyBytes]byte
	storageKey, err := AppendTransactionIntentStorageKey(keyBuf[:0], relation, key)
	if err != nil {
		return distributedtxn.ID{}, false, err
	}
	raw, found, err := snapshot.appendRaw(nil, storageKey[:])
	if err != nil || !found {
		return distributedtxn.ID{}, found, err
	}
	intent, err := OpenTransactionIntentForKey(raw, relation, key)
	if err != nil {
		return distributedtxn.ID{}, false, err
	}
	return intent.ID, true, nil
}

func transactionBatchBlocked(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	if batch.IsCompact() {
		return transactionBatchBlockedCompact(snapshot, batch)
	}
	mutations := batch.Mutations()
	for mutations.Next() {
		_, found, err := lookupTransactionIntentOwner(snapshot, batch.Relation, mutations.Mutation().Key)
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

func (m *Machine) transactionBatchBlockedCompact(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	if m.rmbCursor == nil {
		m.rmbCursor = new(replication.CompactBatchCursor)
	}
	tail, err := m.rmbCursor.Open(batch.MutationBytes())
	if err != nil || len(tail) != 0 {
		return false, replication.ErrCompactBatchCorrupt
	}
	for {
		mv, ok, decErr := m.rmbCursor.NextMutationInto(m.rmbRowKey[:0], m.rmbRowVal[:0], &m.rmbRowTimes)
		if decErr != nil {
			return false, decErr
		}
		if !ok {
			return false, nil
		}
		m.rmbRowVal = mv.Value
		_, found, lookErr := lookupTransactionIntentOwner(snapshot, batch.Relation, mv.Key)
		if lookErr != nil || found {
			return found, lookErr
		}
	}
}

func transactionBatchBlockedCompact(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
) (bool, error) {
	cur := replication.AcquireCompactBatchCursor()
	defer cur.Release()
	return transactionBatchBlockedWithCursor(snapshot, batch, cur)
}

func transactionBatchBlockedWithCursor(
	snapshot pointSnapshot,
	batch replication.RelationBatchView,
	cur *replication.CompactBatchCursor,
) (bool, error) {
	tail, err := cur.Open(batch.MutationBytes())
	if err != nil || len(tail) != 0 {
		return false, replication.ErrCompactBatchCorrupt
	}
	var keyBuf [replication.MaxMutationKeyBytes]byte
	var valBuf []byte
	var times hlc.StatementTimes
	for {
		mv, ok, decErr := cur.NextMutationInto(keyBuf[:0], valBuf[:0], &times)
		if decErr != nil {
			return false, decErr
		}
		if !ok {
			return false, nil
		}
		valBuf = mv.Value
		_, found, lookErr := lookupTransactionIntentOwner(snapshot, batch.Relation, mv.Key)
		if lookErr != nil || found {
			return found, lookErr
		}
	}
}
