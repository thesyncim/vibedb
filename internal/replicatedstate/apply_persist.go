package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/store/durable"
	"google.golang.org/protobuf/proto"
	"math"
)

func (m *Machine) persistTransition(
	next State,
	changes []finalMutation,
	plan commandPlan,
) error {
	return m.persistTransitionRows(next, changes, plan, nil)
}

func (m *Machine) persistTransitionRows(
	next State,
	changes []finalMutation,
	plan commandPlan,
	transactionRows []transactionRowMutation,
) error {
	defer m.releaseCaptureChanges()
	// Every transition to a new applied index is one applied entry and must
	// strictly advance the commit clock; rebinding the same cut to a newer
	// snapshot certificate keeps it.
	if m.initialized && next.Applied != m.state.Applied && !m.state.CommitClock.Less(next.CommitClock) {
		return fmt.Errorf("%w: commit clock does not advance", ErrApplySequence)
	}
	nextPlacements, err := m.nextRelationPlacements(changes, plan)
	if err != nil {
		return err
	}
	if next.LastKind != RecordSchema {
		next.RelationPlacementDigest = relationPlacementStateDigestWith(
			next.Binding.SchemaGeneration, m.manifestDigest, m.relations, &nextPlacements,
		)
	}
	var transition CapturedTransition
	var captureRecord []byte
	if m.shouldCaptureTransition(next) {
		transition = m.capturedTransition(next, changes, plan.relations)
		if !validCapturedTransition(transition) {
			return ErrTransitionCapture
		}
		maxRecord, err := m.capture.MaxEncodedBytes(transition.Bounds())
		if err != nil || maxRecord <= 0 {
			return errors.Join(ErrTransitionCapture, err)
		}
		captureRecord, err = m.capture.AppendTransition(m.captureBuffer[:0], transition)
		if err != nil || len(captureRecord) == 0 || len(captureRecord) > maxRecord ||
			len(captureRecord) > m.captureTarget.Table.MaxDocumentBytes() {
			return errors.Join(ErrTransitionCapture, err)
		}
		m.captureBuffer = captureRecord
	}
	var stateEnvelope []byte
	if next.ConfState != nil && next.ConfState == m.cachedConfState && len(m.cachedConfBytes) > 0 {
		if err := validateStateStructure(next); err != nil {
			return err
		}
		if err := validateStateRecord(next); err != nil {
			return err
		}
		stateEnvelope, err = appendStateWithConf(m.stateEncodeBuf[:0], next, m.cachedConfBytes)
	} else {
		stateEnvelope, err = AppendState(m.stateEncodeBuf[:0], next)
		if err == nil && next.ConfState != nil {
			m.cachedConfState = next.ConfState
			m.cachedConfBytes = appendConfStateDeterministic(m.cachedConfBytes[:0], next.ConfState)
		}
	}
	if err != nil {
		return err
	}
	m.stateEncodeBuf = stateEnvelope
	if err := m.checkTransitionCapacityWithStateBytes(
		len(stateEnvelope), changes, plan, len(captureRecord), capacityRows{rows: transactionRows},
	); err != nil {
		return err
	}
	systemDocuments := 1
	if plan.deleteAuthority {
		systemDocuments++
	}
	if plan.writeAuthority {
		systemDocuments++
	}
	if plan.writeSession {
		systemDocuments++
	}
	if plan.writeSlot {
		systemDocuments++
	}
	if plan.deleteSession {
		systemDocuments += 1 + int(plan.deleteSlots)
	}
	systemDocuments += len(transactionRows)
	systemDocuments += len(plan.routeGateRows)
	if len(plan.routeGateResult) != 0 {
		systemDocuments++
	}
	m.transitionMembers = m.transitionMembers[:0]
	m.transitionMembers = append(m.transitionMembers, durable.NamedTable{
		Name: systemTableName, Table: m.system.Table,
		BatchDocumentsHint: systemDocuments,
	})
	for i := range plan.relations {
		span := plan.relations[i]
		relation := &m.relations[span.ordinal]
		m.transitionMembers = append(m.transitionMembers, durable.NamedTable{
			Name: relation.name, Table: relation.target.Table,
			BatchDocumentsHint: int(span.end - span.start),
		})
	}
	if len(captureRecord) != 0 {
		m.transitionMembers = append(m.transitionMembers, durable.NamedTable{
			Name: m.captureTarget.Name, Table: m.captureTarget.Table,
			BatchDocumentsHint: 1,
		})
	}
	writeTransition := func(batch *durable.DatabaseBatch) error {
		systemBatch, err := batch.TableHandle(m.system.Table)
		if err != nil {
			return err
		}
		if err := systemBatch.Put(stateKey, stateEnvelope); err != nil {
			return err
		}
		if plan.writeAuthority {
			if err := systemBatch.Put(plan.authorityKey[:], plan.authorityRecord); err != nil {
				return err
			}
		}
		if plan.deleteAuthority {
			if err := systemBatch.Delete(plan.authorityKey[:]); err != nil {
				return err
			}
		}
		if plan.writeSession {
			if err := systemBatch.Put(plan.sessionKey[:], plan.sessionRecord); err != nil {
				return err
			}
		}
		if plan.writeSlot {
			if err := systemBatch.Put(plan.slotKey[:], plan.slotRecord); err != nil {
				return err
			}
		}
		if plan.deleteSession {
			if err := systemBatch.Delete(plan.sessionKey[:]); err != nil {
				return err
			}
			for slot := uint16(0); slot < plan.deleteSlots; slot++ {
				key, keyErr := SessionSlotStorageKey(plan.sessionDigest, slot)
				if keyErr != nil {
					return keyErr
				}
				if err := systemBatch.Delete(key[:]); err != nil {
					return err
				}
			}
		}
		if err = putOrDeleteRows(systemBatch, transactionRows); err != nil {
			return err
		}
		if err = putOrDeleteRows(systemBatch, plan.routeGateRows); err != nil {
			return err
		}
		if len(plan.routeGateResult) != 0 {
			if err = systemBatch.Put(plan.routeGateResultKey[:], plan.routeGateResult); err != nil {
				return err
			}
		}
		if len(captureRecord) != 0 {
			captureBatch, captureErr := batch.TableHandle(m.captureTarget.Table)
			if captureErr != nil {
				return captureErr
			}
			binary.BigEndian.PutUint64(m.captureKey[:], transition.Applied)
			if captureErr = captureBatch.Put(m.captureKey[:], captureRecord); captureErr != nil {
				return captureErr
			}
		}
		for i := range plan.relations {
			span := plan.relations[i]
			relation := &m.relations[span.ordinal]
			relationBatch, batchErr := batch.TableHandle(relation.target.Table)
			if batchErr != nil {
				return batchErr
			}
			for mutationIndex := span.start; mutationIndex < span.end; mutationIndex++ {
				mutation := &changes[mutationIndex]
				if mutation.isDelete() {
					batchErr = relationBatch.Delete(mutation.key)
				} else {
					batchErr = relationBatch.Put(mutation.key, mutation.value)
				}
				if batchErr != nil {
					return batchErr
				}
			}
		}
		return nil
	}
	if m.checkpointGroup != nil {
		err = m.checkpointGroup.Update(
			next.Applied, m.transitionMembers, m.options.TxnLimits, writeTransition,
		)
	} else {
		err = durable.UpdateTables(
			m.txnLog, m.transitionMembers, m.options.TxnLimits, writeTransition,
		)
	}
	for i := range plan.relations {
		span := plan.relations[i]
		relation := &m.relations[span.ordinal]
		if relation.target.ObserveMutationAttempt != nil {
			relation.target.ObserveMutationAttempt(AttemptedMutationKeys{
				changes: changes[span.start:span.end],
			}, err)
		}
	}
	if err != nil {
		return err
	}
	if plan.routeGateApply {
		if outcome := m.routeGate.Apply(plan.routeGateCommand); outcome != plan.routeGateOutcome {
			return ErrStateCorrupt
		}
	}
	if len(changes) == 0 && m.openedBundleImageCurrent() {
		m.openedImageApplied = next.Applied
		for i := range m.relations {
			m.relations[i].openedApplied = next.Applied
		}
	} else {
		m.openedImageApplied = 0
		m.openedImageGeneration = 0
		for i := range plan.relations {
			relation := &m.relations[plan.relations[i].ordinal]
			relation.openedApplied = 0
			relation.openedGen = 0
			relation.openedImage = [sha256.Size]byte{}
		}
	}
	for i := range m.relations {
		if m.relations[i].kind != RelationGlobalIndex {
			continue
		}
		m.relations[i].placement = nextPlacements[i]
		m.relations[i].placementApplied = next.Applied
		m.relations[i].placementGen = m.relations[i].target.Table.Generation()
	}
	m.state = next
	if m.binding.Distribution != next.Binding.Distribution {
		m.distribution = []byte(next.Binding.Distribution)
	}
	if m.binding.Shard != next.Binding.Shard {
		m.shard = []byte(next.Binding.Shard)
	}
	m.binding = next.Binding
	m.publishLogicalEpochs(next.Binding)
	firstState := !m.initialized
	m.initialized = true
	m.publication = m.publicationFromState(next)
	m.lastRefusal = plan.refusalDetail
	m.hasLastRefusal = plan.hasRefusalDetail
	if plan.resultCode == ResultApplied && m.returnedRowObserver != nil {
		for i := range plan.relations {
			rel := &plan.relations[i]
			relID := uint16(rel.ordinal) + 1
			for j := rel.start; j < rel.end; j++ {
				change := &plan.changes[j]
				if !change.isReturnDoc() {
					continue
				}
				doc := change.value
				if change.isDelete() {
					doc = change.before
				}
				m.returnedRowObserver(ReturnedRow{
					Relation: relID,
					RowIndex: uint32(change.ordinal),
					Doc:      doc,
				})
			}
		}
	}
	if firstState {
		if err := m.certifyFirstStateLocked(); err != nil {
			return err
		}
	}
	if len(captureRecord) != 0 {
		if err := m.capture.Published(transition); err != nil {
			return errors.Join(ErrTransitionCapture, err)
		}
		if captureStopped(m.capture) {
			m.capture = nil
			m.captureBuffer = nil
			m.captureChanges = nil
		}
	}
	return nil
}

func (m *Machine) checkTransitionCapacity(
	next State,
	changes []finalMutation,
	plan commandPlan,
) error {
	return m.checkPlannedCapacity(next, changes, plan, capacityRows{rows: plan.systemRows})
}

// A release replaces the final control and deletes all preceding payload
// and intent keys. Only admission uses this view. The prepared rows stay
// immutable and retain their original put values for persistence.
type capacityRows struct {
	rows    []transactionRowMutation
	release bool
}

func (m *Machine) checkPlannedCapacity(next State, changes []finalMutation, plan commandPlan, rows capacityRows) error {
	defer m.releaseCaptureChanges()
	captureBytes := 0
	if m.shouldCaptureTransition(next) {
		transition := m.capturedTransition(next, changes, plan.relations)
		if !validCapturedTransition(transition) {
			return ErrTransitionCapture
		}
		var err error
		captureBytes, err = m.capture.MaxEncodedBytes(transition.Bounds())
		if err != nil || captureBytes <= 0 ||
			captureBytes > m.captureTarget.Table.MaxDocumentBytes() {
			return errors.Join(ErrTransitionCapture, err)
		}
	}
	return m.checkTransitionCapacityWithCaptureRows(
		next, changes, plan, captureBytes, rows,
	)
}

// baseRelationChanges selects the sole JSON base relation (dense ordinal zero)
// from a flattened multi-relation apply plan. Split capture deliberately does
// not serialize local/global index maintenance: child construction derives
// those relations from their own authenticated artifacts and schema contract.
func baseRelationChanges(
	changes []finalMutation,
	spans []plannedRelationChanges,
) []finalMutation {
	for i := range spans {
		span := spans[i]
		if span.ordinal == 0 && uint64(span.end) <= uint64(len(changes)) && span.start <= span.end {
			return changes[span.start:span.end]
		}
		if span.ordinal > 0 {
			break
		}
	}
	return nil
}

func (m *Machine) checkTransitionCapacityWithCaptureRows(
	next State,
	changes []finalMutation,
	plan commandPlan,
	captureBytes int,
	transactionRows capacityRows,
) error {
	stateEnvelopeBytes, err := m.validatedTransitionStateSize(next)
	if err != nil {
		return err
	}
	return m.checkTransitionCapacityWithStateBytes(stateEnvelopeBytes, changes, plan, captureBytes, transactionRows)
}

func (m *Machine) validatedTransitionStateSize(next State) (int, error) {
	if !m.initialized || next.ConfState != m.state.ConfState ||
		next.ReplicaSetVersion != m.state.ReplicaSetVersion {
		return validatedStateSize(next)
	}
	if err := validateStateStructure(next); err != nil {
		return 0, err
	}
	if err := validateStateRecord(next); err != nil {
		return 0, err
	}
	return stateEncodingSize(next, proto.Size(next.ConfState))
}

// checkTransitionCapacityWithStateBytes consumes only an exact size from
// validatedStateSize or AppendState. Singleton persistence already encoded and
// fully validated the state; it must not repeat that work just to count bytes.
func putOrDeleteRows(t *durable.WriteBatch, rows []transactionRowMutation) error {
	for i := range rows {
		var err error
		if rows[i].delete {
			err = t.Delete(rows[i].key)
		} else {
			err = t.Put(rows[i].key, rows[i].value)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) checkTransitionCapacityWithStateBytes(
	stateEnvelopeBytes int,
	changes []finalMutation,
	plan commandPlan,
	captureBytes int,
	transactionRows capacityRows,
) error {
	if stateEnvelopeBytes < stateHeaderBytes+recordChecksumLen || stateEnvelopeBytes > MaxStateEnvelopeBytes {
		return ErrAdmissionBound
	}
	stateBytes := len(stateKey) + stateEnvelopeBytes
	systemDocs := 1
	if plan.deleteAuthority {
		if plan.writeAuthority || !plan.deleteSession {
			return ErrAdmissionBound
		}
		stateBytes += len(plan.authorityKey)
		systemDocs++
	}
	if plan.writeAuthority {
		if len(plan.authorityRecord) < authorityBindingHeaderBytes+1+recordChecksumLen ||
			len(plan.authorityRecord) > MaxAuthorityBindingBytes ||
			len(plan.authorityRecord) > m.system.Limits.MaxDocumentBytes {
			return ErrAdmissionBound
		}
		stateBytes += len(plan.authorityKey) + len(plan.authorityRecord)
		systemDocs++
	}
	if plan.writeSession {
		if len(plan.sessionRecord) == 0 || len(plan.sessionRecord) > m.system.Limits.MaxDocumentBytes {
			return ErrAdmissionBound
		}
		stateBytes += len(plan.sessionKey) + len(plan.sessionRecord)
		systemDocs++
	}
	if plan.writeSlot {
		if len(plan.slotRecord) == 0 || len(plan.slotRecord) > m.system.Limits.MaxDocumentBytes {
			return ErrAdmissionBound
		}
		stateBytes += len(plan.slotKey) + len(plan.slotRecord)
		systemDocs++
	}
	if plan.deleteSession {
		if plan.writeSession || plan.writeSlot || plan.deleteSlots == 0 ||
			plan.deleteSlots > m.options.RetryWindow {
			return ErrAdmissionBound
		}
		deleteBytes := len(plan.sessionKey) + int(plan.deleteSlots)*len(plan.slotKey)
		if deleteBytes < 0 || stateBytes > math.MaxInt-deleteBytes {
			return ErrAdmissionBound
		}
		stateBytes += deleteBytes
		systemDocs += 1 + int(plan.deleteSlots)
	}
	for i := range transactionRows.rows {
		row := transactionRows.rows[i]
		if transactionRows.release && i < len(transactionRows.rows)-1 {
			row.value = nil
			row.delete = true
		}
		if len(row.key) == 0 || (!row.delete && (len(row.value) == 0 ||
			len(row.value) > m.system.Limits.MaxDocumentBytes)) ||
			stateBytes > math.MaxInt-len(row.key)-len(row.value) {
			return ErrAdmissionBound
		}
		stateBytes += len(row.key) + len(row.value)
		systemDocs++
	}
	for i := range plan.routeGateRows {
		row := &plan.routeGateRows[i]
		if len(row.key) == 0 || (!row.delete && (len(row.value) == 0 ||
			len(row.value) > m.system.Limits.MaxDocumentBytes)) ||
			stateBytes > math.MaxInt-len(row.key)-len(row.value) {
			return ErrAdmissionBound
		}
		stateBytes += len(row.key) + len(row.value)
		systemDocs++
	}
	if len(plan.routeGateResult) != 0 {
		if plan.resultCode != ResultRouteGate ||
			len(plan.routeGateResult) != routeGateResultBytes ||
			stateBytes > math.MaxInt-len(plan.routeGateResultKey)-len(plan.routeGateResult) {
			return ErrAdmissionBound
		}
		stateBytes += len(plan.routeGateResultKey) + len(plan.routeGateResult)
		systemDocs++
	}
	if stateEnvelopeBytes > m.system.Limits.MaxDocumentBytes ||
		systemDocs > m.system.Limits.MaxDistinctMutations ||
		stateBytes > m.system.Limits.MaxBatchBytes {
		return ErrAdmissionBound
	}
	if err := m.validateRelationChangePlan(changes, plan.relations); err != nil {
		return err
	}
	relationBytes := 0
	for i := range plan.relations {
		span := plan.relations[i]
		relation := &m.relations[span.ordinal]
		spanBytes := 0
		for mutationIndex := span.start; mutationIndex < span.end; mutationIndex++ {
			mutation := &changes[mutationIndex]
			if len(mutation.key) > math.MaxInt-len(mutation.value) ||
				spanBytes > math.MaxInt-len(mutation.key)-len(mutation.value) {
				return ErrAdmissionBound
			}
			spanBytes += len(mutation.key) + len(mutation.value)
		}
		if int(span.end-span.start) > relation.target.Limits.MaxDistinctMutations ||
			spanBytes > relation.target.Limits.MaxBatchBytes ||
			relationBytes > math.MaxInt-spanBytes {
			return ErrAdmissionBound
		}
		relationBytes += spanBytes
	}
	collections := 1
	collections += len(plan.relations)
	if captureBytes != 0 {
		if captureBytes > m.captureTarget.Table.MaxBatchBytes()-8 ||
			relationBytes > math.MaxInt-captureBytes-8 {
			return ErrAdmissionBound
		}
		collections++
		relationBytes += 8 + captureBytes
		systemDocs++
	}
	if collections > m.options.TxnLimits.MaxTables ||
		systemDocs+len(changes) > m.options.TxnLimits.MaxDocuments ||
		int64(stateBytes) > math.MaxInt64-int64(relationBytes) ||
		int64(stateBytes)+int64(relationBytes) > m.options.TxnLimits.MaxBytes {
		return ErrAdmissionBound
	}
	return nil
}

func (m *Machine) validateRelationChangePlan(
	changes []finalMutation,
	spans []plannedRelationChanges,
) error {
	if len(changes) == 0 {
		if len(spans) != 0 {
			return ErrAdmissionBound
		}
		return nil
	}
	if len(spans) == 0 || len(m.relations) == 0 {
		return ErrAdmissionBound
	}
	next := uint32(0)
	previous := -1
	for i := range spans {
		span := spans[i]
		ordinal := int(span.ordinal)
		if ordinal <= previous || ordinal >= len(m.relations) ||
			span.start != next || span.end <= span.start ||
			uint64(span.end) > uint64(len(changes)) {
			return ErrAdmissionBound
		}
		previous = ordinal
		next = span.end
	}
	if uint64(next) != uint64(len(changes)) {
		return ErrAdmissionBound
	}
	return nil
}
