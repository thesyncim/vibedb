package replicatedstate

import (
	"fmt"
	"math"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

var _ raftmodel.NormalBatchStateMachine = (*Machine)(nil)
var _ raftmodel.NormalCompletionBatchStateMachine = (*Machine)(nil)

type normalBatchWorkspace struct {
	system         logicalOverlay
	user           logicalOverlay
	attempted      logicalOverlay
	relationExtra  []logicalOverlay
	attemptedExtra []logicalOverlay
	relationMarks  []logicalOverlayMark
	attemptedMarks []logicalOverlayMark
	plan           commandPlanScratch
	entryHasher    normalEntryHasher
	excluded       map[[transactionControlStorageKeyBytes]byte]struct{}
	controlUpdates []transactionRowMutation
	controlArena   []byte
	commandScopes  []distributedtxn.IntentScope
	controlScopes  []distributedtxn.IntentScope
	state          []byte
	completion     []byte
	refusalBuf     [MaxMutationRefusalBytes]byte
	keys           []finalMutation
}

type normalBatchTelemetry struct {
	logicalValueReads          uint32
	physicalBaseValueReads     uint32
	logicalValueHashes         uint32
	logicalAfterValueHashes    uint32
	hybridClassificationPasses uint32
	hybridDescriptorRereads    uint32
	retainedBytes              uint64
}

var normalBatchWorkspacePool = sync.Pool{
	New: func() any { return new(normalBatchWorkspace) },
}

func (workspace *normalBatchWorkspace) release() uint64 {
	if workspace == nil {
		return 0
	}
	if len(workspace.keys) != 0 {
		clear(workspace.keys)
		workspace.keys = workspace.keys[:0]
	}
	workspace.system.release()
	workspace.user.release()
	workspace.attempted.release()
	relationBank := workspace.relationExtra[:cap(workspace.relationExtra)]
	attemptedBank := workspace.attemptedExtra[:cap(workspace.attemptedExtra)]
	for i := range relationBank {
		relationBank[i].release()
	}
	for i := range attemptedBank {
		attemptedBank[i].release()
	}
	workspace.plan.release()
	workspace.relationMarks = workspace.relationMarks[:0]
	workspace.attemptedMarks = workspace.attemptedMarks[:0]
	if len(workspace.excluded) != 0 {
		if len(workspace.excluded) > maxNormalBatchRetainedOverlayEntries {
			workspace.excluded = nil
		} else {
			clear(workspace.excluded)
		}
	}
	if len(workspace.controlUpdates) != 0 {
		clear(workspace.controlUpdates)
		workspace.controlUpdates = workspace.controlUpdates[:0]
	}
	if cap(workspace.controlUpdates) > maxNormalBatchRetainedOverlayEntries {
		workspace.controlUpdates = nil
	}
	workspace.controlArena = resetRetainedBytes(workspace.controlArena, maxNormalBatchRetainedBufferBytes)
	if cap(workspace.commandScopes) > distributedtxn.MaxIntentScopes {
		workspace.commandScopes = nil
	} else {
		workspace.commandScopes = workspace.commandScopes[:0]
	}
	if cap(workspace.controlScopes) > distributedtxn.MaxIntentScopes {
		workspace.controlScopes = nil
	} else {
		workspace.controlScopes = workspace.controlScopes[:0]
	}
	workspace.state = resetRetainedBytes(workspace.state, maxNormalBatchRetainedBufferBytes)
	workspace.completion = resetRetainedBytes(workspace.completion, raftmodel.MaxNormalApplyCompletionBytes)
	if cap(workspace.keys) > maxNormalBatchRetainedOverlayEntries {
		workspace.keys = nil
	}
	retained := uint64(workspace.retainedBytes())
	workspace.relationExtra = workspace.relationExtra[:0]
	workspace.attemptedExtra = workspace.attemptedExtra[:0]
	return retained
}

func (workspace *normalBatchWorkspace) ensureCommandScopes() []distributedtxn.IntentScope {
	if cap(workspace.commandScopes) < distributedtxn.MaxIntentScopes {
		workspace.commandScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		workspace.commandScopes = workspace.commandScopes[:distributedtxn.MaxIntentScopes]
	}
	return workspace.commandScopes
}

func (workspace *normalBatchWorkspace) ensureControlScopes() []distributedtxn.IntentScope {
	if cap(workspace.controlScopes) < distributedtxn.MaxIntentScopes {
		workspace.controlScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		workspace.controlScopes = workspace.controlScopes[:distributedtxn.MaxIntentScopes]
	}
	return workspace.controlScopes
}

func (workspace *normalBatchWorkspace) retainedBytes() uintptr {
	if workspace == nil {
		return 0
	}
	overlayBytes := func(overlay *logicalOverlay) uintptr {
		return uintptr(cap(overlay.slots))*unsafe.Sizeof(uint32(0)) +
			uintptr(cap(overlay.entries))*unsafe.Sizeof(logicalOverlayEntry{}) +
			uintptr(cap(overlay.arena)+cap(overlay.probe)) +
			uintptr(cap(overlay.order))*unsafe.Sizeof(int(0)) +
			uintptr(cap(overlay.undo))*unsafe.Sizeof(logicalOverlayUndo{})
	}
	plan := &workspace.plan
	transactionBytes := cap(plan.transactionControlRead) + cap(plan.transactionControlRecord)
	for index := range plan.transactionRelationRecord {
		transactionBytes += cap(plan.transactionRelationRecord[index])
	}
	retained := overlayBytes(&workspace.system) + overlayBytes(&workspace.user) +
		overlayBytes(&workspace.attempted)
	relationBank := workspace.relationExtra[:cap(workspace.relationExtra)]
	attemptedBank := workspace.attemptedExtra[:cap(workspace.attemptedExtra)]
	for i := range relationBank {
		retained += overlayBytes(&relationBank[i])
	}
	for i := range attemptedBank {
		retained += overlayBytes(&attemptedBank[i])
	}
	return retained +
		uintptr(cap(plan.sessionRead)+cap(plan.slotRead)+cap(plan.sessionRecord)+
			cap(plan.slotRecord)+cap(plan.currentValue)+cap(plan.decodeRead)+
			transactionBytes+cap(workspace.state)+cap(workspace.controlArena)+cap(workspace.completion)) +
		uintptr(cap(plan.descriptors))*unsafe.Sizeof(mutationValueDescriptor{}) +
		uintptr(cap(plan.transactionRows)+cap(workspace.controlUpdates))*unsafe.Sizeof(transactionRowMutation{}) +
		uintptr(cap(plan.transactionCommandScopes)+cap(plan.transactionControlScopes)+
			cap(workspace.commandScopes)+cap(workspace.controlScopes))*
			unsafe.Sizeof(distributedtxn.IntentScope{}) +
		uintptr(cap(workspace.relationMarks)+cap(workspace.attemptedMarks))*
			unsafe.Sizeof(logicalOverlayMark{}) +
		uintptr(cap(workspace.keys))*unsafe.Sizeof(finalMutation{})
}

func (workspace *normalBatchWorkspace) prepareRelationOverlays(
	snapshots relationPointSnapshots,
) bool {
	if workspace == nil || snapshots.count == 0 ||
		int(snapshots.count) > replication.MaxRelationsPerBundle {
		return false
	}
	extra := int(snapshots.count) - 1
	if cap(workspace.relationExtra) < extra {
		workspace.relationExtra = append(
			workspace.relationExtra[:cap(workspace.relationExtra)],
			make([]logicalOverlay, extra-cap(workspace.relationExtra))...,
		)
	} else {
		workspace.relationExtra = workspace.relationExtra[:extra]
	}
	if cap(workspace.attemptedExtra) < extra {
		workspace.attemptedExtra = append(
			workspace.attemptedExtra[:cap(workspace.attemptedExtra)],
			make([]logicalOverlay, extra-cap(workspace.attemptedExtra))...,
		)
	} else {
		workspace.attemptedExtra = workspace.attemptedExtra[:extra]
	}
	count := int(snapshots.count)
	if cap(workspace.relationMarks) < count {
		workspace.relationMarks = make([]logicalOverlayMark, count)
	} else {
		workspace.relationMarks = workspace.relationMarks[:count]
	}
	if cap(workspace.attemptedMarks) < count {
		workspace.attemptedMarks = make([]logicalOverlayMark, count)
	} else {
		workspace.attemptedMarks = workspace.attemptedMarks[:count]
	}
	workspace.user.resetPoint(snapshots.values[0])
	workspace.attempted.reset(nil)
	for i := range extra {
		workspace.relationExtra[i].resetPoint(snapshots.values[i+1])
		workspace.attemptedExtra[i].reset(nil)
	}
	return true
}

func (workspace *normalBatchWorkspace) relationOverlay(ordinal int) *logicalOverlay {
	if workspace == nil || ordinal < 0 {
		return nil
	}
	if ordinal == 0 {
		return &workspace.user
	}
	ordinal--
	if ordinal >= len(workspace.relationExtra) {
		return nil
	}
	return &workspace.relationExtra[ordinal]
}

func (workspace *normalBatchWorkspace) attemptedOverlay(ordinal int) *logicalOverlay {
	if workspace == nil || ordinal < 0 {
		return nil
	}
	if ordinal == 0 {
		return &workspace.attempted
	}
	ordinal--
	if ordinal >= len(workspace.attemptedExtra) {
		return nil
	}
	return &workspace.attemptedExtra[ordinal]
}

// ApplyNormalBatch plans a bounded consecutive normal-entry run against one
// coherent durable cut plus binary-key logical overlays, then publishes the
// exact accepted prefix through one CheckpointGroup transaction. It is
// available only on the replay-backed checkpoint lane. Ownership transitions
// are singleton control boundaries. Empty normal entries are ordinary
// batchable applied-index transitions. A selected physical batch contains at
// most one non-empty command for each stable session digest so every selected
// command outcome remains retry-readable until the caller settles it.
func (m *Machine) ApplyNormalBatch(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
) (int, raftmodel.Publication, error) {
	return m.applyNormalBatch(entries, dataChainWitnesses, nil)
}

// ApplyNormalBatchWithCompletions captures deterministic direct-transaction
// results in caller-owned bounded storage so synchronous settlement does not
// need to checkpoint merely to read the state just published.
func (m *Machine) ApplyNormalBatchWithCompletions(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	if completions != nil {
		completions.Reset()
	}
	applied, publication, err := m.applyNormalBatch(entries, dataChainWitnesses, completions)
	if err != nil || applied == 0 {
		if completions != nil {
			completions.Reset()
		}
	}
	return applied, publication, err
}

func (m *Machine) applyNormalBatch(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	if len(entries) == 0 {
		return 0, raftmodel.Publication{}, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.releaseMutationPlan()
	m.batchTelemetry = normalBatchTelemetry{}
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if m.deferrableAfterSchemaTransition(entries[0].Meta, entries[0].Data) {
		return 0, raftmodel.Publication{}, errSchemaTransitionDeferred
	}
	if err := m.checkUsable(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if len(entries) > raftmodel.MaxNormalApplyBatchEntries ||
		len(dataChainWitnesses) < len(entries) {
		return 0, raftmodel.Publication{}, ErrAdmissionBound
	}
	totalBytes := 0
	for i := range entries {
		if len(entries[i].Data) > raftmodel.MaxNormalApplyBatchBytes-totalBytes {
			return 0, raftmodel.Publication{}, ErrAdmissionBound
		}
		totalBytes += len(entries[i].Data)
	}
	if m.checkpointGroup == nil || m.capture != nil || len(m.relations) == 0 {
		return 0, raftmodel.Publication{}, nil
	}
	first := entries[0]
	if first.Meta.Type != pb.EntryNormal || IsOwnershipTransition(first.Data) ||
		IsSchemaTransition(first.Data) || IsManifestTransition(first.Data) {
		return 0, raftmodel.Publication{}, nil
	}
	if !m.initialized {
		return 0, raftmodel.Publication{}, m.fail(fmt.Errorf(
			"%w: static bootstrap is not installed", ErrApplySequence,
		))
	}
	if first.Meta.Index <= m.state.Applied {
		return 0, raftmodel.Publication{}, nil
	}

	systemBase, relationSnapshots := m.liveBundleApplyCutLocked()
	batch := normalBatchWorkspacePool.Get().(*normalBatchWorkspace)
	defer func() {
		telemetry := normalBatchTelemetry{
			logicalValueReads:          batch.plan.logicalValueReads,
			physicalBaseValueReads:     batch.plan.physicalBaseValueReads,
			logicalValueHashes:         batch.plan.logicalValueHashes,
			logicalAfterValueHashes:    batch.plan.logicalAfterValueHashes,
			hybridClassificationPasses: batch.plan.hybridClassificationPasses,
			hybridDescriptorRereads:    batch.plan.hybridDescriptorRereads,
		}
		telemetry.retainedBytes = batch.release()
		m.batchTelemetry = telemetry
		normalBatchWorkspacePool.Put(batch)
	}()
	window := m.beforeImages
	if window != nil {
		window.staging.begin()
		batch.plan.beforeImages = &window.staging
	}
	batch.system.resetPoint(systemBase)
	if !batch.prepareRelationOverlays(relationSnapshots) {
		return 0, raftmodel.Publication{}, m.fail(ErrInconsistentSnapshot)
	}
	planningSnapshots := relationSnapshots
	for ordinal := range m.relations {
		planningSnapshots.values[ordinal].overlay = batch.relationOverlay(ordinal)
	}
	var found bool
	var stateErr error
	batch.state, found, stateErr = batch.system.appendRaw(
		batch.state[:0], stateKey,
	)
	if stateErr != nil || !found {
		if stateErr == nil {
			stateErr = ErrStateCorrupt
		}
		return 0, raftmodel.Publication{}, m.fail(stateErr)
	}
	stateEnvelopeBytes := len(batch.state)
	if m.state.ConfState == nil {
		return 0, raftmodel.Publication{}, m.fail(ErrStateCorrupt)
	}
	if m.cachedConfState != m.state.ConfState || len(m.cachedConfBytes) == 0 {
		m.cachedConfBytes = appendConfStateDeterministic(m.cachedConfBytes[:0], m.state.ConfState)
		m.cachedConfState = m.state.ConfState
	}
	confBytes := len(m.cachedConfBytes)
	batch.state = batch.state[:0]
	working := m.state
	planned := 0
	selectedSessions := 0
	// Stack-owned fixed binary scratch avoids a per-Machine density tax while
	// keeping duplicate-session selection allocation-free.
	var selectedSessionDigests [raftmodel.MaxNormalApplyBatchEntries][32]byte
	batch.plan.logicalValueReads = 0
	batch.plan.physicalBaseValueReads = 0
	batch.plan.logicalValueHashes = 0
	batch.plan.logicalAfterValueHashes = 0
	batch.plan.hybridClassificationPasses = 0
	batch.plan.hybridDescriptorRereads = 0
	var deferredErr error
	for index := range entries {
		entry := entries[index]
		meta, data := entry.Meta, entry.Data
		// A manifest step changes the bundle (and may grow the group), so
		// it is a singleton boundary like a schema transition.
		if meta.Type != pb.EntryNormal || IsOwnershipTransition(data) ||
			IsSchemaTransition(data) || IsManifestTransition(data) {
			break
		}
		if meta.Term == 0 || meta.Term == math.MaxUint64 {
			deferredErr = fmt.Errorf("%w: invalid normal metadata", ErrApplySequence)
			break
		}
		if len(data) > replication.MaxCommandBytes {
			deferredErr = ErrAdmissionBound
			break
		}
		if working.Applied == math.MaxUint64-1 || meta.Index != working.Applied+1 ||
			meta.Index == math.MaxUint64 || meta.Term < working.LastTerm {
			deferredErr = fmt.Errorf(
				"%w: have %d, entry %d", ErrApplySequence, working.Applied, meta.Index,
			)
			break
		}

		digest := batch.entryHasher.sum(meta, data)
		next := m.nextBatchState(working, meta, digest)
		if !working.CommitClock.Less(next.CommitClock) {
			deferredErr = fmt.Errorf("%w: commit clock does not advance", ErrApplySequence)
			break
		}
		plan := commandPlan{dataChainDigest: working.DataChainDigest}
		transaction := false
		var transactionCommand distributedtxn.ReplicatedCommandView
		var transactionRows []transactionRowMutation
		var originalCompletion []byte
		if len(data) != 0 {
			command, openErr := replication.OpenCommand(data)
			if openErr != nil {
				deferredErr = openErr
				break
			}
			if !m.immutableBindingMatches(command) {
				deferredErr = ErrWrongBinding
				break
			}
			if command.Kind() == replication.CommandRequestLedger ||
				command.Kind() == replication.CommandRouteGate ||
				command.Kind() == replication.CommandExecutionPin ||
				command.Kind() == replication.CommandSplitCaptureActivate ||
				command.Kind() == replication.CommandSplitCaptureRetire {
				break
			}
			transaction = command.Kind() == replication.CommandTransaction
			if transaction {
				control, controlErr := distributedtxn.OpenReplicatedCommandInto(
					command.TransactionBytes(), batch.ensureCommandScopes(),
				)
				if controlErr != nil {
					deferredErr = controlErr
					break
				}
				if control.Operation != distributedtxn.ReplicatedApplySingleTarget {
					break
				}
				transactionCommand = control
			}
			sessionDigest := sessionAuthorityIdentityKey(command.AuthorityClass, command.Tenant, command.ClientID)
			seen := false
			for selected := 0; selected < selectedSessions; selected++ {
				if selectedSessionDigests[selected] == sessionDigest {
					seen = true
					break
				}
			}
			if seen {
				break
			}
			selectedSessionDigests[selectedSessions] = sessionDigest
			selectedSessions++
			var transactionDelta transactionStateDelta
			if transaction {
				if batch.excluded == nil {
					batch.excluded = make(map[[transactionControlStorageKeyBytes]byte]struct{}, 16)
				}
				batch.plan.captureReturnDocs = completions != nil
				transactionPlan, planErr := m.planTransactionCommand(
					command, meta.Index, working,
					pointSnapshot{overlay: &batch.system},
					planningSnapshots, entryCommitClock(working.CommitClock, meta), &batch.plan, nil,
					batch.excluded,
				)
				plan, transactionRows, transactionDelta =
					transactionPlan.command, transactionPlan.rows, transactionPlan.delta
				deferredErr = planErr
				if deferredErr == nil && (!transactionPlan.holdAdd.IsEmpty() || !transactionPlan.holdRelease.IsEmpty()) {
					// A direct single-target apply never enters or leaves the
					// prepared state; the batch path has no hold publication.
					deferredErr = ErrTransactionStateCorrupt
				}
				if deferredErr == nil && completions != nil && len(transactionRows) >= 1 &&
					!transactionRows[0].delete && len(transactionRows[0].value) != 0 {
					controlView, controlErr := OpenTransactionControlInto(
						transactionRows[0].value, batch.ensureControlScopes(),
					)
					if controlErr != nil {
						deferredErr = controlErr
					} else {
						batch.completion, deferredErr = m.appendTransactionCompletion(
							batch.completion[:0], command, transactionCommand,
							controlView.TransactionControl, plan.resultCode, true,
						)
						originalCompletion = batch.completion
					}
				}
			} else {
				plan, deferredErr = m.planBundleCommand(
					command, meta.Index, entryCommitClock(working.CommitClock, meta), working,
					pointSnapshot{overlay: &batch.system},
					planningSnapshots,
					&batch.plan,
				)
			}
			if deferredErr != nil {
				deferredErr = fmt.Errorf("%w: plan normal batch entry %d", deferredErr, meta.Index)
				break
			}
			if deferredErr = applyCommandPlanToState(&next, plan); deferredErr != nil {
				deferredErr = fmt.Errorf("%w: apply normal batch state at entry %d", deferredErr, meta.Index)
				break
			}
			if transaction {
				if deferredErr = applyTransactionStateDelta(&next, transactionDelta); deferredErr != nil {
					deferredErr = fmt.Errorf("%w: apply transaction batch state at entry %d", deferredErr, meta.Index)
					break
				}
			}
		}

		// A stale result can create the first unfenced retry slot, and replacing
		// the last such slot can remove that extension again. Normal batches do
		// not change ConfState, but their canonical state header is not constant.
		// Charge the exact prospective envelope before admitting each prefix.
		nextEnvelopeBytes, sizeErr := stateEncodingSize(next, confBytes)
		if sizeErr != nil {
			deferredErr = sizeErr
			break
		}
		systemMark := batch.system.mark()
		for ordinal := range m.relations {
			batch.relationMarks[ordinal] = batch.relationOverlay(ordinal).mark()
			batch.attemptedMarks[ordinal] = batch.attemptedOverlay(ordinal).mark()
		}
		if deferredErr = m.recordBatchPlan(batch, plan); deferredErr != nil {
			deferredErr = fmt.Errorf("%w: record normal batch entry %d", deferredErr, meta.Index)
			batch.system.rollback(systemMark)
			for ordinal := range m.relations {
				batch.relationOverlay(ordinal).rollback(batch.relationMarks[ordinal])
				batch.attemptedOverlay(ordinal).rollback(batch.attemptedMarks[ordinal])
			}
			break
		}
		for rowIndex := range transactionRows {
			row := &transactionRows[rowIndex]
			if deferredErr = batch.system.record(row.key, row.value, row.delete); deferredErr != nil {
				deferredErr = fmt.Errorf("%w: record transaction row at entry %d", deferredErr, meta.Index)
				break
			}
		}
		if deferredErr != nil {
			batch.system.rollback(systemMark)
			for ordinal := range m.relations {
				batch.relationOverlay(ordinal).rollback(batch.relationMarks[ordinal])
				batch.attemptedOverlay(ordinal).rollback(batch.attemptedMarks[ordinal])
			}
			break
		}
		if !m.batchFits(batch, 1, len(stateKey)+nextEnvelopeBytes) {
			batch.system.rollback(systemMark)
			for ordinal := range m.relations {
				batch.relationOverlay(ordinal).rollback(batch.relationMarks[ordinal])
				batch.attemptedOverlay(ordinal).rollback(batch.attemptedMarks[ordinal])
			}
			deferredErr = ErrAdmissionBound
			break
		}
		pendingMark := -1
		if staging := batch.plan.beforeImages; staging != nil && len(plan.changes) != 0 {
			// The entry's before-images become pending at its own commit
			// clock; they reach the window only after the batch is durable.
			pendingMark = len(staging.pending)
			if deferredErr = staging.accept(m.relations, &plan, next.CommitClock, meta.Index); deferredErr != nil {
				staging.truncate(pendingMark)
				batch.system.rollback(systemMark)
				for ordinal := range m.relations {
					batch.relationOverlay(ordinal).rollback(batch.relationMarks[ordinal])
					batch.attemptedOverlay(ordinal).rollback(batch.attemptedMarks[ordinal])
				}
				break
			}
		}
		if len(originalCompletion) != 0 {
			if deferredErr = completions.Store(planned, originalCompletion); deferredErr != nil {
				if pendingMark >= 0 {
					batch.plan.beforeImages.truncate(pendingMark)
				}
				batch.system.rollback(systemMark)
				for ordinal := range m.relations {
					batch.relationOverlay(ordinal).rollback(batch.relationMarks[ordinal])
					batch.attemptedOverlay(ordinal).rollback(batch.attemptedMarks[ordinal])
				}
				break
			}
		}
		if completions != nil && plan.hasRefusalDetail && ResultDataRefusal(plan.resultCode) {
			if encoded, encErr := AppendMutationRefusal(batch.refusalBuf[:0], plan.refusalDetail); encErr == nil {
				_ = completions.StoreRefusal(planned, encoded)
			}
		}
		if completions != nil && plan.resultCode == ResultApplied && !batch.plan.returnDocOverflow && batch.plan.returnDocCount != 0 {
			_ = completions.StoreReturnDocs(planned, batch.plan.returnDocBuf)
		}
		batch.system.commit(systemMark)
		for i := range transactionRows {
			row := transactionRows[i]
			if len(row.key) == transactionControlStorageKeyBytes && row.key[0] == transactionControlPrefix {
				keyStart := len(batch.controlArena)
				batch.controlArena = append(batch.controlArena, row.key...)
				keyEnd := len(batch.controlArena)
				valStart := keyEnd
				batch.controlArena = append(batch.controlArena, row.value...)
				valEnd := len(batch.controlArena)
				batch.controlUpdates = append(batch.controlUpdates, transactionRowMutation{
					key:    batch.controlArena[keyStart:keyEnd:keyEnd],
					value:  batch.controlArena[valStart:valEnd:valEnd],
					delete: row.delete,
				})
			}
		}
		for ordinal := range m.relations {
			batch.relationOverlay(ordinal).commit(batch.relationMarks[ordinal])
			batch.attemptedOverlay(ordinal).commit(batch.attemptedMarks[ordinal])
		}
		working = next
		stateEnvelopeBytes = nextEnvelopeBytes
		dataChainWitnesses[planned] = working.DataChainDigest
		planned++
	}
	var finalizeErr error
	var nextPlacements [replication.MaxRelationsPerBundle]relationPlacementAccumulator
	if planned != 0 {
		for ordinal := range m.relations {
			nextPlacements[ordinal] = m.relations[ordinal].placement
			if m.relations[ordinal].kind != RelationGlobalIndex ||
				!m.relations[ordinal].placement.enabled {
				continue
			}
			validator, ok := m.relations[ordinal].target.Validator.(GlobalIndexPlacementValidator)
			if !ok {
				finalizeErr = ErrSchemaProfile
				break
			}
			if err := batch.relationOverlay(ordinal).updateRelationPlacement(
				validator, &nextPlacements[ordinal],
			); err != nil {
				finalizeErr = err
				break
			}
		}
		if finalizeErr == nil {
			working.RelationPlacementDigest = relationPlacementStateDigestWith(
				working.Binding.SchemaGeneration, m.manifestDigest, m.relations, &nextPlacements,
			)
		}
		if finalizeErr == nil {
			batch.state, finalizeErr = appendStateWithConf(batch.state[:0], working, m.cachedConfBytes)
		}
		if finalizeErr == nil && len(batch.state) != stateEnvelopeBytes {
			finalizeErr = fmt.Errorf(
				"%w: normal state envelope changed size", ErrStateCorrupt,
			)
		}
		if finalizeErr == nil {
			finalizeErr = batch.system.record(stateKey, batch.state, false)
		}
		if finalizeErr == nil && !m.batchFits(batch, 0, 0) {
			finalizeErr = ErrAdmissionBound
		}
	}
	if finalizeErr != nil {
		if completions != nil {
			completions.Reset()
		}
		clear(dataChainWitnesses[:planned])
		return 0, raftmodel.Publication{}, m.fail(finalizeErr)
	}
	if planned == 0 {
		if deferredErr == nil {
			return 0, raftmodel.Publication{}, nil
		}
		return 0, raftmodel.Publication{}, m.fail(deferredErr)
	}
	m.transitionMembers = m.transitionMembers[:0]
	m.transitionMembers = append(m.transitionMembers, durable.NamedTable{
		Name: systemTableName, Table: m.system.Table,
		BatchDocumentsHint: batch.system.netDocuments,
	})
	for ordinal := range m.relations {
		overlay := batch.relationOverlay(ordinal)
		if overlay.netDocuments == 0 {
			continue
		}
		relation := &m.relations[ordinal]
		m.transitionMembers = append(m.transitionMembers, durable.NamedTable{
			Name: relation.name, Table: relation.target.Table,
			BatchDocumentsHint: overlay.netDocuments,
		})
	}
	updateErr := m.checkpointGroup.UpdateConsecutive(
		entries[0].Meta.Index, working.Applied, m.transitionMembers,
		m.options.TxnLimits,
		func(transaction *durable.DatabaseBatch) error {
			systemBatch, batchErr := transaction.TableHandle(m.system.Table)
			if batchErr != nil {
				return batchErr
			}
			if batchErr = batch.system.writeNet(systemBatch); batchErr != nil {
				return batchErr
			}
			for ordinal := range m.relations {
				overlay := batch.relationOverlay(ordinal)
				if overlay.netDocuments == 0 {
					continue
				}
				relationBatch, relationErr := transaction.TableHandle(
					m.relations[ordinal].target.Table,
				)
				if relationErr != nil {
					return relationErr
				}
				if relationErr = overlay.writeNet(relationBatch); relationErr != nil {
					return relationErr
				}
			}
			return nil
		},
	)
	anyAttempted := false
	for ordinal := range m.relations {
		attempted := batch.attemptedOverlay(ordinal)
		if len(attempted.entries) == 0 {
			continue
		}
		anyAttempted = true
		observer := m.relations[ordinal].target.ObserveMutationAttempt
		if ordinal == 0 {
			// user remains the canonical singleton integration handle. Tests and
			// internal integrations may install its synchronous observer after
			// Open; the dense first-relation mirror is otherwise immutable.
			observer = m.user.ObserveMutationAttempt
		}
		if observer == nil {
			continue
		}
		batch.keys = attempted.appendAttempted(batch.keys[:0])
		observer(AttemptedMutationKeys{changes: batch.keys}, updateErr)
	}
	if updateErr != nil {
		if window != nil && beforeImageFaultInjected == beforeImageFaultCommitBeforePersist {
			window.commitStaged(working.CommitClock)
		}
		if completions != nil {
			completions.Reset()
		}
		clear(dataChainWitnesses[:planned])
		return 0, raftmodel.Publication{}, m.fail(updateErr)
	}

	if !anyAttempted && m.openedBundleImageCurrent() {
		m.openedImageApplied = working.Applied
		for ordinal := range m.relations {
			m.relations[ordinal].openedApplied = working.Applied
		}
	} else {
		m.openedImageApplied = 0
		m.openedImageGeneration = 0
		for ordinal := range m.relations {
			if len(batch.attemptedOverlay(ordinal).entries) == 0 {
				continue
			}
			m.relations[ordinal].openedImage = [32]byte{}
			m.relations[ordinal].openedApplied = 0
			m.relations[ordinal].openedGen = 0
		}
	}
	for ordinal := range m.relations {
		if m.relations[ordinal].kind != RelationGlobalIndex {
			continue
		}
		m.relations[ordinal].placement = nextPlacements[ordinal]
		m.relations[ordinal].placementApplied = working.Applied
		m.relations[ordinal].placementGen =
			m.relations[ordinal].target.Table.Generation()
	}
	m.state = working
	m.applyRetiredTransactionRows(batch.controlUpdates)
	firstState := !m.initialized
	m.initialized = true
	m.publication = m.publicationFromState(working)
	if window != nil {
		window.commitStaged(working.CommitClock)
		m.ageBeforeImages(window, working.CommitClock)
	}
	if firstState {
		if err := m.certifyFirstStateLocked(); err != nil {
			return 0, raftmodel.Publication{}, err
		}
	}
	if err := m.drainRetiredCaptureStepLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	return planned, clonePublication(m.publication), nil
}

func (m *Machine) nextBatchState(
	current State,
	meta raftmodel.ApplyMeta,
	digest [32]byte,
) State {
	return State{
		Binding: current.Binding, Applied: meta.Index, LastTerm: meta.Term,
		LastKind: RecordNormal, LastEntryType: meta.Type, LastEntryDigest: digest,
		DataChainDigest: current.DataChainDigest, ConfState: current.ConfState,
		ApplyContractDigest:        current.ApplyContractDigest,
		ReplicaSetVersion:          current.ReplicaSetVersion,
		BootstrapDigest:            current.BootstrapDigest,
		SnapshotBaseDigest:         current.SnapshotBaseDigest,
		SessionCount:               current.SessionCount,
		SessionSlotCount:           current.SessionSlotCount,
		SessionEpochHighWater:      current.SessionEpochHighWater,
		AuthorityBindingCount:      current.AuthorityBindingCount,
		ExecutionSessionLapseCount: current.ExecutionSessionLapseCount,
		TransactionControlCount:    current.TransactionControlCount,
		ActiveTransactionCount:     current.ActiveTransactionCount,
		TransactionPayloadRows:     current.TransactionPayloadRows,
		TransactionIntentRows:      current.TransactionIntentRows,
		TransactionResidentBytes:   current.TransactionResidentBytes,
		RequestLedgerRows:          current.RequestLedgerRows,
		RequestLedgerResidentBytes: current.RequestLedgerResidentBytes,
		RequestLedgerReservedBytes: current.RequestLedgerReservedBytes,
		RequestLedgerAckRows:       current.RequestLedgerAckRows,
		RequestLedgerAckBytes:      current.RequestLedgerAckBytes,
		ExecutionPinRecordCount:    current.ExecutionPinRecordCount,
		ActiveExecutionPinCount:    current.ActiveExecutionPinCount,
		ExecutionPinResidentBytes:  current.ExecutionPinResidentBytes,
		RelationPlacementDigest:    current.RelationPlacementDigest,
		FenceOriginDigest:          current.FenceOriginDigest, FenceApplied: current.FenceApplied,
		HistoricalFenceCount: current.HistoricalFenceCount, HistoricalFenceSlots: current.HistoricalFenceSlots,
		UnfencedSessionSlots:    current.UnfencedSessionSlots,
		TransitionRefusal:       current.TransitionRefusal,
		CommitClock:             entryCommitClock(current.CommitClock, meta),
		TransactionReclaimFloor: current.TransactionReclaimFloor,
		ContentApplied:          current.ContentApplied,
	}
}

func (m *Machine) recordBatchPlan(
	batch *normalBatchWorkspace,
	plan commandPlan,
) error {
	if batch == nil {
		return ErrInvalidTable
	}
	for _, row := range plan.systemRows {
		if err := batch.system.record(row.key, row.value, row.delete); err != nil {
			return err
		}
	}
	for _, row := range plan.routeGateRows {
		if err := batch.system.record(row.key, row.value, row.delete); err != nil {
			return err
		}
	}
	if plan.writeSession {
		if err := batch.system.record(plan.sessionKey[:], plan.sessionRecord, false); err != nil {
			return err
		}
	}
	if plan.writeAuthority {
		if err := batch.system.record(plan.authorityKey[:], plan.authorityRecord, false); err != nil {
			return err
		}
	}
	if plan.deleteAuthority {
		if err := batch.system.record(plan.authorityKey[:], nil, true); err != nil {
			return err
		}
	}
	if plan.writeSlot {
		if err := batch.system.record(plan.slotKey[:], plan.slotRecord, false); err != nil {
			return err
		}
	}
	if plan.deleteSession {
		if err := batch.system.record(plan.sessionKey[:], nil, true); err != nil {
			return err
		}
		for slot := uint16(0); slot < plan.deleteSlots; slot++ {
			key, keyErr := SessionSlotStorageKey(plan.sessionDigest, slot)
			if keyErr != nil {
				return keyErr
			}
			if err := batch.system.record(key[:], nil, true); err != nil {
				return err
			}
		}
	}
	if err := m.validateRelationChangePlan(plan.changes, plan.relations); err != nil {
		return err
	}
	for i := range plan.relations {
		span := plan.relations[i]
		ordinal := int(span.ordinal)
		relation := batch.relationOverlay(ordinal)
		attempted := batch.attemptedOverlay(ordinal)
		if relation == nil || attempted == nil {
			return ErrInvalidTable
		}
		for mutationIndex := span.start; mutationIndex < span.end; mutationIndex++ {
			mutation := plan.changes[mutationIndex]
			if err := relation.recordMutation(mutation, batch.plan.descriptors); err != nil {
				return err
			}
			if err := attempted.record(mutation.key, nil, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *Machine) batchFits(
	batch *normalBatchWorkspace,
	systemExtraDocuments, systemExtraBytes int,
) bool {
	if systemExtraDocuments < 0 || systemExtraBytes < 0 ||
		batch == nil ||
		batch.system.netDocuments > math.MaxInt-systemExtraDocuments ||
		batch.system.netBytes > math.MaxInt-systemExtraBytes {
		return false
	}
	systemDocuments := batch.system.netDocuments + systemExtraDocuments
	systemBytes := batch.system.netBytes + systemExtraBytes
	if systemDocuments == 0 ||
		systemDocuments > m.system.Limits.MaxDistinctMutations ||
		systemBytes > m.system.Limits.MaxBatchBytes {
		return false
	}
	collections := 1
	documents := systemDocuments
	bytes := systemBytes
	for ordinal := range m.relations {
		overlay := batch.relationOverlay(ordinal)
		if overlay == nil || overlay.netDocuments < 0 || overlay.netBytes < 0 {
			return false
		}
		limits := m.relations[ordinal].target.Limits
		if overlay.netDocuments > limits.MaxDistinctMutations ||
			overlay.netBytes > limits.MaxBatchBytes ||
			documents > math.MaxInt-overlay.netDocuments ||
			bytes > math.MaxInt-overlay.netBytes {
			return false
		}
		if overlay.netDocuments != 0 {
			collections++
		}
		documents += overlay.netDocuments
		bytes += overlay.netBytes
	}
	return collections <= m.options.TxnLimits.MaxTables &&
		documents <= m.options.TxnLimits.MaxDocuments &&
		int64(bytes) <= m.options.TxnLimits.MaxBytes
}
