package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"hash"
	"math"
)

var (
	normalEntryDigestDomain = []byte("vibedb/replicated-state/normal-entry\x00")
	configEntryDigestDomain = []byte("vibedb/replicated-state/config-entry\x00")
)

func (m *Machine) ApplyNormal(meta raftmodel.ApplyMeta, data []byte) (raftmodel.Publication, error) {
	return m.applyNormal(meta, data, nil)
}

// ApplyNormalWithCompletion preserves an operation's original completion when
// durable lookup would instead describe a retry. The result is owned by the
// caller and exists only for synchronous settlement, never as a retained log.
// A nil completion requests the ordinary durable lookup path.
func (m *Machine) ApplyNormalWithCompletion(meta raftmodel.ApplyMeta, data []byte) (raftmodel.Publication, []byte, error) {
	var completion []byte
	publication, err := m.applyNormal(meta, data, &completion)
	if err != nil {
		return publication, nil, err
	}
	return publication, completion, err
}

func (m *Machine) applyNormal(meta raftmodel.ApplyMeta, data []byte, completion *[]byte) (raftmodel.Publication, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.releaseMutationPlan()
	publication, err := m.applyNormalLocked(meta, data, completion)
	if err == nil && m.retiredCaptureBacklog {
		if err = m.drainRetiredCaptureStepLocked(); err != nil {
			return raftmodel.Publication{}, err
		}
	}
	return publication, err
}

func (m *Machine) applyNormalLocked(meta raftmodel.ApplyMeta, data []byte, completion *[]byte) (raftmodel.Publication, error) {
	schema := IsSchemaTransition(data)
	if m.schemaTransitioned {
		if m.deferrableAfterSchemaTransition(meta, data) {
			return raftmodel.Publication{}, errSchemaTransitionDeferred
		}
		if !schema || meta.Type != pb.EntryNormal || meta.Term == 0 || meta.Term == math.MaxUint64 {
			return raftmodel.Publication{}, ErrSchemaTransitionPending
		}
		if len(data) > replication.MaxCommandBytes {
			return raftmodel.Publication{}, ErrAdmissionBound
		}
		digest := m.entryHasher.sum(meta, data)
		replay, err := m.checkTransition(meta, RecordSchema, digest)
		if err != nil || !replay {
			return raftmodel.Publication{}, errors.Join(ErrSchemaTransitionPending, err)
		}
		transition, err := OpenSchemaTransition(data)
		if err != nil || m.state.Binding != schemaTransitionBinding(transition) ||
			m.state.ApplyContractDigest != transition.ToApplyContract || m.state.RelationPlacementDigest != transition.ToPlacementDigest {
			return raftmodel.Publication{}, errors.Join(ErrSchemaTransition, err)
		}
		return clonePublication(m.publication), nil
	}
	if err := m.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	if meta.Type != pb.EntryNormal || meta.Term == 0 || meta.Term == math.MaxUint64 {
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: invalid normal metadata", ErrApplySequence))
	}
	if len(data) > replication.MaxCommandBytes {
		return raftmodel.Publication{}, m.fail(ErrAdmissionBound)
	}
	kind := RecordNormal
	if IsOwnershipTransition(data) {
		kind = RecordOwnership
	} else if schema {
		kind = RecordSchema
	} else if IsManifestTransition(data) {
		kind = RecordManifest
	}
	digest := m.entryHasher.sum(meta, data)
	if kind != RecordNormal && meta.Index == m.state.Applied && m.state.LastKind == RecordTransitionRefused {
		kind = RecordTransitionRefused
	}
	replay, err := m.checkTransition(meta, kind, digest)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if replay {
		if kind == RecordTransitionRefused {
			if m.state.TransitionRefusal.Digest != TransitionCommandDigest(data) {
				return raftmodel.Publication{}, m.fail(ErrTransitionRefused)
			}
		} else if kind == RecordOwnership {
			transition, openErr := OpenOwnershipTransition(data)
			if openErr != nil || m.state.Binding.OwnershipEpoch != transition.ToOwnershipEpoch ||
				m.state.Binding.RoutingVersion != transition.ToRoutingVersion ||
				m.state.Binding.RouteGeneration != transition.ToRouteGeneration ||
				m.state.Binding.OwnedRange != transition.ToOwnedRange {
				return raftmodel.Publication{}, m.fail(ErrOwnershipTransition)
			}
		} else if kind == RecordSchema {
			transition, openErr := OpenSchemaTransition(data)
			if openErr != nil || m.state.Binding != schemaTransitionBinding(transition) ||
				m.state.ApplyContractDigest != transition.ToApplyContract || m.state.RelationPlacementDigest != transition.ToPlacementDigest {
				return raftmodel.Publication{}, m.fail(ErrSchemaTransition)
			}
		} else if kind == RecordManifest {
			transition, openErr := OpenManifestTransition(data)
			if openErr != nil || m.state.Binding.SchemaGeneration != transition.ToSchemaGeneration() ||
				m.state.ApplyContractDigest != transition.ToApplyContract || m.manifestDigest != transition.ToManifest {
				return raftmodel.Publication{}, m.fail(ErrManifestTransition)
			}
		}
		return clonePublication(m.publication), nil
	}
	if kind == RecordOwnership {
		transition, openErr := OpenOwnershipTransition(data)
		if openErr != nil {
			return raftmodel.Publication{}, m.fail(openErr)
		}
		binding, reason, transitionErr := m.ownershipTransitionOutcome(transition)
		if reason != TransitionRefusedNone {
			return m.refuseTransitionLocked(meta, digest, data, reason)
		}
		if transitionErr != nil {
			return raftmodel.Publication{}, m.fail(transitionErr)
		}
		next := m.nextState(meta, RecordOwnership, digest)
		next.Binding = binding
		rows, fenceErr := archiveSessionFence(m.state, &next)
		if fenceErr != nil {
			return raftmodel.Publication{}, m.fail(fenceErr)
		}
		if err := m.persistTransitionRows(next, nil, commandPlan{}, rows); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.resetBeforeImages()
		m.retireSplitCaptureOnOwnershipEpochLocked()
		return clonePublication(m.publication), nil
	}
	if kind == RecordSchema {
		transition, openErr := OpenSchemaTransition(data)
		if openErr != nil {
			return raftmodel.Publication{}, m.fail(openErr)
		}
		if reason, transitionErr := m.schemaTransitionOutcome(transition); reason != TransitionRefusedNone {
			return m.refuseTransitionLocked(meta, digest, data, reason)
		} else if transitionErr != nil {
			return raftmodel.Publication{}, m.fail(transitionErr)
		}
		next := m.nextState(meta, RecordSchema, digest)
		next.Binding = schemaTransitionBinding(transition)
		next.ApplyContractDigest = transition.ToApplyContract
		next.RelationPlacementDigest = transition.ToPlacementDigest
		next.ContentApplied = meta.Index
		next.DataChainDigest = schemaTransitionDataChain(m.state.DataChainDigest, transition)
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.resetBeforeImages()
		m.applyContract = transition.ToApplyContract
		m.schemaTransitioned = true
		return clonePublication(m.publication), nil
	}
	if kind == RecordManifest {
		return m.applyManifestTransitionLocked(meta, digest, data)
	}
	if len(data) == 0 {
		next := m.nextState(meta, RecordNormal, digest)
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		return clonePublication(m.publication), nil
	}
	command, err := replication.OpenCommand(data)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if !m.immutableBindingMatches(command) {
		return raftmodel.Publication{}, m.fail(ErrWrongBinding)
	}
	systemSnapshot, relationSnapshots := m.liveBundleApplyCutLocked()
	if command.Kind() == replication.CommandRequestLedger {
		ledgerPlan, planErr := m.planRequestLedgerCommand(
			command, meta.Index, entryCommitClock(m.state.CommitClock, meta), m.state, systemSnapshot,
		)
		err = planErr
		if err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		next := m.nextState(meta, RecordNormal, digest)
		if err := errors.Join(applyRequestLedgerStateDelta(&next, ledgerPlan.delta), applyExecutionPinStateDelta(&next, ledgerPlan.pinDelta), applyRequestLedgerSessionReclaim(&next, ledgerPlan)); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		if err := m.persistTransitionRows(
			next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, ledgerPlan.rows,
		); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		// Every ledger mutation (including fused commands, lane maintenance
		// and GC) commits through this branch. Control-only entries leave
		// a pre-staged ledger reusable even though the Raft index changes.
		if len(ledgerPlan.rows) != 0 {
			m.lastLedgerWrite = next.Applied
		}
		if completion != nil {
			var result [RequestLedgerCompletionResultBytes]byte
			resultBytes, err := AppendRequestLedgerCompletionResult(result[:0], ledgerPlan.completion)
			if err != nil {
				return raftmodel.Publication{}, m.fail(err)
			}
			*completion, err = m.appendRequestLedgerCompletion(nil, command, ledgerPlan.completion, resultBytes)
			if err != nil {
				return raftmodel.Publication{}, m.fail(err)
			}
		}
		return clonePublication(m.publication), nil
	}
	if command.Kind() == replication.CommandTransaction {
		defer m.intentScratch.release()
		transactionPlan, planErr := m.planTransactionCommand(
			command, meta.Index, m.state,
			systemSnapshot, relationSnapshots,
			entryCommitClock(m.state.CommitClock, meta), nil, &m.intentScratch,
		)
		err = planErr
		if err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		next := m.nextState(meta, RecordNormal, digest)
		raiseCommitClock(&next, transactionPlan.commitTimestamp)
		if err := applyCommandPlanToState(&next, transactionPlan.command); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		if err := applyTransactionStateDelta(&next, transactionPlan.delta); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		// The holds change before the publication below reads them. A failed
		// persist poisons the machine, and every open rebuilds them.
		if err := m.preparedHolds.apply(transactionPlan.holdRelease, transactionPlan.holdAdd); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.syncRouteGateHolds(next.ActiveTransactionCount)
		if err := m.persistTransitionRows(
			next, transactionPlan.command.changes, transactionPlan.command, transactionPlan.rows,
		); err != nil {
			m.recordFailedPersistFault(transactionPlan.command, next, meta.Index)
			return raftmodel.Publication{}, m.fail(err)
		}
		m.applyRetiredTransactionRows(transactionPlan.rows)
		if window := m.beforeImages; window != nil {
			// A release publishes at its commit timestamp, which may be below
			// the entry's commit clock; every other entry at that clock.
			version := next.CommitClock
			if !transactionPlan.commitTimestamp.IsEmpty() &&
				beforeImageFaultInjected != beforeImageFaultAfterCommitClock {
				version = transactionPlan.commitTimestamp
			}
			m.recordBeforeImages(window, transactionPlan.command, version, next.CommitClock, meta.Index)
		}
		return clonePublication(m.publication), nil
	}
	// Reuse the machine-owned scratch arena on the common singleton apply path
	// when transition capture does not need raw change.before bytes retained
	// past planning. An armed as-of window stages before-images during
	// describeFinalMutation instead of pinning change.before slices.
	var scratch *commandPlanScratch
	window := m.beforeImages
	if m.capture == nil {
		scratch = &m.commandPlanScratch
		if window != nil {
			window.staging.begin()
			scratch.beforeImages = &window.staging
			defer window.staging.begin()
		}
		defer m.commandPlanScratch.release()
	}
	plan, planErr := m.planBundleCommand(
		command, meta.Index, entryCommitClock(m.state.CommitClock, meta), m.state,
		systemSnapshot, relationSnapshots,
		scratch,
	)
	err = planErr
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	next := m.nextState(meta, RecordNormal, digest)
	if err := applyCommandPlanToState(&next, plan); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if err := applyExecutionPinStateDelta(&next, plan.executionPinDelta); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	activate := command.Kind() == replication.CommandSplitCaptureActivate && plan.splitCaptureActivated &&
		plan.resultCode == ResultApplied && !plan.conflict && !plan.exactDuplicate
	retire := command.Kind() == replication.CommandSplitCaptureRetire && plan.splitCaptureRetired &&
		plan.resultCode == ResultApplied && !plan.conflict && !plan.exactDuplicate
	var adopted TransitionCapture
	if activate {
		// The superseded capture is retired and its records drained before the
		// new activation row is durable, so no reopen can find a current
		// activation above another capture's records.
		var err error
		if adopted, err = m.prepareSplitCaptureActivationLocked(command); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
	}
	if window != nil && scratch != nil && len(plan.changes) != 0 {
		if err := window.staging.accept(m.relations, &plan, next.CommitClock, meta.Index); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
	}
	if err := m.persistTransitionRows(next, plan.changes, plan, plan.systemRows); err != nil {
		if window != nil && scratch != nil && beforeImageFaultInjected == beforeImageFaultCommitBeforePersist {
			window.commitStaged(next.CommitClock)
		} else {
			m.recordFailedPersistFault(plan, next, meta.Index)
		}
		return raftmodel.Publication{}, m.fail(err)
	}
	if window != nil {
		if scratch != nil {
			window.commitStaged(next.CommitClock)
			m.ageBeforeImages(window, next.CommitClock)
		} else {
			m.recordBeforeImages(window, plan, next.CommitClock, next.CommitClock, meta.Index)
		}
	}
	if activate {
		if err := m.activateAppliedSplitCapture(command, meta.Index, adopted); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
	}
	if retire {
		if err := m.retireAppliedSplitCaptureLocked(); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
	}
	return clonePublication(m.publication), nil
}

// ApplyConfiguration implements raftmodel.StateMachine.

// leader clock estimate: a session Open the bound refuses on the last applied
// clock is refused.
func (m *Machine) AdmitCommand(data []byte) error {
	return m.AdmitCommandAt(data, hlc.Timestamp{})
}

// AdmitCommandAt is AdmitCommand with the proposing leader's estimate of the
// commit clock its entry will apply at: a lower bound on the stamp it will
// give that entry. Only a session Open at the session bound reads it, to
// propose the Open when the earliest execution-session lapse deadline is not
// later than the estimate, so apply's own clock will reclaim a session. Apply
// never reads it.
func (m *Machine) AdmitCommandAt(data []byte, leaderClock hlc.Timestamp) error {
	if IsSchemaTransition(data) {
		transition, err := OpenSchemaTransition(data)
		if err != nil {
			return err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		defer m.releaseMutationPlan()
		if err := m.checkUsable(); err != nil {
			return err
		}
		if !m.initialized || m.state.Applied == math.MaxUint64-1 {
			return ErrSchemaTransition
		}
		if _, err := m.schemaTransitionOutcome(transition); err != nil {
			return err
		}
		meta := raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal}
		next := m.nextState(meta, RecordSchema, m.entryHasher.sum(meta, transition.Bytes()))
		next.Binding = schemaTransitionBinding(transition)
		next.ApplyContractDigest = transition.ToApplyContract
		next.RelationPlacementDigest = transition.ToPlacementDigest
		next.ContentApplied = meta.Index
		next.DataChainDigest = schemaTransitionDataChain(m.state.DataChainDigest, transition)
		return m.checkTransitionCapacity(next, nil, commandPlan{})
	}
	if IsManifestTransition(data) {
		return m.admitManifestTransition(data)
	}
	if IsOwnershipTransition(data) {
		transition, err := OpenOwnershipTransition(data)
		if err != nil {
			return err
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		defer m.releaseMutationPlan()
		if err := m.checkUsable(); err != nil {
			return err
		}
		if !m.initialized || m.state.Applied == math.MaxUint64-1 {
			return ErrAdmissionBound
		}
		binding, err := m.ownershipTransitionBinding(transition)
		if err != nil {
			return err
		}
		meta := raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal}
		next := m.nextState(meta, RecordOwnership, m.entryHasher.sum(meta, transition.Bytes()))
		next.Binding = binding
		rows, err := archiveSessionFence(m.state, &next)
		if err != nil {
			return err
		}
		return m.checkTransitionCapacity(next, nil, commandPlan{systemRows: rows})
	}
	command, err := replication.OpenCommand(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.releaseMutationPlan()
	if err := m.checkUsable(); err != nil {
		return err
	}
	if !m.initialized || m.state.Applied == math.MaxUint64-1 {
		return ErrAdmissionBound
	}
	if !m.immutableBindingMatches(command) {
		return ErrWrongBinding
	}
	systemBase, relationSnapshots := m.liveBundleApplyCutLocked()
	if command.Kind() == replication.CommandRequestLedger {
		ledgerPlan, planErr := m.planRequestLedgerCommand(
			command, m.state.Applied+1, m.state.CommitClock, m.state, systemBase,
		)
		if planErr != nil {
			if errors.Is(planErr, ErrAdmissionBound) {
				return planErr
			}
			return m.fail(planErr)
		}
		next := m.nextState(
			raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal},
			RecordNormal, m.entryHasher.sum(
				raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal},
				command.Bytes(),
			),
		)
		if stateErr := errors.Join(applyRequestLedgerStateDelta(&next, ledgerPlan.delta), applyExecutionPinStateDelta(&next, ledgerPlan.pinDelta), applyRequestLedgerSessionReclaim(&next, ledgerPlan)); stateErr != nil {
			return m.fail(stateErr)
		}
		return m.checkTransitionCapacityWithCaptureRows(
			next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, 0, capacityRows{rows: ledgerPlan.rows},
		)
	}
	if command.Kind() == replication.CommandTransaction {
		// The leader's estimate is a lower bound on the entry's stamp, so a
		// push-abort found expired here is expired at apply too. An idle
		// group's commit clock alone would lag the wall clock.
		admissionClock := m.state.CommitClock.Next()
		if admissionClock.Less(leaderClock) {
			admissionClock = leaderClock
		}
		defer m.intentScratch.release()
		transactionPlan, planErr := m.planTransactionCommand(
			command, m.state.Applied+1, m.state,
			systemBase, relationSnapshots, admissionClock, &m.commandPlanScratch, &m.intentScratch,
		)
		if planErr != nil {
			if errors.Is(planErr, ErrAdmissionBound) {
				return planErr
			}
			return m.fail(planErr)
		}
		if transactionPlan.command.refusal != nil {
			return transactionPlan.command.refusal
		}
		// A direct apply that would only cast the drain's no vote is refused
		// before proposal: nothing enters the log, so an exclusive drain
		// (schema DDL, topology step) keeps the exact applied cut it fenced,
		// and the proposer retries the same request once the drain ends.
		// Apply still records the vote for an entry proposed before the drain.
		if transactionPlan.drainVote && !transactionPlan.command.exactDuplicate {
			return ErrRouteGateDraining
		}
		if transactionPlan.command.resultCode == ResultStaleFence {
			return ErrStaleCommand
		}
		// A push-abort of a live interactive coordinator would record nothing:
		// refuse it before proposal, as a drain refuses a direct apply.
		if transactionPlan.command.resultCode == ResultTransactionLive {
			return ErrTransactionLive
		}
		// A wrong-shard prepare is a vote, recorded at apply like a rejected
		// one: the group keeps only the vote witness, and the transaction
		// aborts. Refusing it here instead would leave a wave whose keys a
		// topology step moved away from the group (the only way a command
		// under the group's current fences can name a key it does not own)
		// with no answer at all.
		if transactionPlan.command.resultCode != ResultApplied &&
			transactionPlan.command.resultCode != ResultTransactionConflict &&
			!transactionRejectedVote(transactionPlan.command.resultCode) &&
			transactionPlan.command.resultCode != ResultWrongShard &&
			transactionPlan.command.resultCode != ResultIntentBusy &&
			transactionPlan.command.resultCode != ResultTransactionReclaimed {
			return ErrAdmissionBound
		}
		next, stateErr := m.hypotheticalTransactionState(command, transactionPlan)
		if stateErr != nil {
			return m.fail(stateErr)
		}
		return m.checkTransitionCapacityWithCaptureRows(
			next, transactionPlan.command.changes, transactionPlan.command, 0,
			capacityRows{rows: transactionPlan.rows},
		)
	}
	m.admitting, m.admissionClock = true, leaderClock
	plan, planErr := m.planBundleCommand(
		command, m.state.Applied+1, m.state.CommitClock.Next(), m.state,
		systemBase, relationSnapshots,
		&m.commandPlanScratch,
	)
	m.admitting, m.admissionClock = false, hlc.Timestamp{}
	if planErr != nil {
		if errors.Is(planErr, ErrAdmissionBound) {
			return planErr
		}
		return m.fail(planErr)
	}
	switch {
	case plan.conflict:
		return &RequestConflictError{Key: plan.sessionDigest}
	case plan.refusal != nil:
		return plan.refusal
	case plan.exactDuplicate:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.release:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultStaleFence:
		// A catalog write can lose admission to the membership change it is
		// coordinating. Commit only its already-planned failure completion so
		// an exact unknown retry can settle. The mutation plan remains empty;
		// mutableBindingMatchesState still prevents stale data changes.
		if m.catalogMutationCanSettleStale(command) {
			return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
		}
		return ErrStaleCommand
	case plan.resultCode == ResultSessionRetired:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultSessionOpened:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultSessionRenewed:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultSessionRevoked:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultIntentBusy:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultRouteGate:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode == ResultIndexConflict && command.Kind() == replication.CommandExecutionPin:
		// The pin's state refuses the transition. It is never proposed, and
		// it is named apart from a bound so the proposer re-reads the pin.
		return ErrExecutionPinRefused
	case plan.resultCode == ResultIndexConflict || ResultDataRefusal(plan.resultCode):
		// A data refusal (an insert-only put of a present key, a unique,
		// NOT NULL or type violation) is the same deterministic outcome
		// against applied state as against an in-flight write, and every
		// retry meets it again. Admit it so apply commits the refusal and the
		// writer sees its SQLSTATE instead of a capacity bound.
		//
		// A conditional mutation (compare-and-swap, put-absent-or-equal, a unique
		// global-index locator) that loses against applied state is a
		// definite data outcome, not a capacity refusal. Admit it so apply
		// commits the same IndexConflict completion it commits when the
		// competing write is still in flight at admission: the proposer then
		// sees one answer for one condition, reloads and retries its swap,
		// and an exact retry of this request settles from the retained
		// completion.
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), nil, plan)
	case plan.resultCode != ResultApplied:
		return ErrAdmissionBound
	default:
		return m.checkTransitionCapacity(m.hypotheticalState(command, plan), plan.changes, plan)
	}
}

func (m *Machine) hypotheticalTransactionState(
	command replication.CommandView,
	plan transactionCommandPlan,
) (State, error) {
	meta := raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal}
	next := m.nextState(meta, RecordNormal, m.entryHasher.sum(meta, command.Bytes()))
	if err := applyCommandPlanToState(&next, plan.command); err != nil {
		return State{}, err
	}
	if err := applyTransactionStateDelta(&next, plan.delta); err != nil {
		return State{}, err
	}
	return next, nil
}

func (m *Machine) hypotheticalState(command replication.CommandView, plan commandPlan) State {
	meta := raftmodel.ApplyMeta{Index: m.state.Applied + 1, Term: 1, Type: pb.EntryNormal}
	next := m.nextState(meta, RecordNormal, m.entryHasher.sum(meta, command.Bytes()))
	if err := applyCommandPlanToState(&next, plan); err != nil {
		return State{}
	}
	if err := applyExecutionPinStateDelta(&next, plan.executionPinDelta); err != nil {
		return State{}
	}
	return next
}

func applyCommandPlanToState(next *State, plan commandPlan) error {
	if next == nil {
		return ErrStateCorrupt
	}
	next.DataChainDigest = plan.dataChainDigest
	if plan.stagesRows || len(plan.changes) != 0 {
		next.ContentApplied = next.Applied
	}
	if plan.newSession {
		next.SessionCount++
	}
	if plan.newAuthority {
		next.AuthorityBindingCount++
	}
	if plan.deleteAuthority {
		if !plan.deleteSession || next.AuthorityBindingCount == 0 {
			return ErrSessionCorrupt
		}
		next.AuthorityBindingCount--
	}
	if plan.newPhysicalSlot {
		next.SessionSlotCount++
	}
	if plan.advanceEpoch != 0 {
		next.SessionEpochHighWater = plan.advanceEpoch
	}
	if plan.deleteSession {
		if next.SessionCount == 0 || next.SessionSlotCount < uint64(plan.deleteSlots) {
			return ErrSessionCorrupt
		}
		next.SessionCount--
		next.SessionSlotCount -= uint64(plan.deleteSlots)
	}
	switch plan.lapseRows {
	case 0:
	case 1:
		next.ExecutionSessionLapseCount++
	case -1:
		if next.ExecutionSessionLapseCount == 0 {
			return ErrSessionCorrupt
		}
		next.ExecutionSessionLapseCount--
	default:
		return ErrSessionCorrupt
	}
	if err := applySessionReclaimCounts(next, plan.reclaimCounts); err != nil {
		return err
	}
	return applySessionFenceDelta(next, plan.fenceDelta)
}

func (m *Machine) checkTransition(meta raftmodel.ApplyMeta, kind RecordKind, digest [32]byte) (bool, error) {
	if !m.initialized {
		return false, fmt.Errorf("%w: static bootstrap is not installed", ErrApplySequence)
	}
	if meta.Index == m.state.Applied {
		if m.state.LastKind == kind && m.state.LastEntryType == meta.Type &&
			m.state.LastTerm == meta.Term && m.state.LastEntryDigest == digest {
			return true, nil
		}
		return false, fmt.Errorf("%w: different entry at published index", ErrApplySequence)
	}
	if m.state.Applied == math.MaxUint64-1 || meta.Index != m.state.Applied+1 ||
		meta.Index == math.MaxUint64 || meta.Term < m.state.LastTerm {
		return false, fmt.Errorf("%w: have %d, entry %d", ErrApplySequence, m.state.Applied, meta.Index)
	}
	return false, nil
}

func (m *Machine) nextState(meta raftmodel.ApplyMeta, kind RecordKind, digest [32]byte) State {
	return State{
		Binding: m.binding, Applied: meta.Index, LastTerm: meta.Term,
		LastKind: kind, LastEntryType: meta.Type, LastEntryDigest: digest,
		// ConfState is Machine-owned immutable data. Normal transitions preserve
		// membership, so retain its identity instead of reflect-cloning the same
		// configuration for every admission and apply.
		DataChainDigest: m.state.DataChainDigest, ConfState: m.state.ConfState,
		ApplyContractDigest: m.applyContract,
		ReplicaSetVersion:   m.state.ReplicaSetVersion,
		BootstrapDigest:     m.bootstrapDigest, SnapshotBaseDigest: m.state.SnapshotBaseDigest,
		SessionCount: m.state.SessionCount, SessionSlotCount: m.state.SessionSlotCount,
		SessionEpochHighWater:      m.state.SessionEpochHighWater,
		AuthorityBindingCount:      m.state.AuthorityBindingCount,
		ExecutionSessionLapseCount: m.state.ExecutionSessionLapseCount,
		TransactionControlCount:    m.state.TransactionControlCount,
		ActiveTransactionCount:     m.state.ActiveTransactionCount,
		TransactionPayloadRows:     m.state.TransactionPayloadRows,
		TransactionIntentRows:      m.state.TransactionIntentRows,
		TransactionResidentBytes:   m.state.TransactionResidentBytes,
		RequestLedgerRows:          m.state.RequestLedgerRows,
		RequestLedgerResidentBytes: m.state.RequestLedgerResidentBytes,
		RequestLedgerReservedBytes: m.state.RequestLedgerReservedBytes,
		RequestLedgerAckRows:       m.state.RequestLedgerAckRows,
		RequestLedgerAckBytes:      m.state.RequestLedgerAckBytes,
		ExecutionPinRecordCount:    m.state.ExecutionPinRecordCount,
		ActiveExecutionPinCount:    m.state.ActiveExecutionPinCount,
		ExecutionPinResidentBytes:  m.state.ExecutionPinResidentBytes,
		RelationPlacementDigest:    m.state.RelationPlacementDigest,
		FenceOriginDigest:          m.state.FenceOriginDigest, FenceApplied: m.state.FenceApplied,
		HistoricalFenceCount: m.state.HistoricalFenceCount, HistoricalFenceSlots: m.state.HistoricalFenceSlots,
		UnfencedSessionSlots:    m.state.UnfencedSessionSlots,
		TransitionRefusal:       m.state.TransitionRefusal,
		CommitClock:             entryCommitClock(m.state.CommitClock, meta),
		TransactionReclaimFloor: m.state.TransactionReclaimFloor,
		ContentApplied:          m.state.ContentApplied,
	}
}

// entryCommitClock applies the commit-clock rule for the entry meta names on
// top of prev. A stamp that cannot be resolved, or a saturated clock, leaves
// prev unchanged; persistence then refuses the non-advancing transition.
func entryCommitClock(prev hlc.Timestamp, meta raftmodel.ApplyMeta) hlc.Timestamp {
	stamped := meta.Stamp.Form != raftmodel.EntryStampNone
	var stamp hlc.Timestamp
	if stamped {
		resolved, err := meta.Stamp.Resolve(prev)
		if err != nil {
			return prev
		}
		stamp = resolved
	}
	next, ok := raftmodel.NextCommitClock(prev, stamp, stamped)
	if !ok {
		return prev
	}
	return next
}

// raiseCommitClock lifts next's commit clock to a transaction commit
// timestamp the entry publishes at. The timestamp comes from the command
// bytes, so every replica computes the same clock.
func raiseCommitClock(next *State, commitTimestamp hlc.Timestamp) {
	if next.CommitClock.Less(commitTimestamp) {
		next.CommitClock = commitTimestamp
	}
}

// normalEntryHasher owns the reusable SHA-256 state and fixed framing arrays
// for normalEntryDigest so normal-entry hashing crosses hash.Hash without
// per-entry heap allocations.
type normalEntryHasher struct {
	h      hash.Hash
	header [25]byte
	digest [32]byte
}

func (n *normalEntryHasher) sum(meta raftmodel.ApplyMeta, data []byte) [32]byte {
	if n.h == nil {
		n.h = sha256.New()
	} else {
		n.h.Reset()
	}
	_, _ = n.h.Write(normalEntryDigestDomain)
	binary.LittleEndian.PutUint64(n.header[0:8], meta.Index)
	binary.LittleEndian.PutUint64(n.header[8:16], meta.Term)
	n.header[16] = byte(meta.Type)
	binary.LittleEndian.PutUint64(n.header[17:25], uint64(len(data)))
	_, _ = n.h.Write(n.header[:])
	_, _ = n.h.Write(data)
	_ = n.h.Sum(n.digest[:0])
	return n.digest
}

func normalEntryDigest(meta raftmodel.ApplyMeta, data []byte) [32]byte {
	var hasher normalEntryHasher
	return hasher.sum(meta, data)
}

func configurationEntryDigest(meta raftmodel.ApplyMeta, conf *pb.ConfState) ([32]byte, error) {
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(conf)
	if err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	_, _ = h.Write(configEntryDigestDomain)
	var header [17]byte
	binary.LittleEndian.PutUint64(header[0:8], meta.Index)
	binary.LittleEndian.PutUint64(header[8:16], meta.Term)
	header[16] = byte(meta.Type)
	_, _ = h.Write(header[:])
	writeHashFrame(h, encoded)
	var digest [32]byte
	_ = h.Sum(digest[:0])
	return digest, nil
}

func (m *Machine) captureApplyCut() (durable.DatabaseSnapshot, *durable.Snapshot, *durable.Snapshot, error) {
	return m.captureApplyCutLocked()
}

func (m *Machine) captureApplyCutLocked() (durable.DatabaseSnapshot, *durable.Snapshot, *durable.Snapshot, error) {
	cut, systemSnapshot, relations, err := m.captureBundleApplyCutLocked()
	if err != nil {
		return durable.DatabaseSnapshot{}, nil, nil, err
	}
	return cut, systemSnapshot, relations.values[0].value, nil
}

func (m *Machine) captureBundleApplyCutLocked() (
	durable.DatabaseSnapshot,
	*durable.Snapshot,
	relationPointSnapshots,
	error,
) {
	cut, err := durable.SnapshotTables(m.members)
	if err != nil {
		return durable.DatabaseSnapshot{}, nil, relationPointSnapshots{}, err
	}
	systemSnapshot, snapshots, err := m.bundleSnapshotsFromCutLocked(&cut)
	if err != nil {
		return durable.DatabaseSnapshot{}, nil, relationPointSnapshots{},
			errors.Join(err, cut.Close())
	}
	return cut, systemSnapshot, snapshots, nil
}

// liveBundleApplyCutLocked is an ephemeral cut under m.mu. The machine is
// the only table writer and completes planning before publication, so
// points and synchronous scans see one applied state without materializing
// physical roots. Detached/exported snapshots use captureBundleApplyCutLocked.
func (m *Machine) liveBundleApplyCutLocked() (pointSnapshot, relationPointSnapshots) {
	var relations relationPointSnapshots
	relations.count = uint16(len(m.relations))
	for i := range m.relations {
		relations.values[i].live = m.relations[i].target.Table
	}
	return pointSnapshot{live: m.system.Table}, relations
}

func (m *Machine) bundleSnapshotsFromCutLocked(
	cut *durable.DatabaseSnapshot,
) (*durable.Snapshot, relationPointSnapshots, error) {
	if cut == nil {
		return nil, relationPointSnapshots{}, ErrInconsistentSnapshot
	}
	systemSnapshot, systemOK := cut.TableHandle(m.system.Table)
	if !systemOK || systemSnapshot == nil {
		return nil, relationPointSnapshots{}, ErrInconsistentSnapshot
	}
	var snapshots relationPointSnapshots
	snapshots.count = uint16(len(m.relations))
	for i := range m.relations {
		snapshot, ok := cut.TableHandle(m.relations[i].target.Table)
		if !ok || snapshot == nil {
			return nil, relationPointSnapshots{}, ErrInconsistentSnapshot
		}
		snapshots.values[i] = pointSnapshot{value: snapshot}
	}
	return systemSnapshot, snapshots, nil
}

func (m *Machine) openedBundleImageCurrent() bool {
	if m.openedImageDigest == ([sha256.Size]byte{}) ||
		m.openedImageGeneration == 0 || len(m.relations) == 0 {
		return false
	}
	for i := range m.relations {
		relation := &m.relations[i]
		if relation.openedImage == ([sha256.Size]byte{}) || relation.openedGen == 0 ||
			relation.target.Table.Generation() != relation.openedGen {
			return false
		}
	}
	return true
}

func (m *Machine) catalogMutationCanSettleStale(command replication.CommandView) bool {
	b := m.binding
	return command.Kind() == replication.CommandMutationBatch && command.AuthorityClass == replication.CommandAuthorityTopology &&
		bytes.Equal(command.Distribution, []byte("catalog")) && bytes.Equal(command.Shard, []byte("controlplane")) &&
		command.ActivePolicyGeneration == b.ActivePolicyGeneration && command.ProtectionEpoch == b.ProtectionEpoch &&
		command.SchemaGeneration == b.SchemaGeneration && command.ReplicaSetVersion <= m.state.ReplicaSetVersion &&
		command.OwnershipEpoch <= b.OwnershipEpoch && command.RoutingVersion <= b.RoutingVersion && command.RouteGeneration <= b.RouteGeneration
}

// certifyFirstStateLocked makes the machine's first state durable in its
// checkpoint group. A restart qualifies its log against an initialized apply
// cut, so initialization cannot be left to whichever later operation happens
// to checkpoint the group.
func (m *Machine) certifyFirstStateLocked() error {
	if m.checkpointGroup == nil {
		return nil
	}
	if err := m.checkpointGroup.CertifyVisible(); err != nil {
		return m.fail(err)
	}
	return nil
}
