package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/jsoncmp"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var (
	normalEntryDigestDomain = []byte("vibedb/replicated-state/normal-entry\x00")
	configEntryDigestDomain = []byte("vibedb/replicated-state/config-entry\x00")
	errStopSessionPrefix    = errors.New("replicatedstate: stop session-prefix probe")
	errPastRangePrefix      = errors.New("replicatedstate: past range prefix")
)

type commandPlan struct {
	command               replication.CommandView
	authorityDigest       [32]byte
	authorityKey          [33]byte
	authorityRecord       []byte
	sessionDigest         [32]byte
	sessionKey            [33]byte
	slotKey               [35]byte
	sessionRecord         []byte
	slotRecord            []byte
	routeGateResultKey    [routeGateResultKeyBytes]byte
	routeGateResult       []byte
	routeGateCommand      routegate.Command
	routeGateApply        bool
	routeGateRows         []routeGateRowMutation
	routeGateOutcome      routegate.Outcome
	changes               []finalMutation
	systemRows            []transactionRowMutation
	executionPinDelta     executionPinStateDelta
	fenceDelta            sessionFenceDelta
	relations             []plannedRelationChanges
	dataChainDigest       [32]byte
	resultCode            uint32
	affectedRows          int64
	refusal               error
	refusalDetail         MutationRefusal
	hasRefusalDetail      bool
	writeSession          bool
	splitCaptureActivated bool
	splitCaptureRetired   bool
	writeAuthority        bool
	deleteAuthority       bool
	writeSlot             bool
	newSession            bool
	newAuthority          bool
	newPhysicalSlot       bool
	advanceEpoch          uint64
	deleteSession         bool
	deleteSlots           uint16
	release               bool
	exactDuplicate        bool
	conflict              bool
	// stagesRows marks an entry that State.ContentApplied counts.
	stagesRows bool
	// holdsExecutionPin marks an applied pin command whose lease names the
	// proposing execution session as holder.
	holdsExecutionPin bool
	// reclaimVictims are other sessions this entry deletes whole: the
	// previous holder of a pin, or lapsed sessions an Open reclaims.
	reclaimVictims     [maxLapsedReclaimsPerOpen]sessionReclaimVictim
	reclaimVictimCount int
	reclaimCounts      sessionReclaimCounts
	// lapseRows is the change this entry makes to the proposing session's
	// own execution-session lapse row: +1 written, -1 deleted.
	lapseRows int
}

type routeGateRowMutation struct {
	key    []byte
	value  []byte
	delete bool
}

func planRouteGateRows(
	current *routegate.Machine,
	command routegate.Command,
	outcome routegate.Outcome,
) ([]routeGateRowMutation, error) {
	if current == nil || !outcome.Mutated {
		return nil, ErrStateCorrupt
	}
	head, err := routegate.AppendHead(make([]byte, 0, routegate.HeadBytes), outcome.Status)
	if err != nil {
		return nil, err
	}
	rows := make([]routeGateRowMutation, 0, 2)
	rows = append(rows, routeGateRowMutation{key: routeGateHeadKey, value: head})
	switch command.Operation {
	case routegate.OperationBeginExclusive, routegate.OperationReleaseExclusive:
	case routegate.OperationCompactReleased:
		identity, found := current.CompactCandidate()
		if !found {
			break
		}
		key, keyErr := routeGatePinStorageKey(identity)
		if keyErr != nil {
			return nil, keyErr
		}
		rows = append(rows, routeGateRowMutation{
			key: append([]byte(nil), key[:]...), delete: true,
		})
	default:
		return nil, ErrStateCorrupt
	}
	return rows, nil
}

type plannedRelationChanges struct {
	ordinal uint16
	start   uint32
	end     uint32
}

type relationPointSnapshots struct {
	values [replication.MaxRelationsPerBundle]pointSnapshot
	count  uint16
}

// commandPlanScratch is optional caller-owned storage for the bounded raw
// records a plan reads and emits. A batch plan is consumed into its logical
// overlays before the next call reuses these buffers. Singleton planning passes
// nil and retains its existing ownership behavior.
type commandPlanScratch struct {
	authorityRead   []byte
	authorityRecord []byte
	sessionRead     []byte
	slotRead        []byte
	// decodeRead and fixedDecode are used only by CompletionLookupWorkspace,
	// where sessionRead/slotRead alias fixed-capacity arrays and front-compressed
	// point reads decode transiently into decodeRead before copying into them.
	decodeRead                []byte
	fixedDecode               bool
	sessionRecord             []byte
	slotRecord                []byte
	currentValue              []byte
	descriptors               []mutationValueDescriptor
	transactionPayloads       [replication.MaxRelationsPerBundle]TransactionRelationPayloadView
	transactionRelationRecord [replication.MaxRelationsPerBundle][]byte
	transactionPayloadsUsed   int
	transactionRelationUsed   int
	transactionControlRead    []byte
	transactionControlRecord  []byte
	transactionControlKey     [transactionControlStorageKeyBytes]byte
	transactionCommandScopes  []distributedtxn.IntentScope
	transactionControlScopes  []distributedtxn.IntentScope
	transactionRows           []transactionRowMutation
	// logicalValueReads counts mutation before-value reads in the current
	// physical batch. It is retained only as bounded qualification telemetry.
	logicalValueReads uint32
	// physicalBaseValueReads is the subset served by the initial durable user
	// snapshot rather than the in-memory overlay. It proves planning does not
	// reread base values while still counting logical overlay dependencies.
	physicalBaseValueReads uint32
	// logicalValueHashes counts changed, found before-values reduced to fixed
	// descriptors. Equal puts and rejected/no-op mutations must leave it zero.
	logicalValueHashes uint32
	// logicalAfterValueHashes counts changed put values reduced to fixed
	// descriptors. The outer transition digest and overlay consume that one
	// descriptor without hashing command bytes again.
	logicalAfterValueHashes    uint32
	hybridClassificationPasses uint32
	hybridDescriptorRereads    uint32
	// beforeImages stages each described before-image while the normal
	// batch's machine has an armed as-of window; nil otherwise.
	beforeImages      *beforeImageStaging
	refusal           MutationRefusal
	hasRefusal        bool
	captureReturnDocs bool
	returnDocOverflow bool
	returnDocCount    uint16
	returnDocBuf      []byte
}

func resetRetainedBytes(buf []byte, maxRetained int) []byte {
	if cap(buf) > maxRetained {
		return nil
	}
	return buf[:0]
}

func (s *commandPlanScratch) begin() {
	if s != nil {
		s.currentValue = s.currentValue[:0]
		s.descriptors = s.descriptors[:0]
		s.refusal.Reset()
		s.hasRefusal = false
		s.returnDocOverflow = false
		s.returnDocCount = 0
		s.returnDocBuf = s.returnDocBuf[:0]
	}
}

func (s *commandPlanScratch) recordReturnDoc(relation uint16, rowIndex uint32, doc []byte) {
	if s == nil || !s.captureReturnDocs || s.returnDocOverflow {
		return
	}
	next, count, ok := raftmodel.AppendReturnDocEntry(s.returnDocBuf, s.returnDocCount, relation, rowIndex, doc)
	if !ok {
		s.returnDocOverflow = true
		s.returnDocCount = 0
		s.returnDocBuf = s.returnDocBuf[:0]
		return
	}
	s.returnDocBuf = next
	s.returnDocCount = count
}

func (s *commandPlanScratch) release() {
	if s == nil {
		return
	}
	// Non-pointer byte and value-descriptor buffers only reset length (or drop
	// to nil if oversized) without zeroing backing arrays. Pointer-bearing
	// slices/arrays (transactionPayloads, transactionRows, beforeImages) are
	// explicitly cleared for GC safety.
	s.sessionRead = resetRetainedBytes(s.sessionRead, maxNormalBatchRetainedBufferBytes)
	s.authorityRead = resetRetainedBytes(s.authorityRead, maxNormalBatchRetainedBufferBytes)
	s.authorityRecord = resetRetainedBytes(s.authorityRecord, maxNormalBatchRetainedBufferBytes)
	s.slotRead = resetRetainedBytes(s.slotRead, maxNormalBatchRetainedBufferBytes)
	s.decodeRead = resetRetainedBytes(s.decodeRead, maxNormalBatchRetainedBufferBytes)
	s.fixedDecode = false
	s.sessionRecord = resetRetainedBytes(s.sessionRecord, maxNormalBatchRetainedBufferBytes)
	s.slotRecord = resetRetainedBytes(s.slotRecord, maxNormalBatchRetainedBufferBytes)
	s.currentValue = resetRetainedBytes(s.currentValue, maxNormalBatchRetainedBufferBytes)
	s.returnDocBuf = resetRetainedBytes(s.returnDocBuf, raftmodel.MaxNormalApplyReturnDocsBytes)
	s.returnDocCount = 0
	s.returnDocOverflow = false
	s.captureReturnDocs = false
	if cap(s.descriptors) > maxNormalBatchRetainedOverlayEntries {
		s.descriptors = nil
	} else {
		s.descriptors = s.descriptors[:0]
	}
	if s.transactionPayloadsUsed > 0 {
		clear(s.transactionPayloads[:s.transactionPayloadsUsed])
		s.transactionPayloadsUsed = 0
	}
	if s.transactionRelationUsed > 0 {
		for index := 0; index < s.transactionRelationUsed; index++ {
			s.transactionRelationRecord[index] = resetRetainedBytes(
				s.transactionRelationRecord[index], maxNormalBatchRetainedBufferBytes,
			)
		}
		s.transactionRelationUsed = 0
	}
	s.transactionControlRead = resetRetainedBytes(
		s.transactionControlRead, maxNormalBatchRetainedBufferBytes,
	)
	s.transactionControlRecord = resetRetainedBytes(
		s.transactionControlRecord, maxNormalBatchRetainedBufferBytes,
	)
	if len(s.transactionRows) != 0 {
		clear(s.transactionRows)
		s.transactionRows = s.transactionRows[:0]
	}
	if cap(s.transactionRows) > maxNormalBatchRetainedOverlayEntries {
		s.transactionRows = nil
	}
	if cap(s.transactionCommandScopes) > distributedtxn.MaxIntentScopes {
		s.transactionCommandScopes = nil
	} else {
		s.transactionCommandScopes = s.transactionCommandScopes[:0]
	}
	if cap(s.transactionControlScopes) > distributedtxn.MaxIntentScopes {
		s.transactionControlScopes = nil
	} else {
		s.transactionControlScopes = s.transactionControlScopes[:0]
	}
	s.beforeImages = nil
	s.refusal.Reset()
	s.hasRefusal = false
}

func (s *commandPlanScratch) ensureTransactionCommandScopes() []distributedtxn.IntentScope {
	if cap(s.transactionCommandScopes) < distributedtxn.MaxIntentScopes {
		s.transactionCommandScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		s.transactionCommandScopes = s.transactionCommandScopes[:distributedtxn.MaxIntentScopes]
	}
	return s.transactionCommandScopes
}

func (s *commandPlanScratch) ensureTransactionControlScopes() []distributedtxn.IntentScope {
	if cap(s.transactionControlScopes) < distributedtxn.MaxIntentScopes {
		s.transactionControlScopes = make([]distributedtxn.IntentScope, distributedtxn.MaxIntentScopes)
	} else {
		s.transactionControlScopes = s.transactionControlScopes[:distributedtxn.MaxIntentScopes]
	}
	return s.transactionControlScopes
}

func (s *commandPlanScratch) appendSessionRecord(
	record SessionRecord,
) ([]byte, error) {
	if s == nil {
		return AppendSessionRecord(nil, record)
	}
	encoded, err := AppendSessionRecord(s.sessionRecord[:0], record)
	if err == nil {
		s.sessionRecord = encoded
	}
	return encoded, err
}

func (s *commandPlanScratch) appendAuthorityBinding(
	tenant []byte, clientID replication.ID128, class replication.CommandAuthorityClass,
) ([]byte, error) {
	if s == nil {
		return AppendAuthorityBinding(nil, tenant, clientID, class)
	}
	encoded, err := AppendAuthorityBinding(s.authorityRecord[:0], tenant, clientID, class)
	if err == nil {
		s.authorityRecord = encoded
	}
	return encoded, err
}

func (s *commandPlanScratch) appendSessionSlot(
	slot SessionSlot,
) ([]byte, error) {
	if s == nil {
		return AppendSessionSlot(nil, slot)
	}
	encoded, err := AppendSessionSlot(s.slotRecord[:0], slot)
	if err == nil {
		s.slotRecord = encoded
	}
	return encoded, err
}

// errSchemaTransitionDeferred is preallocated so a held source machine can be
// polled without allocating. It satisfies both ErrSchemaTransitionPending and
// raftmodel.ErrApplyDeferred.
var errSchemaTransitionDeferred = fmt.Errorf("%w: %w", ErrSchemaTransitionPending, raftmodel.ErrApplyDeferred)

// deferrableAfterSchemaTransition reports whether a fenced source may defer,
// rather than refuse, the next committed entry; the activated target then
// applies it at the same index. Two kinds of normal entry qualify, right after
// the applied transition. One without a command (a new leader's empty entry or
// a clock tick) carries no replicated intent the source could misjudge. A
// further schema transition is another copy of the applied one, proposed again
// because its proposer could not see it commit; the target refuses it, as it
// cites the old schema. Every other entry still fails as
// ErrSchemaTransitionPending.
func (m *Machine) deferrableAfterSchemaTransition(meta raftmodel.ApplyMeta, data []byte) bool {
	return m.schemaTransitioned && m.poisonError() == nil && (len(data) == 0 || IsSchemaTransition(data)) &&
		meta.Type == pb.EntryNormal && meta.Term != 0 && meta.Term != math.MaxUint64 &&
		meta.Term >= m.state.LastTerm && m.state.LastKind == RecordSchema &&
		m.state.Applied != math.MaxUint64 && meta.Index == m.state.Applied+1
}

// ApplyNormal implements raftmodel.StateMachine.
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
	plan, planErr := m.planBundleCommand(
		command, meta.Index, entryCommitClock(m.state.CommitClock, meta), m.state,
		systemSnapshot, relationSnapshots,
		nil,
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
	if err := m.persistTransitionRows(next, plan.changes, plan, plan.systemRows); err != nil {
		m.recordFailedPersistFault(plan, next, meta.Index)
		return raftmodel.Publication{}, m.fail(err)
	}
	if window := m.beforeImages; window != nil {
		m.recordBeforeImages(window, plan, next.CommitClock, next.CommitClock, meta.Index)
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
func (m *Machine) ApplyConfiguration(meta raftmodel.ApplyMeta, conf *pb.ConfState) (raftmodel.Publication, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	if (meta.Type != pb.EntryConfChange && meta.Type != pb.EntryConfChangeV2) ||
		meta.Term == 0 || meta.Term == math.MaxUint64 {
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: invalid configuration metadata", ErrApplySequence))
	}
	if err := raftmodel.ValidateConfState(conf, meta.Index); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	digest, err := configurationEntryDigest(meta, conf)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	replay, err := m.checkTransition(meta, RecordConfiguration, digest)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if replay {
		if !proto.Equal(m.state.ConfState, conf) {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: replay ConfState mismatch", ErrApplySequence))
		}
		return clonePublication(m.publication), nil
	}
	next := m.nextState(meta, RecordConfiguration, digest)
	next.ConfState = cloneConfState(conf)
	next.ReplicaSetVersion = meta.Index
	if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if err := m.drainRetiredCaptureStepLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	return clonePublication(m.publication), nil
}

// InstallSnapshot implements raftmodel.StateMachine. The index-one bootstrap
// initializes an empty store. A newer certificate may only bind an already
// staged, fully validated candidate at the exact same publication; table
// rows are never carried or rewritten through Raft snapshot data.
func (m *Machine) InstallSnapshot(snapshot *pb.Snapshot) (raftmodel.Publication, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	encoded, digest, bootstrapErr := validateBootstrap(snapshot)
	if bootstrapErr == nil && digest == m.bootstrapDigest && bytes.Equal(encoded, m.bootstrap) {
		if m.initialized {
			if m.state.Applied == 1 && m.state.LastKind == RecordStaticSnapshot &&
				m.state.LastTerm == 1 && m.state.LastEntryDigest == m.bootstrapDigest &&
				m.state.SnapshotBaseDigest == m.bootstrapDigest &&
				proto.Equal(m.state.ConfState, snapshot.GetMetadata().GetConfState()) {
				return clonePublication(m.publication), nil
			}
			return raftmodel.Publication{}, m.fail(ErrStaticSnapshotOnly)
		}
		next := State{
			Binding: m.binding, Applied: 1, LastTerm: 1,
			LastKind: RecordStaticSnapshot, LastEntryType: pb.EntryNormal,
			LastEntryDigest: m.bootstrapDigest, DataChainDigest: m.state.DataChainDigest,
			ApplyContractDigest: m.applyContract,
			ConfState:           cloneConfState(snapshot.GetMetadata().GetConfState()),
			ReplicaSetVersion:   1, BootstrapDigest: m.bootstrapDigest,
			SnapshotBaseDigest: m.bootstrapDigest, ContentApplied: 1,
		}
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.retiredTransactions.reset(nil)
		return clonePublication(m.publication), nil
	}

	certificate, certificateErr := OpenSnapshotBase(snapshot)
	if certificateErr != nil {
		return raftmodel.Publication{}, m.fail(errors.Join(ErrStaticSnapshotOnly, certificateErr))
	}
	certBootstrap, certBootstrapDigest, err := validateBootstrap(certificate.StaticBootstrap)
	if err != nil || certBootstrapDigest != m.bootstrapDigest ||
		!bytes.Equal(certBootstrap, m.bootstrap) || !m.initialized ||
		certificate.Manifest.State.Binding != m.binding ||
		certificate.Manifest.State.BootstrapDigest != m.bootstrapDigest ||
		!equalStateExceptSnapshotBaseDigest(certificate.Manifest.State, m.state) {
		certified := certificate.Manifest.State
		return raftmodel.Publication{}, m.fail(fmt.Errorf(
			"%w: applied state: checkpoint at index %d term %d schema %d, replica at index %d term %d schema %d", ErrSnapshotBase,
			certified.Applied, certified.LastTerm, certified.Binding.SchemaGeneration,
			m.state.Applied, m.state.LastTerm, m.state.Binding.SchemaGeneration))
	}
	if certificate.Manifest.Bundle {
		if !m.bundleSnapshotManifestMatches(certificate.Manifest) {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: tables or row counts", ErrSnapshotBase))
		}
	} else if len(m.relations) != 1 ||
		!bytes.Equal(certificate.Manifest.UserTable, []byte(m.userName)) ||
		certificate.Manifest.UserRows != m.user.Table.Len() {
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: table or row count", ErrSnapshotBase))
	}
	// A schema build and its cleanup write the capture table on each replica
	// without a log entry, so its rows can change while Applied stays at the
	// base. They are only compared until the base is bound.
	if m.state.SnapshotBaseDigest != certificate.Digest {
		if err := m.verifySnapshotBaseCapture(certificate.Manifest); err != nil {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("capture rows: %w", err))
		}
	}
	imageDigest, imageErr := m.snapshotBaseImageDigest()
	if imageErr != nil || certificate.Manifest.ImageDigest != imageDigest {
		return raftmodel.Publication{}, m.fail(errors.Join(fmt.Errorf("%w: table rows", ErrSnapshotBase), imageErr))
	}
	switch m.state.SnapshotBaseDigest {
	case certificate.Digest:
		return clonePublication(m.publication), nil
	case certificate.Manifest.State.SnapshotBaseDigest:
		next := cloneState(m.state)
		next.SnapshotBaseDigest = certificate.Digest
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.resetBeforeImages()
		return clonePublication(m.publication), nil
	default:
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: previous checkpoint", ErrSnapshotBase))
	}
}

func (m *Machine) verifySnapshotBaseCapture(manifest SnapshotArtifactManifest) error {
	capture := m.reservedCaptureTarget.Table
	if capture == nil {
		wantDigest := snapshotArtifactEmptyCaptureImageDigest()
		if manifest.Bundle && manifest.TargetChunkBytes == 0 {
			wantDigest = [sha256.Size]byte{}
		}
		if manifest.CaptureRows != 0 || manifest.CaptureImageDigest != wantDigest {
			return ErrSnapshotBase
		}
		return nil
	}
	if manifest.CaptureImageDigest == ([sha256.Size]byte{}) {
		return ErrSnapshotBase
	}
	snapshot, err := capture.Snapshot()
	if err != nil {
		return err
	}
	rows := snapshot.Len()
	digest, digestErr := snapshotArtifactOpaqueImageDigest(snapshot)
	closeErr := snapshot.Close()
	if digestErr != nil || closeErr != nil || rows != manifest.CaptureRows ||
		digest != manifest.CaptureImageDigest {
		return errors.Join(ErrSnapshotBase, digestErr, closeErr)
	}
	return nil
}

func (m *Machine) snapshotBaseImageDigest() ([32]byte, error) {
	if m == nil || m.user.Table == nil {
		return [32]byte{}, ErrSnapshotBase
	}
	if m.openedImageApplied == m.state.Applied && m.openedBundleImageCurrent() {
		return m.openedImageDigest, nil
	}
	if len(m.relations) == 1 {
		currentGeneration := m.user.Table.Generation()
		snapshot, err := m.user.Table.Snapshot()
		if err != nil {
			return [32]byte{}, err
		}
		generation := snapshot.Generation()
		digest, scanErr := canonicalImageDigest(
			m.userName, m.user.Validation, m.user.ValidationDigest,
			m.user.Validator, snapshot, nil,
		)
		closeErr := snapshot.Close()
		if scanErr != nil || closeErr != nil || generation == 0 ||
			m.user.Table.Generation() != generation || currentGeneration != generation {
			return [32]byte{}, errors.Join(ErrInconsistentSnapshot, scanErr, closeErr)
		}
		m.openedImageDigest = digest
		m.openedImageApplied = m.state.Applied
		m.openedImageGeneration = generation
		m.relations[0].openedImage = digest
		m.relations[0].openedApplied = m.state.Applied
		m.relations[0].openedGen = generation
		return digest, nil
	}
	cut, err := durable.SnapshotTables(m.members)
	if err != nil {
		return [32]byte{}, err
	}
	relationImages := make([]SnapshotArtifactRelation, len(m.relations))
	var relationGenerations [replication.MaxRelationsPerBundle]uint64
	var scanErr error
	for i := range m.relations {
		relation := &m.relations[i]
		snapshot, ok := cut.Table(relation.name)
		if !ok || snapshot == nil || snapshot.Generation() == 0 {
			scanErr = ErrInconsistentSnapshot
			break
		}
		digest, digestErr := canonicalImageDigest(
			relation.name, relation.target.Validation, relation.target.ValidationDigest,
			relation.target.Validator, snapshot, nil,
		)
		if digestErr != nil {
			scanErr = digestErr
			break
		}
		relationImages[i] = SnapshotArtifactRelation{
			Relation: relation.id, Kind: relation.kind,
			Table: []byte(relation.name), Rows: snapshot.Len(), ImageDigest: digest,
		}
		relationGenerations[i] = snapshot.Generation()
	}
	closeErr := cut.Close()
	if scanErr != nil || closeErr != nil {
		return [32]byte{}, errors.Join(ErrInconsistentSnapshot, scanErr, closeErr)
	}
	digest := canonicalBundleImageDigest(relationImages)
	for i := range m.relations {
		m.relations[i].openedImage = relationImages[i].ImageDigest
		m.relations[i].openedGen = relationGenerations[i]
		m.relations[i].openedApplied = m.state.Applied
	}
	m.openedImageDigest = digest
	m.openedImageApplied = m.state.Applied
	m.openedImageGeneration = m.relations[0].openedGen
	return digest, nil
}

func (m *Machine) bundleSnapshotManifestMatches(manifest SnapshotArtifactManifest) bool {
	if !manifest.Bundle || manifest.RelationManifestDigest != m.manifestDigest ||
		len(manifest.Relations) != len(m.relations) || len(m.relations) == 0 ||
		!bytes.Equal(manifest.UserTable, []byte(m.relations[0].name)) {
		return false
	}
	var rows uint64
	for i := range m.relations {
		want := &m.relations[i]
		got := &manifest.Relations[i]
		if got.Relation != want.id || got.Kind != want.kind ||
			!bytes.Equal(got.Table, []byte(want.name)) ||
			got.Rows != want.target.Table.Len() || rows > math.MaxUint64-got.Rows {
			return false
		}
		rows += got.Rows
	}
	return rows == manifest.UserRows &&
		manifest.SystemRows == m.system.Table.Len()
}

// AdmitCommand performs the complete non-reserving pre-proposal check.
// Serving remains forbidden because a successful return does not reserve the
// proved storage for the future committed entry. It is AdmitCommandAt with no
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

func (m *Machine) planCommand(
	command replication.CommandView,
	applied uint64,
	state State,
	systemSnapshot, userSnapshot pointSnapshot,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	var relations relationPointSnapshots
	relations.count = 1
	relations.values[0] = userSnapshot
	return m.planBundleCommand(
		command, applied, state.CommitClock.Next(), state, systemSnapshot, relations, scratch,
	)
}

// clock is the commit clock after the applying entry; only execution-pin
// commands consult it.
func (m *Machine) planBundleCommand(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	plan, err := m.planBundleCommandUnaccounted(command, applied, clock, state, systemSnapshot, relationSnapshots, scratch)
	if err != nil {
		return plan, err
	}
	return accountSessionFencePlan(state, systemSnapshot, plan)
}

func (m *Machine) planBundleCommandUnaccounted(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	relationSnapshots relationPointSnapshots,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	scratch.begin()
	m.canonicalMutations.begin(command, nil)
	plan := commandPlan{command: command, dataChainDigest: state.DataChainDigest}
	plan.authorityDigest = sessionAuthorityIdentityKey(command.AuthorityClass, command.Tenant, command.ClientID)
	plan.authorityKey = AuthorityBindingStorageKey(plan.authorityDigest)
	bound, authorityFound, err := authorityBindingAt(
		systemSnapshot, plan.authorityKey, scratch,
	)
	if err != nil {
		return commandPlan{}, err
	}
	if authorityFound && (bound.Digest != plan.authorityDigest ||
		!bytes.Equal(bound.Tenant, command.Tenant) || bound.ClientID != command.ClientID ||
		bound.AuthorityClass != command.AuthorityClass) {
		plan.sessionDigest = plan.authorityDigest
		plan.conflict = true
		return plan, nil
	}
	if !authorityFound {
		if err := ensureNoAuthoritySessionRows(
			systemSnapshot, command.Tenant, command.ClientID, m.options.RetryWindow, command.AuthorityClass,
		); err != nil {
			return commandPlan{}, err
		}
	}
	plan.sessionDigest = SessionKey(command.AuthorityClass, command.Tenant, command.ClientID)
	plan.sessionKey = SessionStorageKey(plan.sessionDigest)
	session, found, err := sessionAt(systemSnapshot, plan.sessionKey, scratch)
	if err != nil {
		return commandPlan{}, err
	}
	if found && (session.Digest != plan.sessionDigest ||
		!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID) {
		return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
	}
	if found && session.AuthorityClass != command.AuthorityClass {
		plan.conflict = true
		return plan, nil
	}
	if command.Kind() == replication.CommandSessionOpen {
		plan, err = m.planSessionOpen(
			command, applied, clock, state, systemSnapshot, plan, session, found, scratch,
		)
		if err != nil || plan.resultCode != ResultSessionOpened || authorityFound {
			return plan, err
		}
		plan.authorityRecord, err = scratch.appendAuthorityBinding(
			command.Tenant, command.ClientID, command.AuthorityClass,
		)
		if err != nil {
			return commandPlan{}, err
		}
		plan.writeAuthority, plan.newAuthority = true, true
		return plan, nil
	}
	if command.Kind() == replication.CommandSessionRelease {
		return m.planSessionRelease(command, state, systemSnapshot, plan, session, found)
	}
	logicalDigest := LogicalCommandDigest(command)

	var next SessionRecord
	if !found {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
		if command.ClientEpoch <= state.SessionEpochHighWater {
			plan.refusal = ErrRetryRetired
		} else {
			plan.refusal = ErrSessionEpoch
		}
		return plan, nil
	} else {
		if session.Digest != plan.sessionDigest ||
			!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
			return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
		}
		if session.RetryWindow != m.options.RetryWindow {
			return commandPlan{}, fmt.Errorf("%w: retry-window mismatch", ErrSessionCorrupt)
		}
		switch {
		case command.ClientEpoch < session.ClientEpoch:
			plan.refusal = ErrRetryRetired
			return plan, nil
		case command.ClientEpoch > session.ClientEpoch:
			plan.refusal = ErrSessionEpoch
			return plan, nil
		default:
			if command.ClientSequence <= session.HighSequence {
				if command.ClientSequence <= sessionRetryFloor(session) {
					plan.refusal = ErrRetryRetired
					return plan, nil
				}
				slot := uint16((command.ClientSequence - 1) % uint64(session.RetryWindow))
				plan.slotKey, err = SessionSlotStorageKey(plan.sessionDigest, slot)
				if err != nil {
					return commandPlan{}, err
				}
				existing, slotFound, slotErr := sessionSlotAt(
					systemSnapshot, plan.slotKey, scratch,
				)
				if slotErr != nil {
					return commandPlan{}, slotErr
				}
				if !slotFound || existing.SessionDigest != plan.sessionDigest ||
					existing.Slot != slot || existing.ClientEpoch != command.ClientEpoch ||
					existing.ClientSequence != command.ClientSequence {
					return commandPlan{}, fmt.Errorf("%w: retained slot mismatch", ErrSessionCorrupt)
				}
				if err := validateStoredSessionSlot(state, existing, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
					return commandPlan{}, err
				}
				if err := validateSessionSlotAgainstHeader(session, existing); err != nil {
					return commandPlan{}, err
				}
				if session.RetryHome != command.RetryHome ||
					existing.Fingerprint != command.Fingerprint ||
					existing.LogicalCommandDigest != logicalDigest {
					plan.conflict = true
					return plan, nil
				}
				plan.exactDuplicate = true
				if command.AckThrough > session.AckThrough {
					next = sessionRecord(session)
					next.AckThrough = command.AckThrough
					plan.sessionRecord, err = scratch.appendSessionRecord(next)
					if err != nil {
						return commandPlan{}, err
					}
					plan.writeSession = true
				}
				return plan, nil
			}
			if session.Status == SessionRetired {
				plan.refusal = ErrSessionRetired
				return plan, nil
			}
			if session.HighSequence == math.MaxUint64 ||
				command.ClientSequence != session.HighSequence+1 {
				plan.refusal = ErrSessionSequence
				return plan, nil
			}
			if command.AckThrough < session.AckThrough {
				plan.refusal = ErrSessionAck
				return plan, nil
			}
			if session.RetryHome != command.RetryHome {
				plan.conflict = true
				return plan, nil
			}
			next = sessionRecord(session)
		}
	}

	// Reserve the terminal uint64 value for retirement or revocation. An
	// ordinary command at this sequence could leave an active epoch with no
	// possible successor.
	if command.Kind() != replication.CommandSessionRetire &&
		command.Kind() != replication.CommandSessionRevoke &&
		command.ClientSequence == math.MaxUint64 {
		plan.refusal = ErrSessionSequence
		return plan, nil
	}
	switch command.Kind() {
	case replication.CommandSessionRetire:
		if command.AckThrough != next.HighSequence {
			plan.refusal = ErrSessionAck
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			// The terminal sequence cannot retain a stale completion because that
			// would strand an active epoch at MaxUint64. Leave the session
			// unchanged so the same sequence can be proposed with refreshed
			// mutable fences. The Raft apply position still advances.
			if command.ClientSequence == math.MaxUint64 {
				plan.refusal = ErrStaleCommand
				return plan, nil
			}
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRetired
		}
	case replication.CommandSessionRenew:
		// An execution session's deadline is the replicated lapse rule's
		// alone; a proposer can neither extend nor clear it.
		if command.AuthorityClass == replication.CommandAuthorityExecutionSession ||
			command.ExpectedDeadlineUnixNano != next.LeaseDeadlineUnixNano ||
			command.NextDeadlineUnixNano <= command.ExpectedDeadlineUnixNano {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRenewed
			next.LeaseDeadlineUnixNano = command.NextDeadlineUnixNano
		}
	case replication.CommandSessionRevoke:
		if command.AckThrough != next.HighSequence {
			plan.refusal = ErrSessionAck
			return plan, nil
		}
		if command.AuthorityClass == replication.CommandAuthorityExecutionSession ||
			command.ExpectedDeadlineUnixNano != next.LeaseDeadlineUnixNano {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		if !m.mutableBindingMatchesState(command, state) {
			if command.ClientSequence == math.MaxUint64 {
				plan.refusal = ErrStaleCommand
				return plan, nil
			}
			plan.resultCode = ResultStaleFence
		} else {
			plan.resultCode = ResultSessionRevoked
			next.LeaseDeadlineUnixNano = 0
		}
	case replication.CommandRouteGate:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		gateCommand, openErr := command.OpenRouteGate()
		if openErr != nil || m.routeGate == nil {
			return commandPlan{}, errors.Join(openErr, ErrStateCorrupt)
		}
		busy, err := m.refuseLedgerFreeze(gateCommand, command.AuthorityClass, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
		if busy {
			plan.resultCode = ResultRouteGate
			plan.routeGateCommand = gateCommand
			plan.routeGateOutcome = routegate.Outcome{Reason: routegate.ReasonDrainBusy, Status: m.routeGate.Status()}
			break
		}
		outcome := m.routeGate.Preview(gateCommand)
		if outcome.Reason == routegate.ReasonInvalid {
			return commandPlan{}, ErrStateCorrupt
		}
		plan.resultCode = ResultRouteGate
		plan.routeGateCommand = gateCommand
		plan.routeGateApply = true
		plan.routeGateOutcome = outcome
		if outcome.Mutated {
			plan.routeGateRows, err = planRouteGateRows(m.routeGate, gateCommand, outcome)
			if err != nil {
				return commandPlan{}, err
			}
		}
	case replication.CommandSplitCaptureActivate:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		plan, err = m.planSplitCaptureActivation(plan, command, applied, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
	case replication.CommandSplitCaptureRetire:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		plan, err = m.planSplitCaptureRetire(plan, command, state, systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
	default:
		if !m.mutableBindingMatchesState(command, state) {
			plan.resultCode = ResultStaleFence
			break
		}
		retainedPrune := false
		if command.Kind() == replication.CommandRetainedPrune {
			proof, ok := command.RetainedPruneProof()
			binding := state.Binding
			if !ok || proof.RetainedRange != binding.OwnedRange ||
				proof.OwnershipEpoch != binding.OwnershipEpoch ||
				proof.RoutingVersion != binding.RoutingVersion ||
				proof.RouteGeneration != binding.RouteGeneration {
				plan.resultCode = ResultStaleFence
				break
			}
			retainedPrune = true
		}
		if command.Kind() == replication.CommandExecutionPin {
			var executionErr error
			plan, executionErr = m.planExecutionPinCommand(
				plan, command, applied, clock, state, systemSnapshot,
				next.LeaseDeadlineUnixNano == executionSessionHeldDeadline,
			)
			if executionErr != nil {
				return commandPlan{}, executionErr
			}
			break
		}
		if relationSnapshots.count != uint16(len(m.relations)) {
			return commandPlan{}, ErrInconsistentSnapshot
		}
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
		plan.stagesRows = retainedPrune || command.MutationCount() != 0
		plan.resultCode = ResultApplied
		relationBatches := command.RelationBatches()
		for relationBatches.Next() {
			batch := relationBatches.Batch()
			var (
				blocked  bool
				blockErr error
			)
			if m.checkpointGroup == nil || state.TransactionIntentRows != 0 {
				if batch.IsCompact() {
					blocked, blockErr = m.transactionBatchBlockedCompact(systemSnapshot, batch)
				} else {
					blocked, blockErr = transactionBatchBlocked(systemSnapshot, batch)
				}
				if blockErr != nil {
					return commandPlan{}, blockErr
				}
				if blocked {
					plan.resultCode = ResultIntentBusy
					break
				}
			}
			ordinal := int(batch.Relation) - 1
			if ordinal < 0 || ordinal >= len(m.relations) {
				plan.resultCode = ResultUnknownRelation
				break
			}
			relation := &m.relations[ordinal]
			changes, affectedRows, code, planErr := m.planMutations(
				relation, batch, relationSnapshots.values[ordinal], scratch, retainedPrune,
			)
			if planErr != nil {
				return commandPlan{}, planErr
			}
			if code != ResultApplied {
				plan.resultCode = code
				if scratch != nil && scratch.hasRefusal {
					plan.refusalDetail = scratch.refusal
					plan.hasRefusalDetail = true
				} else if scratch == nil && m.hasLastRefusal {
					plan.refusalDetail = m.lastRefusal
					plan.hasRefusalDetail = true
				}
				break
			}
			if relation.kind == RelationJSON {
				nextAffectedRows, affectedErr := addMutationAffectedRows(
					plan.affectedRows, affectedRows,
				)
				if affectedErr != nil {
					return commandPlan{}, affectedErr
				}
				plan.affectedRows = nextAffectedRows
			}
			if len(changes) == 0 {
				continue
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
			plan.dataChainDigest, planErr = dataChainTransitionDigest(
				m.dataChainHash, plan.dataChainDigest, relation.contract,
				m.bundlePlan[start:], descriptors,
			)
			if planErr != nil {
				return commandPlan{}, planErr
			}
		}
		if plan.resultCode == ResultApplied {
			plan.changes = m.bundlePlan
			plan.relations = m.bundleRelations
		} else {
			clear(m.bundlePlan)
			m.bundlePlan = m.bundlePlan[:0]
			clear(m.bundleRelations)
			m.bundleRelations = m.bundleRelations[:0]
			plan.dataChainDigest = state.DataChainDigest
			plan.affectedRows = 0
		}
	}

	slot := uint16((command.ClientSequence - 1) % uint64(next.RetryWindow))
	plan.slotKey, err = SessionSlotStorageKey(plan.sessionDigest, slot)
	if err != nil {
		return commandPlan{}, err
	}
	if slot >= next.PhysicalSlotCount {
		if slot != next.PhysicalSlotCount {
			return commandPlan{}, fmt.Errorf("%w: noncontiguous physical slot", ErrSessionCorrupt)
		}
		next.PhysicalSlotCount++
		plan.newPhysicalSlot = true
	}
	// A stale route-gate command has a normal stale-fence completion, not a
	// gate outcome. Encoding its zero outcome would turn a deterministic
	// refusal into session corruption during admission and WAL replay.
	if plan.resultCode == ResultRouteGate {
		plan.routeGateResultKey, err = routeGateResultStorageKey(plan.sessionDigest, slot)
		if err != nil {
			return commandPlan{}, err
		}
		plan.routeGateResult, err = appendRouteGateResult(plan.routeGateResult[:0], routeGateResultRecord{
			SessionDigest: plan.sessionDigest, Slot: slot,
			ClientEpoch: command.ClientEpoch, ClientSequence: command.ClientSequence,
			Outcome: plan.routeGateOutcome,
		})
		if err != nil {
			return commandPlan{}, err
		}
	}
	next.HighSequence = command.ClientSequence
	next.AckThrough = command.AckThrough
	if plan.holdsExecutionPin && next.LeaseDeadlineUnixNano != executionSessionHeldDeadline {
		// The session now holds a pin: its lifetime is the pin's, and it no
		// longer lapses on the clock.
		lapse := executionSessionLapseKey(next.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows, newTransactionDelete(bytes.Clone(lapse[:])))
		plan.lapseRows = -1
		next.LeaseDeadlineUnixNano = executionSessionHeldDeadline
	}
	if isSessionTerminalResult(plan.resultCode) {
		next.Status = SessionRetired
	}
	plan.sessionRecord, err = scratch.appendSessionRecord(next)
	if err != nil {
		return commandPlan{}, err
	}
	plan.slotRecord, err = scratch.appendSessionSlot(SessionSlot{
		Slot:                   slot,
		AuthorityClass:         command.AuthorityClass,
		SessionDigest:          plan.sessionDigest,
		ClientEpoch:            command.ClientEpoch,
		ClientSequence:         command.ClientSequence,
		AppliedSequence:        applied,
		Fingerprint:            command.Fingerprint,
		LogicalCommandDigest:   logicalDigest,
		ResultCode:             plan.resultCode,
		AffectedRows:           plan.affectedRows,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion,
		RouteGeneration:        command.RouteGeneration,
	})
	if err != nil {
		return commandPlan{}, err
	}
	plan.writeSession, plan.writeSlot = true, true
	return plan, nil
}

// planSessionOpen is the only path that creates or advances a client session.
// The command deliberately carries epoch zero: ordered apply assigns the Raft
// index as the globally unique shard-local epoch, so concurrent opens never
// race on a caller-guessed H+1 token. Opening contains no user mutations; an
// old open retried after reclamation can therefore create only an empty session.
func (m *Machine) planSessionOpen(
	command replication.CommandView,
	applied uint64,
	clock hlc.Timestamp,
	state State,
	systemSnapshot pointSnapshot,
	plan commandPlan,
	session SessionView,
	found bool,
	scratch *commandPlanScratch,
) (commandPlan, error) {
	logicalDigest := LogicalCommandDigest(command)
	if found {
		if session.Digest != plan.sessionDigest ||
			!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
			return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
		}
		if session.RetryWindow != m.options.RetryWindow || session.PhysicalSlotCount == 0 {
			return commandPlan{}, fmt.Errorf("%w: open session header", ErrSessionCorrupt)
		}
		openKey, err := SessionSlotStorageKey(plan.sessionDigest, 0)
		if err != nil {
			return commandPlan{}, err
		}
		record, slotFound, err := sessionSlotAt(systemSnapshot, openKey, scratch)
		if err != nil {
			return commandPlan{}, err
		}
		if !slotFound || record.SessionDigest != plan.sessionDigest || record.Slot != 0 ||
			record.ClientEpoch != session.ClientEpoch {
			return commandPlan{}, fmt.Errorf("%w: opening slot mismatch", ErrSessionCorrupt)
		}
		if err := validateStoredSessionSlot(state, record, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
			return commandPlan{}, err
		}
		if err := validateSessionSlotAgainstHeader(session, record); err != nil {
			return commandPlan{}, err
		}
		if record.ClientSequence == 1 {
			if record.ResultCode != ResultSessionOpened {
				return commandPlan{}, fmt.Errorf("%w: opening result", ErrSessionCorrupt)
			}
			if session.RetryHome == command.RetryHome &&
				record.Fingerprint == command.Fingerprint &&
				record.LogicalCommandDigest == logicalDigest {
				if sessionRetryFloor(session) >= 1 {
					plan.refusal = ErrRetryRetired
					return plan, nil
				}
				plan.exactDuplicate = true
				return plan, nil
			}
			if session.Status == SessionActive {
				plan.conflict = true
				return plan, nil
			}
		}
		// When the bounded ring has replaced sequence one's physical slot, the
		// Open identity is no longer retained and every possible retry is
		// terminally old. Do not reinterpret the canonical replacement as a
		// live competing Open.
		if record.ClientSequence != 1 && sessionRetryFloor(session) >= 1 {
			plan.refusal = ErrRetryRetired
		} else if session.Status == SessionActive {
			plan.refusal = ErrSessionActive
		} else {
			plan.refusal = ErrSessionRetired
		}
		return plan, nil
	} else {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
	}
	if !m.mutableBindingMatchesState(command, state) {
		// An Open completion carries the mutable fences used to mint its token.
		// Never persist a token whose retained slot would fail the same binding
		// validation on lookup or reopen.
		plan.refusal = ErrStaleCommand
		return plan, nil
	}

	// Apply indices are strictly increasing and never MaxUint64. Using the index
	// as the epoch removes an allocator/reservation round trip while preserving a
	// durable anti-resurrection high-water after the session rows are released.
	if applied == 0 || applied == math.MaxUint64 || applied <= state.SessionEpochHighWater {
		return commandPlan{}, fmt.Errorf("%w: session epoch allocation", ErrApplySequence)
	}
	if found {
		// Every found-session branch above returns. Keep this fail-closed guard at
		// the allocation boundary so later lifecycle edits cannot accidentally
		// account an existing header as a newly created session.
		return commandPlan{}, fmt.Errorf("%w: existing session reached allocation", ErrSessionCorrupt)
	}
	next := SessionRecord{
		Tenant: command.Tenant, ClientID: command.ClientID,
		AuthorityClass: command.AuthorityClass,
		ClientEpoch:    applied, RetryHome: command.RetryHome,
		AckThrough: 0, HighSequence: 1, Status: SessionActive,
		LeaseDeadlineUnixNano: command.NextDeadlineUnixNano,
		RetryWindow:           m.options.RetryWindow, PhysicalSlotCount: 1,
	}
	if command.AuthorityClass == replication.CommandAuthorityExecutionSession {
		// An execution session lapses on the replicated clock until a pin
		// names it as holder; apply, not the proposer, sets the deadline.
		deadline, ok := executionSessionLapseDeadline(clock)
		if !ok {
			plan.refusal = ErrSessionLeaseDeadline
			return plan, nil
		}
		next.LeaseDeadlineUnixNano = deadline
	}
	// An accepted Open first reclaims execution sessions whose lapse deadline
	// this entry's clock has reached, so the bound counts live sessions. Every
	// refusal is decided before or by the bound itself, and a refused Open
	// reclaims nothing.
	reclaimed, err := m.planLapsedExecutionSessionReclaim(systemSnapshot, clock, plan.sessionDigest, plan)
	if err != nil {
		return commandPlan{}, err
	}
	if state.SessionCount-reclaimed.reclaimCounts.sessions >= m.options.MaxSessions {
		admit, err := m.admitOpenAtCapacity(systemSnapshot)
		if err != nil {
			return commandPlan{}, err
		}
		if !admit {
			plan.refusal = ErrAdmissionBound
			return plan, nil
		}
	}
	plan = reclaimed
	if command.AuthorityClass == replication.CommandAuthorityExecutionSession {
		lapse := executionSessionLapseKey(next.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows,
			newTransactionPut(bytes.Clone(lapse[:]), appendExecutionSessionLapseValue(applied)))
		plan.lapseRows = 1
	}
	plan.newSession = true
	plan.slotKey, _ = SessionSlotStorageKey(plan.sessionDigest, 0)
	plan.newPhysicalSlot = true
	plan.sessionRecord, err = scratch.appendSessionRecord(next)
	if err != nil {
		return commandPlan{}, err
	}
	plan.slotRecord, err = scratch.appendSessionSlot(SessionSlot{
		Slot:                   0,
		AuthorityClass:         command.AuthorityClass,
		SessionDigest:          plan.sessionDigest,
		ClientEpoch:            applied,
		ClientSequence:         1,
		AppliedSequence:        applied,
		Fingerprint:            command.Fingerprint,
		LogicalCommandDigest:   logicalDigest,
		ResultCode:             ResultSessionOpened,
		ReplicaSetVersion:      command.ReplicaSetVersion,
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		RoutingVersion:         command.RoutingVersion,
		RouteGeneration:        command.RouteGeneration,
	})
	if err != nil {
		return commandPlan{}, err
	}
	plan.writeSession, plan.writeSlot = true, true
	plan.advanceEpoch = applied
	plan.resultCode = ResultSessionOpened
	return plan, nil
}

// planSessionRelease verifies the exact retired postcondition before removing
// its bounded session image. Release is deliberately not another sequenced
// request: it acknowledges the retained retirement tuple and is idempotent by
// postcondition after the header has disappeared.
func (m *Machine) planSessionRelease(
	command replication.CommandView,
	state State,
	systemSnapshot pointSnapshot,
	plan commandPlan,
	session SessionView,
	found bool,
) (commandPlan, error) {
	plan.release = true
	if !found {
		if err := ensureNoSessionSlots(
			systemSnapshot, plan.sessionDigest, m.options.RetryWindow,
		); err != nil {
			return commandPlan{}, err
		}
		if command.ClientEpoch <= state.SessionEpochHighWater {
			return plan, nil
		}
		plan.release = false
		plan.refusal = ErrSessionEpoch
		return plan, nil
	}
	if session.Digest != plan.sessionDigest ||
		!bytes.Equal(session.Tenant, command.Tenant) || session.ClientID != command.ClientID {
		return commandPlan{}, fmt.Errorf("%w: session-key hash collision", ErrSessionCorrupt)
	}
	if session.RetryWindow != m.options.RetryWindow {
		return commandPlan{}, fmt.Errorf("%w: retry-window mismatch", ErrSessionCorrupt)
	}
	switch {
	case command.ClientEpoch < session.ClientEpoch:
		// A newer epoch at the same stable identity proves the named older epoch
		// was already retired. Never let an old release delete the newer image.
		return plan, nil
	case command.ClientEpoch > session.ClientEpoch:
		plan.release = false
		plan.refusal = ErrSessionEpoch
		return plan, nil
	}
	if session.Status != SessionRetired {
		plan.release = false
		plan.refusal = ErrSessionActive
		return plan, nil
	}
	if command.ClientSequence != session.HighSequence {
		plan.release = false
		plan.refusal = ErrSessionSequence
		return plan, nil
	}
	if command.AckThrough != session.HighSequence-1 {
		plan.release = false
		plan.refusal = ErrSessionAck
		return plan, nil
	}
	retirementSlot := uint16((session.HighSequence - 1) % uint64(session.RetryWindow))
	retirementSeen := false
	retirementMatches := false
	var appliedOrder sessionAppliedOrder
	var seen uint16
	err := systemSnapshot.rangeSessionSlots(plan.sessionDigest, func(key, value []byte) error {
		// The prefix scan is both the validation pass and the extra-slot check:
		// an exact release must account for every physical row before deleting
		// any of them in the later atomic transaction.
		if seen >= session.PhysicalSlotCount {
			return fmt.Errorf("%w: extra release slot", ErrSessionCorrupt)
		}
		wantKey, keyErr := SessionSlotStorageKey(plan.sessionDigest, seen)
		if keyErr != nil {
			return keyErr
		}
		if !bytes.Equal(key, wantKey[:]) {
			return fmt.Errorf("%w: noncontiguous release slot", ErrSessionCorrupt)
		}
		record, openErr := OpenSessionSlot(value)
		if openErr != nil {
			return openErr
		}
		if record.SessionDigest != plan.sessionDigest || record.Slot != seen ||
			record.ClientEpoch != session.ClientEpoch {
			return fmt.Errorf("%w: release slot mismatch", ErrSessionCorrupt)
		}
		if err := validateStoredSessionSlot(state, record, sessionFenceLookup{snapshot: systemSnapshot}); err != nil {
			return err
		}
		if err := validateSessionSlotAgainstHeader(session, record); err != nil {
			return err
		}
		if err := appliedOrder.observe(
			session.HighSequence, session.RetryWindow, record,
		); err != nil {
			return err
		}
		if seen == retirementSlot {
			if record.ClientSequence != session.HighSequence ||
				!isSessionTerminalResult(record.ResultCode) {
				return fmt.Errorf("%w: missing retirement slot", ErrSessionCorrupt)
			}
			retirementMatches = session.RetryHome == command.RetryHome &&
				record.Fingerprint == command.Fingerprint
			retirementSeen = true
		}
		seen++
		return nil
	})
	if err != nil {
		return commandPlan{}, err
	}
	if seen != session.PhysicalSlotCount {
		return commandPlan{}, fmt.Errorf("%w: incomplete release ring", ErrSessionCorrupt)
	}
	if !retirementSeen {
		return commandPlan{}, fmt.Errorf("%w: missing retirement slot", ErrSessionCorrupt)
	}
	if err := appliedOrder.finish(session.HighSequence, session.RetryWindow); err != nil {
		return commandPlan{}, err
	}
	if !retirementMatches {
		plan.release = false
		plan.conflict = true
		return plan, nil
	}
	plan.deleteSession = true
	// A binding lives exactly as long as its session: the identity's next
	// Open binds it again, and the session-epoch high-water, not the
	// binding, refuses every command of the released epoch.
	plan.deleteAuthority = true
	plan.deleteSlots = session.PhysicalSlotCount
	if executionSessionLapses(session.AuthorityClass, session.LeaseDeadlineUnixNano) {
		lapse := executionSessionLapseKey(session.LeaseDeadlineUnixNano, plan.sessionDigest)
		plan.systemRows = append(plan.systemRows, newTransactionDelete(bytes.Clone(lapse[:])))
		plan.lapseRows = -1
	}
	{
		// Route outcomes live beside the retry ring, for every class that
		// orders route gates. They are no longer reachable after exact
		// release and end with the session and its binding.
		for slot := uint16(0); slot < session.RetryWindow; slot++ {
			key, err := routeGateResultStorageKey(plan.sessionDigest, slot)
			if err != nil {
				return commandPlan{}, err
			}
			var buffer [routeGateResultBytes]byte
			raw, found, err := systemSnapshot.appendRaw(buffer[:0], key[:])
			if err != nil {
				return commandPlan{}, err
			}
			if !found {
				continue
			}
			record, err := openRouteGateResult(raw)
			if err != nil || record.SessionDigest != plan.sessionDigest || record.Slot != slot || record.ClientEpoch > session.ClientEpoch || record.ClientSequence > session.HighSequence {
				return commandPlan{}, errors.Join(err, ErrSessionCorrupt)
			}
			plan.routeGateRows = append(plan.routeGateRows, routeGateRowMutation{key: bytes.Clone(key[:]), delete: true})
		}
	}
	return plan, nil
}

func sessionRecord(view SessionView) SessionRecord {
	return SessionRecord{
		Tenant: view.Tenant, ClientID: view.ClientID, ClientEpoch: view.ClientEpoch,
		AuthorityClass: view.AuthorityClass,
		RetryHome:      view.RetryHome, AckThrough: view.AckThrough,
		HighSequence: view.HighSequence, LeaseDeadlineUnixNano: view.LeaseDeadlineUnixNano,
		Status:      view.Status,
		RetryWindow: view.RetryWindow, PhysicalSlotCount: view.PhysicalSlotCount,
	}
}

func sessionRetryFloor(session SessionView) uint64 {
	floor := session.AckThrough
	window := uint64(session.RetryWindow)
	if session.HighSequence > window && session.HighSequence-window > floor {
		floor = session.HighSequence - window
	}
	return floor
}

func (m *Machine) planMutations(
	relation *relationTable,
	batch replication.RelationBatchView,
	snapshot pointSnapshot,
	scratch *commandPlanScratch,
	retainedPrune bool,
) ([]finalMutation, int64, uint32, error) {
	if relation == nil || relation.target.Table == nil {
		return nil, 0, 0, ErrInvalidTable
	}
	target := relation.target
	if cap(m.mutationPlan) == 0 {
		m.mutationPlan = m.mutationInline[:0]
	}
	clear(m.mutationPlan)
	ordered := m.mutationPlan[:0]
	refusal := &m.lastRefusal
	if scratch != nil {
		refusal = &scratch.refusal
		scratch.hasRefusal = false
	} else {
		m.hasLastRefusal = false
	}
	refusal.Reset()
	recordRefusal := func(row uint32, code uint32) (uint32, bool) {
		refusal.Relation = uint16(batch.Relation)
		refusal.RowIndex = row
		refusal.Code = code
		if refusal.SQLState == ([5]byte{}) {
			refusal.SQLState = DefaultSQLState(code)
		}
		if scratch != nil {
			scratch.hasRefusal = true
		} else {
			m.hasLastRefusal = true
		}
		return code, true
	}
	// times is parallel to ordered as far as the last row that carries its
	// statement's times, and empty for a batch without any.
	times := m.mutationTimes[:0]
	defer func() {
		m.mutationPlan = ordered
		clear(times)
		m.mutationTimes = times[:0]
	}()
	isCompact := batch.IsCompact()
	var (
		iterator   replication.MutationIterator
		compactCur *replication.CompactBatchCursor
	)
	if isCompact {
		if m.rmbCursor == nil {
			m.rmbCursor = new(replication.CompactBatchCursor)
		}
		compactCur = m.rmbCursor
		tail, openErr := compactCur.Open(batch.MutationBytes())
		if openErr != nil || len(tail) != 0 || compactCur.Rows() != batch.MutationCount() {
			return nil, 0, 0, replication.ErrCompactBatchCorrupt
		}
		if need := len(m.rmbTimesArena) + batch.MutationCount(); cap(m.rmbTimesArena) < need {
			grown := make([]hlc.StatementTimes, len(m.rmbTimesArena), need)
			copy(grown, m.rmbTimesArena)
			m.rmbTimesArena = grown
		}
	} else {
		iterator = batch.Mutations()
	}
	var ordinal uint16
	for {
		var mutation replication.MutationView
		if isCompact {
			kStart := len(m.rmbKeyArena)
			vStart := len(m.rmbValArena)
			keyDst := m.rmbKeyArena[kStart:kStart]
			valDst := m.rmbValArena[vStart:vStart]
			keyCap := cap(keyDst)
			valCap := cap(valDst)
			mv, ok, decErr := compactCur.NextMutationInto(keyDst, valDst, &m.rmbRowTimes)
			if decErr != nil {
				return nil, 0, 0, decErr
			}
			if !ok {
				break
			}
			if len(mv.Key) <= keyCap {
				m.rmbKeyArena = m.rmbKeyArena[:kStart+len(mv.Key)]
			} else {
				m.rmbKeyArena = append(m.rmbKeyArena, mv.Key...)
			}
			mv.Key = m.rmbKeyArena[kStart:len(m.rmbKeyArena):len(m.rmbKeyArena)]
			if mv.Kind.StoresRow() && len(mv.Value) > 0 {
				if len(mv.Value) <= valCap {
					m.rmbValArena = m.rmbValArena[:vStart+len(mv.Value)]
				} else {
					m.rmbValArena = append(m.rmbValArena, mv.Value...)
				}
				mv.Value = m.rmbValArena[vStart:len(m.rmbValArena):len(m.rmbValArena)]
			}
			if mv.Kind == replication.MutationDeleteDigestEqual ||
				mv.Kind == replication.MutationPutDigestEqual ||
				mv.Kind == replication.MutationCheckDigestEqual {
				cStart := len(m.rmbValArena)
				m.rmbValArena = binary.LittleEndian.AppendUint64(m.rmbValArena, mv.ExpectedValueLength)
				m.rmbValArena = append(m.rmbValArena, mv.ExpectedValueDigest[:]...)
				cEnd := len(m.rmbValArena)
				mv.Compare = m.rmbValArena[cStart:cEnd:cEnd]
			}
			if mv.Times != nil {
				tIdx := len(m.rmbTimesArena)
				m.rmbTimesArena = append(m.rmbTimesArena, *mv.Times)
				mv.Times = &m.rmbTimesArena[tIdx]
			}
			mutation = mv
		} else {
			if !iterator.Next() {
				break
			}
			mutation = iterator.Mutation()
		}
		mutationOrdinal := ordinal
		ordinal++
		if relation.kind == RelationJSON &&
			mutation.Kind != replication.MutationPut &&
			mutation.Kind != replication.MutationPutAbsentOrEqual &&
			mutation.Kind != replication.MutationPutAbsent &&
			mutation.Kind != replication.MutationPutPresent &&
			mutation.Kind != replication.MutationPutIfAbsent &&
			mutation.Kind != replication.MutationPutConflict &&
			mutation.Kind != replication.MutationJSONInt64Delta &&
			mutation.Kind != replication.MutationPutDigestEqual &&
			mutation.Kind != replication.MutationDelete &&
			mutation.Kind != replication.MutationDeleteDigestEqual &&
			!mutation.Kind.Check() ||
			relation.kind == RelationGlobalIndex &&
				mutation.Kind != replication.MutationPutAbsentOrEqual &&
				mutation.Kind != replication.MutationPutDigestEqual &&
				mutation.Kind != replication.MutationDeleteDigestEqual &&
				!mutation.Kind.Check() {
			code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
			return nil, 0, code, nil
		}
		at := -1
		for index := range ordered {
			if bytes.Equal(ordered[index].key, mutation.Key) {
				at = index
				break
			}
		}
		if at >= 0 {
			if mutation.Kind.Check() || ordered[at].condition.check() {
				// A check asserts the key's state before this command. Folding
				// it into another mutation of the same key would change what
				// it asserts, so the pair is invalid caller data.
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
				return nil, 0, code, nil
			}
			if mutation.Kind == replication.MutationPutConflict || ordered[at].condition == mutationPutConflict {
				// SQL cannot update one conflicting row twice in one INSERT.
				// Reject before deduplication could erase an earlier program.
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
				return nil, 0, code, nil
			}
			if relation.kind == RelationGlobalIndex {
				if relation.globalIndex.Unique && !ordered[at].isDelete() &&
					mutation.Kind != replication.MutationDeleteDigestEqual {
					// Two rows of one command claim the same unique entry.
					code, _ := recordRefusal(uint32(mutationOrdinal), ResultUniqueIndexViolation)
					return nil, 0, code, nil
				}
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultIndexConflict)
				return nil, 0, code, nil
			}
			ordered[at].setDelete(mutation.Kind == replication.MutationDelete ||
				mutation.Kind == replication.MutationDeleteDigestEqual)
			ordered[at].value = mutation.Value
			ordered[at].ordinal = mutationOrdinal
			ordered[at].setReturnDoc(mutation.ReturnDoc)
			times = setMutationTimes(times, at, mutation.Times)
			// before temporarily owns fixed conditional command metadata until
			// the snapshot lookup below replaces it with the actual prior value.
			// This keeps the pooled final workspace at three slice headers.
			ordered[at].before = mutation.Compare
			ordered[at].condition = finalMutationCondition(mutation.Kind)
			continue
		}
		value := mutation.Value
		if mutation.Kind == replication.MutationDeleteDigestEqual {
			value = mutation.Compare
		}
		ordered = append(ordered, finalMutation{
			key: mutation.Key, value: value,
			ordinal: mutationOrdinal,
			// A check carries no document, so it is validated like a delete:
			// by key grammar and current ownership only.
			before:    mutation.Compare,
			condition: finalMutationCondition(mutation.Kind),
			flags: finalMutationFlags(
				mutation.Kind == replication.MutationDelete ||
					mutation.Kind == replication.MutationDeleteDigestEqual || mutation.Kind.Check(),
				false, false, mutation.ReturnDoc,
			),
		})
		times = setMutationTimes(times, len(ordered)-1, mutation.Times)
		if len(ordered) > target.Limits.MaxDistinctMutations {
			code, _ := recordRefusal(uint32(mutationOrdinal), ResultTargetBound)
			return nil, 0, code, nil
		}
	}
	rawUpperBytes := 0
	rawUpperExceeds := false
	for _, mutation := range ordered {
		if len(mutation.key) > target.Limits.MaxBatchBytes-rawUpperBytes {
			rawUpperExceeds = true
			break
		}
		rawUpperBytes += len(mutation.key)
		if !mutation.isDelete() && len(mutation.value) > target.Limits.MaxBatchBytes-rawUpperBytes {
			rawUpperExceeds = true
			break
		}
		if !mutation.isDelete() {
			rawUpperBytes += len(mutation.value)
		}
	}
	if rawUpperExceeds && scratch != nil {
		scratch.hybridClassificationPasses++
	}
	stagedBytes := 0
	changes := ordered[:0]
	var affectedRows int64
	for i, mutation := range ordered {
		var written *hlc.StatementTimes
		if i < len(times) {
			written = times[i]
		}
		// A conditional delete carries a fixed length+digest comparison payload
		// in mutation.value. It is command metadata, never a stored document, so
		// only puts are constrained by the target document bound.
		if len(mutation.key) > target.Limits.MaxKeyBytes ||
			!mutation.isDelete() && mutation.condition != mutationPutConflict && len(mutation.value) > target.Limits.MaxDocumentBytes {
			code, _ := recordRefusal(uint32(mutation.ordinal), ResultTargetBound)
			return nil, 0, code, nil
		}
		compare := mutation.before
		current, found, err := snapshot.appendRawForPlan(mutation.key, scratch)
		if err != nil {
			return nil, 0, 0, err
		}
		mutation.setBeforeFound(found)
		if mutation.condition.check() {
			code, checkErr := planMutationCheck(
				relation, mutation, compare, current, found, m.state.Binding.OwnedRange,
			)
			if checkErr != nil || code != ResultApplied {
				if checkErr == nil {
					recordRefusal(uint32(mutation.ordinal), code)
				}
				return nil, 0, code, checkErr
			}
			continue
		}
		conflictMatched := true
		if mutation.condition == mutationPutConflict {
			candidate, program, ok := replication.OpenConflictValue(mutation.value)
			validator, supported := target.Validator.(ConflictMutationValidator)
			if !ok || !supported || target.Validation != ValidationDeterministicMutation {
				return nil, 0, ResultInvalidDocument, nil
			}
			if len(candidate) > target.Limits.MaxDocumentBytes {
				return nil, 0, ResultTargetBound, nil
			}
			candidate, code := m.canonicalMutationValue(candidate)
			if code != ResultApplied {
				return nil, 0, code, nil
			}
			value, matched, validation := validator.MaterializeConflict(mutation.key, candidate, program, current, found, written)
			if validation != MutationValidationAccept {
				code, ok := mutationValidationResult(validation)
				if !ok {
					return nil, 0, 0, fmt.Errorf("%w: conflict validator returned %d", ErrInvalidTable, validation)
				}
				return nil, 0, code, nil
			}
			mutation.value = value
			conflictMatched = matched
			if !matched && (!found || !bytes.Equal(value, current)) {
				return nil, 0, ResultInvalidDocument, nil
			}
		}
		// UPDATE of an absent row is an exact zero-row no-op. Check presence
		// before validating the replacement so a coordinator can retain a
		// durable no-op participant without inventing values for required fields.
		if mutation.condition == mutationJSONInt64Delta {
			if !found {
				continue
			}
			value, code := materializeJSONInt64Delta(
				current, mutation.value, target.Limits.MaxDocumentBytes,
			)
			if code != ResultApplied {
				return nil, 0, code, nil
			}
			mutation.value = value
			mutation.condition = mutationUnconditional
		}
		if mutation.condition == mutationPutPresent && !found {
			continue
		}
		if !mutation.isDelete() {
			if relation.kind == RelationJSON {
				value, code := m.canonicalMutationValue(mutation.value)
				if code != ResultApplied {
					return nil, 0, code, nil
				}
				mutation.value = value
				if len(value) > target.Limits.MaxDocumentBytes {
					return nil, 0, ResultTargetBound, nil
				}
			} else if err := vibejson.Validate(mutation.value); err != nil {
				return nil, 0, ResultInvalidDocument, nil
			}
			if relation.kind == RelationGlobalIndex &&
				!validGlobalIndexLocator(mutation.value, relation.globalIndex.LocatorCount) {
				return nil, 0, ResultInvalidDocument, nil
			}
		} else if relation.kind == RelationGlobalIndex &&
			len(mutation.value) != replication.MutationDigestCompareBytes {
			return nil, 0, ResultInvalidDocument, nil
		}
		if target.Validation == ValidationDeterministicMutation {
			validation := MutationValidation(0)
			refusal.Reset()
			if mutation.isDelete() {
				validation = target.Validator.ValidateDelete(mutation.key, current, found)
			} else {
				validation = validateMutationPutDetailed(target.Validator, mutation, written, refusal)
			}
			if validation == MutationValidationAccept {
				ownership := validateRelationMutationOwnership(
					target.Validator, mutation, current, found, m.state.Binding.OwnedRange,
				)
				if retainedPrune {
					switch {
					case !mutation.isDelete():
						validation = MutationValidationInvalid
					case relation.kind == RelationGlobalIndex:
						// Global rows move by their own authenticated key
						// profile, independently of the base row's placement.
						validation = validateGlobalRetainedPrune(
							relation.globalIndex, mutation.key, m.state.Binding.OwnedRange,
						)
					case !found, ownership == MutationValidationWrongShard:
						validation = MutationValidationAccept
					case ownership == MutationValidationAccept:
						validation = MutationValidationWrongShard
					default:
						validation = ownership
					}
				} else {
					validation = ownership
				}
			}
			if validation != MutationValidationAccept {
				code, ok := mutationValidationResult(validation)
				if !ok {
					return nil, 0, 0, fmt.Errorf(
						"%w: mutation validator returned %d", ErrInvalidTable, validation,
					)
				}
				recordRefusal(uint32(mutation.ordinal), code)
				return nil, 0, code, nil
			}
		}
		// A false conflict condition still passes the schema/key and current
		// ownership fence above, including after an ownership transfer.
		if !conflictMatched {
			continue
		}
		if relation.kind == RelationJSON && mutation.condition == mutationPutAbsentOrEqual && found {
			if bytes.Equal(current, mutation.value) {
				continue
			}
			recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
			return nil, 0, ResultIndexConflict, nil
		}
		if mutation.condition == mutationPutIfAbsent && found {
			continue
		}
		if mutation.condition == mutationPutAbsent {
			if found {
				// An insert-only put of a present key fails identically on
				// every retry: it is the key's uniqueness, not a race.
				recordRefusal(uint32(mutation.ordinal), ResultKeyExists)
				return nil, 0, ResultKeyExists, nil
			}
		}
		if mutation.condition == mutationPutDigestEqual {
			if !found {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
			expectedLength := binary.LittleEndian.Uint64(compare[:8])
			currentDigest := sha256.Sum256(current)
			if uint64(len(current)) != expectedLength ||
				!bytes.Equal(currentDigest[:], compare[8:]) {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
		}
		if mutation.condition == mutationDeleteDigestEqual {
			if !found {
				continue
			}
			expectedLength := binary.LittleEndian.Uint64(compare[:8])
			currentDigest := sha256.Sum256(current)
			if uint64(len(current)) != expectedLength ||
				!bytes.Equal(currentDigest[:], compare[8:]) {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
			mutation.value = nil
		}
		if relation.kind == RelationGlobalIndex {
			if !mutation.isDelete() {
				if found {
					if globalIndexLocatorsEqual(
						current, mutation.value, relation.globalIndex.LocatorCount,
					) {
						continue
					}
					if mutation.condition != mutationPutDigestEqual {
						if relation.globalIndex.Unique {
							// Another row owns this unique entry.
							recordRefusal(uint32(mutation.ordinal), ResultUniqueIndexViolation)
							return nil, 0, ResultUniqueIndexViolation, nil
						}
						recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
						return nil, 0, ResultIndexConflict, nil
					}
				}
			}
		}
		if mutation.isDelete() && !found || !mutation.isDelete() && found && bytes.Equal(current, mutation.value) {
			if !mutation.isDelete() && found {
				affectedRows++
				if mutation.isReturnDoc() && scratch != nil && scratch.captureReturnDocs {
					scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), current)
				}
			}
			continue
		}
		affectedRows++
		if len(mutation.key) > target.Limits.MaxBatchBytes-stagedBytes {
			return nil, 0, ResultTargetBound, nil
		}
		stagedBytes += len(mutation.key)
		if len(mutation.value) > target.Limits.MaxBatchBytes-stagedBytes {
			return nil, 0, ResultTargetBound, nil
		}
		stagedBytes += len(mutation.value)
		if mutation.isReturnDoc() && scratch != nil && scratch.captureReturnDocs {
			if mutation.isDelete() {
				scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), current)
			} else {
				scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), mutation.value)
			}
		}
		if mutation.isDelete() && mutation.isReturnDoc() && m.returnedRowObserver != nil {
			mutation.before = bytes.Clone(current)
		}
		if !rawUpperExceeds {
			if err := describeFinalMutation(&mutation, current, scratch); err != nil {
				return nil, 0, 0, err
			}
		}
		changes = append(changes, mutation)
	}
	if rawUpperExceeds {
		for index := range changes {
			mutation := &changes[index]
			current, found, err := snapshot.appendRawForPlan(mutation.key, scratch)
			if err != nil {
				return nil, 0, 0, err
			}
			if found != mutation.isBeforeFound() {
				return nil, 0, 0, ErrInconsistentSnapshot
			}
			if scratch != nil {
				scratch.hybridDescriptorRereads++
			}
			if err := describeFinalMutation(mutation, current, scratch); err != nil {
				return nil, 0, 0, err
			}
		}
	}
	slices.SortFunc(changes, func(left, right finalMutation) int {
		return bytes.Compare(left.key, right.key)
	})
	return changes, affectedRows, ResultApplied, nil
}

// setMutationTimes records the times of the row at index, if it has any.
func setMutationTimes(times []*hlc.StatementTimes, index int, t *hlc.StatementTimes) []*hlc.StatementTimes {
	if index >= len(times) {
		if t == nil {
			return times
		}
		times = slices.Grow(times, index+1-len(times))[:index+1]
	}
	times[index] = t
	return times
}

func validateMutationPut(validator MutationValidator, mutation finalMutation, times *hlc.StatementTimes) MutationValidation {
	if timed, ok := validator.(TimedMutationValidator); ok {
		return timed.ValidatePutAt(mutation.key, mutation.value, times)
	}
	if times != nil {
		return MutationValidationInvalid
	}
	return validator.ValidatePut(mutation.key, mutation.value)
}

func validateMutationPutDetailed(validator MutationValidator, mutation finalMutation, times *hlc.StatementTimes, refusal *MutationRefusal) MutationValidation {
	if detailed, ok := validator.(DetailedMutationValidator); ok {
		return detailed.ValidatePutDetailed(mutation.key, mutation.value, times, refusal)
	}
	return validateMutationPut(validator, mutation, times)
}

// validateRelationMutationOwnership applies the mutable placement fence after
// the immutable row/schema validator. A validator that cannot decode the
// relation's physical key grammar is compatible only while the group owns the
// complete keyspace. Once ownership narrows, accepting such a mutation would
// guess which split owns it; refuse instead. This covers independently keyed
// global-index relations while preserving pre-split bundle compatibility.
func validateRelationMutationOwnership(
	validator MutationValidator,
	mutation finalMutation,
	current []byte,
	found bool,
	owned distribution.KeyRange,
) MutationValidation {
	if ownership, ok := validator.(OwnershipMutationValidator); ok {
		if mutation.isDelete() {
			return ownership.ValidateDeleteOwnership(mutation.key, current, found, owned)
		}
		return ownership.ValidatePutOwnership(mutation.key, mutation.value, owned)
	}
	if completeOwnershipRange(owned) {
		return MutationValidationAccept
	}
	return MutationValidationWrongShard
}

func (condition mutationCondition) check() bool {
	return condition == mutationCheckDigestEqual || condition == mutationCheckAbsent
}

// planMutationCheck evaluates one read-only assertion against the planning
// snapshot. The current ownership fence runs first, from the key alone when
// the row is absent, so an absence check never passes on a shard that no
// longer owns the key. A failed assertion is the deterministic conflict.
func planMutationCheck(
	relation *relationTable,
	mutation finalMutation,
	compare, current []byte,
	found bool,
	owned distribution.KeyRange,
) (uint32, error) {
	target := relation.target
	if target.Validation == ValidationDeterministicMutation {
		validation := target.Validator.ValidateDelete(mutation.key, current, found)
		if validation == MutationValidationAccept {
			validation = validateRelationMutationOwnership(
				target.Validator, mutation, current, found, owned,
			)
		}
		if validation != MutationValidationAccept {
			code, ok := mutationValidationResult(validation)
			if !ok {
				return 0, fmt.Errorf("%w: check validator returned %d", ErrInvalidTable, validation)
			}
			return code, nil
		}
	}
	if mutation.condition == mutationCheckAbsent {
		if found {
			return ResultIndexConflict, nil
		}
		return ResultApplied, nil
	}
	if !found || len(compare) != replication.MutationDigestCompareBytes {
		return ResultIndexConflict, nil
	}
	currentDigest := sha256.Sum256(current)
	if uint64(len(current)) != binary.LittleEndian.Uint64(compare[:8]) ||
		!bytes.Equal(currentDigest[:], compare[8:]) {
		return ResultIndexConflict, nil
	}
	return ResultApplied, nil
}

func finalMutationCondition(kind replication.MutationKind) mutationCondition {
	switch kind {
	case replication.MutationPutAbsentOrEqual:
		return mutationPutAbsentOrEqual
	case replication.MutationDeleteDigestEqual:
		return mutationDeleteDigestEqual
	case replication.MutationPutDigestEqual:
		return mutationPutDigestEqual
	case replication.MutationPutAbsent:
		return mutationPutAbsent
	case replication.MutationPutPresent:
		return mutationPutPresent
	case replication.MutationPutIfAbsent:
		return mutationPutIfAbsent
	case replication.MutationPutConflict:
		return mutationPutConflict
	case replication.MutationJSONInt64Delta:
		return mutationJSONInt64Delta
	case replication.MutationCheckDigestEqual:
		return mutationCheckDigestEqual
	case replication.MutationCheckAbsent:
		return mutationCheckAbsent
	default:
		return mutationUnconditional
	}
}

func validGlobalIndexLocator(value []byte, count uint8) bool {
	if len(value) == 0 || count == 0 || count > 8 {
		return false
	}
	var entries [9]vibejson.IndexEntry
	index, err := vibejson.BuildIndex(value, entries[:])
	if err != nil {
		return false
	}
	root := index.Root()
	length, ok := root.ArrayLen()
	if !ok || length != int(count) {
		return false
	}
	for i := 0; i < length; i++ {
		node, _ := root.Index(i)
		if node.Kind() != jsondoc.String && node.Kind() != jsondoc.Number {
			return false
		}
	}
	return true
}

func globalIndexLocatorsEqual(left, right []byte, count uint8) bool {
	if count == 0 || count > 8 {
		return false
	}
	var leftEntries, rightEntries [9]vibejson.IndexEntry
	leftIndex, leftErr := vibejson.BuildIndex(left, leftEntries[:])
	rightIndex, rightErr := vibejson.BuildIndex(right, rightEntries[:])
	if leftErr != nil || rightErr != nil {
		return false
	}
	leftRoot, rightRoot := leftIndex.Root(), rightIndex.Root()
	leftLength, leftArray := leftRoot.ArrayLen()
	rightLength, rightArray := rightRoot.ArrayLen()
	if !leftArray || !rightArray || leftLength != int(count) || rightLength != int(count) {
		return false
	}
	for i := 0; i < int(count); i++ {
		leftNode, leftOK := leftRoot.Index(i)
		rightNode, rightOK := rightRoot.Index(i)
		if !leftOK || !rightOK {
			return false
		}
		if leftNode.Kind() != rightNode.Kind() {
			return false
		}
		switch leftNode.Kind() {
		case jsondoc.String:
			if !jsoncmp.RawStringEqual(
				leftNode.Raw().Bytes(), leftNode.Entry.Flags(),
				rightNode.Raw().Bytes(), rightNode.Entry.Flags(),
			) {
				return false
			}
		case jsondoc.Number:
			if !jsoncmp.NumberEqual(
				leftNode.Raw().Bytes(), rightNode.Raw().Bytes(),
			) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func describeFinalMutation(
	mutation *finalMutation,
	current []byte,
	scratch *commandPlanScratch,
) error {
	if mutation == nil {
		return ErrInvalidTable
	}
	if scratch == nil {
		mutation.before = current
		return nil
	}
	if len(scratch.descriptors) >= math.MaxUint16 {
		return ErrInvalidTable
	}
	descriptor := mutationValueDescriptor{}
	if mutation.isBeforeFound() {
		descriptor.beforeLength = uint64(len(current))
		descriptor.beforeDigest = sha256.Sum256(current)
		scratch.logicalValueHashes++
	}
	if !mutation.isDelete() {
		descriptor.afterLength = uint64(len(mutation.value))
		descriptor.afterDigest = sha256.Sum256(mutation.value)
		scratch.logicalAfterValueHashes++
	}
	mutation.descriptorIndex = uint16(len(scratch.descriptors))
	mutation.setDescribed(true)
	scratch.descriptors = append(scratch.descriptors, descriptor)
	if staging := scratch.beforeImages; staging != nil {
		staging.stage(mutation.descriptorIndex, current)
	}
	return nil
}

func (m *Machine) releaseMutationPlan() {
	if len(m.mutationPlan) != 0 {
		clear(m.mutationPlan)
		m.mutationPlan = m.mutationPlan[:0]
	}
	if len(m.bundlePlan) != 0 {
		clear(m.bundlePlan)
		m.bundlePlan = m.bundlePlan[:0]
	}
	m.bundleRelations = m.bundleRelations[:0]
	m.canonicalMutations.release()
}

// pointSnapshot is the planning capability. It exposes point reads plus one
// session-prefix existence probe used only by Open/Release orphan checks; it
// cannot perform an arbitrary table scan. Keeping the wrapper concrete
// also lets hot point reads inline without interface escapes.
type pointSnapshot struct {
	value   *durable.Snapshot
	live    *durable.Table
	overlay *logicalOverlay
}

func (s pointSnapshot) appendRaw(dst []byte, key []byte) ([]byte, bool, error) {
	if s.overlay != nil {
		return s.overlay.appendRaw(dst, key)
	}
	if s.live != nil {
		return s.live.AppendDocument(dst, key)
	}
	if s.value == nil {
		return dst, false, ErrInconsistentSnapshot
	}
	return s.value.AppendDocument(dst, key)
}

func (s pointSnapshot) rangePrefixRaw(
	prefix []byte,
	visit func(key, value []byte) error,
) error {
	if s.overlay != nil {
		return s.overlay.rangePrefixRaw(prefix, visit)
	}
	if s.live != nil {
		// The current range is ordered: stop at the first key past the
		// prefix instead of walking the rest of the table.
		err := s.live.RangeRawCurrent(func(key, value []byte) error {
			if bytes.HasPrefix(key, prefix) {
				return visit(key, value)
			}
			if bytes.Compare(key, prefix) > 0 {
				return errPastRangePrefix
			}
			return nil
		})
		if errors.Is(err, errPastRangePrefix) {
			return nil
		}
		return err
	}
	if s.value == nil {
		return ErrInconsistentSnapshot
	}
	return s.value.RangePrefixRaw(prefix, visit)
}

func (s pointSnapshot) appendRawForPlan(
	key []byte,
	scratch *commandPlanScratch,
) ([]byte, bool, error) {
	if scratch == nil {
		return s.appendRaw(nil, key)
	}
	scratch.logicalValueReads++
	var appended []byte
	var found bool
	var err error
	if s.overlay != nil {
		appended, found, err = s.overlay.appendRawTracked(
			scratch.currentValue[:0], key, &scratch.physicalBaseValueReads,
		)
	} else {
		appended, found, err = s.appendRaw(scratch.currentValue[:0], key)
	}
	if err != nil {
		return nil, false, err
	}
	scratch.currentValue = appended
	return appended, found, nil
}

func (s pointSnapshot) hasRawPrefix(prefix []byte) (bool, error) {
	found := false
	visit := func(_, _ []byte) error {
		found = true
		return errStopSessionPrefix
	}
	var err error
	if s.overlay != nil {
		err = s.overlay.rangePrefixRaw(prefix, visit)
	} else {
		err = s.rangePrefixRaw(prefix, visit)
	}
	if errors.Is(err, errStopSessionPrefix) {
		return true, nil
	}
	return found, err
}

func (s pointSnapshot) rangeSessionSlots(
	digest [sha256.Size]byte,
	visit func(key, value []byte) error,
) error {
	if digest == ([sha256.Size]byte{}) {
		return ErrSessionCorrupt
	}
	var prefix [1 + sha256.Size]byte
	prefix[0] = 2
	copy(prefix[1:], digest[:])
	if s.overlay != nil {
		return s.overlay.rangePrefixRaw(prefix[:], visit)
	}
	return s.rangePrefixRaw(prefix[:], visit)
}

func ensureNoAuthoritySessionRows(snapshot pointSnapshot, tenant []byte,
	clientID replication.ID128, retryWindow uint16, scope ...replication.CommandAuthorityClass) error {
	if len(scope) == 1 && replication.IsScopedSessionAuthority(scope[0]) {
		digest := SessionKey(scope[0], tenant, clientID)
		key := SessionStorageKey(digest)
		_, found, err := snapshot.appendRaw(nil, key[:])
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: scoped session without binding", ErrSessionCorrupt)
		}
		return ensureNoSessionSlots(snapshot, digest, retryWindow)
	}
	for _, class := range [...]replication.CommandAuthorityClass{
		replication.CommandAuthorityData, replication.CommandAuthorityTopology,
		replication.CommandAuthorityMembershipStableData,
	} {
		digest := SessionKey(class, tenant, clientID)
		key := SessionStorageKey(digest)
		_, found, err := snapshot.appendRaw(nil, key[:])
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: session without authority binding", ErrSessionCorrupt)
		}
		if err := ensureNoSessionSlots(snapshot, digest, retryWindow); err != nil {
			return err
		}
	}
	return nil
}

func sessionAt(
	snapshot pointSnapshot,
	key [33]byte,
	scratch *commandPlanScratch,
) (SessionView, bool, error) {
	var dst []byte
	decodeCopy := false
	if scratch != nil {
		dst = scratch.sessionRead[:0]
		if scratch.fixedDecode && cap(scratch.decodeRead) != 0 {
			dst = scratch.decodeRead[:0]
			decodeCopy = true
		}
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return SessionView{}, found, err
	}
	if scratch != nil {
		if decodeCopy {
			if len(record) > cap(scratch.sessionRead) {
				return SessionView{}, false, ErrSessionCorrupt
			}
			scratch.sessionRead = append(scratch.sessionRead[:0], record...)
			record = scratch.sessionRead
		} else {
			scratch.sessionRead = record
		}
	}
	view, err := OpenSessionRecord(record)
	if err != nil {
		return SessionView{}, false, err
	}
	if key != SessionStorageKey(view.Digest) {
		return SessionView{}, false, fmt.Errorf("%w: session storage key mismatch", ErrSessionCorrupt)
	}
	return view, true, nil
}

func authorityBindingAt(snapshot pointSnapshot, key [33]byte,
	scratch *commandPlanScratch) (AuthorityBindingView, bool, error) {
	var dst []byte
	if scratch != nil {
		dst = scratch.authorityRead[:0]
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return AuthorityBindingView{}, found, err
	}
	if scratch != nil {
		scratch.authorityRead = record
	}
	view, err := OpenAuthorityBinding(record)
	if err != nil || key != AuthorityBindingStorageKey(view.Digest) {
		return AuthorityBindingView{}, false,
			errors.Join(err, fmt.Errorf("%w: authority storage key", ErrSessionCorrupt))
	}
	return view, true, nil
}

func sessionSlotAt(
	snapshot pointSnapshot,
	key [35]byte,
	scratch *commandPlanScratch,
) (SessionSlotView, bool, error) {
	var dst []byte
	decodeCopy := false
	if scratch != nil {
		dst = scratch.slotRead[:0]
		if scratch.fixedDecode && cap(scratch.decodeRead) != 0 {
			dst = scratch.decodeRead[:0]
			decodeCopy = true
		}
	}
	record, found, err := snapshot.appendRaw(dst, key[:])
	if err != nil || !found {
		return SessionSlotView{}, found, err
	}
	if scratch != nil {
		if decodeCopy {
			if len(record) > cap(scratch.slotRead) {
				return SessionSlotView{}, false, ErrSessionCorrupt
			}
			scratch.slotRead = append(scratch.slotRead[:0], record...)
			record = scratch.slotRead
		} else {
			scratch.slotRead = record
		}
	}
	view, err := OpenSessionSlot(record)
	if err != nil {
		return SessionSlotView{}, false, err
	}
	want, err := SessionSlotStorageKey(view.SessionDigest, view.Slot)
	if err != nil || key != want {
		return SessionSlotView{}, false, fmt.Errorf("%w: slot storage key mismatch", ErrSessionCorrupt)
	}
	return view, true, nil
}

func ensureNoSessionSlots(
	snapshot pointSnapshot,
	digest [sha256.Size]byte,
	retryWindow uint16,
) error {
	if retryWindow == 0 || retryWindow > MaxSessionRetryWindow {
		return ErrSessionCorrupt
	}
	var prefix [1 + sha256.Size]byte
	prefix[0] = 2
	copy(prefix[1:], digest[:])
	found, err := snapshot.hasRawPrefix(prefix[:])
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: orphan session slot", ErrSessionCorrupt)
	}
	return nil
}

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
		for i := range transactionRows {
			row := &transactionRows[i]
			if row.delete {
				err = systemBatch.Delete(row.key)
			} else {
				err = systemBatch.Put(row.key, row.value)
			}
			if err != nil {
				return err
			}
		}
		for i := range plan.routeGateRows {
			row := &plan.routeGateRows[i]
			if row.delete {
				err = systemBatch.Delete(row.key)
			} else {
				err = systemBatch.Put(row.key, row.value)
			}
			if err != nil {
				return err
			}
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
