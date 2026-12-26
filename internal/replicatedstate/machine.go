package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"sync"
	"sync/atomic"
)

const SystemTableName = "__vibedb_replicated_state"

const systemTableName = SystemTableName

var (
	stateKey              = []byte{0}
	bootstrapDigestDomain = []byte("vibedb/replicated-state/static-bootstrap\x00")
)

// Machine is a serial, unserved implementation of raftmodel.StateMachine.
// Every supplied table must be exclusively mutated through this Machine
// while it is open.
type Machine struct {
	// rangeChecks is the reusable scratch of apply-time range checks.
	rangeChecks rangeCheckScratch
	mu          sync.RWMutex

	binding         Binding
	bootstrap       []byte
	bootstrapDigest [32]byte
	system          TableTarget
	userName        string
	user            TableTarget
	relations       []relationTable
	manifestDigest  [sha256.Size]byte
	// manifestFloor is the lowest command schema generation still admissible
	// while manifestFloorSet: the generation a run of metadata-only manifest
	// steps started from. See schemaGenerationAdmissible.
	manifestFloor    uint64
	manifestFloorSet bool
	// manifestBase is the schema generation the run of metadata-only steps
	// started from (the last full schema image), while manifestFloorSet. A
	// caller's catalog of any generation of the run may reopen it.
	manifestBase       uint64
	members            []durable.NamedTable
	distribution       []byte
	shard              []byte
	applyContract      [32]byte
	dataChainHash      *dataChainHasher
	entryHasher        normalEntryHasher
	mutationPlan       []finalMutation
	mutationTimes      []*hlc.StatementTimes // planMutations scratch; empty between batches
	rmbCursor          *replication.CompactBatchCursor
	rmbKeyArena        []byte
	rmbValArena        []byte
	rmbTimesArena      []hlc.StatementTimes
	rmbRowKey          [replication.MaxMutationKeyBytes]byte
	rmbRowVal          []byte
	rmbRowTimes        hlc.StatementTimes
	canonicalMutations canonicalMutationScratch
	commandPlanScratch commandPlanScratch
	intentScratch      intentWorkspace
	// admitting is set, under mu, while AdmitCommandAt plans a command, with
	// admissionClock the proposing leader's commit-clock estimate (zero when
	// it gave none). Only admitOpenAtCapacity reads them; apply never does.
	admitting             bool
	admissionClock        hlc.Timestamp
	mutationInline        [8]finalMutation
	bundlePlan            []finalMutation
	bundleRelations       []plannedRelationChanges
	transitionMembers     []durable.NamedTable
	batchTelemetry        normalBatchTelemetry
	txnLog                *durable.TxnLog
	checkpointGroup       *durable.CheckpointGroup
	options               Options
	transactionIntents    map[transactionIntentIdentity]reopenedTransactionIntentOwner
	transactionIntentKeys []byte
	// preparedHolds holds the prepare timestamps that keep the closed
	// timestamp below them; see closed_timestamp.go.
	preparedHolds preparedHolds
	// retiredTransactions tracks terminal/retired TransactionControl records in
	// deterministic (LastAppliedIndex, StorageKey) order for bounded reclamation.
	retiredTransactions retiredTransactionControls
	// beforeImages is the as-of window, nil while disarmed; see
	// before_images.go.
	beforeImages           *beforeImageWindow
	routeGate              *routegate.Machine
	routeGateMaxRecords    uint64
	applyCut               durable.DatabaseSnapshot
	capture                TransitionCapture
	splitCaptureActivation *SplitCaptureActivation
	// splitCapture is the capture the activation row attached (through
	// TransitionCaptureFactory or by adopting an identical local capture).
	// It names the attached capture only while it equals capture.
	splitCapture TransitionCapture
	// retiredCaptureBacklog records that the reserved capture table holds
	// records of a retired split capture that nothing references. Apply drains
	// one bounded batch per entry; begin paths drain it to completion.
	retiredCaptureBacklog bool
	// captureDeferred marks a proof-only machine that opened over an
	// activation row without attaching its capture.
	captureDeferred       bool
	captureTarget         TransitionCaptureTarget
	reservedCaptureTarget TransitionCaptureTarget
	captureBuffer         []byte
	stateEncodeBuf        []byte
	cachedConfState       *pb.ConfState
	cachedConfBytes       []byte
	captureChanges        []capturedMutation
	captureKey            [8]byte
	requestLedgerSteps    [requestledger.MaxPendingWaveSteps]requestledger.StepRef
	lastLedgerWrite       uint64 // process-local pre-stage invalidation, never a durable fence

	state                 State
	publication           raftmodel.Publication
	bootstrapSum          [32]byte
	openedImageDigest     [32]byte
	openedImageApplied    uint64
	openedImageGeneration uint64
	initialized           bool
	schemaTransitioned    bool
	// legacySchemaSourceCommand authenticates the exact replica-local command
	// persisted by the pre-coordination schema protocol. It is populated only
	// after every transition authority and the local membership witness have
	// been validated during source recovery.
	legacySchemaSourceCommand [sha256.Size]byte
	poison                    atomic.Pointer[machinePoison]
	ledgerImporting           atomic.Bool

	// logicalEpochSeq is a seqlock for the applied command epochs. It lets the
	// serving owner reject a data proposal whose catalog fence is behind the
	// applied binding without copying a state snapshot on the write path.
	logicalEpochSeq        atomic.Uint64
	logicalPolicy          atomic.Uint64
	logicalProtection      atomic.Uint64
	logicalOwnership       atomic.Uint64
	logicalSchema          atomic.Uint64
	logicalRouting         atomic.Uint64
	logicalRouteGeneration atomic.Uint64

	lastRefusal         MutationRefusal
	hasLastRefusal      bool
	returnedRowObserver ReturnedRowObserver
}

// SetReturnedRowObserver installs an optional synchronous callback invoked for
// each applied mutation whose ReturnDoc flag is set. Passing nil clears it.
func (m *Machine) SetReturnedRowObserver(observer ReturnedRowObserver) {
	m.mu.Lock()
	m.returnedRowObserver = observer
	m.mu.Unlock()
}

// LastMutationRefusal returns the most recent deterministic refusal recorded by
// planMutations (exact relation, 0-based row ordinal, result code, SQLSTATE,
// and column/constraint detail).
func (m *Machine) LastMutationRefusal() (MutationRefusal, bool) {
	m.mu.RLock()
	refusal, ok := m.lastRefusal, m.hasLastRefusal
	m.mu.RUnlock()
	return refusal, ok
}

// machinePoison is published independently of mu so a reader can fail closed
// while it still holds RLock. The pointer is immutable after publication and
// the first published error remains the machine's failure cause.
type machinePoison struct {
	err error
}

// SessionCapacityState is the constant-size durable apply cut exposed to the
// Raft integration. Initialized distinguishes the empty pre-bootstrap machine
// from the durable static snapshot at Applied index 1.
type SessionCapacityState struct {
	Initialized           bool
	Applied               uint64
	SessionCount          uint64
	SessionSlotCount      uint64
	SessionEpochHighWater uint64
	AuthorityBindingCount uint64
	// ExecutionPinRecordCount is the number of pins the group holds; a
	// pin's record ends with the terminal entry that releases it.
	ExecutionPinRecordCount uint64
}

func (m *Machine) validateCompletionResult(completion replication.CompletionView) error {
	switch completion.ResultFormat {
	case ResultFormatMutation:
		if !isMutationResultCode(completion.ResultCode) {
			return fmt.Errorf("%w: unsupported mutation result grammar", ErrCompletionCorrupt)
		}
		_, err := OpenMutationCompletionResult(completion.ResultCode, completion.InlineResult)
		return err
	case ResultFormatRouteGate:
		if completion.ResultCode != ResultRouteGate {
			return fmt.Errorf("%w: unsupported route-gate result grammar", ErrCompletionCorrupt)
		}
		if _, err := routegate.OpenOutcome(completion.InlineResult); err != nil {
			return fmt.Errorf("%w: route-gate outcome", ErrCompletionCorrupt)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported completion result grammar", ErrCompletionCorrupt)
	}
}

// CommitClock returns the replicated commit clock of the published state.
func (m *Machine) CommitClock() hlc.Timestamp {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.publication.CommitClock
}

func clonePublication(p raftmodel.Publication) raftmodel.Publication {
	// Publication explicitly exposes StateMachine-owned immutable ConfState.
	// Copying the value therefore detaches all mutable scalar state without
	// cloning the same protobuf membership on every normal apply/read cut.
	return p
}

// ContentUnchangedSince reports that the machine has applied cut and that no
// entry after it could have changed a row or the schema, so an image taken at
// cut still describes this machine. See State.ContentApplied.
func (m *Machine) ContentUnchangedSince(cut uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.contentUnchangedSinceLocked(cut)
}

func (m *Machine) contentUnchangedSinceLocked(cut uint64) bool {
	return cut != 0 && m.state.ContentApplied <= cut && cut <= m.state.Applied
}

// ContentApplied is the first index at which the machine's current rows and
// schema were complete. Replicas that applied the same log agree on it, so an
// image each of them builds at this index is built at the same cut.
func (m *Machine) ContentApplied() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.ContentApplied
}

// Applied implements raftmodel.StateMachine.
func (m *Machine) Applied() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.publication.Applied
}

// CheckpointAppliedIndex is the durable contiguous apply cut supplied to WAL
// retention qualification. Replay-backed machines return their authenticated
// group certificate cut; ordinary synchronous machines retain their applied
// cut. The index alone never authorizes WAL deletion.
func (m *Machine) CheckpointAppliedIndex() uint64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.poisonError() != nil {
		return 0
	}
	if m.checkpointGroup != nil {
		return m.checkpointGroup.CheckpointAppliedIndex()
	}
	return m.state.Applied
}

// RelationManifestDigest returns the immutable, schema-generation-bound
// logical relation manifest opened by this machine. It deliberately excludes
// replica-local storage identities, so RF3 registration can reject replicas
// that advertise the same schema generation but opened different relation
// semantics. It grants no serving authority.
func (m *Machine) RelationManifestDigest() ([sha256.Size]byte, error) {
	if m == nil {
		return [sha256.Size]byte{}, ErrApplyPoisoned
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return [sha256.Size]byte{}, err
	}
	if m.manifestDigest == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, ErrStateCorrupt
	}
	return m.manifestDigest, nil
}

// ApplyContractDigest returns the immutable command/result semantics opened
// with the current relation bundle. Schema rollout preparation uses it to bind
// the exact old contract before proposing the ordered transition; a machine
// already fenced by a committed transition fails closed.
func (m *Machine) ApplyContractDigest() ([sha256.Size]byte, error) {
	if m == nil {
		return [sha256.Size]byte{}, ErrApplyPoisoned
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return [sha256.Size]byte{}, err
	}
	if m.applyContract == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, ErrStateCorrupt
	}
	return m.applyContract, nil
}

// ObserveSchemaTransition proves that command is the exact final durable Raft
// entry which fenced this source bundle. It recomputes the authenticated entry
// digest from the persisted term and index, so matching only a target schema
// generation or apply contract can never authorize catalog publication.
//
// A later entry cannot hide the transition: a committed schema transition
// permanently fences the old bundle, leaving RecordSchema as its final kind
// until the exact target bundle is activated.
func (m *Machine) ObserveSchemaTransition(command []byte) (uint64, bool, error) {
	if m == nil {
		return 0, false, ErrApplyPoisoned
	}
	transition, err := OpenSchemaTransition(command)
	if err != nil {
		return 0, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if poison := m.poisonError(); poison != nil {
		return 0, false, fmt.Errorf("%w: %v", ErrApplyPoisoned, poison)
	}
	state := m.state
	if !m.schemaTransitioned && state.Binding == transition.From {
		// This group is still on the change's source. The change can never
		// commit once its exact bytes were refused at apply, or once an entry
		// after its image counted as content, which every member's copy meets
		// alike. A target that already made the change is past this check: it
		// refuses further copies too.
		refused := uint64(0)
		if state.TransitionRefusal.Digest == TransitionCommandDigest(command) {
			refused = state.TransitionRefusal.Applied
		} else if state.ContentApplied > transition.SourceApplied {
			refused = state.ContentApplied
		}
		if refused != 0 {
			return state.Applied, false, fmt.Errorf("%w: schema transition at %d", ErrTransitionRefused, refused)
		}
	}
	if !m.schemaTransitioned || state.LastKind != RecordSchema ||
		state.LastEntryType != pb.EntryNormal || state.LastTerm == 0 ||
		state.Binding != schemaTransitionBinding(transition) ||
		state.ApplyContractDigest != transition.ToApplyContract || state.RelationPlacementDigest != transition.ToPlacementDigest {
		return state.Applied, false, nil
	}
	digest := normalEntryDigest(raftmodel.ApplyMeta{
		Index: state.Applied, Term: state.LastTerm, Type: state.LastEntryType,
	}, command)
	legacy := m.legacySchemaSourceCommand != ([sha256.Size]byte{}) &&
		sha256.Sum256(command) == m.legacySchemaSourceCommand
	return state.Applied, digest == state.LastEntryDigest || legacy, nil
}

// ObserveSchemaTransitionAlias proves that committed is the exact RF3-wide
// transition while local differs only by the replica-local catalog CAS. Once
// proved, later local observation and catalog publication may use the local
// envelope. This is the live equivalent of source-generation crash recovery's
// dual-command proof.
func (m *Machine) ObserveSchemaTransitionAlias(local, committed []byte) (uint64, bool, error) {
	localTransition, localErr := OpenSchemaTransition(local)
	committedTransition, committedErr := OpenSchemaTransition(committed)
	if localErr != nil || committedErr != nil ||
		!localTransition.SameChange(committedTransition) {
		return 0, false, errors.Join(localErr, committedErr, ErrSchemaTransition)
	}
	applied, observed, err := m.ObserveSchemaTransition(committed)
	if err != nil || !observed {
		return applied, observed, err
	}
	m.mu.Lock()
	m.legacySchemaSourceCommand = sha256.Sum256(local)
	m.mu.Unlock()
	return applied, true, nil
}

// SessionCapacityState returns a read-only, constant-size view of the machine
// state needed by Raft integration checks. A poisoned
// machine fails closed instead of advertising its last publication as usable.
func (m *Machine) SessionCapacityState() (SessionCapacityState, error) {
	if m == nil {
		return SessionCapacityState{}, ErrApplyPoisoned
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return SessionCapacityState{}, err
	}
	return SessionCapacityState{
		Initialized: m.initialized, Applied: m.state.Applied,
		SessionCount: m.state.SessionCount, SessionSlotCount: m.state.SessionSlotCount,
		SessionEpochHighWater:   m.state.SessionEpochHighWater,
		AuthorityBindingCount:   m.state.AuthorityBindingCount,
		ExecutionPinRecordCount: m.state.ExecutionPinRecordCount,
	}, nil
}

// RequestLedgerUsage returns the exact replicated ledger counters and the
// immutable range authority used by this machine. It performs no row scan and
// therefore remains constant-time under large retained ledgers.
func (m *Machine) RequestLedgerUsage() (RequestLedgerUsage, error) {
	if m == nil {
		return RequestLedgerUsage{}, ErrApplyPoisoned
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkUsable(); err != nil {
		return RequestLedgerUsage{}, err
	}
	return RequestLedgerUsage{
		Enabled:             m.options.RequestLedgerRange.enabled(),
		Frozen:              m.routeGate != nil && m.ledgerFrozen(),
		Rows:                m.state.RequestLedgerRows,
		ResidentBytes:       m.state.RequestLedgerResidentBytes,
		ReservedBytes:       m.state.RequestLedgerReservedBytes,
		AckRows:             m.state.RequestLedgerAckRows,
		AckBytes:            m.state.RequestLedgerAckBytes,
		CapacityBytes:       m.options.RequestLedgerCapacityBytes,
		CleanupReserveBytes: m.options.RequestLedgerCleanupReserveBytes,
		Range:               m.options.RequestLedgerRange,
	}, nil
}

// Published implements raftmodel.StateMachine.
func (m *Machine) Published() raftmodel.Publication {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return clonePublication(m.publication)
}

func (m *Machine) fail(err error) error {
	if err == nil {
		return nil
	}
	if m.poison.Load() == nil {
		m.poison.CompareAndSwap(nil, &machinePoison{err: err})
	}
	return err
}

func (m *Machine) poisonError() error {
	if m == nil {
		return nil
	}
	poison := m.poison.Load()
	if poison == nil {
		return nil
	}
	return poison.err
}

func (m *Machine) checkUsable() error {
	if poison := m.poisonError(); poison != nil {
		return fmt.Errorf("%w: %v", ErrApplyPoisoned, poison)
	}
	if m.schemaTransitioned {
		return ErrSchemaTransitionPending
	}
	if m.ledgerImporting.Load() {
		return ErrLedgerImportPending
	}
	return nil
}

func (m *Machine) immutableBindingMatches(command replication.CommandView) bool {
	b := m.binding
	return command.ClusterID == b.ClusterID &&
		command.ClusterIncarnation == b.ClusterIncarnation &&
		command.TopologyRecoveryEpoch == b.TopologyRecoveryEpoch &&
		bytes.Equal(command.Distribution, m.distribution) &&
		bytes.Equal(command.Shard, m.shard) &&
		command.AllocationGeneration == b.AllocationGeneration &&
		command.ShardIncarnation == b.ShardIncarnation && command.GroupID == b.GroupID
}

func (m *Machine) mutableBindingMatchesState(command replication.CommandView, state State) bool {
	b := m.binding
	return replication.CommandMembershipMatches(command.AuthorityClass, command.ReplicaSetVersion, state.ReplicaSetVersion) &&
		command.ActivePolicyGeneration == b.ActivePolicyGeneration &&
		command.ProtectionEpoch == b.ProtectionEpoch && command.OwnershipEpoch == b.OwnershipEpoch &&
		m.schemaGenerationAdmissible(command.SchemaGeneration) && command.RoutingVersion == b.RoutingVersion &&
		command.RouteGeneration == b.RouteGeneration
}

var _ raftmodel.StateMachine = (*Machine)(nil)
