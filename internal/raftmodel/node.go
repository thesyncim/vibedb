package raftmodel

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/hlc"
	core "github.com/thesyncim/vibedb/internal/raftcore"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// Node owns one synchronous RawNode integration. Node and every value borrowed
// from it are deliberately not safe for concurrent use: one scheduler owner
// must perform all protocol input and Ready lifecycle calls in program order.
type Node struct {
	id          uint64
	incarnation uint64
	async       bool
	raw         *core.RawNode
	stable      StableStore
	machine     StateMachine
	// frozen is shared with the RawNode's recoveryStorage. While it holds a
	// view, every Raft storage read is served from that view instead of the
	// StableStore (see FreezeStorage).
	frozen *frozenStorage

	phase      Phase
	ready      raft.Ready
	readyID    uint64
	readySeq   uint64
	messagePos int
	entryPos   int
	// applyDeferred records that the state machine deferred the entry at
	// entryPos without changing its publication.
	applyDeferred      bool
	readPos            int
	snapshotBaseProbes []snapshotBaseProbe
	failure            error
	published          Publication

	membershipTransitionContext bool

	single                *readSlot
	issuedReads           map[readContextKey]readIssue
	pendingReads          []ReadBarrier
	readBytes             int
	readSeq               uint64
	cancelledReads        map[readContextKey]cancelledRead
	staleReadsDropped     uint64
	duplicateReadsDropped uint64

	settlementReadyID     uint64
	settlementStart       int
	settlementCount       int
	settlementCompletion  []byte
	settlementCompletions *NormalApplyBatchCompletions

	readyFromInput    bool
	pendingInputCalls int
	pendingInputUnits int
	pendingInputBytes int64
	// electionGatePristine is a monotone construction-era proof. It remains
	// true only until protocol input or Ready capture crosses this Node. A
	// Runtime may use that proof to activate its constructor-bound election
	// gate while a recovered RawNode still has committed Ready work pending.
	electionGatePristine bool

	commitIndex        uint64
	commitAdvancements uint64
	committedEntries   uint64
	observedTerm       uint64
	currentTermCommit  bool
	electionGate       func(ElectionInput) error
	pendingConfChange  bool
	pendingDurableLast uint64

	// clock stamps every entry this Node appends as leader.
	clock *hlc.Clock
	// stamps is the leader-side commit-clock projection that lets an entry
	// carry a compact delta instead of an absolute stamp.
	stamps entryStampProjection
	// proposeBuf frames small leader proposals without allocating a throwaway
	// slice before raftcore copies the bytes into its log entry.
	proposeBuf [MaxEntryStampBytes + 64]byte
}

type snapshotBaseProbe struct {
	to   uint64
	term uint64
}

// ElectionInput identifies one protocol edge that can begin or support a
// leadership change. An optional read-authority owner installs a gate here so
// the same promise applies to direct Node callers and Runtime wrappers.
type ElectionInput uint8

const (
	ElectionMessage ElectionInput = iota + 1
	ElectionTickInput
	ElectionCampaign
	ElectionTransfer
)

// NodeOptions contains construction-time hooks for a Node owner. The
// election gate is bound before RawNode recovery can expose Ready work, so a
// Runtime can configure authority before replaying a committed suffix.
// Existing NewNode and NewPipelinedNode callers retain their ordinary
// ungated behavior by passing zero options.
type NodeOptions struct {
	ElectionGate func(ElectionInput) error
	// Clock stamps the entries this Node appends as leader. Nil selects a
	// private clock on the system wall clock with no max-offset refusal.
	Clock *hlc.Clock
}

// CommitMetrics is the allocation-free cumulative observation produced at the
// RawNode mutation boundary. An advancement counts one core transition of the
// commit index; entries is the exact index distance crossed by those
// transitions. Recovery state is the baseline and is intentionally excluded.
type CommitMetrics struct {
	Advancements uint64
	Entries      uint64
}

// MembershipTransitionContextBytes is the sole configuration context shape
// admitted after explicit membership-transition binding.
const MembershipTransitionContextBytes = 32

// ReadyProgress is an allocation-free observation of one captured Ready. It
// exposes only bounded counts needed to schedule explicit crash cuts; no core
// protobuf storage is borrowed.
type ReadyProgress struct {
	ReadyID            uint64
	MessageCount       int
	MessagesSent       int
	CommittedCount     int
	CommittedApplied   int
	ReadStateCount     int
	ReadStatesRecorded int
	HasSnapshot        bool
	SettlementPending  bool
}

// MemberProgress is an allocation-free detached observation of one member in
// the local leader's progress tracker. Found is reported separately because a
// follower has no authoritative remote progress view.
type MemberProgress struct {
	Match           uint64
	Next            uint64
	PendingSnapshot uint64
	State           string
	InflightCount   int
	InflightFull    bool
	Learner         bool
	RecentActive    bool
	FlowPaused      bool
}

// NewNode recovers a RawNode at the state machine's atomically published cut.
// If StableStore has already advanced its snapshot past that cut, NewNode first
// asks StateMachine to install and atomically publish the exact durable
// snapshot. That closes the crash interval between Ready persistence and
// InstallSnapshot without permitting RawNode to start from mismatched durable
// and applied bases. Incarnation is the non-zero, durable, strictly increasing
// member boot counter allocated by StableStore; it fences ReadIndex results and
// Ready retries across restarts.
func NewNode(id, incarnation uint64, stable StableStore, machine StateMachine) (*Node, error) {
	return NewNodeWithOptions(id, incarnation, stable, machine, NodeOptions{})
}

// NewNodeWithOptions constructs a synchronous Node with its owner hooks bound
// before RawNode recovery. The options are deliberately narrow so the
// existing constructor contract remains unchanged for standalone callers.
func NewNodeWithOptions(
	id, incarnation uint64,
	stable StableStore,
	machine StateMachine,
	options NodeOptions,
) (*Node, error) {
	return newNode(id, incarnation, stable, machine, false, options)
}

// NewPipelinedNode constructs a Node around upstream Raft's ordered
// MsgStorageAppend/MsgStorageApply protocol. The caller must service each
// local target reliably and in order and must never call the synchronous Ready
// lifecycle methods.

// NewPipelinedNodeWithOptions constructs an asynchronous Node with its owner
// hooks bound before RawNode recovery. The caller still owns the same ordered
// MsgStorageAppend/MsgStorageApply lifecycle as NewPipelinedNode.
func NewPipelinedNodeWithOptions(
	id, incarnation uint64,
	stable StableStore,
	machine StateMachine,
	options NodeOptions,
) (*Node, error) {
	return newNode(id, incarnation, stable, machine, true, options)
}

func newNode(
	id, incarnation uint64,
	stable StableStore,
	machine StateMachine,
	async bool,
	options NodeOptions,
) (*Node, error) {
	if id == raft.None {
		return nil, errors.New("raftmodel: member ID must be non-zero")
	}
	if incarnation == 0 {
		return nil, errors.New("raftmodel: incarnation must be non-zero")
	}
	if stable == nil {
		return nil, errors.New("raftmodel: stable store is nil")
	}
	if machine == nil {
		return nil, errors.New("raftmodel: state machine is nil")
	}

	pub := clonePublication(machine.Published())
	if applied := machine.Applied(); applied != pub.Applied {
		return nil, fmt.Errorf("raftmodel: state machine applied %d differs from published %d", applied, pub.Applied)
	}
	if pub.ConfState == nil {
		return nil, errors.New("raftmodel: published ConfState is nil")
	}
	if pub.ConfState.GetAutoLeave() {
		return nil, &UnsupportedError{Feature: "recovery from automatic joint consensus"}
	}
	if pub.ReplicaSetVersion == 0 && confStateHasMembers(pub.ConfState) {
		return nil, errors.New("raftmodel: nonempty published ConfState has zero ReplicaSetVersion")
	}
	if pub.ReplicaSetVersion > pub.Applied {
		return nil, fmt.Errorf("raftmodel: ReplicaSetVersion %d exceeds published index %d", pub.ReplicaSetVersion, pub.Applied)
	}

	hs, _, err := stable.InitialState()
	if err != nil {
		return nil, fmt.Errorf("raftmodel: read initial state: %w", err)
	}
	first, err := stable.FirstIndex()
	if err != nil {
		return nil, fmt.Errorf("raftmodel: read first index: %w", err)
	}
	if first == 0 {
		return nil, errors.New("raftmodel: stable store returned zero first index")
	}
	base := first - 1
	last, err := stable.LastIndex()
	if err != nil {
		return nil, fmt.Errorf("raftmodel: read last index: %w", err)
	}
	if last < base || last == math.MaxUint64 {
		return nil, fmt.Errorf("raftmodel: durable log range [%d,%d] is invalid", base, last)
	}
	durableSnapshot, err := stable.Snapshot()
	if err != nil {
		return nil, fmt.Errorf("raftmodel: read durable snapshot: %w", err)
	}
	if err := validateSnapshotEnvelope(durableSnapshot); err != nil {
		return nil, fmt.Errorf("raftmodel: durable snapshot: %w", err)
	}
	metadata := durableSnapshot.GetMetadata()
	if metadata.GetIndex() != base {
		return nil, fmt.Errorf(
			"raftmodel: durable snapshot index %d differs from log base %d",
			metadata.GetIndex(), base,
		)
	}
	baseTerm, err := stable.Term(base)
	if err != nil || (base != 0 && baseTerm == 0) {
		return nil, fmt.Errorf("raftmodel: read durable base term at %d: %v", base, err)
	}
	if metadata.GetTerm() != baseTerm {
		return nil, fmt.Errorf(
			"raftmodel: durable snapshot term %d differs from log base term %d",
			metadata.GetTerm(), baseTerm,
		)
	}
	lastTerm, err := stable.Term(last)
	if err != nil {
		return nil, fmt.Errorf("raftmodel: read durable last term at %d: %w", last, err)
	}
	if !raft.IsEmptyHardState(hs) {
		if hs.GetCommit() < base || hs.GetCommit() > last || hs.GetTerm() < lastTerm ||
			(hs.GetTerm() == 0 && hs.GetVote() != 0) {
			return nil, fmt.Errorf("raftmodel: durable commit %d outside log range [%d,%d]", hs.GetCommit(), base, last)
		}
	}
	if pub.Applied <= base {
		reconciled := &Node{machine: machine, published: pub}
		installed, installErr := machine.InstallSnapshot(durableSnapshot)
		if installErr != nil {
			return nil, fmt.Errorf(
				"raftmodel: reconcile durable snapshot at %d: %w",
				base, installErr,
			)
		}
		if acceptErr := reconciled.acceptSnapshotPublication(
			base, metadata.GetConfState(), installed,
		); acceptErr != nil {
			return nil, fmt.Errorf(
				"raftmodel: reconcile durable snapshot at %d: %w",
				base, acceptErr,
			)
		}
		pub = reconciled.published
	}
	if err := ValidateConfState(pub.ConfState, last); err != nil {
		return nil, fmt.Errorf("raftmodel: published ConfState: %w", err)
	}
	if pub.Applied < base || pub.Applied > last {
		return nil, fmt.Errorf("raftmodel: published index %d outside durable log range [%d,%d]", pub.Applied, base, last)
	}
	if pub.Applied == base {
		if equivalentErr := pub.ConfState.Equivalent(metadata.GetConfState()); equivalentErr != nil {
			return nil, fmt.Errorf(
				"raftmodel: publication at durable snapshot cut differs from snapshot ConfState: %w",
				equivalentErr,
			)
		}
	}

	// ConfState becomes active at ordered application, not at Ready persistence.
	// It therefore belongs to the durable state-machine publication. Overlay it
	// on the log store's HardState for RawNode recovery; an older snapshot's
	// InitialState ConfState is not authoritative after later config entries.
	frozen := &frozenStorage{}
	recovery := recoveryStorage{
		StableStore: stable, confState: cloneConfState(pub.ConfState),
		commitFloor: pub.Applied, frozen: frozen,
	}
	cfg := NewConfig(id, recovery, pub.Applied)
	if async {
		cfg = newAsyncConfig(id, recovery, pub.Applied)
	}
	raw, err := newRawNodeChecked(&cfg)
	if err != nil {
		return nil, fmt.Errorf("raftmodel: construct RawNode: %w", err)
	}
	n := &Node{
		id:                   id,
		incarnation:          incarnation,
		async:                async,
		raw:                  raw,
		stable:               stable,
		machine:              machine,
		frozen:               frozen,
		phase:                PhaseIdle,
		electionGate:         options.ElectionGate,
		clock:                options.Clock,
		electionGatePristine: true,
		published:            pub,
		issuedReads:          make(map[readContextKey]readIssue),
		cancelledReads:       make(map[readContextKey]cancelledRead),
		commitIndex:          raw.CommitIndex(),
		observedTerm:         raw.Term(),
		pendingDurableLast: func() uint64 {
			if last > pub.Applied {
				return last
			}
			return 0
		}(),
	}
	if n.clock == nil {
		n.clock = hlc.NewClock(nil, 0)
	}
	return n, nil
}

func newRawNodeChecked(config *raft.Config) (raw *core.RawNode, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			raw = nil
			err = fmt.Errorf("raftmodel: construct RawNode panic: %v", recovered)
		}
	}()
	return core.NewRawNode((*core.Config)(config))
}

// Phase returns the current synchronous Ready lifecycle phase.
func (n *Node) Phase() Phase { return n.phase }

// ReplaceStateMachine atomically changes only the local apply handle at one
// completely quiescent publication cut. Raft identity, log, term, progress,
// and read contexts remain untouched. The replacement must expose the exact
// publication already owned by Node; a merely equal applied index is
// insufficient.
func (n *Node) ReplaceStateMachine(machine StateMachine) error {
	if n == nil || machine == nil || n.failure != nil || n.phase != PhaseIdle ||
		n.pendingInputCalls != 0 || n.settlementCount != 0 ||
		n.PendingReads() != 0 || n.raw == nil ||
		n.raw.HasReady() {
		return ErrReadyPending
	}
	publication := machine.Published()
	if machine.Applied() != publication.Applied ||
		!equalPublication(publication, n.published) {
		return ErrPublicationMismatch
	}
	n.machine = machine
	return nil
}

// BindMembershipTransitionContext enables the one fixed-width membership
// authorization digest before any proposal or Ready replay. Raw Nodes remain
// context-free unless their owner explicitly binds this contract.
func (n *Node) BindMembershipTransitionContext() error {
	if n == nil || n.phase != PhaseIdle || n.readySeq != 0 || n.readyID != 0 ||
		n.pendingInputCalls != 0 || n.pendingInputUnits != 0 || n.pendingInputBytes != 0 {
		return errors.New("raftmodel: membership context binding must precede protocol input")
	}
	n.membershipTransitionContext = true
	return nil
}

// SetElectionGate installs the serialized authority check used by all Node
// entry points that can start or assist an election. A nil gate restores the
// ordinary RawNode behavior. It may only change while the Ready/input lane is
// completely idle.
func (n *Node) SetElectionGate(gate func(ElectionInput) error) error {
	if n == nil || n.phase != PhaseIdle || n.readyID != 0 ||
		n.pendingInputCalls != 0 || n.pendingInputUnits != 0 || n.pendingInputBytes != 0 ||
		n.raw == nil || n.raw.HasReady() {
		return ErrReadyPending
	}
	n.electionGate = gate
	return nil
}

// CheckElectionGateActivation validates the one first-install boundary for a
// constructor-bound election gate. A recovered RawNode may have committed
// Ready work before any protocol input or Ready capture; that is the only
// pending-Ready state this check permits. Once the construction proof closes,
// activation retains SetElectionGate's complete-idle/no-Ready contract.
func (n *Node) CheckElectionGateActivation() error {
	if n == nil || n.phase != PhaseIdle || n.readyID != 0 ||
		n.pendingInputCalls != 0 || n.pendingInputUnits != 0 || n.pendingInputBytes != 0 ||
		n.raw == nil {
		return ErrReadyPending
	}
	if !n.electionGatePristine && n.raw.HasReady() {
		return ErrReadyPending
	}
	return nil
}

// CheckElectionGatePristineActivation validates the startup-only boundary for
// restoring a retained authority policy. A recovered RawNode may expose
// committed Ready work while the construction-era proof is still intact, but
// a Node that has ever accepted protocol input or captured Ready must not
// install a restored policy after its counters happen to drain.
func (n *Node) CheckElectionGatePristineActivation() error {
	if err := n.CheckElectionGateActivation(); err != nil {
		return err
	}
	if !n.electionGatePristine {
		return ErrReadyPending
	}
	return nil
}

func (n *Node) closeElectionGatePristine() {
	if n != nil {
		n.electionGatePristine = false
	}
}

func (n *Node) gateElection(input ElectionInput) error {
	if n == nil || n.electionGate == nil {
		return nil
	}
	return n.electionGate(input)
}

func (n *Node) observeCurrentTerm() {
	if n == nil || n.raw == nil {
		return
	}
	term := n.raw.Term()
	if term != n.observedTerm {
		n.observedTerm = term
		n.currentTermCommit = false
	}
}

// CurrentTermCommitted reports the conservative local proof that at least
// one current-term entry has reached the ordered apply path. A false result is
// safe for authority admission; it merely keeps the ReadIndex fallback.
func (n *Node) CurrentTermCommitted() bool {
	n.observeCurrentTerm()
	return n != nil && n.currentTermCommit
}

// CurrentTermCommittedReadOnly returns the same conservative proof as
// CurrentTermCommitted without mutating Node state, so concurrent read-only
// observers under a shared lane read lock remain race-free.
func (n *Node) CurrentTermCommittedReadOnly() bool {
	if n == nil || n.raw == nil {
		return false
	}
	return n.raw.Term() == n.observedTerm && n.currentTermCommit
}

// PendingConfiguration reports whether a configuration proposal has entered
// RawNode but has not yet reached ordered application. It is a local gate for
// the optional authority protocol and is deliberately conservative across
// restart/recovery.
func (n *Node) PendingConfiguration() bool {
	if n == nil {
		return false
	}
	if n.pendingDurableLast != 0 && n.published.Applied >= n.pendingDurableLast {
		n.pendingDurableLast = 0
	}
	// Ordinary committed-but-unapplied entries are a serving applied-floor
	// concern, not a membership transition. Keeping them out of this predicate
	// lets an already-established authority survive normal apply lag while the
	// read owner still checks its requested publication index before serving.
	return n.pendingConfChange || n.pendingDurableLast != 0
}

// PendingConfigurationReadOnly returns the same conservative gate as
// PendingConfiguration without mutating Node state.
func (n *Node) PendingConfigurationReadOnly() bool {
	if n == nil {
		return false
	}
	return n.pendingConfChange || (n.pendingDurableLast != 0 && n.published.Applied < n.pendingDurableLast)
}

// Failure returns the terminal apply failure, if any.
func (n *Node) Failure() error { return n.failure }

// ReadyID identifies the currently captured Ready, or zero while idle.
func (n *Node) ReadyID() uint64 { return n.readyID }

// CurrentReady reports progress through the captured Ready. The boolean is
// false while idle and after a terminal failure has invalidated the lifecycle.
func (n *Node) CurrentReady() (ReadyProgress, bool) {
	if n == nil || n.readyID == 0 || n.phase == PhaseIdle || n.phase == PhaseFailed {
		return ReadyProgress{}, false
	}
	return ReadyProgress{
		ReadyID:      n.readyID,
		MessageCount: len(n.ready.Messages), MessagesSent: n.messagePos,
		CommittedCount: len(n.ready.CommittedEntries), CommittedApplied: n.entryPos,
		ReadStateCount: len(n.ready.ReadStates), ReadStatesRecorded: n.readPos,
		HasSnapshot:       !raft.IsEmptySnap(n.ready.Snapshot),
		SettlementPending: n.settlementCount != 0,
	}, true
}

// Published returns the last publication accepted by the driver. ConfState is
// StateMachine-owned immutable data under Publication's ownership contract;
// callers must not mutate it.
func (n *Node) Published() Publication { return n.published }

// PublishedApplied returns the fixed-width applied coordinate of the last
// accepted publication without cloning its variable-sized ConfState. It is for
// serialized control paths that need only this monotonic scalar.
func (n *Node) PublishedApplied() uint64 {
	if n == nil {
		return 0
	}
	return n.published.Applied
}

// Status returns the core BasicStatus, which allocates a pb.HardState on the
// heap. Prefer ScalarStatus when only fixed-width fields are needed. It remains
// subject to the Node's single-owner contract.
func (n *Node) Status() raft.BasicStatus { return n.raw.BasicStatus() }

// ScalarStatus returns the node's member ID and fixed-width core status
// without allocating a pb.HardState on the heap. It remains subject to the
// Node's single-owner contract.
func (n *Node) ScalarStatus() (uint64, core.ScalarStatus) {
	return n.id, n.raw.ScalarStatus()
}

// CommitMetrics returns counters recorded where RawNode actually changed its
// commit index. Node's single-owner contract makes this a plain fixed-width
// load; callers that need concurrent visibility publish it outside raftmodel.
func (n *Node) CommitMetrics() CommitMetrics {
	if n == nil {
		return CommitMetrics{}
	}
	return CommitMetrics{Advancements: n.commitAdvancements, Entries: n.committedEntries}
}

func (n *Node) observeCommitAdvancement() {
	commit := n.raw.CommitIndex()
	if commit <= n.commitIndex {
		return
	}
	n.commitAdvancements++
	n.committedEntries += commit - n.commitIndex
	n.commitIndex = commit
}

// Progress returns one detached tracker record without allocating a map. It is
// available only when the local member is leader and the member is configured.
func (n *Node) Progress(memberID uint64) (MemberProgress, bool) {
	// RawNode.WithProgress visits the tracker even on followers. Those entries
	// are not replication evidence and must never be published as a leader cut.
	if n == nil || n.raw.RaftState() != raft.StateLeader ||
		memberID == raft.None || raft.IsLocalMsgTarget(memberID) {
		return MemberProgress{}, false
	}
	var result MemberProgress
	found := false
	n.raw.WithProgress(func(id uint64, _ raft.ProgressType, progress tracker.Progress) {
		if id != memberID {
			return
		}
		result = MemberProgress{
			Match: progress.Match, Next: progress.Next,
			PendingSnapshot: progress.PendingSnapshot, Learner: progress.IsLearner,
			State: progress.State.String(), RecentActive: progress.RecentActive,
			FlowPaused: progress.IsPaused(),
		}
		if progress.Inflights != nil {
			result.InflightCount = progress.Inflights.Count()
			result.InflightFull = progress.Inflights.Full()
		}
		found = true
	})
	return result, found
}

// HasReady reports whether CaptureReady would capture work.
func (n *Node) HasReady() (bool, error) {
	if err := n.requirePhase("HasReady", PhaseIdle); err != nil {
		return false, err
	}
	return n.raw.HasReady(), nil
}

// CaptureReady accepts exactly one Ready from RawNode. All protocol input is
// blocked until that Ready is advanced.
func (n *Node) CaptureReady() (bool, error) {
	if err := n.requirePhase("CaptureReady", PhaseIdle); err != nil {
		return false, err
	}
	if !n.raw.HasReady() {
		return false, nil
	}
	if n.readySeq == math.MaxUint64 {
		return false, errors.New("raftmodel: Ready ID exhausted")
	}
	n.closeElectionGatePristine()
	n.readySeq++
	n.readyID = n.readySeq
	n.ready = n.raw.Ready()
	n.messagePos = 0
	n.entryPos = 0
	n.readPos = 0
	n.snapshotBaseProbes = n.snapshotBaseProbes[:0]
	n.readyFromInput = false
	n.pendingInputCalls = 0
	n.pendingInputUnits = 0
	n.pendingInputBytes = 0
	if hasConfigurationEntry(n.ready.Entries) || hasConfigurationEntry(n.ready.CommittedEntries) {
		n.pendingConfChange = true
	}
	n.phase = PhaseCaptured
	return true, nil
}

// PersistReady crosses the stable-storage boundary. On error the Node remains
// captured and a caller may retry the same ReadyID.
func (n *Node) PersistReady() error {
	if err := n.requirePhase("PersistReady", PhaseCaptured); err != nil {
		return err
	}
	err := n.stable.Persist(PersistBatch{
		NodeIncarnation: n.incarnation,
		ReadyID:         n.readyID,
		HardState:       n.ready.HardState,
		Entries:         n.ready.Entries,
		Snapshot:        n.ready.Snapshot,
		MustSync:        n.ready.MustSync,
	})
	if err != nil {
		return &PersistError{ReadyID: n.readyID, Err: err}
	}
	n.phase = PhasePersisted
	return nil
}

// SendNextMessage synchronously hands at most one outbound message to send
// after the persistence boundary. The message is borrowed: send must consume
// or copy it before returning. A callback error does not advance messagePos, so
// retrying is safe at the Raft protocol layer but may duplicate a delivery if
// the callback sent externally before reporting its error.
func (n *Node) SendNextMessage(send func(*pb.Message) error) (bool, error) {
	if err := n.requirePhase("SendNextMessage", PhasePersisted); err != nil {
		return false, err
	}
	if err := n.validateOutboundMessages(); err != nil {
		return false, err
	}
	if n.messagePos == len(n.ready.Messages) {
		return false, nil
	}
	if send == nil {
		return false, errors.New("raftmodel: nil message sink")
	}
	message := n.ready.Messages[n.messagePos]
	var baseProbe snapshotBaseProbe
	if message.GetType() == pb.MsgSnap {
		probe, err := n.snapshotBaseProbe(message)
		if err != nil {
			return false, err
		}
		baseProbe = snapshotBaseProbe{to: message.GetTo(), term: message.GetTerm()}
		message = probe
	}
	if err := send(message); err != nil {
		return false, fmt.Errorf("raftmodel: send Ready %d message %d: %w", n.readyID, n.messagePos, err)
	}
	if baseProbe.to != 0 {
		n.snapshotBaseProbes = append(n.snapshotBaseProbes, baseProbe)
	}
	n.messagePos++
	return true, nil
}

// FinishMessages closes the outbound-message stage after every message has
// been consumed. It is a separate operation so an empty batch and the cut after
// the final send remain explicit in deterministic traces.
func (n *Node) FinishMessages() error {
	if err := n.requirePhase("FinishMessages", PhasePersisted); err != nil {
		return err
	}
	if err := n.validateOutboundMessages(); err != nil {
		return err
	}
	if n.messagePos != len(n.ready.Messages) {
		return fmt.Errorf("raftmodel: %d Ready messages remain unsent", len(n.ready.Messages)-n.messagePos)
	}
	n.phase = PhaseMessagesDrained
	return nil
}

// DrainMessages is a convenience wrapper over SendNextMessage and
// FinishMessages. Simulators should call the micro-step methods directly.
func (n *Node) DrainMessages(send func(*pb.Message) error) error {
	for {
		sent, err := n.SendNextMessage(send)
		if err != nil {
			return err
		}
		if !sent {
			return n.FinishMessages()
		}
	}
}

func (n *Node) validateOutboundMessages() error {
	for _, message := range n.ready.Messages {
		if message.GetType() == pb.MsgSnap {
			if _, err := n.snapshotBaseProbe(message); err != nil {
				return err
			}
		}
	}
	return nil
}

// snapshotBaseProbe validates that an outbound MsgSnap carries only the local
// metadata-only immutable base snapshot (empty Data, matching FirstIndex-1 and
// its Term) and converts it into an ordinary empty MsgApp base probe. No
// snapshot bytes or ConfState ever reach transport; AdvanceReady clears the
// snapshot pause with SnapshotFailure so only a real AppendEntries response
// from the peer can advance Match.
func (n *Node) snapshotBaseProbe(message *pb.Message) (*pb.Message, error) {
	if message == nil || message.GetType() != pb.MsgSnap ||
		message.GetFrom() != n.id || message.GetTo() == raft.None ||
		message.GetTo() == n.id || raft.IsLocalMsgTarget(message.GetTo()) ||
		message.GetTerm() == 0 || message.GetTerm() == math.MaxUint64 ||
		len(message.ProtoReflect().GetUnknown()) != 0 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	snapshot := message.GetSnapshot()
	if snapshot == nil || len(snapshot.GetData()) != 0 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	if err := validateSnapshotEnvelope(snapshot); err != nil {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	metadata := snapshot.GetMetadata()
	if metadata.GetTerm() > message.GetTerm() {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	first, err := n.stable.FirstIndex()
	if err != nil || first <= 1 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	base := first - 1
	baseTerm, err := n.stable.Term(base)
	if err != nil || baseTerm == 0 || baseTerm == math.MaxUint64 {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	if metadata.GetIndex() != base || metadata.GetTerm() != baseTerm {
		return nil, &UnsupportedError{Feature: "snapshot transfer and ReportSnapshot lifecycle"}
	}
	from, to, term := message.GetFrom(), message.GetTo(), message.GetTerm()
	index, logTerm := base, baseTerm
	return &pb.Message{
		Type:    pb.MsgApp.Enum(),
		From:    &from,
		To:      &to,
		Term:    &term,
		Index:   &index,
		LogTerm: &logTerm,
		Commit:  &index,
	}, nil
}

// InstallSnapshot installs the Ready snapshot, if present, before any suffix
// entries. Snapshot support is intentionally only an integration port in this
// phase; creation, verification, and crash-atomic storage arrive with the WAL.
func (n *Node) InstallSnapshot() error {
	if err := n.requirePhase("InstallSnapshot", PhaseMessagesDrained); err != nil {
		return err
	}
	if raft.IsEmptySnap(n.ready.Snapshot) {
		n.phase = PhaseSnapshotInstalled
		return nil
	}
	snapshot := n.ready.Snapshot
	index := snapshot.GetMetadata().GetIndex()
	if err := n.validateSnapshot(snapshot); err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	pub, err := n.machine.InstallSnapshot(snapshot)
	if err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	if err := n.acceptSnapshotPublication(index, snapshot.GetMetadata().GetConfState(), pub); err != nil {
		return n.fail(PhaseSnapshotInstalled, index, err)
	}
	n.phase = PhaseSnapshotInstalled
	return nil
}

// ApplyNext applies at most one configuration entry in exact index order. A
// normal entry is refused before apply because this legacy result shape cannot
// expose the range token required for settlement. Drivers must use
// ApplyNextBatch for normal entries.
func (n *Node) ApplyNext() (Publication, bool, error) {
	if err := n.requirePhase("ApplyNext", PhaseSnapshotInstalled); err != nil {
		return Publication{}, false, err
	}
	if n.settlementCount != 0 {
		return Publication{}, false, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
		return n.Published(), false, nil
	}
	entry := n.ready.CommittedEntries[n.entryPos]
	if entry != nil && entry.GetType() == pb.EntryType_EntryNormal {
		return Publication{}, false, ErrAppliedSettlementRequired
	}
	if err := n.applyEntry(entry); err != nil {
		return Publication{}, false, err
	}
	n.entryPos++
	if entry.GetType() == pb.EntryType_EntryConfChange || entry.GetType() == pb.EntryType_EntryConfChangeV2 {
		n.refreshPendingConfiguration()
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return n.Published(), true, nil
}

// NextApplyRequiresResultSettlement reports whether the next committed entry
// is normal. Drivers use this preflight to refuse result-bearing progress
// before apply when no settlement sink or batch workspace is available.
func (n *Node) NextApplyRequiresResultSettlement() (bool, error) {
	if err := n.requirePhase("NextApplyRequiresResultSettlement", PhaseSnapshotInstalled); err != nil {
		return false, err
	}
	if n.settlementCount != 0 {
		return false, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		return false, nil
	}
	entry := n.ready.CommittedEntries[n.entryPos]
	return entry != nil && entry.GetType() == pb.EntryType_EntryNormal, nil
}

// ApplyNextBatch applies one configuration entry, one fallback normal entry,
// or a bounded consecutive normal prefix. A published normal range remains a
// hard lifecycle boundary until SettleAppliedNormalBatch acknowledges it.
func (n *Node) ApplyNextBatch(workspace *NormalApplyBatchWorkspace) (ApplyBatchResult, error) {
	if err := n.requirePhase("ApplyNextBatch", PhaseSnapshotInstalled); err != nil {
		return ApplyBatchResult{}, err
	}
	if n.settlementCount != 0 {
		return ApplyBatchResult{}, ErrAppliedSettlementPending
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
		return ApplyBatchResult{}, nil
	}

	n.applyDeferred = false
	start := n.entryPos
	first := n.ready.CommittedEntries[start]
	batchMachine, canBatch := n.machine.(NormalBatchStateMachine)
	if workspace != nil && canBatch && first != nil &&
		first.GetType() == pb.EntryType_EntryNormal {
		count := n.selectNormalApplyBatch(workspace)
		if count > 0 {
			entries := workspace.entries[:count]
			witnesses := workspace.witnesses[:count]
			workspace.completions.Reset()
			var applied int
			var publication Publication
			var err error
			if completionMachine, ok := n.machine.(NormalCompletionBatchStateMachine); ok {
				applied, publication, err = completionMachine.ApplyNormalBatchWithCompletions(
					entries, witnesses, &workspace.completions,
				)
			} else {
				applied, publication, err = batchMachine.ApplyNormalBatch(entries, witnesses)
			}
			if err != nil {
				workspace.completions.Reset()
				clear(entries)
				clear(witnesses)
				if errors.Is(err, ErrApplyDeferred) && applied == 0 && publication == (Publication{}) {
					return ApplyBatchResult{}, n.deferApply(first.GetIndex(), nil)
				}
				return ApplyBatchResult{}, n.fail(PhaseEntriesApplied, first.GetIndex(), err)
			}
			if applied < 0 || applied > count {
				workspace.completions.Reset()
				clear(entries)
				clear(witnesses)
				return ApplyBatchResult{}, n.fail(
					PhaseEntriesApplied, first.GetIndex(),
					fmt.Errorf("normal batch applied %d entries from candidate length %d", applied, count),
				)
			}
			if applied > 0 {
				for index := 0; index < count; index++ {
					completion, present := workspace.completions.Completion(index)
					if index >= applied && present || present && len(entries[index].Data) == 0 ||
						present && (len(completion) > MaxNormalApplyCompletionBytes || cap(completion) > MaxNormalApplyCompletionBytes) {
						workspace.completions.Reset()
						clear(entries)
						clear(witnesses)
						return ApplyBatchResult{}, n.fail(
							PhaseEntriesApplied, first.GetIndex(),
							errors.New("invalid normal batch completion bound"),
						)
					}
				}
				if err := n.acceptNormalBatchPublication(
					entries, witnesses, applied, publication,
				); err != nil {
					clear(entries)
					clear(witnesses)
					return ApplyBatchResult{}, n.fail(PhaseEntriesApplied, first.GetIndex(), err)
				}
				for index := 0; index < applied; index++ {
					n.recordAppliedTerm(entries[index].Meta.Term)
				}
				clear(entries)
				clear(witnesses)
				n.entryPos += applied
				n.settlementReadyID = n.readyID
				n.settlementStart = start
				n.settlementCount = applied
				n.settlementCompletions = &workspace.completions
				return ApplyBatchResult{
					Applied: applied,
					Normal:  n.pendingAppliedNormalBatch(),
				}, nil
			}
			for witnessIndex := range count {
				if witnesses[witnessIndex] != ([32]byte{}) {
					clear(entries)
					clear(witnesses)
					return ApplyBatchResult{}, n.fail(
						PhaseEntriesApplied, first.GetIndex(),
						fmt.Errorf("clean normal-batch boundary left witness %d nonzero", witnessIndex),
					)
				}
			}
			clear(entries)
			clear(witnesses)
			workspace.completions.Reset()
			if publication != (Publication{}) {
				return ApplyBatchResult{}, n.fail(
					PhaseEntriesApplied, first.GetIndex(),
					errors.New("clean normal-batch boundary returned a publication"),
				)
			}
			if appliedIndex := n.machine.Applied(); appliedIndex != n.published.Applied ||
				!equalPublication(n.machine.Published(), n.published) {
				return ApplyBatchResult{}, n.fail(
					PhaseEntriesApplied, first.GetIndex(),
					errors.New("clean normal-batch boundary changed publication"),
				)
			}
		}
	}

	if err := n.applyEntry(first); err != nil {
		return ApplyBatchResult{}, err
	}
	n.entryPos++
	result := ApplyBatchResult{Applied: 1}
	if first != nil && first.GetType() == pb.EntryType_EntryNormal {
		n.settlementReadyID = n.readyID
		n.settlementStart = start
		n.settlementCount = 1
		result.Normal = n.pendingAppliedNormalBatch()
		return result, nil
	}
	if first != nil && (first.GetType() == pb.EntryType_EntryConfChange ||
		first.GetType() == pb.EntryType_EntryConfChangeV2) {
		n.refreshPendingConfiguration()
	}
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return result, nil
}

func (n *Node) selectNormalApplyBatch(workspace *NormalApplyBatchWorkspace) int {
	count := 0
	totalBytes := 0
	for position := n.entryPos; position < len(n.ready.CommittedEntries) &&
		count < MaxNormalApplyBatchEntries; position++ {
		entry := n.ready.CommittedEntries[position]
		if entry == nil || entry.GetType() != pb.EntryType_EntryNormal {
			break
		}
		if n.published.Applied > math.MaxUint64-uint64(count)-1 {
			break
		}
		expected := n.published.Applied + uint64(count) + 1
		if entry.GetIndex() != expected || entry.GetTerm() == 0 {
			break
		}
		stamp, command, err := SplitEntryData(entry.GetData())
		if err != nil {
			break
		}
		entryBytes := len(command)
		if entryBytes > MaxNormalApplyBatchBytes-totalBytes {
			break
		}
		workspace.entries[count] = NormalApply{
			Meta: ApplyMeta{
				Index: entry.GetIndex(), Term: entry.GetTerm(), Type: entry.GetType(),
				Stamp: stamp,
			},
			Data: command,
		}
		totalBytes += entryBytes
		count++
	}
	return count
}

func (n *Node) pendingAppliedNormalBatch() AppliedNormalBatch {
	end := n.settlementStart + n.settlementCount
	return AppliedNormalBatch{
		owner: n, readyID: n.settlementReadyID,
		entries:     n.ready.CommittedEntries[n.settlementStart:end],
		publication: n.published,
		completion:  n.settlementCompletion,
		completions: n.settlementCompletions,
	}
}

// PendingAppliedNormalBatch returns the exact published normal range awaiting
// settlement. The boolean is false when no range is pending.
func (n *Node) PendingAppliedNormalBatch() (AppliedNormalBatch, bool) {
	if n == nil || n.settlementCount == 0 {
		return AppliedNormalBatch{}, false
	}
	return n.pendingAppliedNormalBatch(), true
}

// SettleAppliedNormalBatch acknowledges synchronous delivery of every result
// in the exact applied normal range. Only then may the Node apply another entry
// or release read states and advance the Ready.
func (n *Node) SettleAppliedNormalBatch(batch AppliedNormalBatch) error {
	if err := n.requirePhase("SettleAppliedNormalBatch", PhaseSnapshotInstalled); err != nil {
		return err
	}
	if n.settlementCount == 0 {
		return errors.New("raftmodel: no applied normal batch awaits settlement")
	}
	pending := n.pendingAppliedNormalBatch()
	if batch.owner != n || batch.readyID != pending.readyID ||
		len(batch.entries) != len(pending.entries) ||
		batch.FirstIndex() != pending.FirstIndex() || batch.LastIndex() != pending.LastIndex() ||
		!equalPublication(batch.publication, pending.publication) {
		return errors.New("raftmodel: applied normal batch settlement mismatch")
	}
	for index := range batch.entries {
		if batch.entries[index] != pending.entries[index] {
			return errors.New("raftmodel: applied normal batch settlement mismatch")
		}
	}
	n.settlementReadyID = 0
	n.settlementStart = 0
	n.settlementCount = 0
	n.settlementCompletion = nil
	n.settlementCompletions = nil
	if n.entryPos == len(n.ready.CommittedEntries) {
		n.phase = PhaseEntriesApplied
	}
	return nil
}

// ApplyCommitted drains committed entries while synchronously settling every
// normal range. A sink error leaves the exact range pending for retry.
func (n *Node) ApplyCommitted(
	workspace *NormalApplyBatchWorkspace,
	settle func(AppliedNormalBatch) error,
) error {
	for n.phase == PhaseSnapshotInstalled {
		if n.settlementCount != 0 {
			if settle == nil {
				return ErrAppliedSettlementRequired
			}
			batch := n.pendingAppliedNormalBatch()
			if err := settle(batch); err != nil {
				return err
			}
			if err := n.SettleAppliedNormalBatch(batch); err != nil {
				return err
			}
			continue
		}
		requiresSettlement, err := n.NextApplyRequiresResultSettlement()
		if err != nil {
			return err
		}
		if requiresSettlement && settle == nil {
			return ErrAppliedSettlementRequired
		}
		if requiresSettlement && workspace == nil {
			return errors.New("raftmodel: normal apply batch workspace is required")
		}
		result, err := n.ApplyNextBatch(workspace)
		if err != nil {
			return err
		}
		if result.Normal.Len() != 0 {
			if err := settle(result.Normal); err != nil {
				return err
			}
			if err := n.SettleAppliedNormalBatch(result.Normal); err != nil {
				return err
			}
		}
	}
	if n.phase != PhaseEntriesApplied {
		return n.requirePhase("ApplyCommitted", PhaseSnapshotInstalled)
	}
	return nil
}

// RecordNextReadState records at most one quorum-confirmed ReadIndex barrier,
// exposing a deterministic crash cut between returned read states.
func (n *Node) RecordNextReadState() (bool, error) {
	if err := n.requirePhase("RecordReadStates", PhaseEntriesApplied); err != nil {
		return false, err
	}
	if n.readPos == len(n.ready.ReadStates) {
		return false, nil
	}
	state := n.ready.ReadStates[n.readPos]
	if state.Index == 0 {
		return false, n.fail(PhaseReadStatesRecorded, 0, errors.New("core returned zero ReadIndex barrier"))
	}
	key, keyOK := makeReadContextKey(state.RequestCtx)
	if !keyOK {
		return false, n.fail(PhaseReadStatesRecorded, state.Index, errors.New("invalid ReadIndex context returned by core"))
	}
	issue, ok := n.issuedReads[key]
	if !ok {
		if n.dropStaleReadState(key) {
			// Withdrawn on leadership loss; the owner already holds
			// its leadership-lost outcome. Consume the stale
			// response and continue with the remaining states.
			n.readPos++
			return true, nil
		}
		if n.dropDuplicateReadState(key) {
			// Already pending from an earlier delivery of this
			// same response. Consume and continue.
			n.readPos++
			return true, nil
		}
		return false, n.fail(PhaseReadStatesRecorded, state.Index, errors.New("unknown or duplicate ReadIndex context returned by core"))
	}
	delete(n.issuedReads, key)
	n.pendingReads = append(n.pendingReads, ReadBarrier{
		Context:     append([]byte(nil), state.RequestCtx...),
		Index:       state.Index,
		Term:        issue.term,
		Incarnation: issue.incarnation,
	})
	n.readPos++
	return true, nil
}

// FinishReadStates releases eligible barriers and cancels stale-leadership
// requests after every Ready ReadState has been recorded.
func (n *Node) FinishReadStates() ([]ReadOutcome, error) {
	if err := n.requirePhase("FinishReadStates", PhaseEntriesApplied); err != nil {
		return nil, err
	}
	if n.readPos != len(n.ready.ReadStates) {
		return nil, fmt.Errorf("raftmodel: %d Ready ReadStates remain unrecorded", len(n.ready.ReadStates)-n.readPos)
	}
	outcomes := n.cancelStaleIssuedReads()
	outcomes = append(outcomes, n.releaseReads()...)
	n.phase = PhaseReadStatesRecorded
	return outcomes, nil
}

// RecordReadStates is a convenience wrapper over RecordNextReadState and
// FinishReadStates.
func (n *Node) RecordReadStates() ([]ReadOutcome, error) {
	for {
		recorded, err := n.RecordNextReadState()
		if err != nil {
			return nil, err
		}
		if !recorded {
			return n.FinishReadStates()
		}
	}
}

// AdvanceReady acknowledges the fully persisted, sent, applied, and published
// Ready to the core and reopens protocol input.
func (n *Node) AdvanceReady() error {
	if err := n.requirePhase("AdvanceReady", PhaseReadStatesRecorded); err != nil {
		return err
	}
	n.raw.Advance(n.ready)
	if len(n.snapshotBaseProbes) != 0 {
		term, state := n.raw.TermAndState()
		if state == raft.StateLeader {
			for _, probe := range n.snapshotBaseProbes {
				if term == probe.term {
					// No snapshot was transferred. Clear its pause without asserting
					// that the peer installed anything; its append response is the sole proof.
					n.raw.ReportSnapshot(probe.to, raft.SnapshotFailure)
				}
			}
		}
		n.snapshotBaseProbes = n.snapshotBaseProbes[:0]
	}
	n.observeCommitAdvancement()
	n.ready = raft.Ready{}
	n.readyID = 0
	n.messagePos = 0
	n.entryPos = 0
	n.readPos = 0
	n.readyFromInput = false
	n.pendingInputCalls = 0
	n.pendingInputUnits = 0
	n.pendingInputBytes = 0
	n.phase = PhaseIdle
	return nil
}

// Step applies one received Raft message within the bounded uncaptured-Ready
// input window, detaching message before handing it to RawNode.
func (n *Node) Step(message *pb.Message) error {
	return n.stepMessage(message, true)
}

// StepOwned applies one already-detached received Raft message without cloning
// it. The caller must not retain or mutate message after calling StepOwned.
func (n *Node) StepOwned(message *pb.Message) error {
	return n.stepMessage(message, false)
}

func (n *Node) stepMessage(message *pb.Message, clone bool) error {
	units := 1
	if message != nil && len(message.GetEntries()) > units {
		units = len(message.GetEntries())
	}
	inputBytes := inboundReadyBytes(message)
	if err := n.admitProtocolInput("Step", units, inputBytes); err != nil {
		return err
	}
	if message == nil {
		return errors.New("raftmodel: nil Raft message")
	}
	if err := n.validateInboundMessage(message); err != nil {
		return err
	}
	switch message.GetType() {
	case pb.MsgVote, pb.MsgPreVote, pb.MsgTimeoutNow:
		if err := n.gateElection(ElectionMessage); err != nil {
			return err
		}
	}
	stepped := message
	if clone {
		// RawNode may retain entry, snapshot, or ReadIndex protobuf backing beyond
		// Step. The transport owns its message and is free to recycle it as soon as
		// this call returns, so the integration boundary must detach the full graph.
		stepped = CloneMessage(message)
	}
	err := n.raw.Step(stepped)
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(units, inputBytes)
	}
	return err
}

func (n *Node) validateInboundMessage(message *pb.Message) error {
	if message.GetFrom() == raft.None || raft.IsLocalMsgTarget(message.GetFrom()) ||
		message.GetFrom() == n.id || message.GetTo() != n.id {
		return errors.New("raftmodel: invalid remote message identity")
	}
	if len(message.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("raftmodel: remote message has unknown protobuf fields")
	}
	switch message.GetType() {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgSnap,
		pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgPreVote, pb.MsgPreVoteResp,
		pb.MsgTimeoutNow:
	default:
		return &UnsupportedError{Feature: "remote message type " + message.GetType().String()}
	}
	if message.GetTerm() == 0 || message.GetTerm() == math.MaxUint64 || message.GetIndex() == math.MaxUint64 ||
		message.GetLogTerm() == math.MaxUint64 || message.GetCommit() == math.MaxUint64 {
		return errors.New("raftmodel: remote message has invalid Raft term or terminal index")
	}
	if len(message.GetResponses()) != 0 || message.Vote != nil {
		return errors.New("raftmodel: remote message carries local-storage fields")
	}
	if message.GetType() == pb.MsgTimeoutNow {
		if err := n.validateTimeoutNow(message); err != nil {
			return err
		}
	}
	contextBytes := len(message.GetContext())
	switch message.GetType() {
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgVote, pb.MsgPreVote:
		if contextBytes > MaxReadContextBytes {
			return fmt.Errorf("%w: inbound Raft context bytes %d exceed %d", ErrAdmissionBound, contextBytes, MaxReadContextBytes)
		}
	default:
		if contextBytes != 0 {
			return errors.New("raftmodel: remote message has unexpected context")
		}
	}
	if len(message.GetEntries()) != 0 && message.GetType() != pb.MsgApp {
		return errors.New("raftmodel: remote non-append message carries entries")
	}
	if message.GetType() == pb.MsgSnap {
		if err := validateSnapshotEnvelope(message.GetSnapshot()); err != nil {
			return fmt.Errorf("raftmodel: invalid inbound snapshot: %w", err)
		}
	}
	if len(message.GetEntries()) > MaxMessageEntries || proto.Size(message) > MaxInboundMessageBytes {
		return fmt.Errorf("%w: inbound Raft message exceeds bound", ErrAdmissionBound)
	}
	previous := message.GetIndex()
	previousTerm := message.GetLogTerm()
	for _, entry := range message.GetEntries() {
		if entry == nil || entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			len(entry.ProtoReflect().GetUnknown()) != 0 ||
			entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			len(entry.GetData()) > MaxProposalBytes ||
			previous == math.MaxUint64 || entry.GetIndex() != previous+1 ||
			entry.GetTerm() < previousTerm || entry.GetTerm() > message.GetTerm() {
			return errors.New("raftmodel: malformed inbound Raft entries")
		}
		previous = entry.GetIndex()
		previousTerm = entry.GetTerm()
	}
	return nil
}

// validateTimeoutNow admits only the exact leader-transfer signal emitted by
// the current Raft core. The term and live tracker checks prevent a stale or
// removed replica from inducing an election after a topology or term change.
func (n *Node) validateTimeoutNow(message *pb.Message) error {
	if message.Type == nil || message.From == nil || message.To == nil || message.Term == nil ||
		message.LogTerm != nil || message.Index != nil || len(message.Entries) != 0 ||
		message.Commit != nil || message.Snapshot != nil || message.Reject != nil ||
		message.RejectHint != nil || len(message.Context) != 0 || message.Vote != nil ||
		len(message.Responses) != 0 {
		return errors.New("raftmodel: malformed leader-transfer message")
	}
	status := n.raw.ScalarStatus()
	if status.Term == 0 || message.GetTerm() != status.Term || status.Lead != message.GetFrom() {
		return errors.New("raftmodel: leader-transfer message is not from the current-term leader")
	}
	fromVoter := false
	toVoter := false
	n.raw.WithProgress(func(id uint64, kind raft.ProgressType, _ tracker.Progress) {
		if kind != raft.ProgressTypePeer {
			return
		}
		fromVoter = fromVoter || id == message.GetFrom()
		toVoter = toVoter || id == message.GetTo()
	})
	if !fromVoter || !toVoter {
		return errors.New("raftmodel: leader-transfer endpoints are not current voters")
	}
	return nil
}

// Tick advances the logical election clock within the bounded uncaptured-Ready
// input window.
func (n *Node) Tick() error {
	if err := n.gateElection(ElectionTickInput); err != nil {
		return err
	}
	if err := n.admitProtocolInput("Tick", 1, 0); err != nil {
		return err
	}
	n.raw.Tick()
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	return nil
}

// Campaign starts an election within the bounded uncaptured-Ready input window.
func (n *Node) Campaign() error {
	if err := n.gateElection(ElectionCampaign); err != nil {
		return err
	}
	if err := n.admitProtocolInput("Campaign", 1, 0); err != nil {
		return err
	}
	err := n.raw.Campaign()
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(1, 0)
	}
	return err
}

// ValidateLeaderTransferTarget checks the current leader role, pending handoff,
// and replication tracker for one configured voter. It deliberately performs no
// protocol mutation, so callers can validate an authorized control before
// revoking any higher-level serving capability.
func (n *Node) ValidateLeaderTransferTarget(transferee uint64) error {
	if n == nil || n.raw == nil || transferee == raft.None || transferee == n.id ||
		raft.IsLocalMsgTarget(transferee) {
		return ErrInvalidTransferee
	}
	status := n.raw.ScalarStatus()
	if status.RaftState != raft.StateLeader {
		return ErrNotLeader
	}
	if status.LeadTransferee != raft.None && status.LeadTransferee != transferee {
		return ErrLeaderTransferPending
	}
	progress, found := n.Progress(transferee)
	if !found || progress.Learner {
		return ErrInvalidTransferee
	}
	return nil
}

// CheckLeaderTransferReady performs the read-only final readiness check used
// immediately before a transfer admission. It includes the election gate but
// does not reserve input or call RawNode.
func (n *Node) CheckLeaderTransferReady(transferee uint64) error {
	if err := n.ValidateLeaderTransferTarget(transferee); err != nil {
		return err
	}
	if n.phase != PhaseIdle || n.readyID != 0 || n.pendingInputCalls != 0 ||
		n.pendingInputUnits != 0 || n.pendingInputBytes != 0 || n.raw.HasReady() {
		return ErrReadyPending
	}
	return n.gateElection(ElectionTransfer)
}

// TransferLeader starts an explicit handoff to one configured voter. Nil means
// the request entered RawNode's bounded input window, not that the transferee
// has already become leader; callers must observe Status after draining Ready.
func (n *Node) TransferLeader(transferee uint64) error {
	if err := n.ValidateLeaderTransferTarget(transferee); err != nil {
		return err
	}
	if err := n.gateElection(ElectionTransfer); err != nil {
		return err
	}
	if err := n.admitProtocolInput("TransferLeader", 1, 0); err != nil {
		return err
	}
	n.raw.TransferLeader(transferee)
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	return nil
}

// AbortLeaderTransfer ends this leader's pending handoff so it proposes
// again. RawNode drops every proposal while a transfer is pending and aborts
// one on its own only after a full election timeout; the caller bounds the
// wait instead. A MsgTransferLeader naming the leader itself aborts the
// pending transfer and is then ignored as a transfer to self. It returns false,
// without input, when this Node is not a leader with a pending transfer.
func (n *Node) AbortLeaderTransfer() (bool, error) {
	if n == nil || n.raw == nil {
		return false, ErrNotLeader
	}
	status := n.raw.ScalarStatus()
	if status.RaftState != raft.StateLeader || status.LeadTransferee == raft.None {
		return false, nil
	}
	if err := n.admitProtocolInput("AbortLeaderTransfer", 1, 0); err != nil {
		return false, err
	}
	n.raw.TransferLeader(n.id)
	n.observeCommitAdvancement()
	n.recordProtocolInput(1, 0)
	if n.raw.ScalarStatus().LeadTransferee != raft.None {
		return false, ErrLeaderTransferPending
	}
	return true, nil
}

// Propose submits a normal entry. The payload is copied, behind the leader's
// entry stamp, before the core can retain it. An empty payload stays an empty,
// unstamped entry.
func (n *Node) Propose(data []byte) error {
	if err := n.admitProtocolInput("Propose", 1, int64(stampedEntryBound(len(data)))); err != nil {
		return err
	}
	if err := admitProposalBytes(len(data)); err != nil {
		return err
	}
	var framed []byte
	var stamp hlc.Timestamp
	if len(data) != 0 {
		var encoded EntryStamp
		stamp, encoded = n.stampNext()
		need := EntryStampSize(encoded) + len(data)
		if n.raw.RaftState() == raft.StateLeader && need <= len(n.proposeBuf) {
			framed = AppendEntryData(n.proposeBuf[:0], encoded, data)
		} else {
			framed = AppendEntryData(make([]byte, 0, need), encoded, data)
		}
	} else {
		// An unstamped append still counts toward the projection of the
		// current term, so the term must be observed first.
		n.stampPrepare()
		framed = append([]byte(nil), data...)
	}
	err := n.raw.Propose(framed)
	n.observeCommitAdvancement()
	if err == nil {
		n.stamps.appended(stamp, len(data) != 0)
		n.recordProtocolInput(1, int64(len(framed)))
	}
	return err
}

// ProposeBatch submits multiple independent normal entries through one local
// MsgProp. Each payload remains its own Raft log entry and settlement identity,
// while the leader emits one bounded AppendEntries batch instead of one append
// message per caller. Every payload is copied before the core can retain it.
func (n *Node) ProposeBatch(commands [][]byte) error {
	if len(commands) < 2 || len(commands) > MaxProposalBatchEntries {
		return fmt.Errorf("%w: proposal batch entries %d exceed bound", ErrAdmissionBound, len(commands))
	}
	total, bound := int64(0), int64(0)
	for _, data := range commands {
		if err := admitProposalBytes(len(data)); err != nil {
			return err
		}
		if int64(len(data)) > MaxProposalBatchBytes-total {
			return fmt.Errorf("%w: proposal batch bytes exceed %d", ErrAdmissionBound, MaxProposalBatchBytes)
		}
		total += int64(len(data))
		bound += int64(stampedEntryBound(len(data)))
	}
	if err := n.admitProtocolInput("ProposeBatch", len(commands), bound); err != nil {
		return err
	}
	// The batch is appended all-or-none at consecutive indexes, so each
	// entry is stamped over the projection its predecessor leaves.
	entries := make([]*pb.Entry, len(commands))
	saved := n.stamps
	framedTotal := int64(0)
	for index, data := range commands {
		if len(data) == 0 {
			n.stampPrepare()
			entries[index] = &pb.Entry{Data: append([]byte(nil), data...)}
			n.stamps.appended(hlc.Timestamp{}, false)
			continue
		}
		stamp, encoded := n.stampNext()
		framed := AppendEntryData(make([]byte, 0, EntryStampSize(encoded)+len(data)), encoded, data)
		entries[index] = &pb.Entry{Data: framed}
		framedTotal += int64(len(entries[index].Data))
		n.stamps.appended(stamp, true)
	}
	err := n.raw.Step(&pb.Message{
		Type: pb.MsgProp.Enum(), From: new(n.id), Entries: entries,
	})
	n.observeCommitAdvancement()
	if err == nil {
		n.recordProtocolInput(len(entries), framedTotal)
	} else {
		n.stamps = saved
	}
	return err
}

// ProposeConfChange submits one of the two supported Raft configuration entry
// forms. Automatic/implicit joint exit is rejected so every joint transition
// remains an explicit, model-visible command. This protocol adapter is not a
// membership authority: the topology layer must durably reject member-ID reuse
// and authorize every proposed identity before calling this method.
func (n *Node) ProposeConfChange(change pb.ConfChangeI) error {
	if err := n.requirePhase("ProposeConfChange", PhaseIdle); err != nil {
		return err
	}
	if err := n.validateConfChange(change); err != nil {
		return err
	}
	// Upstream silently rewrites a second/premature configuration proposal to
	// EntryNormal. Refuse unless the local Ready stream and durable log are
	// exactly caught up to the published predecessor, so nil always means that
	// the proposal was admitted as a configuration entry.
	if n.raw.HasReady() {
		return errors.Join(ErrReadyPending, ErrConfChangePending)
	}
	lastIndex, err := n.storageLastIndex()
	if err != nil {
		return fmt.Errorf("raftmodel: read last index before configuration proposal: %w", err)
	}
	if lastIndex != n.published.Applied || n.raw.ScalarStatus().Applied != n.published.Applied {
		return ErrConfChangePending
	}
	if _, err := n.preflightConfChange(change, n.published.Applied); err != nil {
		return err
	}
	_, encoded, err := pb.MarshalConfChange(change)
	if err != nil {
		return fmt.Errorf("raftmodel: encode configuration proposal: %w", err)
	}
	if err := admitProposalBytes(len(encoded)); err != nil {
		return fmt.Errorf("raftmodel: configuration proposal: %w", err)
	}
	if err := n.admitProtocolInput("ProposeConfChange", 1, int64(len(encoded))); err != nil {
		return err
	}
	n.stampPrepare()
	err = n.raw.ProposeConfChange(change)
	n.observeCommitAdvancement()
	if err == nil {
		n.stamps.appended(hlc.Timestamp{}, false)
		n.pendingConfChange = true
		n.recordProtocolInput(1, int64(len(encoded)))
	}
	return err
}

// stampedEntryBound is the largest entry a command of size bytes can become.
func stampedEntryBound(size int) int {
	if size == 0 {
		return 0
	}
	return size + MaxEntryStampBytes
}

func admitProposalBytes(size int) error {
	if size > MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal bytes %d exceed %d", ErrAdmissionBound, size, MaxProposalCommandBytes)
	}
	return nil
}

func (n *Node) applyEntry(entry *pb.Entry) error {
	if entry == nil {
		return n.fail(PhaseEntriesApplied, 0, errors.New("nil committed entry"))
	}
	if n.published.Applied == math.MaxUint64 {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), errors.New("applied index exhausted"))
	}
	expected := n.published.Applied + 1
	if entry.GetIndex() != expected {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), fmt.Errorf("non-contiguous committed entry: want %d", expected))
	}
	if entry.GetTerm() == 0 {
		return n.fail(PhaseEntriesApplied, entry.GetIndex(), errors.New("committed entry has zero term"))
	}
	meta := ApplyMeta{Index: entry.GetIndex(), Term: entry.GetTerm(), Type: entry.GetType()}
	switch entry.GetType() {
	case pb.EntryType_EntryNormal:
		stamp, command, err := SplitEntryData(entry.GetData())
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		meta.Stamp = stamp
		var pub Publication
		var completion []byte
		if machine, ok := n.machine.(NormalCompletionStateMachine); ok {
			pub, completion, err = machine.ApplyNormalWithCompletion(meta, command)
		} else {
			pub, err = n.machine.ApplyNormal(meta, command)
		}
		if err != nil {
			if errors.Is(err, ErrApplyDeferred) && pub == (Publication{}) {
				return n.deferApply(meta.Index, completion)
			}
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if len(completion) > MaxNormalApplyCompletionBytes || cap(completion) > MaxNormalApplyCompletionBytes ||
			(len(entry.GetData()) == 0 && len(completion) != 0) {
			return n.fail(PhaseEntriesApplied, meta.Index, errors.New("invalid normal apply completion bound"))
		}
		if err := n.acceptNormalPublication(meta, len(entry.GetData()) == 0, pub); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		n.recordAppliedTerm(meta.Term)
		n.settlementCompletion = completion
	case pb.EntryType_EntryConfChange, pb.EntryType_EntryConfChangeV2:
		change, err := decodeConfChange(entry)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if err := n.validateConfChange(change); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		predicted, err := n.preflightConfChange(change, meta.Index)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		confState, err := applyConfChangeChecked(n.raw, change)
		n.observeCommitAdvancement()
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if confState == nil {
			return n.fail(PhaseEntriesApplied, meta.Index, errors.New("core returned nil ConfState"))
		}
		if err := predicted.Equivalent(confState); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("core ConfState differs from preflight: %w", err))
		}
		if err := ValidateConfState(confState, meta.Index); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("core ConfState is invalid: %w", err))
		}
		pub, err := n.machine.ApplyConfiguration(meta, confState)
		if err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		if err := n.acceptConfigurationPublication(meta, confState, pub); err != nil {
			return n.fail(PhaseEntriesApplied, meta.Index, err)
		}
		n.recordAppliedTerm(meta.Term)
	default:
		return n.fail(PhaseEntriesApplied, meta.Index, fmt.Errorf("unknown committed entry type %d", entry.GetType()))
	}
	return nil
}

// deferApply accepts a state machine's refusal to apply the normal entry at
// index only when that refusal is provably side-effect free: no completion and
// an unchanged applied publication. The entry stays at entryPos, so it can
// neither be skipped nor be observed as applied.
func (n *Node) deferApply(index uint64, completion []byte) error {
	if len(completion) != 0 || n.machine.Applied() != n.published.Applied ||
		!equalPublication(n.machine.Published(), n.published) {
		return n.fail(PhaseEntriesApplied, index, errors.New("deferred apply changed publication"))
	}
	n.applyDeferred = true
	return ErrApplyDeferred
}

func (n *Node) recordAppliedTerm(term uint64) {
	n.stamps.applied(term)
	n.observeCurrentTerm()
	if term != 0 && term == n.observedTerm {
		n.currentTermCommit = true
	}
}

func hasConfigurationEntry(entries []*pb.Entry) bool {
	for _, entry := range entries {
		if isConfigurationEntry(entry) {
			return true
		}
	}
	return false
}

func (n *Node) refreshPendingConfiguration() {
	if n == nil {
		return
	}
	for index := n.entryPos; index < len(n.ready.CommittedEntries); index++ {
		if isConfigurationEntry(n.ready.CommittedEntries[index]) {
			return
		}
	}
	for _, entry := range n.ready.Entries {
		if isConfigurationEntry(entry) && entry.GetIndex() > n.published.Applied {
			return
		}
	}
	n.pendingConfChange = false
}

func isConfigurationEntry(entry *pb.Entry) bool {
	return entry != nil && (entry.GetType() == pb.EntryType_EntryConfChange ||
		entry.GetType() == pb.EntryType_EntryConfChangeV2)
}

func decodeConfChange(entry *pb.Entry) (pb.ConfChangeI, error) {
	switch entry.GetType() {
	case pb.EntryType_EntryConfChange:
		change := new(pb.ConfChange)
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return nil, fmt.Errorf("decode ConfChange: %w", err)
		}
		return change, nil
	case pb.EntryType_EntryConfChangeV2:
		change := new(pb.ConfChangeV2)
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return nil, fmt.Errorf("decode ConfChangeV2: %w", err)
		}
		return change, nil
	default:
		return nil, fmt.Errorf("entry type %d is not a configuration change", entry.GetType())
	}
}

func (n *Node) validateConfChange(change pb.ConfChangeI) error {
	var v2 *pb.ConfChangeV2
	var contextBytes int
	switch typed := change.(type) {
	case *pb.ConfChange:
		if typed == nil {
			return errors.New("raftmodel: nil ConfChange")
		}
		contextBytes = len(typed.GetContext())
		v2 = typed.AsV2()
	case *pb.ConfChangeV2:
		if typed == nil {
			return errors.New("raftmodel: nil ConfChangeV2")
		}
		contextBytes = len(typed.GetContext())
		v2 = typed
	default:
		return &UnsupportedError{Feature: "unknown configuration change representation"}
	}
	if n.membershipTransitionContext {
		if contextBytes != MembershipTransitionContextBytes {
			return fmt.Errorf("%w: membership transition context bytes %d differs from %d",
				ErrAdmissionBound, contextBytes, MembershipTransitionContextBytes)
		}
	} else if contextBytes != 0 {
		return &UnsupportedError{Feature: "configuration-change context before topology apply binding"}
	}

	switch v2.GetTransition() {
	case pb.ConfChangeTransition_ConfChangeTransitionAuto:
		if len(v2.GetChanges()) > 1 {
			return &UnsupportedError{Feature: "automatic joint consensus exit"}
		}
	case pb.ConfChangeTransition_ConfChangeTransitionJointImplicit:
		return &UnsupportedError{Feature: "implicit joint consensus exit"}
	case pb.ConfChangeTransition_ConfChangeTransitionJointExplicit:
		if len(v2.GetChanges()) == 0 {
			return &UnsupportedError{Feature: "empty explicit joint transition"}
		}
	default:
		return &UnsupportedError{Feature: "unknown joint-consensus transition"}
	}
	if len(v2.GetChanges()) > MaxConfStateMembers {
		return fmt.Errorf("%w: configuration change count %d exceeds %d", ErrAdmissionBound, len(v2.GetChanges()), MaxConfStateMembers)
	}

	for _, single := range v2.GetChanges() {
		if single == nil || single.GetNodeId() == raft.None || raft.IsLocalMsgTarget(single.GetNodeId()) {
			return errors.New("raftmodel: configuration change has invalid member ID")
		}
		switch single.GetType() {
		case pb.ConfChangeType_ConfChangeAddNode,
			pb.ConfChangeType_ConfChangeAddLearnerNode,
			pb.ConfChangeType_ConfChangeRemoveNode:
		case pb.ConfChangeType_ConfChangeUpdateNode:
			return &UnsupportedError{Feature: "configuration metadata update before context-aware apply"}
		default:
			return &UnsupportedError{Feature: "unknown configuration change type"}
		}
	}
	return nil
}

// preflightConfChange runs the same upstream Changer transition against the
// last atomically published membership before a proposal enters the log and
// again before a committed entry mutates RawNode. RawNode.ApplyConfChange
// panics when Changer rejects a transition, so this is both an admission fence
// and a deterministic fail-stop boundary for malformed committed input.
func (n *Node) preflightConfChange(change pb.ConfChangeI, lastIndex uint64) (*pb.ConfState, error) {
	progress := tracker.MakeProgressTracker(MaxInflightMsgs, MaxInflightBytes)
	config, members, err := confchange.Restore(confchange.Changer{
		Tracker:   progress,
		LastIndex: lastIndex,
	}, n.published.ConfState)
	if err != nil {
		return nil, fmt.Errorf("raftmodel: restore published configuration: %w", err)
	}
	progress.Config = config
	progress.Progress = members
	changer := confchange.Changer{Tracker: progress, LastIndex: lastIndex}
	v2 := change.AsV2()
	var nextConfig tracker.Config
	var nextMembers tracker.ProgressMap
	if v2.LeaveJoint() {
		nextConfig, nextMembers, err = changer.LeaveJoint()
	} else if autoLeave, joint := v2.EnterJoint(); joint {
		nextConfig, nextMembers, err = changer.EnterJoint(autoLeave, v2.GetChanges()...)
	} else {
		nextConfig, nextMembers, err = changer.Simple(v2.GetChanges()...)
	}
	if err != nil {
		return nil, fmt.Errorf("raftmodel: configuration change invalid for published state: %w", err)
	}
	progress.Config = nextConfig
	progress.Progress = nextMembers
	predicted := progress.ConfState()
	if err := ValidateConfState(predicted, lastIndex); err != nil {
		return nil, fmt.Errorf("raftmodel: resulting configuration is invalid: %w", err)
	}
	return predicted, nil
}

func applyConfChangeChecked(raw *core.RawNode, change pb.ConfChangeI) (state *pb.ConfState, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			state = nil
			err = fmt.Errorf("raftmodel: ApplyConfChange panic: %v", recovered)
		}
	}()
	return raw.ApplyConfChange(change), nil
}

func (n *Node) validateSnapshot(snapshot *pb.Snapshot) error {
	if err := validateSnapshotEnvelope(snapshot); err != nil {
		return err
	}
	metadata := snapshot.GetMetadata()
	if metadata.GetIndex() <= n.published.Applied {
		return fmt.Errorf("snapshot index %d does not advance published index %d", metadata.GetIndex(), n.published.Applied)
	}
	return nil
}

func validateSnapshotEnvelope(snapshot *pb.Snapshot) error {
	if snapshot == nil || snapshot.GetMetadata() == nil {
		return errors.New("snapshot or metadata is nil")
	}
	metadata := snapshot.GetMetadata()
	if len(snapshot.ProtoReflect().GetUnknown()) != 0 || len(metadata.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("snapshot has unknown protobuf fields")
	}
	if metadata.GetIndex() == 0 || metadata.GetIndex() == math.MaxUint64 {
		return fmt.Errorf("snapshot index %d is invalid", metadata.GetIndex())
	}
	if metadata.GetTerm() == 0 || metadata.GetTerm() == math.MaxUint64 {
		return fmt.Errorf("snapshot term %d is invalid", metadata.GetTerm())
	}
	if len(snapshot.GetData()) > MaxSnapshotBytes {
		return fmt.Errorf("%w: snapshot bytes %d exceed %d", ErrAdmissionBound, len(snapshot.GetData()), MaxSnapshotBytes)
	}
	if err := ValidateConfState(metadata.GetConfState(), metadata.GetIndex()); err != nil {
		return fmt.Errorf("snapshot ConfState: %w", err)
	}
	return nil
}

// ValidateConfState proves that state is one bounded, canonical configuration
// that the synchronous RawNode integration can restore at lastIndex. State is
// borrowed and is never mutated or retained. State-machine codecs call this
// before persistence so a durable publication can never become unrecoverable
// only when a later Node is constructed.
func ValidateConfState(state *pb.ConfState, lastIndex uint64) error {
	if state == nil {
		return errors.New("ConfState is nil")
	}
	if len(state.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("ConfState has unknown protobuf fields")
	}
	if state.GetAutoLeave() {
		return &UnsupportedError{Feature: "automatic joint consensus ConfState"}
	}
	if len(state.GetVoters()) == 0 {
		return errors.New("ConfState has no incoming voter")
	}
	memberCount := 0
	voters := state.GetVoters()
	votersOutgoing := state.GetVotersOutgoing()
	learners := state.GetLearners()
	learnersNext := state.GetLearnersNext()
	memberSets := [4][]uint64{voters, votersOutgoing, learners, learnersNext}
	for _, members := range memberSets {
		if len(members) > MaxConfStateMembers-memberCount {
			return fmt.Errorf("%w: ConfState members exceed %d", ErrAdmissionBound, MaxConfStateMembers)
		}
		memberCount += len(members)
		for i, id := range members {
			if id == raft.None || raft.IsLocalMsgTarget(id) {
				return errors.New("ConfState has invalid member ID")
			}
			if i > 0 {
				if id < members[i-1] {
					return errors.New("ConfState member lists are not canonically sorted")
				}
				if id == members[i-1] {
					return errors.New("noncanonical ConfState: duplicate member ID")
				}
			}
		}
	}
	// Zero-alloc fast path for non-joint ConfStates: voters and learners are
	// already verified non-empty (voters), valid IDs, strictly ascending, and
	// within MaxConfStateMembers. They form a valid canonical ProgressTracker
	// configuration iff they are disjoint.
	if len(votersOutgoing) == 0 && len(learnersNext) == 0 {
		for vi, li := 0, 0; vi < len(voters) && li < len(learners); {
			if voters[vi] == learners[li] {
				return errors.New("restore ConfState: member is both voter and learner")
			}
			if voters[vi] < learners[li] {
				vi++
			} else {
				li++
			}
		}
		return nil
	}
	progress := tracker.MakeProgressTracker(MaxInflightMsgs, MaxInflightBytes)
	config, members, err := confchange.Restore(confchange.Changer{
		Tracker: progress, LastIndex: lastIndex,
	}, state)
	if err != nil {
		return fmt.Errorf("restore ConfState: %w", err)
	}
	progress.Config = config
	progress.Progress = members
	if err := state.Equivalent(progress.ConfState()); err != nil {
		return fmt.Errorf("noncanonical ConfState: %w", err)
	}
	return nil
}

func (n *Node) requirePhase(operation string, want Phase) error {
	if n.phase != want {
		return &PhaseError{Operation: operation, Have: n.phase, Want: want}
	}
	return nil
}

func (n *Node) admitProtocolInput(operation string, units int, inputBytes int64) error {
	if err := n.requirePhase(operation, PhaseIdle); err != nil {
		return err
	}
	if units <= 0 || units > MaxPendingInputUnits {
		return fmt.Errorf("%w: protocol input units %d exceed %d", ErrAdmissionBound, units, MaxPendingInputUnits)
	}
	if inputBytes < 0 || inputBytes > MaxPendingInputBytes {
		return fmt.Errorf("%w: protocol input bytes %d exceed %d", ErrAdmissionBound, inputBytes, MaxPendingInputBytes)
	}
	if n.raw.HasReady() && (!n.readyFromInput || n.pendingInputCalls >= MaxPendingInputCalls ||
		n.pendingInputUnits > MaxPendingInputUnits-units || n.pendingInputBytes > MaxPendingInputBytes-inputBytes) {
		return errors.Join(ErrReadyPending, ErrAdmissionBound)
	}
	// Close the construction-era proof before any caller-owned input reaches
	// RawNode. This remains monotone even when recordProtocolInput later clears
	// the bounded counters after a quiet input produces no Ready.
	n.closeElectionGatePristine()
	return nil
}

func (n *Node) recordProtocolInput(units int, inputBytes int64) {
	if !n.raw.HasReady() {
		n.readyFromInput = false
		n.pendingInputCalls = 0
		n.pendingInputUnits = 0
		n.pendingInputBytes = 0
		return
	}
	if n.readyFromInput {
		n.pendingInputCalls++
		n.pendingInputUnits += units
		n.pendingInputBytes += inputBytes
		return
	}
	n.readyFromInput = true
	n.pendingInputCalls = 1
	n.pendingInputUnits = units
	n.pendingInputBytes = inputBytes
}

func inboundReadyBytes(message *pb.Message) int64 {
	if message == nil {
		return 0
	}
	entries := message.GetEntries()
	snapshotBytes := len(message.GetSnapshot().GetData())
	if len(entries) > MaxMessageEntries || snapshotBytes > MaxSnapshotBytes {
		return MaxPendingInputBytes + 1
	}
	total := int64(snapshotBytes)
	for _, entry := range entries {
		size := int64(len(entry.GetData()))
		if size > MaxProposalBytes || total > MaxPendingInputBytes-size {
			return MaxPendingInputBytes + 1
		}
		total += size
	}
	return total
}

func (n *Node) fail(stage Phase, index uint64, err error) error {
	applyErr := &ApplyError{Stage: stage, Index: index, Err: err}
	n.failure = applyErr
	n.phase = PhaseFailed
	return applyErr
}

type recoveryStorage struct {
	StableStore
	confState   *pb.ConfState
	commitFloor uint64
	frozen      *frozenStorage
}

// Snapshot advertises a metadata-only snapshot describing the live immutable
// base (StableStore's current FirstIndex-1 and its Term), with no Data.
// This lets Raft's internal sendAppend proceed past ErrSnapshotTemporarilyUnavailable
// when a peer's progress falls below FirstIndex (for example after a restart or
// when a partitioned follower bumps term and triggers a probe below FirstIndex).
// Both synchronous Node.SendNextMessage and pipelined
// Node.SendPipelinedSnapshotBaseProbe locally intercept the resulting MsgSnap,
// verify it is solely the metadata-only base, convert it into an ordinary
// empty MsgApp probe, and report SnapshotFailure without transferring snapshot
// bytes or ConfState. Without this, a peer whose progress regresses below the
// base can permanently wedge replication.
func (s recoveryStorage) Snapshot() (*pb.Snapshot, error) {
	first, err := s.FirstIndex()
	if err != nil || first == 0 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	base := first - 1
	if base == 0 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	term, err := s.Term(base)
	if err != nil || term == 0 || term == math.MaxUint64 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	confState := cloneConfState(s.confState)
	if err := ValidateConfState(confState, base); err != nil {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	index := base
	return &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: &index, Term: &term, ConfState: confState}}, nil
}

func (s recoveryStorage) InitialState() (*pb.HardState, *pb.ConfState, error) {
	hardState, _, err := s.StableStore.InitialState()
	if err == nil && hardState != nil && hardState.GetCommit() < s.commitFloor {
		commit := s.commitFloor
		hardState.Commit = &commit
	}
	return hardState, cloneConfState(s.confState), err
}
