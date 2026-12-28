package raftmodel

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/hlc"
	core "github.com/thesyncim/vibedb/internal/raftcore"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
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
	// proposeBatch workspace reuses framing storage and entry/message shells on
	// leader ProposeBatch calls; raftcore clones every entry before returning.
	proposeBatchBuf     []byte
	proposeBatchEnts    []pb.Entry
	proposeBatchPtrs    []*pb.Entry
	proposeBatchMsg     pb.Message
	proposeBatchMsgType pb.MessageType
	proposeBatchFrom    uint64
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

// NewPipelinedNodeWithOptions constructs an asynchronous Node with its owner
// hooks bound before RawNode recovery. The caller must service each local
// target reliably and in order and must never call the synchronous Ready
// lifecycle methods.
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
		StableStore: stable, confState: CloneConfState(pub.ConfState),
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
	var pendingDurableLast uint64
	if last > pub.Applied {
		pendingDurableLast = last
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
		pendingDurableLast:   pendingDurableLast,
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

func (n *Node) requirePhase(operation string, want Phase) error {
	if n.phase != want {
		return &PhaseError{Operation: operation, Have: n.phase, Want: want}
	}
	return nil
}

func (n *Node) fail(stage Phase, index uint64, err error) error {
	applyErr := &ApplyError{Stage: stage, Index: index, Err: err}
	n.failure = applyErr
	n.phase = PhaseFailed
	return applyErr
}
