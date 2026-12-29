package multiraft

import (
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/nodemem"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type fakeReady struct {
	kind          raftmember.DriveKind
	outbound      *pb.Message
	readOutcomes  []raftmodel.ReadOutcome
	proposalCount int
	proposalBytes int64
	err           error
}

type fakeRuntime struct {
	identity            raftmember.RuntimeIdentity
	ready               []fakeReady
	inputs              []ProgressKind
	proposals           [][]byte
	confChanges         []*pb.ConfChangeV2
	readContexts        [][]byte
	messages            []*pb.Message
	publication         raftmodel.Publication
	snapshotState       replicatedstate.State
	snapshotFence       replicatedstate.SnapshotFence
	status              raftmember.RuntimeStatus
	progress            map[uint64]raftmodel.MemberProgress
	transfers           []uint64
	preparedTransfer    uint64
	inputErr            error
	proposalErrs        []error
	failure             error
	failureOnReadyError bool
	closeErrs           []error
	closeHook           func()
	closeCalls          int
	driveCalls          int
	driveHook           func()
	tickHook            func()
	statusCalls         int
	readyWorkspace      *raftmember.ReadyWorkspace
	settlementSink      bool
	pendingSettlement   bool
	discardProposals    bool
	commitMetrics       raftmodel.CommitMetrics
	schemaQuiesceCalls  int
	schemaQuiesceErrs   []error
	windowOpen          bool
	windowEntries       int
	windowBytes         int64
	windowCalls         int
	capturedProposalAt  int
	capturedProposals   [][]byte
}

type fakeBatchRuntime struct {
	*fakeRuntime
	batchCalls int
	batchErr   error
}

func (runtime *fakeBatchRuntime) ProposeBatch(commands [][]byte) error {
	runtime.batchCalls++
	if runtime.batchErr != nil {
		return runtime.batchErr
	}
	if !runtime.discardProposals {
		runtime.inputs = append(runtime.inputs, ProgressProposal)
		for _, command := range commands {
			runtime.proposals = append(runtime.proposals, append([]byte(nil), command...))
		}
	}
	return nil
}

func newFakeRuntime(seed byte) *fakeRuntime {
	key := raftmember.GroupKey{TopologyRecoveryEpoch: uint64(seed) + 1}
	for index := range key.ClusterID {
		key.ClusterID[index] = seed + byte(index) + 1
		key.ClusterIncarnation[index] = seed + byte(index) + 17
		key.ShardIncarnation[index] = seed + byte(index) + 33
		key.GroupID[index] = seed + byte(index) + 49
	}
	var storeID [16]byte
	for index := range storeID {
		storeID[index] = seed + byte(index) + 65
	}
	runtime := &fakeRuntime{identity: raftmember.RuntimeIdentity{
		Group: key, AllocationGeneration: uint64(seed) + 1,
		MemberID: uint64(seed) + 1, StoreID: storeID, NodeIncarnation: 1,
	}}
	runtime.status = raftmember.RuntimeStatus{
		MemberID: runtime.identity.MemberID, LeaderID: runtime.identity.MemberID,
		Term: 1, RaftState: raft.StateLeader,
	}
	return runtime
}

func ignoreProposalGroupTermination(ProposalGroupTermination) {}
func retainProposalGroupPending(raftmember.GroupKey) bool     { return true }

func newTestServingHost(
	limits Limits,
	settle raftmember.ResultSettlementSink,
	proposals ProposalLifecycleSink,
	groups ProposalGroupLifecycleSink,
	pending func(raftmember.GroupKey) bool,
) (*Host, error) {
	var epoch uint64
	owners := make(map[raftmember.GroupKey]raftmember.AppliedSourceToken)
	var settleOwned AppliedResultSettlementSink
	if settle != nil {
		settleOwned = func(
			_ raftmember.AppliedSourceOwner,
			_ raftmember.AppliedSourceToken,
			batch raftmember.AppliedBatch,
		) error {
			return settle(batch)
		}
	}
	var pendingOwned ProposalGroupPendingSink
	if pending != nil {
		pendingOwned = func(
			owner raftmember.AppliedSourceOwner,
			_ raftmember.AppliedSourceToken,
		) bool {
			return pending(owner.Group)
		}
	}
	return NewHostWithServingSinks(limits, ServingSinks{
		Settle: settleOwned, Proposals: proposals, ProposalGroups: groups,
		ProposalPending: pendingOwned,
		ClaimSource: func(owner raftmember.AppliedSourceOwner) (raftmember.AppliedSourceToken, error) {
			if _, exists := owners[owner.Group]; exists {
				return raftmember.AppliedSourceToken{}, ErrGroupExists
			}
			epoch++
			token := raftmember.AppliedSourceToken{RegistryID: 1, OwnerEpoch: epoch}
			owners[owner.Group] = token
			return token, nil
		},
		ReleaseSource: func(
			owner raftmember.AppliedSourceOwner,
			token raftmember.AppliedSourceToken,
		) error {
			if owners[owner.Group] != token {
				return ErrSourceOwnerMismatch
			}
			delete(owners, owner.Group)
			return nil
		},
	})
}

func (runtime *fakeRuntime) Identity() raftmember.RuntimeIdentity   { return runtime.identity }
func (runtime *fakeRuntime) Failure() error                         { return runtime.failure }
func (runtime *fakeRuntime) HasPendingResultSettlement() bool       { return runtime.pendingSettlement }
func (runtime *fakeRuntime) CommitMetrics() raftmodel.CommitMetrics { return runtime.commitMetrics }
func (runtime *fakeRuntime) NormalProposalWindow() (bool, int, int64) {
	runtime.windowCalls++
	return runtime.windowOpen, runtime.windowEntries, runtime.windowBytes
}
func (runtime *fakeRuntime) QuiesceSQLGeneration() error {
	runtime.schemaQuiesceCalls++
	if len(runtime.schemaQuiesceErrs) != 0 {
		err := runtime.schemaQuiesceErrs[0]
		runtime.schemaQuiesceErrs = runtime.schemaQuiesceErrs[1:]
		return err
	}
	return nil
}
func (runtime *fakeRuntime) InstallSQLGeneration(
	*driver.Database,
	*clusterdriver.ReplicatedApply,
	clusterdriver.ReplicatedShardStoreIdentity,
	clusterdriver.ReplicatedApplyIdentity,
) error {
	return nil
}

func (runtime *fakeRuntime) ProposeClockTick() (hlc.Timestamp, error) {
	if err := runtime.Propose(nil); err != nil {
		return hlc.Timestamp{}, err
	}
	return hlc.Timestamp{WallTime: 1}, nil
}

func (runtime *fakeRuntime) Propose(data []byte) error {
	if !runtime.discardProposals {
		runtime.inputs = append(runtime.inputs, ProgressProposal)
		runtime.proposals = append(runtime.proposals, append([]byte(nil), data...))
	}
	if len(runtime.proposalErrs) != 0 {
		err := runtime.proposalErrs[0]
		runtime.proposalErrs[0] = nil
		runtime.proposalErrs = runtime.proposalErrs[1:]
		return err
	}
	return runtime.inputErr
}

func (runtime *fakeRuntime) ProposeConfChange(change pb.ConfChangeI) error {
	if change == nil {
		runtime.confChanges = append(runtime.confChanges, nil)
	} else {
		runtime.confChanges = append(
			runtime.confChanges, proto.Clone(change.AsV2()).(*pb.ConfChangeV2),
		)
	}
	return runtime.inputErr
}

func (runtime *fakeRuntime) ReadIndex(context []byte) error {
	runtime.readContexts = append(runtime.readContexts, append([]byte(nil), context...))
	return runtime.inputErr
}

func (runtime *fakeRuntime) Publication() (raftmodel.Publication, error) {
	return runtime.publication, runtime.inputErr
}

func (runtime *fakeRuntime) DurablePromotion(
	uint64,
) (raftmember.DurablePromotionProof, bool, error) {
	return raftmember.DurablePromotionProof{}, false, runtime.inputErr
}

func (runtime *fakeRuntime) SnapshotState() (replicatedstate.State, error) {
	return runtime.snapshotState, runtime.inputErr
}

func (runtime *fakeRuntime) SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error) {
	return runtime.snapshotFence, runtime.inputErr
}

func (runtime *fakeRuntime) Status() (raftmember.RuntimeStatus, error) {
	runtime.statusCalls++
	return runtime.status, runtime.inputErr
}

func (runtime *fakeRuntime) Progress(memberID uint64) (raftmodel.MemberProgress, bool, error) {
	progress, found := runtime.progress[memberID]
	return progress, found, runtime.inputErr
}

func (runtime *fakeRuntime) PrepareLeaderTransfer(memberID uint64) (raftmember.LeaderTransferGuard, error) {
	runtime.preparedTransfer = memberID
	return raftmember.LeaderTransferGuard{}, runtime.inputErr
}

func (runtime *fakeRuntime) CheckLeaderTransferReady(raftmember.LeaderTransferGuard) error {
	return runtime.inputErr
}

func (runtime *fakeRuntime) TransferLeader(raftmember.LeaderTransferGuard) error {
	runtime.transfers = append(runtime.transfers, runtime.preparedTransfer)
	return runtime.inputErr
}

func (runtime *fakeRuntime) CancelLeaderTransfer(raftmember.LeaderTransferGuard) error {
	runtime.preparedTransfer = 0
	return runtime.inputErr
}

func (runtime *fakeRuntime) LeaderTransferPending() bool {
	return runtime.preparedTransfer != 0
}

func (runtime *fakeRuntime) StepMessage(message *pb.Message) error {
	runtime.inputs = append(runtime.inputs, ProgressMessage)
	runtime.messages = append(runtime.messages, proto.Clone(message).(*pb.Message))
	return runtime.inputErr
}

func (runtime *fakeRuntime) Tick() error {
	if runtime.tickHook != nil {
		runtime.tickHook()
	}
	runtime.inputs = append(runtime.inputs, ProgressTick)
	return runtime.inputErr
}

func (runtime *fakeRuntime) Campaign() error {
	runtime.inputs = append(runtime.inputs, ProgressCampaign)
	return runtime.inputErr
}

func (runtime *fakeRuntime) DriveReady(
	workspace *raftmember.ReadyWorkspace,
	send func(raftmember.OutboundMessage) error,
	settle raftmember.ResultSettlementSink,
) (raftmember.DriveResult, error) {
	runtime.driveCalls++
	if runtime.driveHook != nil {
		runtime.driveHook()
	}
	runtime.readyWorkspace = workspace
	runtime.settlementSink = settle != nil
	if len(runtime.ready) == 0 {
		return raftmember.DriveResult{}, nil
	}
	step := runtime.ready[0]
	if step.err != nil {
		if runtime.failureOnReadyError {
			runtime.failure = step.err
		}
		return raftmember.DriveResult{}, step.err
	}
	if step.outbound != nil {
		err := send(raftmember.OutboundMessage{
			Group: runtime.identity.Group, From: step.outbound.GetFrom(),
			To: step.outbound.GetTo(), Message: step.outbound,
		})
		if err != nil {
			return raftmember.DriveResult{}, err
		}
	}
	if step.kind == raftmember.DriveCaptured {
		captured := runtime.proposals[runtime.capturedProposalAt:]
		if step.proposalCount == 0 {
			step.proposalCount = len(captured)
		}
		if step.proposalBytes == 0 {
			for _, proposal := range captured {
				step.proposalBytes += int64(len(proposal))
			}
		}
		for _, proposal := range captured {
			runtime.capturedProposals = append(runtime.capturedProposals,
				append([]byte(nil), proposal...))
		}
		runtime.capturedProposalAt = len(runtime.proposals)
	}
	runtime.ready[0] = fakeReady{}
	runtime.ready = runtime.ready[1:]
	return raftmember.DriveResult{
		Kind: step.kind, ReadyID: 1, ReadOutcomes: step.readOutcomes,
		ProposalCount: step.proposalCount, ProposalBytes: step.proposalBytes,
	}, nil
}

func TestHostPublishesOnlyAuthoritativeCommitMetricDeltas(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(44)
	runtime.commitMetrics = raftmodel.CommitMetrics{Advancements: 7, Entries: 19}
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	// Adding an already-live Runtime establishes a baseline; historical core
	// transitions must not be attributed to this Host incarnation.
	runtime.tickHook = func() {
		runtime.commitMetrics.Advancements += 2
		runtime.commitMetrics.Entries += 5
	}
	if err := host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Kind != ProgressTick ||
		progress.CommitAdvancements != 2 || progress.CommittedEntries != 5 {
		t.Fatalf("progress = %+v, done=%v err=%v", progress, done, err)
	}
	if err := host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	runtime.tickHook = nil
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.CommitAdvancements != 0 || progress.CommittedEntries != 0 {
		t.Fatalf("unchanged progress = %+v, done=%v err=%v", progress, done, err)
	}
}

func TestHostUsesOneReadyWorkspaceAndExplicitSettlementSinkAtMaximumDensity(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = AbsoluteMaxGroups
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	runtimes := make([]*fakeRuntime, AbsoluteMaxGroups)
	for index := range runtimes {
		runtime := newFakeRuntime(byte(index))
		binary.LittleEndian.PutUint64(runtime.identity.Group.GroupID[:8], uint64(index+1))
		runtime.identity.MemberID = uint64(index + 1)
		runtimes[index] = runtime
		if err := host.addRuntime(runtime); err != nil {
			t.Fatalf("add group %d = %v", index, err)
		}
	}
	if progress, done, err := host.RunOne(); err != nil || done ||
		progress.Kind != ProgressNone || progress.Group != (raftmember.GroupKey{}) ||
		progress.ReadOutcomes != nil {
		t.Fatalf("idle maximum-density run = %+v, %v, %v", progress, done, err)
	}
	for index, runtime := range runtimes {
		if runtime.driveCalls != 1 || runtime.readyWorkspace != &host.ready ||
			!runtime.settlementSink {
			t.Fatalf("group %d lane = calls %d workspace %p want %p sink %v",
				index, runtime.driveCalls, runtime.readyWorkspace, &host.ready,
				runtime.settlementSink)
		}
	}
	t.Logf("ReadyWorkspace=%dB Host=%dB groups=%d",
		unsafe.Sizeof(raftmember.ReadyWorkspace{}), unsafe.Sizeof(Host{}), len(runtimes))
}

func (runtime *fakeRuntime) Close() error {
	runtime.closeCalls++
	if runtime.closeHook != nil {
		runtime.closeHook()
	}
	if len(runtime.closeErrs) == 0 {
		return nil
	}
	err := runtime.closeErrs[0]
	runtime.closeErrs = runtime.closeErrs[1:]
	return err
}

func testHostLimits() Limits {
	return Limits{
		MaxGroups:       16,
		MaxQueueItems:   64,
		MaxQueueBytes:   64 << 20,
		MaxGroupItems:   16,
		MaxGroupBytes:   32 << 20,
		MaxOutboxItems:  16,
		MaxOutboxBytes:  32 << 20,
		MaxPendingTicks: 8,
	}
}

func hostMessage(from, to uint64, context string) *pb.Message {
	term := uint64(1)
	return &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: hostUint64Ptr(from), To: hostUint64Ptr(to),
		Term: &term, Context: []byte(context),
	}
}

func TestNewHostRejectsUnboundedAndRelationalLimitsBeforeAllocation(t *testing.T) {
	if host, err := NewHost(Limits{}); host != nil || !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("NewHost(zero) = %v, %v", host, err)
	}
	tooMany := testHostLimits()
	tooMany.MaxGroups = AbsoluteMaxGroups + 1
	if host, err := NewHost(tooMany); host != nil || !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("NewHost(huge groups) = %v, %v", host, err)
	}
	tooSmall := testHostLimits()
	tooSmall.MaxOutboxBytes = raftmodel.MaxInboundMessageBytes - 1
	if host, err := NewHost(tooSmall); host != nil || !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("NewHost(small outbox) = %v, %v", host, err)
	}
	relational := testHostLimits()
	relational.MaxGroupItems = relational.MaxQueueItems + 1
	if host, err := NewHost(relational); host != nil || !errors.Is(err, ErrInvalidLimits) {
		t.Fatalf("NewHost(relational) = %v, %v", host, err)
	}
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	if cap(host.order) != 0 || len(host.groups) != 0 {
		t.Fatalf("NewHost eagerly allocated group capacity: cap=%d groups=%d", cap(host.order), len(host.groups))
	}
}

func TestHostAddOwnershipAndQueueBounds(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = 1
	limits.MaxGroupItems = 2
	limits.MaxPendingTicks = 2
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	first := newFakeRuntime(1)
	second := newFakeRuntime(2)
	if err := host.addRuntime(first); err != nil {
		t.Fatal(err)
	}
	if err := host.addRuntime(first); !errors.Is(err, ErrGroupExists) {
		t.Fatalf("duplicate Add = %v", err)
	}
	if err := host.addRuntime(second); !errors.Is(err, ErrHostFull) {
		t.Fatalf("full Add = %v", err)
	}
	if second.closeCalls != 0 {
		t.Fatal("failed Add stole caller ownership")
	}
	key := first.identity.Group
	if err := host.RequestTick(key); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestCampaign(key); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestTick(key); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("group item overflow = %v", err)
	}
	if host.queueItems != 2 || host.groups[key].items != 2 {
		t.Fatalf("queue accounting = global %d group %d", host.queueItems, host.groups[key].items)
	}
	if err := host.Close(); err != nil {
		t.Fatal(err)
	}
	if first.closeCalls != 1 || second.closeCalls != 0 {
		t.Fatalf("Close ownership calls = first %d second %d", first.closeCalls, second.closeCalls)
	}
}

func TestHostQueueDetachesAndRotatesInputClasses(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(3)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	key := runtime.identity.Group
	message := hostMessage(99, runtime.identity.MemberID, "original")
	proposal := []byte("proposal")
	if err := host.EnqueueMessage(key, message); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueProposal(key, proposal); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestTick(key); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestCampaign(key); err != nil {
		t.Fatal(err)
	}
	message.Context[0] = 'X'
	proposal[0] = 'X'

	var got []ProgressKind
	for turn := range 8 {
		progress, done, runErr := host.RunOne()
		if runErr != nil || !done {
			t.Fatalf("RunOne = %+v, %t, %v", progress, done, runErr)
		}
		got = append(got, progress.Kind)
		if turn < 4 {
			switch progress.Kind {
			case ProgressMessage:
				if err := host.EnqueueMessage(key, hostMessage(99, runtime.identity.MemberID, "next")); err != nil {
					t.Fatal(err)
				}
			case ProgressProposal:
				if err := host.EnqueueProposal(key, []byte("next")); err != nil {
					t.Fatal(err)
				}
			case ProgressTick:
				if err := host.RequestTick(key); err != nil {
					t.Fatal(err)
				}
			case ProgressCampaign:
				if err := host.RequestCampaign(key); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	want := []ProgressKind{
		ProgressMessage, ProgressProposal, ProgressTick, ProgressCampaign,
		ProgressMessage, ProgressProposal, ProgressTick, ProgressCampaign,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("input class order = %v, want %v", got, want)
	}
	if string(runtime.messages[0].GetContext()) != "original" || string(runtime.proposals[0]) != "proposal" {
		t.Fatal("queued input retained caller aliases")
	}
	if host.queueItems != 0 || host.queueBytes != 0 {
		t.Fatalf("queue accounting after drain = %d, %d", host.queueItems, host.queueBytes)
	}
}

func TestHostLateJoinsOneProposalBeforeCapturingReady(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(31)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := runtime.identity.Group
	if err := host.EnqueueProposal(group, []byte{1}); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Kind != ProgressProposal || progress.ProposalCount != 1 {
		t.Fatalf("first proposal turn = %+v, %v, %v", progress, done, err)
	}
	runtime.windowOpen = true
	runtime.windowEntries = raftmodel.MaxProposalBatchEntries - 1
	runtime.windowBytes = raftmodel.MaxProposalBatchBytes - 1
	runtime.ready = []fakeReady{{kind: raftmember.DriveCaptured}}
	driveCalls := runtime.driveCalls
	if err := host.EnqueueProposal(group, []byte{2}); err != nil {
		t.Fatal(err)
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Kind != ProgressProposal || !progress.LateJoinUsed ||
		progress.LateJoinMissed || progress.LateJoinQueued != 1 || progress.LateJoinEntries != 1 ||
		progress.ProposalCount != 1 || runtime.driveCalls != driveCalls {
		t.Fatalf("late-join turn = %+v, %v, %v drive calls=%d want=%d", progress, done, err,
			runtime.driveCalls, driveCalls)
	}
	if len(runtime.proposals) != 2 || runtime.proposals[0][0] != 1 || runtime.proposals[1][0] != 2 {
		t.Fatalf("admitted proposals = %v", runtime.proposals)
	}
	// A third proposal stays queued: the marker forces the following Host turn
	// to capture the current Ready instead of opening a second late join.
	if err := host.EnqueueProposal(group, []byte{3}); err != nil {
		t.Fatal(err)
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Kind != ProgressReady ||
		progress.CapturedProposalCount != 2 || progress.CapturedProposalBytes != 2 ||
		progress.LateJoinUsed || progress.LateJoinMissed || len(runtime.proposals) != 2 ||
		len(runtime.capturedProposals) != 2 || runtime.capturedProposals[0][0] != 1 ||
		runtime.capturedProposals[1][0] != 2 {
		t.Fatalf("capture after one late join = %+v, %v, %v proposals=%v", progress, done, err,
			runtime.proposals)
	}
}

func TestHostLateJoinMarkerSurvivesRetainedLifecycleTurn(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(36)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := runtime.identity.Group
	if err := host.EnqueueProposal(group, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if progress, done, err := host.RunOne(); err != nil || !done ||
		progress.Kind != ProgressProposal {
		t.Fatalf("first proposal turn = %+v, %v, %v", progress, done, err)
	}
	runtime.windowOpen = true
	runtime.windowEntries = raftmodel.MaxProposalBatchEntries - 1
	runtime.windowBytes = raftmodel.MaxProposalBatchBytes - 1
	runtime.ready = []fakeReady{
		{kind: raftmember.DriveMessage},
		{kind: raftmember.DriveCaptured},
	}
	if err := host.EnqueueProposal(group, []byte{2}); err != nil {
		t.Fatal(err)
	}
	if progress, done, err := host.RunOne(); err != nil || !done ||
		progress.Kind != ProgressProposal || !progress.LateJoinUsed {
		t.Fatalf("late-join turn = %+v, %v, %v", progress, done, err)
	}
	if err := host.EnqueueProposal(group, []byte{3}); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.ReadyKind != raftmember.DriveMessage ||
		progress.LateJoinUsed || progress.LateJoinMissed || len(runtime.proposals) != 2 ||
		host.groups[group].proposals.len() != 1 {
		t.Fatalf("retained lifecycle turn = %+v, %v, %v proposals=%v queued=%d", progress,
			done, err, runtime.proposals, host.groups[group].proposals.len())
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.ReadyKind != raftmember.DriveCaptured ||
		progress.CapturedProposalCount != 2 || len(runtime.proposals) != 2 ||
		host.groups[group].proposals.len() != 1 {
		t.Fatalf("capture after retained lifecycle turn = %+v, %v, %v proposals=%v queued=%d",
			progress, done, err, runtime.proposals, host.groups[group].proposals.len())
	}
}

func TestHostLateJoinYieldsToNextInputClass(t *testing.T) {
	controls := []struct {
		name string
		add  func(*Host, raftmember.GroupKey, uint64) error
	}{
		{name: "message", add: func(host *Host, group raftmember.GroupKey, memberID uint64) error {
			return host.EnqueueMessage(group, hostMessage(99, memberID, "control"))
		}},
		{name: "tick", add: func(host *Host, group raftmember.GroupKey, _ uint64) error {
			return host.RequestTick(group)
		}},
		{name: "campaign", add: func(host *Host, group raftmember.GroupKey, _ uint64) error {
			return host.RequestCampaign(group)
		}},
	}
	for _, control := range controls {
		t.Run(control.name, func(t *testing.T) {
			host, err := NewHost(testHostLimits())
			if err != nil {
				t.Fatal(err)
			}
			runtime := newFakeRuntime(byte(41 + len(control.name)))
			if err := host.addRuntime(runtime); err != nil {
				t.Fatal(err)
			}
			group := runtime.identity.Group
			if err := host.EnqueueProposal(group, []byte{1}); err != nil {
				t.Fatal(err)
			}
			if progress, done, err := host.RunOne(); err != nil || !done ||
				progress.Kind != ProgressProposal {
				t.Fatalf("first proposal turn = %+v, %v, %v", progress, done, err)
			}
			runtime.windowOpen = true
			runtime.windowEntries = raftmodel.MaxProposalBatchEntries - 1
			runtime.windowBytes = raftmodel.MaxProposalBatchBytes - 1
			runtime.ready = []fakeReady{{kind: raftmember.DriveCaptured}}
			if err := host.EnqueueProposal(group, []byte{2}); err != nil {
				t.Fatal(err)
			}
			if err := control.add(host, group, runtime.identity.MemberID); err != nil {
				t.Fatal(err)
			}
			progress, done, err := host.RunOne()
			if err != nil || !done || progress.Kind != ProgressReady ||
				!progress.LateJoinMissed || progress.LateJoinUsed || progress.LateJoinQueued != 1 ||
				len(runtime.proposals) != 1 {
				t.Fatalf("control capture = %+v, %v, %v proposals=%v", progress, done, err,
					runtime.proposals)
			}
		})
	}
}

func TestHostLateJoinOversizedProposalWaitsForCapture(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(52)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := runtime.identity.Group
	if err := host.EnqueueProposal(group, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if progress, done, err := host.RunOne(); err != nil || !done ||
		progress.Kind != ProgressProposal {
		t.Fatalf("first proposal turn = %+v, %v, %v", progress, done, err)
	}
	runtime.windowOpen = true
	runtime.windowEntries = raftmodel.MaxProposalBatchEntries - 1
	runtime.windowBytes = 1
	runtime.ready = []fakeReady{{kind: raftmember.DriveCaptured}}
	if err := host.EnqueueProposal(group, []byte{2, 3}); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Kind != ProgressReady || !progress.LateJoinMissed ||
		progress.LateJoinUsed || len(runtime.proposals) != 1 || host.groups[group].proposals.len() != 1 {
		t.Fatalf("oversized late-join capture = %+v, %v, %v proposals=%v queued=%d",
			progress, done, err, runtime.proposals, host.groups[group].proposals.len())
	}
}

func TestHostSurfacesMembershipReadControlsAndOutcomes(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(4)
	runtime.publication = raftmodel.Publication{Applied: 9, ReplicaSetVersion: 7}
	runtime.status = raftmember.RuntimeStatus{
		MemberID: runtime.identity.MemberID, LeaderID: runtime.identity.MemberID,
		Term: 5, Commit: 9, Applied: 9,
	}
	runtime.progress = map[uint64]raftmodel.MemberProgress{
		99: {Match: 9, Next: 10, RecentActive: true},
	}
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, err)
	}

	member := uint64(99)
	change := &pb.ConfChange{
		Type: pb.ConfChangeAddLearnerNode.Enum(), NodeId: &member,
	}
	if err := host.ProposeConfChange(runtime.identity.Group, change); err != nil {
		t.Fatal(err)
	}
	member = 100
	if len(runtime.confChanges) != 1 || runtime.confChanges[0].GetChanges()[0].GetNodeId() != 99 {
		t.Fatalf("detached configuration changes = %+v", runtime.confChanges)
	}

	context := []byte("linearizable-read")
	if err := host.ReadIndex(runtime.identity.Group, context); err != nil {
		t.Fatal(err)
	}
	context[0] = 'X'
	if len(runtime.readContexts) != 1 || string(runtime.readContexts[0]) != "linearizable-read" {
		t.Fatalf("detached read contexts = %q", runtime.readContexts)
	}
	publication, err := host.Publication(runtime.identity.Group)
	if err != nil || publication.Applied != 9 || publication.ReplicaSetVersion != 7 {
		t.Fatalf("Publication = %+v, %v", publication, err)
	}
	runtime.snapshotState = replicatedstate.State{Applied: 9, SnapshotBaseDigest: [32]byte{1}}
	snapshotState, err := host.SnapshotState(runtime.identity.Group)
	if err != nil || snapshotState.Applied != 9 || snapshotState.SnapshotBaseDigest[0] != 1 {
		t.Fatalf("SnapshotState = %+v, %v", snapshotState, err)
	}
	runtime.snapshotFence = replicatedstate.SnapshotFence{Applied: 10, DataChainDigest: [32]byte{2}}
	snapshotFence, err := host.SnapshotAuthorizationFence(runtime.identity.Group)
	if err != nil || snapshotFence.Applied != 10 || snapshotFence.DataChainDigest[0] != 2 {
		t.Fatalf("SnapshotAuthorizationFence = %+v, %v", snapshotFence, err)
	}
	status, err := host.Status(runtime.identity.Group)
	if err != nil || status.Term != 5 || status.Commit != 9 {
		t.Fatalf("Status = %+v, %v", status, err)
	}
	memberProgress, found, err := host.Progress(runtime.identity.Group, 99)
	if err != nil || !found || memberProgress.Match != 9 || !memberProgress.RecentActive {
		t.Fatalf("Progress = %+v, %t, %v", memberProgress, found, err)
	}
	guard, err := host.PrepareLeaderTransfer(runtime.identity.Group, 99)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.CheckLeaderTransferReady(runtime.identity.Group, guard); err != nil {
		t.Fatal(err)
	}
	if err := host.TransferLeader(runtime.identity.Group, guard); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(runtime.transfers, []uint64{99}) {
		t.Fatalf("leader transfers = %v", runtime.transfers)
	}

	runtime.ready = []fakeReady{{
		kind: raftmember.DriveReadStatesFinished,
		readOutcomes: []raftmodel.ReadOutcome{{Barrier: raftmodel.ReadBarrier{
			Context: []byte("linearizable-read"), Index: 9, Term: 3, Incarnation: 1,
		}}},
	}}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.ReadyKind != raftmember.DriveReadStatesFinished ||
		len(progress.ReadOutcomes) != 1 ||
		string(progress.ReadOutcomes[0].Barrier.Context) != "linearizable-read" {
		t.Fatalf("read outcome progress = %+v, %t, %v", progress, done, err)
	}
}

func TestHostReadIndexReadyRefusalRewakesRuntime(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(94)
	if err = host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, runErr := host.RunOne(); done || runErr != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, runErr)
	}

	runtime.inputErr = raftmodel.ErrReadyPending
	context := []byte("deferred-linearizable-read")
	if err = host.ReadIndex(runtime.identity.Group, context); !errors.Is(err, raftmodel.ErrReadyPending) ||
		host.runnableLen() != 1 {
		t.Fatalf("ReadIndex refusal err=%v runnable=%d", err, host.runnableLen())
	}
	runtime.inputErr = nil
	runtime.ready = append(runtime.ready, fakeReady{kind: raftmember.DrivePersisted})
	progress, done, runErr := host.RunOne()
	if runErr != nil || !done || progress.Kind != ProgressReady ||
		progress.ReadyKind != raftmember.DrivePersisted {
		t.Fatalf("Ready after refusal = %+v, %t, %v", progress, done, runErr)
	}
	if len(runtime.readContexts) != 1 || string(runtime.readContexts[0]) != string(context) {
		t.Fatalf("retained read contexts = %q", runtime.readContexts)
	}
}

func TestHostAdoptMessageTransfersExactOwnedMessageOnlyOnSuccess(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(73)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	key := runtime.identity.Group
	message := hostMessage(99, runtime.identity.MemberID, "owned")
	if err := host.AdoptMessage(key, message); err != nil {
		t.Fatal(err)
	}
	queued := host.groups[key].messages.items[0].message
	if queued != message {
		t.Fatal("AdoptMessage cloned instead of transferring the detached message")
	}
	if host.queueItems != 1 {
		t.Fatalf("queue items = %d, want 1", host.queueItems)
	}

	limits := testHostLimits()
	limits.MaxGroupItems = 1
	limits.MaxPendingTicks = 1
	full, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	other := newFakeRuntime(74)
	if err := full.addRuntime(other); err != nil {
		t.Fatal(err)
	}
	if err := full.RequestTick(other.identity.Group); err != nil {
		t.Fatal(err)
	}
	rejected := hostMessage(99, other.identity.MemberID, "caller-retains")
	if err := full.AdoptMessage(other.identity.Group, rejected); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("AdoptMessage at bound = %v, want ErrQueueFull", err)
	}
	if got := string(rejected.GetContext()); got != "caller-retains" {
		t.Fatalf("rejected message changed to %q", got)
	}
	if full.groups[other.identity.Group].messages.len() != 0 {
		t.Fatal("failed AdoptMessage retained caller message")
	}
}

func TestHostIdleGroupLeavesRunnableQueue(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(4)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("initial idle probe = %t, %v", done, err)
	}
	if runtime.driveCalls != 1 || host.runnableLen() != 0 {
		t.Fatalf("idle probe calls=%d runnable=%d", runtime.driveCalls, host.runnableLen())
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("dormant RunOne = %t, %v", done, err)
	}
	if runtime.driveCalls != 1 {
		t.Fatalf("dormant group was polled again: %d calls", runtime.driveCalls)
	}
	if err := host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Kind != ProgressTick {
		t.Fatalf("explicit wake = %+v, %t, %v", progress, done, err)
	}
}

func TestHostSchemaQuiescenceLatchesAdmissionUntilQueuedWorkDrains(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(91)
	if err = host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, runErr := host.RunOne(); done || runErr != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, runErr)
	}
	if err = host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err = host.QuiesceSQLGeneration(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("quiesce with admitted tick = %v", err)
	}
	if err = host.RequestTick(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("tick admitted while quiescing: %v", err)
	}
	if err = host.RequestCampaign(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("campaign admitted while quiescing: %v", err)
	}
	if err = host.EnqueueProposal(runtime.identity.Group, []byte("next")); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("proposal admitted while quiescing: %v", err)
	}
	message := hostMessage(runtime.identity.MemberID+1, runtime.identity.MemberID, "quiescing")
	if err = host.EnqueueMessage(runtime.identity.Group, message); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("message admitted while quiescing: %v", err)
	}
	if _, done, runErr := host.RunOne(); !done || runErr != nil {
		t.Fatalf("drain admitted tick = %t, %v", done, runErr)
	}
	if err = host.QuiesceSQLGeneration(runtime.identity.Group); err != nil {
		t.Fatalf("quiesce after drain: %v", err)
	}
	if runtime.schemaQuiesceCalls != 1 {
		t.Fatalf("runtime quiesce calls = %d", runtime.schemaQuiesceCalls)
	}
}

func TestHostSchemaQuiescenceRefusalRewakesUncountedRuntimeReady(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(92)
	runtime.schemaQuiesceErrs = []error{raftmodel.ErrReadyPending}
	if err = host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, runErr := host.RunOne(); done || runErr != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, runErr)
	}
	if err = host.QuiesceSQLGeneration(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) ||
		host.runnableLen() != 1 {
		t.Fatalf("runtime refusal err=%v runnable=%d", err, host.runnableLen())
	}
	if _, done, runErr := host.RunOne(); done || runErr != nil {
		t.Fatalf("runtime drain probe = %t, %v", done, runErr)
	}
	if err = host.QuiesceSQLGeneration(runtime.identity.Group); err != nil {
		t.Fatalf("retry quiesce: %v", err)
	}
}

func TestHostSchemaQuiescenceFencesLeaderTransferLifecycle(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(95)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	key := runtime.identity.Group

	guard, err := host.PrepareLeaderTransfer(key, 99)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.preparedTransfer != 99 {
		t.Fatalf("prepared transfer = %d, want 99", runtime.preparedTransfer)
	}
	if err := host.QuiesceSQLGeneration(key); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("quiesce admitted prepared transfer: %v", err)
	}
	if group := host.groups[key]; group.schemaQuiescing || group.schemaQuiesced {
		t.Fatalf("quiesce latched with a pending transfer: quiescing=%v quiesced=%v",
			group.schemaQuiescing, group.schemaQuiesced)
	}
	if err := host.CancelLeaderTransfer(key, guard); err != nil {
		t.Fatal(err)
	}

	if err := host.RequestTick(key); err != nil {
		t.Fatal(err)
	}
	if err := host.QuiesceSQLGeneration(key); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("quiesce with queued tick = %v", err)
	}
	if !host.groups[key].schemaQuiescing || host.groups[key].schemaQuiesced {
		t.Fatalf("quiesce did not retain its admission fence: quiescing=%v quiesced=%v",
			host.groups[key].schemaQuiescing, host.groups[key].schemaQuiesced)
	}
	if _, err := host.PrepareLeaderTransfer(key, 99); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("transfer prepared during unfinished quiesce: %v", err)
	}
	if runtime.preparedTransfer != 0 {
		t.Fatalf("unfinished quiesce changed transfer state to %d", runtime.preparedTransfer)
	}

	if _, done, err := host.RunOne(); err != nil || !done {
		t.Fatalf("drain queued tick = done %v err %v", done, err)
	}
	if err := host.QuiesceSQLGeneration(key); err != nil {
		t.Fatalf("quiesce after draining tick: %v", err)
	}
	if !host.groups[key].schemaQuiesced {
		t.Fatal("group did not enter quiesced state")
	}
	if err := host.CheckLeaderTransferReady(key, guard); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("stale readiness probe crossed quiesced fence: %v", err)
	}
	if err := host.TransferLeader(key, guard); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("stale transfer crossed quiesced fence: %v", err)
	}
	if runtime.preparedTransfer != 0 || len(runtime.transfers) != 0 {
		t.Fatalf("quiesced stale guard changed runtime: prepared=%d transfers=%v",
			runtime.preparedTransfer, runtime.transfers)
	}
}

func TestHostCommittedSchemaFenceKeepsRaftHeartbeatsAlive(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(93)
	if err = host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, runErr := host.RunOne(); done || runErr != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, runErr)
	}
	if err = host.FenceCommittedSchemaGeneration(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err = host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatalf("committed schema fence stopped Raft heartbeat tick: %v", err)
	}
	if err = host.RequestCampaign(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("committed schema fence admitted campaign: %v", err)
	}
	if err = host.EnqueueProposal(runtime.identity.Group, []byte("next")); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("committed schema fence admitted proposal: %v", err)
	}
	progress, done, runErr := host.RunOne()
	if runErr != nil || !done || progress.Kind != ProgressTick {
		t.Fatalf("heartbeat tick = %+v, %t, %v", progress, done, runErr)
	}
}

func TestHostRunnableQueueReusesCapacityWithoutAllocation(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(5)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := host.groups[runtime.identity.Group]
	if group == nil || cap(host.runnable) == 0 {
		t.Fatal("initial runnable queue has no retained capacity")
	}
	initialCapacity := cap(host.runnable)
	allocs := testing.AllocsPerRun(1_000, func() {
		popped := host.popRunnable()
		if popped != group {
			panic("unexpected runnable group")
		}
		host.wake(popped)
	})
	if allocs != 0 {
		t.Fatalf("runnable pop/wake allocations = %v, want 0", allocs)
	}
	if cap(host.runnable) != initialCapacity || host.runnableLen() != 1 {
		t.Fatalf(
			"runnable queue capacity/length = %d/%d, want %d/1",
			cap(host.runnable), host.runnableLen(), initialCapacity,
		)
	}
}

func TestHostReadyFirstAndGroupRoundRobin(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtimes := []*fakeRuntime{newFakeRuntime(10), newFakeRuntime(20), newFakeRuntime(30)}
	for _, runtime := range runtimes {
		runtime.ready = []fakeReady{{kind: raftmember.DriveCaptured}}
		if err := host.addRuntime(runtime); err != nil {
			t.Fatal(err)
		}
		if err := host.EnqueueProposal(runtime.identity.Group, []byte("queued")); err != nil {
			t.Fatal(err)
		}
	}
	for index, runtime := range runtimes {
		progress, done, runErr := host.RunOne()
		if runErr != nil || !done || progress.Kind != ProgressReady || progress.Group != runtime.identity.Group {
			t.Fatalf("round %d = %+v, %t, %v", index, progress, done, runErr)
		}
	}
	for index, runtime := range runtimes {
		progress, done, runErr := host.RunOne()
		if runErr != nil || !done || progress.Kind != ProgressProposal || progress.Group != runtime.identity.Group {
			t.Fatalf("proposal round %d = %+v, %t, %v", index, progress, done, runErr)
		}
	}
}

func TestHostProposalBatchPreservesGroupAndInputClassFairness(t *testing.T) {
	limits := testHostLimits()
	limits.MaxQueueItems = 128
	limits.MaxGroupItems = 128
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	first, second := newFakeRuntime(31), newFakeRuntime(32)
	if err := host.addRuntime(first); err != nil {
		t.Fatal(err)
	}
	for entry := 0; entry < raftmodel.MaxProposalBatchEntries+1; entry++ {
		if err := host.EnqueueProposal(first.identity.Group, []byte{byte(entry)}); err != nil {
			t.Fatalf("EnqueueProposal(%d) error = %v", entry, err)
		}
	}
	if err := host.RequestTick(first.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err := host.addRuntime(second); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestTick(second.identity.Group); err != nil {
		t.Fatal(err)
	}

	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Group != first.identity.Group ||
		progress.Kind != ProgressProposal ||
		progress.ProposalCount != raftmodel.MaxProposalBatchEntries ||
		progress.ProposalBytes != int64(raftmodel.MaxProposalBatchEntries) ||
		len(first.proposals) != raftmodel.MaxProposalBatchEntries {
		t.Fatalf("first proposal batch = %+v, %t, %v; proposals=%d", progress, done, err, len(first.proposals))
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Group != second.identity.Group || progress.Kind != ProgressTick {
		t.Fatalf("other-group turn = %+v, %t, %v", progress, done, err)
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Group != first.identity.Group || progress.Kind != ProgressTick {
		t.Fatalf("next input-class turn = %+v, %t, %v", progress, done, err)
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Group != first.identity.Group ||
		progress.Kind != ProgressProposal || progress.ProposalCount != 1 || progress.ProposalBytes != 1 ||
		len(first.proposals) != raftmodel.MaxProposalBatchEntries+1 {
		t.Fatalf("proposal remainder = %+v, %t, %v; proposals=%d", progress, done, err, len(first.proposals))
	}
	if host.queueItems != 0 || host.queueBytes != 0 {
		t.Fatalf("queue accounting after batches = %d/%d", host.queueItems, host.queueBytes)
	}
}

func TestHostTrackedProposalBatchUsesOneRuntimeCallAndFallsBackAtomically(t *testing.T) {
	for _, test := range []struct {
		name      string
		batchErr  error
		wantCalls int
	}{
		{name: "multi-entry", wantCalls: 1},
		{name: "fallback", batchErr: raftmodel.ErrAdmissionBound, wantCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var admissions []ProposalAdmission
			host, err := newTestServingHost(
				testHostLimits(), settleNoLocalWaiters,
				func(admission ProposalAdmission) { admissions = append(admissions, admission) },
				ignoreProposalGroupTermination, retainProposalGroupPending,
			)
			if err != nil {
				t.Fatal(err)
			}
			runtime := &fakeBatchRuntime{fakeRuntime: newFakeRuntime(35), batchErr: test.batchErr}
			if err = host.addRuntime(runtime); err != nil {
				t.Fatal(err)
			}
			for index := 1; index <= 3; index++ {
				token := ProposalToken{uint64(index), 1, uint64(index), 1}
				if err = host.EnqueueTrackedProposal(runtime.identity.Group, []byte{byte(index)}, token); err != nil {
					t.Fatal(err)
				}
			}
			progress, done, runErr := host.RunOne()
			if runErr != nil || !done || progress.ProposalCount != 3 ||
				runtime.batchCalls != test.wantCalls || len(runtime.proposals) != 3 || len(admissions) != 3 {
				t.Fatalf("batch progress=%+v done=%t err=%v calls=%d proposals=%d admissions=%+v",
					progress, done, runErr, runtime.batchCalls, len(runtime.proposals), admissions)
			}
			for _, admission := range admissions {
				if !admission.Admitted {
					t.Fatalf("proposal was not admitted: %+v", admission)
				}
			}
		})
	}
}

func TestHostProposalBatchByteTargetAndOversizedFirst(t *testing.T) {
	t.Run("exact target", func(t *testing.T) {
		host, err := NewHost(testHostLimits())
		if err != nil {
			t.Fatal(err)
		}
		runtime := newFakeRuntime(33)
		if err := host.addRuntime(runtime); err != nil {
			t.Fatal(err)
		}
		half := make([]byte, int(raftmodel.MaxProposalBatchBytes/2))
		for _, proposal := range [][]byte{half, half, {1}} {
			if err := host.EnqueueProposal(runtime.identity.Group, proposal); err != nil {
				t.Fatal(err)
			}
		}
		progress, done, err := host.RunOne()
		if err != nil || !done || progress.Kind != ProgressProposal || progress.ProposalCount != 2 ||
			progress.ProposalBytes != raftmodel.MaxProposalBatchBytes || len(runtime.proposals) != 2 {
			t.Fatalf("exact-target batch = %+v, %t, %v; proposals=%d", progress, done, err, len(runtime.proposals))
		}
		if host.groups[runtime.identity.Group].proposals.len() != 1 {
			t.Fatalf("exact-target remainder = %d", host.groups[runtime.identity.Group].proposals.len())
		}
	})

	t.Run("oversized first", func(t *testing.T) {
		host, err := NewHost(testHostLimits())
		if err != nil {
			t.Fatal(err)
		}
		runtime := newFakeRuntime(34)
		if err := host.addRuntime(runtime); err != nil {
			t.Fatal(err)
		}
		oversized := make([]byte, int(raftmodel.MaxProposalBatchBytes)+1)
		if err := host.EnqueueProposal(runtime.identity.Group, oversized); err != nil {
			t.Fatal(err)
		}
		if err := host.EnqueueProposal(runtime.identity.Group, []byte{1}); err != nil {
			t.Fatal(err)
		}
		progress, done, err := host.RunOne()
		if err != nil || !done || progress.Kind != ProgressProposal || progress.ProposalCount != 1 ||
			progress.ProposalBytes != int64(len(oversized)) || len(runtime.proposals) != 1 ||
			len(runtime.proposals[0]) != len(oversized) {
			t.Fatalf("oversized-first batch = %+v, %t, %v; proposals=%d", progress, done, err, len(runtime.proposals))
		}
		if host.groups[runtime.identity.Group].proposals.len() != 1 {
			t.Fatalf("oversized-first remainder = %d", host.groups[runtime.identity.Group].proposals.len())
		}
	})
}

func TestHostOutboxBackpressureDoesNotStarveAnotherGroup(t *testing.T) {
	limits := testHostLimits()
	limits.MaxOutboxItems = 1
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	first, second := newFakeRuntime(40), newFakeRuntime(50)
	firstMessage := hostMessage(first.identity.MemberID, 999, "")
	secondMessage := hostMessage(second.identity.MemberID, 999, "")
	first.ready = []fakeReady{{kind: raftmember.DriveMessage, outbound: firstMessage}}
	second.ready = []fakeReady{{kind: raftmember.DriveMessage, outbound: secondMessage}}
	if err := host.addRuntime(first); err != nil {
		t.Fatal(err)
	}
	if err := host.addRuntime(second); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestTick(first.identity.Group); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if err != nil || !done || progress.Group != first.identity.Group || progress.Kind != ProgressReady {
		t.Fatalf("first outbound = %+v, %t, %v", progress, done, err)
	}
	// The second group is blocked on the full outbox, but scanning continues to
	// the first group's queued tick.
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Group != first.identity.Group || progress.Kind != ProgressTick {
		t.Fatalf("backpressure fairness = %+v, %t, %v", progress, done, err)
	}
	outbound, ok := host.PopOutbound()
	if !ok || !proto.Equal(outbound.Message, firstMessage) {
		t.Fatalf("first PopOutbound = %+v, %t", outbound, ok)
	}
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.Group != second.identity.Group || progress.Kind != ProgressReady {
		t.Fatalf("second outbound retry = %+v, %t, %v", progress, done, err)
	}
	secondMessage.Term = hostUint64Ptr(9)
	outbound, ok = host.PopOutbound()
	if !ok || outbound.Message.GetTerm() != 1 {
		t.Fatalf("outbound clone retained runtime alias: %+v", outbound)
	}
}

func TestHostConsumesInvalidInputAndLatchesRuntimeFailureOnce(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(60)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	runtime.inputErr = errors.New("invalid queued request")
	for _, proposal := range [][]byte{[]byte("bad"), []byte("later-1"), []byte("later-2")} {
		if err := host.EnqueueProposal(runtime.identity.Group, proposal); err != nil {
			t.Fatal(err)
		}
	}
	progress, done, err := host.RunOne()
	if err == nil || !done || progress.Kind != ProgressProposal ||
		progress.ProposalCount != 1 || progress.ProposalBytes != int64(len("bad")) {
		t.Fatalf("invalid input = %+v, %t, %v", progress, done, err)
	}
	group := host.groups[runtime.identity.Group]
	if host.queueItems != 2 || host.queueBytes != int64(len("later-1")+len("later-2")) ||
		group.items != 2 || group.proposals.len() != 2 || len(runtime.proposals) != 1 {
		t.Fatalf(
			"proposal error accounting global=%d/%d group=%d proposals=%d consumed=%d",
			host.queueItems, host.queueBytes, group.items, group.proposals.len(), len(runtime.proposals),
		)
	}
	runtime.inputErr = nil
	if err := host.EnqueueProposal(runtime.identity.Group, []byte("retained")); err != nil {
		t.Fatal(err)
	}
	if err := host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	runtime.failureOnReadyError = true
	runtime.ready = []fakeReady{{err: errors.Join(raftmember.ErrRuntimeFailed, errors.New("terminal"))}}
	progress, done, err = host.RunOne()
	if err == nil || !done || progress.Kind != ProgressFault {
		t.Fatalf("runtime fault = %+v, %t, %v", progress, done, err)
	}
	if host.queueItems != 0 || host.queueBytes != 0 || host.groups[runtime.identity.Group].items != 0 {
		t.Fatalf("fault retained queue capacity: global=%d/%d group=%d",
			host.queueItems, host.queueBytes, host.groups[runtime.identity.Group].items)
	}
	if _, done, err = host.RunOne(); done || err != nil {
		t.Fatalf("latched fault reran = %t, %v", done, err)
	}
}

func TestHostProposalFaultRetainsConsumedPrefixAccounting(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(61)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	for _, proposal := range [][]byte{[]byte("fault"), []byte("purged-1"), []byte("purged-2")} {
		if err := host.EnqueueProposal(runtime.identity.Group, proposal); err != nil {
			t.Fatal(err)
		}
	}
	runtime.inputErr = errors.Join(raftmember.ErrRuntimeFailed, errors.New("terminal proposal"))

	progress, done, err := host.RunOne()
	if !errors.Is(err, raftmember.ErrRuntimeFailed) || !done ||
		progress.Kind != ProgressFault || progress.Group != runtime.identity.Group ||
		progress.ProposalCount != 1 || progress.ProposalBytes != int64(len("fault")) {
		t.Fatalf("proposal fault = %+v, %t, %v", progress, done, err)
	}
	if host.queueItems != 0 || host.queueBytes != 0 ||
		host.groups[runtime.identity.Group].proposals.len() != 0 {
		t.Fatalf(
			"proposal fault retained queue: global=%d/%d group=%d",
			host.queueItems, host.queueBytes, host.groups[runtime.identity.Group].proposals.len(),
		)
	}
}

func TestHostRejectsClosedRuntimeAndMisroutedMessageBeforeCharge(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	closed := newFakeRuntime(62)
	closed.failure = raftmember.ErrRuntimeClosed
	if err := host.addRuntime(closed); !errors.Is(err, ErrGroupFaulted) {
		t.Fatalf("Add(closed) = %v", err)
	}
	if closed.closeCalls != 0 {
		t.Fatal("failed closed-runtime Add stole ownership")
	}
	runtime := newFakeRuntime(63)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	misrouted := hostMessage(99, runtime.identity.MemberID+1, "wrong")
	if err := host.EnqueueMessage(runtime.identity.Group, misrouted); err == nil {
		t.Fatal("misrouted message was accepted")
	}
	if host.queueItems != 0 || host.queueBytes != 0 {
		t.Fatalf("misrouted message charged queue: %d/%d", host.queueItems, host.queueBytes)
	}
}

func TestHostRetriesNonterminalReadyErrorWithoutDroppingPhase(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(61)
	transient := errors.New("transient persist")
	runtime.ready = []fakeReady{{err: transient}}
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	progress, done, err := host.RunOne()
	if !errors.Is(err, transient) || done || progress.Kind != ProgressReady {
		t.Fatalf("transient Ready = %+v, %t, %v", progress, done, err)
	}
	if host.groups[runtime.identity.Group].failure != nil || host.runnableLen() != 1 {
		t.Fatal("nonterminal Ready error was latched or dropped")
	}
	runtime.ready[0].err = nil
	runtime.ready[0].kind = raftmember.DrivePersisted
	progress, done, err = host.RunOne()
	if err != nil || !done || progress.ReadyKind != raftmember.DrivePersisted {
		t.Fatalf("Ready retry = %+v, %t, %v", progress, done, err)
	}
}

func TestHostRejectsRecursiveMessageBeforeCloneAndRetriesClose(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(70)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	cycle := hostMessage(99, runtime.identity.MemberID, "")
	cycle.Responses = []*pb.Message{cycle}
	if err := host.EnqueueMessage(runtime.identity.Group, cycle); err == nil {
		t.Fatal("recursive message was accepted")
	}
	closeErr := errors.New("retry close")
	runtime.closeErrs = []error{closeErr, nil}
	if err := host.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("first Close = %v", err)
	}
	if runtime.closeCalls != 1 {
		t.Fatalf("first close calls = %d", runtime.closeCalls)
	}
	if err := host.Close(); err != nil {
		t.Fatalf("retry Close = %v", err)
	}
	if runtime.closeCalls != 2 {
		t.Fatalf("retry close calls = %d", runtime.closeCalls)
	}
}

func TestHostRemoveRequiresQuiescenceRetriesCloseAndReusesCapacity(t *testing.T) {
	limits := testHostLimits()
	limits.MaxGroups = 1
	host, err := NewHost(limits)
	if err != nil {
		t.Fatal(err)
	}
	first := newFakeRuntime(71)
	if err := host.addRuntime(first); err != nil {
		t.Fatal(err)
	}
	if err := host.Remove(first.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("Remove before initial Ready probe = %v", err)
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("initial Ready probe = %t, %v", done, err)
	}
	if err := host.RequestTick(first.identity.Group); err != nil {
		t.Fatal(err)
	}
	if err := host.Remove(first.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("Remove with queued tick = %v", err)
	}
	if _, done, err := host.RunOne(); !done || err != nil {
		t.Fatalf("drain tick = %t, %v", done, err)
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("post-tick Ready probe = %t, %v", done, err)
	}
	closeErr := errors.New("incomplete group close")
	first.closeErrs = []error{closeErr, nil}
	if err := host.Remove(first.identity.Group); !errors.Is(err, closeErr) {
		t.Fatalf("first Remove = %v", err)
	}
	if err := host.RequestTick(first.identity.Group); !errors.Is(err, ErrGroupBusy) {
		t.Fatalf("retiring group accepted input: %v", err)
	}
	if err := host.Remove(first.identity.Group); err != nil {
		t.Fatalf("retry Remove = %v", err)
	}
	if len(host.order) != 0 || len(host.groups) != 0 {
		t.Fatalf("removed group retained: order=%d groups=%d", len(host.order), len(host.groups))
	}
	second := newFakeRuntime(72)
	if err := host.addRuntime(second); err != nil {
		t.Fatalf("reuse group capacity: %v", err)
	}
}

func TestServingHostRemoveTerminatesClosesThenRetriesSourceRelease(t *testing.T) {
	var events []string
	releaseErr := errors.New("retry source release")
	releaseCalls := 0
	host, err := NewHostWithServingSinks(testHostLimits(), ServingSinks{
		Settle: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
			raftmember.AppliedBatch,
		) error {
			return nil
		},
		Proposals: func(ProposalAdmission) {},
		ProposalGroups: func(ProposalGroupTermination) {
			events = append(events, "terminate")
		},
		ProposalPending: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) bool {
			return false
		},
		ClaimSource: func(
			raftmember.AppliedSourceOwner,
		) (raftmember.AppliedSourceToken, error) {
			events = append(events, "claim")
			return raftmember.AppliedSourceToken{RegistryID: 8, OwnerEpoch: 13}, nil
		},
		ReleaseSource: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) error {
			events = append(events, "release")
			releaseCalls++
			if releaseCalls == 1 {
				return releaseErr
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(72)
	runtime.closeHook = func() { events = append(events, "close") }
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); done || err != nil {
		t.Fatalf("initial probe = %t, %v", done, err)
	}
	if err := host.Remove(runtime.identity.Group); !errors.Is(err, releaseErr) {
		t.Fatalf("first Remove = %v", err)
	}
	group := host.groups[runtime.identity.Group]
	if group == nil || group.runtime != nil || !group.retiring || !group.sourceClaimed ||
		runtime.closeCalls != 1 {
		t.Fatalf("retained release owner = %+v, closes %d", group, runtime.closeCalls)
	}
	if want := []string{"claim", "terminate", "close", "release"}; !slices.Equal(events, want) {
		t.Fatalf("first lifecycle = %v, want %v", events, want)
	}
	if err := host.Remove(runtime.identity.Group); err != nil {
		t.Fatalf("retry Remove = %v", err)
	}
	if runtime.closeCalls != 1 || !slices.Equal(
		events, []string{"claim", "terminate", "close", "release", "release"},
	) {
		t.Fatalf("retry lifecycle = %v, closes %d", events, runtime.closeCalls)
	}
}

func TestServingHostMalformedClaimTokenIsTrackedUntilRelease(t *testing.T) {
	releaseErr := errors.New("malformed claim release failed")
	releaseCalls := 0
	groupCallbacks := 0
	host, err := NewHostWithServingSinks(testHostLimits(), ServingSinks{
		Settle: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
			raftmember.AppliedBatch,
		) error {
			return nil
		},
		Proposals:      func(ProposalAdmission) {},
		ProposalGroups: func(ProposalGroupTermination) { groupCallbacks++ },
		ProposalPending: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) bool {
			return false
		},
		ClaimSource: func(
			raftmember.AppliedSourceOwner,
		) (raftmember.AppliedSourceToken, error) {
			return raftmember.AppliedSourceToken{OwnerEpoch: 9}, nil
		},
		ReleaseSource: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) error {
			releaseCalls++
			if releaseCalls == 1 {
				return releaseErr
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(73)
	if err := host.addRuntime(runtime); !errors.Is(err, ErrSourceOwnerMismatch) ||
		!errors.Is(err, releaseErr) {
		t.Fatalf("malformed Add = %v", err)
	}
	retained := host.groups[runtime.identity.Group]
	if retained == nil || !retained.retiring || !retained.sourceClaimed ||
		retained.runtime != nil || runtime.closeCalls != 0 {
		t.Fatalf("malformed claim tombstone = %+v, closes %d", retained, runtime.closeCalls)
	}
	if err := host.Close(); err != nil {
		t.Fatalf("claim cleanup Close = %v", err)
	}
	if releaseCalls != 2 || groupCallbacks != 0 || len(host.groups) != 0 {
		t.Fatalf("claim cleanup = releases %d callbacks %d groups %d",
			releaseCalls, groupCallbacks, len(host.groups))
	}
	if err := runtime.Close(); err != nil || runtime.closeCalls != 1 {
		t.Fatalf("caller-owned runtime close = %v, calls %d", err, runtime.closeCalls)
	}
}

func TestHostTrackedProposalLifecyclePreservesAcceptedPrefixAndProgress(t *testing.T) {
	var admissions []ProposalAdmission
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) { admissions = append(admissions, admission) },
		ignoreProposalGroupTermination,
		retainProposalGroupPending,
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(91)
	runtime.proposalErrs = []error{nil, raftmodel.ErrReadyPending}
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	tokens := []ProposalToken{{1}, {2}, {3}}
	for index := range tokens {
		if err := host.EnqueueTrackedProposal(
			runtime.identity.Group, []byte{byte(index + 1)}, tokens[index],
		); err != nil {
			t.Fatal(err)
		}
	}
	progress, done, err := host.RunOne()
	if !done || !errors.Is(err, raftmodel.ErrReadyPending) ||
		progress.Kind != ProgressProposal || progress.ProposalCount != 2 ||
		progress.ProposalBytes != 2 {
		t.Fatalf("progress = %+v, %v, %v", progress, done, err)
	}
	if len(admissions) != 2 || !admissions[0].Admitted ||
		admissions[0].Token != tokens[0] || admissions[0].Cause != nil ||
		admissions[1].Admitted || admissions[1].Token != tokens[1] ||
		!errors.Is(admissions[1].Cause, raftmodel.ErrReadyPending) {
		t.Fatalf("admissions = %+v", admissions)
	}
	if runtime.statusCalls != 1 {
		t.Fatalf("tracked proposal prefix status calls = %d, want 1", runtime.statusCalls)
	}
	group := host.groups[runtime.identity.Group]
	if group.proposals.len() != 1 || host.queueItems != 1 || group.items != 1 {
		t.Fatalf("remaining queue = proposals %d host %d group %d",
			group.proposals.len(), host.queueItems, group.items)
	}
}

func TestHostFaultPurgeTerminatesEveryTrackedQueueToken(t *testing.T) {
	var admissions []ProposalAdmission
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) { admissions = append(admissions, admission) },
		ignoreProposalGroupTermination,
		retainProposalGroupPending,
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(92)
	runtime.inputErr = raftmember.ErrRuntimeFailed
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	for index := uint64(1); index <= 3; index++ {
		if err := host.EnqueueTrackedProposal(
			runtime.identity.Group, []byte{byte(index)}, ProposalToken{index},
		); err != nil {
			t.Fatal(err)
		}
	}
	progress, done, err := host.RunOne()
	if !done || !errors.Is(err, raftmember.ErrRuntimeFailed) ||
		progress.Kind != ProgressFault || progress.ProposalCount != 1 {
		t.Fatalf("fault = %+v, %v, %v", progress, done, err)
	}
	if len(admissions) != 3 {
		t.Fatalf("admission callbacks = %d", len(admissions))
	}
	for index, admission := range admissions {
		if admission.Admitted || admission.Token != (ProposalToken{uint64(index + 1)}) ||
			admission.Cause == nil {
			t.Fatalf("admission %d = %+v", index, admission)
		}
	}
	if host.queueItems != 0 || host.queueBytes != 0 {
		t.Fatalf("purged accounting = %d, %d", host.queueItems, host.queueBytes)
	}
}

func TestHostClosePendingSettlementPreflightLeavesEveryGroupRunnable(t *testing.T) {
	var admissions []ProposalAdmission
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) { admissions = append(admissions, admission) },
		ignoreProposalGroupTermination,
		retainProposalGroupPending,
	)
	if err != nil {
		t.Fatal(err)
	}
	first, second := newFakeRuntime(93), newFakeRuntime(94)
	first.pendingSettlement = true
	if err := host.addRuntime(first); err != nil {
		t.Fatal(err)
	}
	if err := host.addRuntime(second); err != nil {
		t.Fatal(err)
	}
	token := ProposalToken{7, 8, 9, 10}
	if err := host.EnqueueTrackedProposal(second.identity.Group, []byte{1, 2}, token); err != nil {
		t.Fatal(err)
	}
	beforeRunnable, beforeItems, beforeBytes := host.runnableLen(), host.queueItems, host.queueBytes
	if err := host.Close(); !errors.Is(err, raftmember.ErrResultSettlementPending) ||
		!errors.Is(err, ErrGroupBusy) {
		t.Fatalf("Close preflight = %v", err)
	}
	if host.closed || host.runnableLen() != beforeRunnable || host.queueItems != beforeItems ||
		host.queueBytes != beforeBytes || first.closeCalls != 0 || second.closeCalls != 0 ||
		len(admissions) != 0 {
		t.Fatalf("Close mutated host: closed=%v runnable=%d items=%d bytes=%d calls=%d/%d callbacks=%d",
			host.closed, host.runnableLen(), host.queueItems, host.queueBytes,
			first.closeCalls, second.closeCalls, len(admissions))
	}
	first.pendingSettlement = false
	if err := host.Close(); err != nil {
		t.Fatal(err)
	}
	if !host.closed || len(admissions) != 1 || admissions[0].Token != token ||
		admissions[0].Admitted || !errors.Is(admissions[0].Cause, ErrHostClosed) {
		t.Fatalf("terminal close = closed %v callbacks %+v", host.closed, admissions)
	}
}

func TestHostRemovePendingSettlementPreflightDoesNotRetireGroup(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(97)
	runtime.pendingSettlement = true
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := host.groups[runtime.identity.Group]
	beforeRunnable := host.runnableLen()
	if err := host.Remove(runtime.identity.Group); !errors.Is(err, ErrGroupBusy) ||
		!errors.Is(err, raftmember.ErrResultSettlementPending) {
		t.Fatalf("Remove preflight = %v", err)
	}
	if group.retiring || group.runtime != runtime || host.runnableLen() != beforeRunnable ||
		runtime.closeCalls != 0 {
		t.Fatalf("Remove mutated group: retiring=%v runtime=%p runnable=%d closes=%d",
			group.retiring, group.runtime, host.runnableLen(), runtime.closeCalls)
	}
	runtime.pendingSettlement = false
	if _, done, err := host.RunOne(); err != nil || done {
		t.Fatalf("drain idle probe = %v, %v", done, err)
	}
	if err := host.Remove(runtime.identity.Group); err != nil {
		t.Fatalf("Remove retry = %v", err)
	}
}

func TestHostTrackedProposalRequiresAtomicServingSinkAndQueueCapacity(t *testing.T) {
	ordinary, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	group := newFakeRuntime(96).identity.Group
	if err := ordinary.EnqueueTrackedProposal(
		group, []byte{1}, ProposalToken{1},
	); !errors.Is(err, ErrProposalSinkRequired) {
		t.Fatalf("ordinary tracked proposal = %v", err)
	}
	if host, err := newTestServingHost(
		testHostLimits(), nil, func(ProposalAdmission) {}, ignoreProposalGroupTermination,
		retainProposalGroupPending,
	); host != nil ||
		!errors.Is(err, ErrSettlementSinkRequired) {
		t.Fatalf("nil settlement = %v, %v", host, err)
	}
	if host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters, nil, ignoreProposalGroupTermination,
		retainProposalGroupPending,
	); host != nil ||
		!errors.Is(err, ErrProposalSinkRequired) {
		t.Fatalf("nil lifecycle = %v, %v", host, err)
	}
	if host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters, func(ProposalAdmission) {}, nil,
		retainProposalGroupPending,
	); host != nil || !errors.Is(err, ErrProposalGroupSinkRequired) {
		t.Fatalf("nil group lifecycle = %v, %v", host, err)
	}
	if host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters, func(ProposalAdmission) {},
		ignoreProposalGroupTermination, nil,
	); host != nil || !errors.Is(err, ErrProposalPendingRequired) {
		t.Fatalf("nil group pending = %v, %v", host, err)
	}
	validSinks := ServingSinks{
		Settle: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
			raftmember.AppliedBatch,
		) error {
			return nil
		},
		Proposals:      func(ProposalAdmission) {},
		ProposalGroups: func(ProposalGroupTermination) {},
		ProposalPending: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) bool {
			return false
		},
		ClaimSource: func(
			raftmember.AppliedSourceOwner,
		) (raftmember.AppliedSourceToken, error) {
			return raftmember.AppliedSourceToken{RegistryID: 1, OwnerEpoch: 1}, nil
		},
		ReleaseSource: func(
			raftmember.AppliedSourceOwner,
			raftmember.AppliedSourceToken,
		) error {
			return nil
		},
	}
	missingClaim := validSinks
	missingClaim.ClaimSource = nil
	if host, err := NewHostWithServingSinks(testHostLimits(), missingClaim); host != nil ||
		!errors.Is(err, ErrSourceClaimSinkRequired) {
		t.Fatalf("nil source claim = %v, %v", host, err)
	}
	missingRelease := validSinks
	missingRelease.ReleaseSource = nil
	if host, err := NewHostWithServingSinks(testHostLimits(), missingRelease); host != nil ||
		!errors.Is(err, ErrSourceReleaseSinkRequired) {
		t.Fatalf("nil source release = %v, %v", host, err)
	}

	limits := testHostLimits()
	limits.MaxQueueItems = 1
	limits.MaxGroupItems = 1
	limits.MaxPendingTicks = 1
	callbacks := 0
	host, err := newTestServingHost(
		limits, settleNoLocalWaiters, func(ProposalAdmission) { callbacks++ },
		ignoreProposalGroupTermination,
		retainProposalGroupPending,
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(95)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueTrackedProposal(runtime.identity.Group, []byte{1}, ProposalToken{1}); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueTrackedProposal(
		runtime.identity.Group, []byte{2}, ProposalToken{2},
	); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("full queue = %v", err)
	}
	if callbacks != 0 || host.queueItems != 1 || host.groups[runtime.identity.Group].proposals.len() != 1 {
		t.Fatalf("partial tracked publication = callbacks %d items %d", callbacks, host.queueItems)
	}
}

func TestHostTrackedLeadershipFencesFollowerAndTerminatesOldLeaderBeforeRetry(t *testing.T) {
	var admissions []ProposalAdmission
	var terminations []ProposalGroupTermination
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) { admissions = append(admissions, admission) },
		func(termination ProposalGroupTermination) {
			terminations = append(terminations, termination)
		},
		retainProposalGroupPending,
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(98)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	first := ProposalToken{1, 2, 3, 4}
	if err := host.EnqueueTrackedProposal(runtime.identity.Group, []byte{1}, first); err != nil {
		t.Fatal(err)
	}
	if progress, done, err := host.RunOne(); err != nil || !done ||
		progress.Kind != ProgressProposal {
		t.Fatalf("leader proposal = %+v, %v, %v", progress, done, err)
	}
	if len(admissions) != 1 || !admissions[0].Admitted ||
		host.groups[runtime.identity.Group].trackedLeaderTerm != 1 {
		t.Fatalf("leader admission = %+v term %d", admissions,
			host.groups[runtime.identity.Group].trackedLeaderTerm)
	}

	runtime.status.LeaderID = runtime.identity.MemberID + 1
	runtime.status.RaftState = raft.StateFollower
	runtime.status.Term = 2
	if err := host.RequestTick(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); err != nil || !done {
		t.Fatalf("leadership-loss boundary = %v, %v", done, err)
	}
	if len(terminations) != 1 || terminations[0].Group != runtime.identity.Group ||
		terminations[0].Reason != ProposalGroupLeadershipLost {
		t.Fatalf("leadership termination = %+v", terminations)
	}

	follower := ProposalToken{5, 6, 7, 8}
	if err := host.EnqueueTrackedProposal(runtime.identity.Group, []byte{2}, follower); err != nil {
		t.Fatal(err)
	}
	beforeProposals := len(runtime.proposals)
	if progress, done, err := host.RunOne(); err != nil || !done ||
		progress.Kind != ProgressProposal {
		t.Fatalf("follower proposal = %+v, %v, %v", progress, done, err)
	}
	if len(runtime.proposals) != beforeProposals || len(admissions) != 2 ||
		admissions[1].Admitted || !errors.Is(admissions[1].Cause, raftmodel.ErrNotLeader) {
		t.Fatalf("follower admission forwarded into Raft: proposals %d admissions %+v",
			len(runtime.proposals), admissions)
	}

	runtime.status.LeaderID = runtime.identity.MemberID
	runtime.status.RaftState = raft.StateLeader
	runtime.status.Term = 3
	third := ProposalToken{9, 10, 11, 12}
	if err := host.EnqueueTrackedProposal(runtime.identity.Group, []byte{3}, third); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); err != nil || !done {
		t.Fatalf("new leader proposal = %v, %v", done, err)
	}
	if len(admissions) != 3 || !admissions[2].Admitted ||
		host.groups[runtime.identity.Group].trackedLeaderTerm != 3 {
		t.Fatalf("new leader admission = %+v", admissions)
	}
	if _, done, err := host.RunOne(); err != nil || done {
		t.Fatalf("drain before Remove = %v, %v", done, err)
	}
	if err := host.Remove(runtime.identity.Group); err != nil {
		t.Fatal(err)
	}
	if len(terminations) != 2 || terminations[1].Reason != ProposalGroupRemoved ||
		runtime.closeCalls != 1 {
		t.Fatalf("Remove termination ordering = %+v closes %d", terminations, runtime.closeCalls)
	}
}

func TestHostTrackedLeadershipStopsStatusChecksAfterLastPendingAttempt(t *testing.T) {
	pending := false
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) {
			if admission.Admitted {
				pending = true
			}
		},
		ignoreProposalGroupTermination,
		func(raftmember.GroupKey) bool { return pending },
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(99)
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueTrackedProposal(
		runtime.identity.Group, []byte{1}, ProposalToken{1},
	); err != nil {
		t.Fatal(err)
	}
	if _, done, err := host.RunOne(); err != nil || !done {
		t.Fatalf("tracked proposal = %v, %v", done, err)
	}
	if runtime.statusCalls != 1 ||
		host.groups[runtime.identity.Group].trackedLeaderTerm != 1 {
		t.Fatalf("admitted tracking = status %d term %d", runtime.statusCalls,
			host.groups[runtime.identity.Group].trackedLeaderTerm)
	}

	pending = false
	if _, done, err := host.RunOne(); err != nil || done {
		t.Fatalf("pending-clear scheduler turn = %v, %v", done, err)
	}
	if runtime.statusCalls != 1 ||
		host.groups[runtime.identity.Group].trackedLeaderTerm != 0 {
		t.Fatalf("cleared tracking = status %d term %d", runtime.statusCalls,
			host.groups[runtime.identity.Group].trackedLeaderTerm)
	}
	if _, done, err := host.RunOne(); err != nil || done || runtime.statusCalls != 1 {
		t.Fatalf("idle scheduler retained status tax = %v, %v, calls %d",
			done, err, runtime.statusCalls)
	}
}

func TestHostTrackedProposalRunOneWarmAllocations(t *testing.T) {
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(ProposalAdmission) {}, ignoreProposalGroupTermination,
		func(raftmember.GroupKey) bool { return false },
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(100)
	runtime.discardProposals = true
	if err := host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	group := host.groups[runtime.identity.Group]
	data := []byte{1}
	backing := make([]queuedProposal, 1)
	run := func() {
		backing[0] = queuedProposal{data: data, token: ProposalToken{1}, tracked: true}
		group.proposals.items = backing[:1]
		group.proposals.head = 0
		group.items = 1
		group.bytes = 1
		host.queueItems = 1
		host.queueBytes = 1
		if !group.runnable {
			host.wake(group)
		}
		progress, done, runErr := host.RunOne()
		if runErr != nil || !done || progress.Kind != ProgressProposal ||
			progress.ProposalCount != 1 {
			panic("unexpected tracked proposal progress")
		}
	}
	run()
	allocs := testing.AllocsPerRun(1_000, run)
	if allocs != 0 {
		t.Fatalf("warm tracked proposal RunOne allocations = %v, want 0", allocs)
	}
}

func BenchmarkHostTrackedProposalRunOne(b *testing.B) {
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(ProposalAdmission) {}, ignoreProposalGroupTermination,
		func(raftmember.GroupKey) bool { return false },
	)
	if err != nil {
		b.Fatal(err)
	}
	runtime := newFakeRuntime(101)
	runtime.discardProposals = true
	if err := host.addRuntime(runtime); err != nil {
		b.Fatal(err)
	}
	group := host.groups[runtime.identity.Group]
	data := []byte{1}
	backing := make([]queuedProposal, 1)
	run := func() {
		backing[0] = queuedProposal{data: data, token: ProposalToken{1}, tracked: true}
		group.proposals.items = backing[:1]
		group.proposals.head = 0
		group.items = 1
		group.bytes = 1
		host.queueItems = 1
		host.queueBytes = 1
		if !group.runnable {
			host.wake(group)
		}
		progress, done, runErr := host.RunOne()
		if runErr != nil || !done || progress.Kind != ProgressProposal ||
			progress.ProposalCount != 1 {
			panic("unexpected tracked proposal progress")
		}
	}
	run()
	b.ReportAllocs()
	b.SetBytes(1)
	b.ReportMetric(float64(unsafe.Sizeof(Host{})), "host-B")
	b.ReportMetric(float64(unsafe.Sizeof(raftmember.ReadyWorkspace{})), "workspace-B")
	b.ResetTimer()
	for range b.N {
		run()
	}
}

func TestHostShareRaftMemoryRefusalDoesNotStallLane(t *testing.T) {
	var admissions []ProposalAdmission
	host, err := newTestServingHost(
		testHostLimits(), settleNoLocalWaiters,
		func(admission ProposalAdmission) { admissions = append(admissions, admission) },
		ignoreProposalGroupTermination,
		func(raftmember.GroupKey) bool { return false },
	)
	if err != nil {
		t.Fatal(err)
	}
	rtA := newFakeRuntime(111)
	rtA.proposalErrs = []error{nodemem.ErrRaftMemory, nil}
	rtB := newFakeRuntime(112)
	if err := host.addRuntime(rtA); err != nil {
		t.Fatal(err)
	}
	if err := host.addRuntime(rtB); err != nil {
		t.Fatal(err)
	}
	tokA1 := ProposalToken{1, 1, 1, 1}
	tokB1 := ProposalToken{2, 1, 2, 1}
	tokA2 := ProposalToken{3, 1, 3, 1}
	if err := host.EnqueueTrackedProposal(rtA.identity.Group, []byte("over-budget"), tokA1); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueTrackedProposal(rtB.identity.Group, []byte("sibling-ok"), tokB1); err != nil {
		t.Fatal(err)
	}
	if err := host.EnqueueTrackedProposal(rtA.identity.Group, []byte("after-refusal"), tokA2); err != nil {
		t.Fatal(err)
	}

	// Every turn must return nil error so the owning lane never enters
	// readyBlocked, while tokA1 receives nodemem.ErrRaftMemory and both tokB1
	// and tokA2 are admitted normally.
	for i := 0; i < 6; i++ {
		_, done, runErr := host.RunOne()
		if runErr != nil {
			t.Fatalf("RunOne turn %d returned error=%v, want nil (must not stall lane on ShareRaft refusal)", i, runErr)
		}
		if !done {
			break
		}
	}
	if len(admissions) != 3 {
		t.Fatalf("admissions=%d want 3: %+v", len(admissions), admissions)
	}
	byToken := make(map[ProposalToken]ProposalAdmission, len(admissions))
	for _, adm := range admissions {
		byToken[adm.Token] = adm
	}
	if adm := byToken[tokA1]; adm.Admitted || !errors.Is(adm.Cause, nodemem.ErrRaftMemory) {
		t.Fatalf("tokA1 admission=%+v want Admitted=false Cause=ErrRaftMemory", adm)
	}
	if adm := byToken[tokB1]; !adm.Admitted || adm.Cause != nil {
		t.Fatalf("tokB1 admission=%+v want Admitted=true", adm)
	}
	if adm := byToken[tokA2]; !adm.Admitted || adm.Cause != nil {
		t.Fatalf("tokA2 admission=%+v want Admitted=true", adm)
	}
}

func hostUint64Ptr(value uint64) *uint64 { return &value }

func TestHostHeartbeatReleaseFollowsStep(t *testing.T) {
	host, err := NewHost(testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	runtime := newFakeRuntime(93)
	if err = host.addRuntime(runtime); err != nil {
		t.Fatal(err)
	}
	if _, _, err = host.RunOne(); err != nil {
		t.Fatal(err)
	}
	key := runtime.identity.Group
	message := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(runtime.identity.MemberID), Term: new(uint64(1))}
	released := 0
	release := func() { released++; message.Term = nil }
	if err := host.AdoptRecyclableHeartbeat(key, message, raftmember.QuiescenceMarker{}, release); err != nil {
		t.Fatal(err)
	}
	if released != 0 {
		t.Fatal("released while queued")
	}
	if _, ok, err := host.RunOne(); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if released != 1 || len(runtime.messages) != 1 || runtime.messages[0].GetTerm() != 1 {
		t.Fatal("heartbeat must be released once after Step")
	}
	message.Term = new(uint64(1))
	message.Context = []byte("read")
	if err := host.AdoptRecyclableHeartbeat(key, message, raftmember.QuiescenceMarker{}, release); err == nil || released != 1 {
		t.Fatal("context-bearing heartbeat admitted or released on refusal")
	}
	var queue messageQueue
	queue.push(queuedMessage{release: release})
	queue.clear()
	queue.clear()
	if released != 2 {
		t.Fatal("queue teardown must release each pending message once")
	}
}
