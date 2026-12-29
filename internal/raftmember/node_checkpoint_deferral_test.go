package raftmember

import (
	"errors"
	"path/filepath"
	gort "runtime"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type nodeCheckpointFixture struct {
	t           *testing.T
	store       *raftstore.NodeStore
	group       *raftstore.GroupView
	apply       *clusterdriver.ReplicatedApply
	identity    RuntimeIdentity
	persistence *NodeRuntimePersistence
	runtime     *Runtime
	reported    []error
	workspace   ReadyWorkspace
}

// newNodeCheckpointFixture adopts one node-log Runtime with a checkpoint
// interval of one tick. voters lists the bootstrap voters; the first is local.
func newNodeCheckpointFixture(t *testing.T, seed byte, voters []uint64) *nodeCheckpointFixture {
	t.Helper()
	legacy := testWALIdentity(seed)
	var nodeID [16]byte
	copy(nodeID[:], []byte("runtime-node-0"))
	nodeID[15] = seed
	node := raftstore.NodeIdentity{ClusterID: legacy.ClusterID, ClusterIncarnation: legacy.ClusterIncarnation, NodeID: nodeID}
	descriptor := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: testTopologyRecoveryEpoch, AllocationGeneration: legacy.AllocationGeneration,
		MemberID: voters[0], GroupID: legacy.GroupID, ShardIncarnation: legacy.ShardIncarnation,
		StoreID: legacy.StoreID, Distribution: legacy.Distribution, Shard: legacy.Shard,
	}
	index, term := uint64(1), uint64(1)
	sorted := slices.Clone(voters)
	slices.Sort(sorted)
	bootstrap := &pb.Snapshot{Data: []byte("raftmember-static-bootstrap"), Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: sorted},
	}}
	options := raftstore.NodeStoreOptions{MaxWaveBytes: 1 << 20, MaxSegmentEvents: 256, RecentWaves: 64, MaxEntriesPerGroup: 64, ReaderSlots: 1, MaxGroups: 8}
	store, err := raftstore.CreateNodeStore(filepath.Join(t.TempDir(), "node"), node, testWALKey(),
		[]raftstore.NodeBootstrap{{Descriptor: descriptor, Snapshot: bootstrap}}, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err = store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	group := store.Group(1)
	_, database, _ := prepareSQLRoot(t, legacy, "node-checkpoint")
	authority := testAuthorityProfile()
	base, err := BindPreparedNodeSQL(group, database, authority, "docs")
	skipIfStrictAllocationUnsupported(t, "bind node runtime SQL", err)
	if err != nil {
		t.Fatal(err)
	}
	apply, _, err := OpenPreparedNodeApply(group, database, authority, base, testApplyOptions())
	skipIfStrictAllocationUnsupported(t, "open node runtime apply", err)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	identity, err := RuntimeIdentityFromNodeGroup(group, apply)
	if err != nil {
		t.Fatal(err)
	}
	sequencer, err := raftstore.NewNodeSubmissionSequencer(store, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sequencer.Close() })
	persistence, err := BindNodeRuntimePersistence(store, sequencer, identity)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := AdoptNodeRuntime(persistence, database, apply)
	if err != nil {
		if runtime != nil {
			_ = runtime.Close()
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	coordinator, err := NewNodeCheckpointCoordinator(sequencer, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = coordinator.Close() })
	fixture := &nodeCheckpointFixture{t: t, store: store, group: group, apply: apply, identity: identity,
		persistence: persistence, runtime: runtime}
	if err = runtime.ConfigureNodeCheckpointing(coordinator, NodeCheckpointOptions{
		IntervalTicks: 1, OnError: func(err error) { fixture.reported = append(fixture.reported, err) },
	}); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (f *nodeCheckpointFixture) drain(send func(OutboundMessage) error) {
	f.t.Helper()
	if send == nil {
		send = func(OutboundMessage) error { return nil }
	}
	for step := 0; step < 1000; step++ {
		result, err := f.runtime.DriveReady(&f.workspace, send, settleTestApplied)
		if err != nil {
			f.t.Fatalf("DriveReady: %v", err)
		}
		if f.runtime.pipelined.nodeSubmission {
			if _, err = f.persistence.Wait(); err != nil {
				f.t.Fatal(err)
			}
			continue
		}
		if !result.Progressed() {
			return
		}
	}
}

func (f *nodeCheckpointFixture) tick() {
	f.t.Helper()
	if err := f.runtime.Tick(); err != nil {
		f.t.Fatalf("Tick: %v", err)
	}
	f.drain(nil)
	gort.Gosched()
}

// ackAppends answers every append to peer, so the leader commits it.
func (f *nodeCheckpointFixture) ackAppends(local, peer uint64) {
	f.t.Helper()
	for round := 0; round < 8; round++ {
		var last *pb.Message
		f.drain(func(outbound OutboundMessage) error {
			if outbound.To == peer && outbound.Message.GetType() == pb.MsgApp && len(outbound.Message.GetEntries()) != 0 {
				last = proto.Clone(outbound.Message).(*pb.Message)
			}
			return nil
		})
		if last == nil {
			return
		}
		entries := last.GetEntries()
		if err := f.runtime.StepMessage(&pb.Message{Type: pb.MsgAppResp.Enum(),
			From: runtimeUint64Ptr(peer), To: runtimeUint64Ptr(local),
			Term: runtimeUint64Ptr(last.GetTerm()), Index: runtimeUint64Ptr(entries[len(entries)-1].GetIndex())}); err != nil {
			f.t.Fatal(err)
		}
	}
}

// TestNodeCheckpointAfterLocalMemberRemovalIsNotFatal reproduces a source
// replica of a decommission: the group applies the conf change that removes
// the local member, and the next periodic node checkpoint captures an applied
// ConfState without it. The node log cannot publish that base (its descriptor
// names the removed member), but that is a property of a retiring replica, not
// a broken runtime: no checkpoint is published and the runtime keeps serving
// until the owner retires it. Before the fix the store refused the checkpoint
// with a bare ErrInvalid and the Runtime failed, exiting the node.
func TestNodeCheckpointAfterLocalMemberRemovalIsNotFatal(t *testing.T) {
	legacy := testWALIdentity(27)
	local, peer := legacy.MemberID, legacy.MemberID+1
	f := newNodeCheckpointFixture(t, 27, []uint64{local, peer})

	if err := f.runtime.Campaign(); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []pb.MessageType{pb.MsgPreVote, pb.MsgVote} {
		var request *pb.Message
		f.drain(func(outbound OutboundMessage) error {
			if outbound.To == peer && outbound.Message.GetType() == kind {
				request = proto.Clone(outbound.Message).(*pb.Message)
			}
			return nil
		})
		if request == nil {
			t.Fatalf("campaign produced no %v", kind)
		}
		response := pb.MsgPreVoteResp
		if kind == pb.MsgVote {
			response = pb.MsgVoteResp
		}
		if err := f.runtime.StepMessage(&pb.Message{Type: response.Enum(), From: runtimeUint64Ptr(peer),
			To: runtimeUint64Ptr(local), Term: runtimeUint64Ptr(request.GetTerm())}); err != nil {
			t.Fatal(err)
		}
	}
	f.ackAppends(local, peer)

	// Remove the local member: the source side of a replica move.
	digest := MembershipTransitionDigest(f.identity.Group, [16]byte{27}, 2, 3, local, peer)
	if err := f.runtime.ProposeConfChange(&pb.ConfChange{
		Type: pb.ConfChangeRemoveNode.Enum(), NodeId: runtimeUint64Ptr(local),
		Context: append([]byte(nil), digest[:]...),
	}); err != nil {
		t.Fatal(err)
	}
	f.ackAppends(local, peer)
	f.drain(nil)
	if conf := f.runtime.node.Published().ConfState; confStateHasMember(conf, local) {
		t.Fatalf("removal was not applied: ConfState %v", conf)
	}
	before, err := f.group.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// Run checkpoint intervals until every attempt they started has settled.
	deadline := time.Now().Add(10 * time.Second)
	for ticks := 0; ticks < 50 || f.runtime.nodeCheckpoint.phase != nodeCheckpointIdle; ticks++ {
		f.tick()
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint attempt did not settle: phase %d", f.runtime.nodeCheckpoint.phase)
		}
	}
	// A removed replica has nothing to checkpoint: no capture, no report.
	if len(f.reported) != 0 {
		t.Fatalf("checkpoint intervals after removal reported %v", f.reported)
	}
	if after, err := f.group.Snapshot(); err != nil || after.GetMetadata().GetIndex() != before.GetMetadata().GetIndex() {
		t.Fatalf("checkpoint after removal replaced the node base: %d -> %d (%v)",
			before.GetMetadata().GetIndex(), after.GetMetadata().GetIndex(), err)
	}

	// A capture that raced the removal (scheduled while the member was still
	// present, captured after the removal applied) is declined before the
	// store sees it, and reported.
	preparation, err := f.apply.CaptureWALBase(clusterdriver.WALBaseCaptureOptions{
		Workspace: make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := preparation.SnapshotBase()
	if err != nil {
		t.Fatal(err)
	}
	if confStateHasMember(snapshot.GetMetadata().GetConfState(), local) {
		t.Fatalf("capture after removal still names the local member: %v", snapshot.GetMetadata().GetConfState())
	}
	driver := f.runtime.nodeCheckpoint
	driver.result = nodeCheckpointBuildResult{preparation: preparation, snapshot: snapshot}
	driver.phase = nodeCheckpointPending
	f.drain(nil)
	if driver.phase != nodeCheckpointIdle || len(f.reported) != 1 || !errors.Is(f.reported[0], ErrNodeCheckpointDeclined) {
		t.Fatalf("raced capture: phase %d reports %v, want one declined checkpoint", driver.phase, f.reported)
	}
	if after, err := f.group.Snapshot(); err != nil || after.GetMetadata().GetIndex() != before.GetMetadata().GetIndex() {
		t.Fatalf("declined capture replaced the node base: %d -> %d (%v)",
			before.GetMetadata().GetIndex(), after.GetMetadata().GetIndex(), err)
	}
	if _, err = f.runtime.Status(); err != nil {
		t.Fatalf("runtime unusable after removal: %v", err)
	}
}

// TestNodeCheckpointDurabilityBackpressureDefersTheSameCapture: the node log
// refuses the checkpoint's log reference with capacity backpressure after the
// checkpoint object is durable. That is maintenance in progress, not a failed
// Runtime: the capture stays pending, is resubmitted, and publishes at the
// index it was captured at. Before the fix the completion error failed the
// Runtime.
func TestNodeCheckpointDurabilityBackpressureDefersTheSameCapture(t *testing.T) {
	legacy := testWALIdentity(28)
	f := newNodeCheckpointFixture(t, 28, []uint64{legacy.MemberID})
	var refusals atomic.Int32
	f.store.SetCheckpointPhaseHookForTesting(func(phase raftstore.CheckpointPhase) error {
		if phase == raftstore.CheckpointBeforeLogReference && refusals.Load() < 3 {
			refusals.Add(1)
			return raftstore.ErrDurabilityBackpressure
		}
		return nil
	})
	if err := f.runtime.Campaign(); err != nil {
		t.Fatal(err)
	}
	f.drain(nil)
	captured := f.apply.Applied()
	if captured <= 1 {
		t.Fatalf("campaign did not advance applied index: %d", captured)
	}
	// The first refusal leaves the capture pending; Ready processing alone
	// does not resubmit it before the next checkpoint interval.
	deadline := time.Now().Add(10 * time.Second)
	for refusals.Load() == 0 {
		f.tick()
		if time.Now().After(deadline) {
			t.Fatal("checkpoint never reached its log reference")
		}
	}
	driver := f.runtime.nodeCheckpoint
	for driver.phase == nodeCheckpointSubmitted {
		f.drain(nil)
		if time.Now().After(deadline) {
			t.Fatal("refused checkpoint completion was never polled")
		}
		gort.Gosched()
	}
	for range 20 {
		f.drain(nil)
	}
	if got := refusals.Load(); got != 1 || driver.phase != nodeCheckpointPending || !driver.deferred {
		t.Fatalf("deferred capture resubmitted without a tick: refused %d phase %d", got, driver.phase)
	}
	for {
		f.tick()
		snapshot, err := f.group.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.GetMetadata().GetIndex() >= captured {
			if got := snapshot.GetMetadata().GetIndex(); got != captured {
				t.Fatalf("published checkpoint %d, want the deferred capture at %d", got, captured)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deferred checkpoint never published: base %d, refused %d", snapshot.GetMetadata().GetIndex(), refusals.Load())
		}
	}
	if got := refusals.Load(); got != 3 {
		t.Fatalf("refused %d log references, want 3", got)
	}
	if len(f.reported) != 3 {
		t.Fatalf("reported %d deferrals, want 3: %v", len(f.reported), f.reported)
	}
	for _, report := range f.reported {
		if !errors.Is(report, raftstore.ErrDurabilityBackpressure) {
			t.Fatalf("deferral reported %v", report)
		}
	}
}

func TestNodeCheckpointOutcomeKeepsInvalidTransitionsFatal(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want nodeCheckpointResult
	}{
		{nil, nodeCheckpointPublished},
		{raftstore.ErrDurabilityBackpressure, nodeCheckpointDeferred},
		{raftstore.ErrSubmissionBackpressure, nodeCheckpointDeferred},
		{errors.Join(raftstore.ErrGroupSuperseded, errors.New("log key was retired")), nodeCheckpointSuperseded},
		{raftstore.ErrInvalid, nodeCheckpointFatal},
		{errors.Join(raftstore.ErrInvalid, raftstore.ErrDurabilityBackpressure), nodeCheckpointFatal},
		{raftstore.ErrRetryConflict, nodeCheckpointFatal},
		{raftstore.ErrCorrupt, nodeCheckpointFatal},
		{errors.Join(raftstore.ErrPersistenceUnknown, raftstore.ErrDurabilityBackpressure), nodeCheckpointFatal},
	} {
		if got := nodeCheckpointOutcome(tc.err); got != tc.want {
			t.Errorf("outcome(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

// TestNodeCheckpointAheadOfStoredCommitWaits: apply does not wait for a
// commit-only append, so a capture can reach the driver before the store has
// heard that its last entry is committed. The store refuses that checkpoint
// with ErrInvalid, which used to fail the Runtime and stop the node.
func TestNodeCheckpointAheadOfStoredCommitWaits(t *testing.T) {
	legacy := testWALIdentity(29)
	f := newNodeCheckpointFixture(t, 29, []uint64{legacy.MemberID})
	if err := f.runtime.Campaign(); err != nil {
		t.Fatal(err)
	}
	f.drain(nil)
	_, commit, err := f.group.LogBounds()
	if err != nil {
		t.Fatal(err)
	}
	driver := f.runtime.nodeCheckpoint
	captured := driver.coordinator.capture(f.apply)
	if captured.err != nil {
		t.Fatal(captured.err)
	}
	if captured.snapshot.GetMetadata().GetIndex() != commit {
		t.Fatalf("captured %d, want the commit %d", captured.snapshot.GetMetadata().GetIndex(), commit)
	}
	ahead := proto.Clone(captured.snapshot).(*pb.Snapshot)
	next := commit + 1
	ahead.Metadata.Index = &next
	driver.result = nodeCheckpointBuildResult{preparation: captured.preparation, snapshot: ahead}
	driver.phase = nodeCheckpointPending
	for range 5 {
		if err := f.runtime.driveNodeCheckpoint(true); err != nil {
			t.Fatalf("a capture ahead of the stored commit failed the runtime: %v", err)
		}
		if driver.phase != nodeCheckpointPending {
			t.Fatalf("phase %d, want the capture to stay pending", driver.phase)
		}
	}
	// Once the store knows the capture's commit, the same driver publishes.
	driver.result.snapshot = captured.snapshot
	if err := f.runtime.driveNodeCheckpoint(false); err != nil {
		t.Fatal(err)
	}
	if driver.phase != nodeCheckpointSubmitted {
		t.Fatalf("phase %d, want submitted", driver.phase)
	}
	if _, err := f.persistence.waitCheckpoint(); err != nil {
		t.Fatal(err)
	}
	if base, err := f.group.CheckpointIndex(); err != nil || base != commit {
		t.Fatalf("published base %d (%v), want %d", base, err, commit)
	}
}

// TestNodeCheckpointFileErrorDoesNotStopTheNode: a full disk fails the write
// of a checkpoint object. The log refers to nothing new, so the runtime keeps
// serving and publishes the same capture once there is room. An error after
// the object got its final name leaves its durability unknown and stays fatal.
func TestNodeCheckpointFileErrorDoesNotStopTheNode(t *testing.T) {
	for _, phase := range []raftstore.CheckpointPhase{raftstore.CheckpointTempWritten, raftstore.CheckpointFileSynced} {
		legacy := testWALIdentity(30)
		f := newNodeCheckpointFixture(t, 30, []uint64{legacy.MemberID})
		var failures atomic.Int32
		f.store.SetCheckpointPhaseHookForTesting(func(got raftstore.CheckpointPhase) error {
			if got == phase && failures.Load() < 3 {
				failures.Add(1)
				return syscall.ENOSPC
			}
			return nil
		})
		if err := f.runtime.Campaign(); err != nil {
			t.Fatal(err)
		}
		f.drain(nil)
		captured := f.apply.Applied()
		for deadline := time.Now().Add(10 * time.Second); ; {
			f.tick()
			snapshot, err := f.group.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if index := snapshot.GetMetadata().GetIndex(); index >= captured {
				if index != captured {
					t.Fatalf("published checkpoint %d, want the deferred capture at %d", index, captured)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("checkpoint never published after %d failures", failures.Load())
			}
		}
		if failures.Load() != 3 || len(f.reported) != 3 {
			t.Fatalf("%d failures, reported %v; want 3 of each", failures.Load(), f.reported)
		}
		for _, report := range f.reported {
			if !errors.Is(report, syscall.ENOSPC) {
				t.Fatalf("reported %v", report)
			}
		}
	}

	legacy := testWALIdentity(31)
	f := newNodeCheckpointFixture(t, 31, []uint64{legacy.MemberID})
	f.store.SetCheckpointPhaseHookForTesting(func(got raftstore.CheckpointPhase) error {
		if got == raftstore.CheckpointRenamed {
			return syscall.EIO
		}
		return nil
	})
	if err := f.runtime.Campaign(); err != nil {
		t.Fatal(err)
	}
	f.drain(nil)
	for deadline := time.Now().Add(10 * time.Second); ; {
		err := f.runtime.Tick()
		for err == nil && f.runtime.nodeCheckpoint.phase == nodeCheckpointSubmitted && time.Now().Before(deadline) {
			gort.Gosched()
			_, err = f.runtime.DriveReady(&f.workspace, func(OutboundMessage) error { return nil }, settleTestApplied)
		}
		if errors.Is(err, syscall.EIO) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("an error after the rename did not reach the owner")
		}
	}
}
