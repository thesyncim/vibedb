package splitcontroller

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/store/durable"
	"go.etcd.io/raft/v3"
)

func TestSelectSourceLeaderReplicaFollowsHighestTermLeader(t *testing.T) {
	// Replica 1 was leader in term 5 (stale); replica 2 won election in term 6.
	statuses := []raftmember.RuntimeStatus{
		{MemberID: 1, LeaderID: 1, Term: 5, RaftState: raft.StateLeader},
		{MemberID: 2, LeaderID: 2, Term: 6, RaftState: raft.StateLeader},
		{MemberID: 3, LeaderID: 2, Term: 6, RaftState: raft.StateFollower},
	}
	leader, ok := SelectSourceLeaderReplica(statuses)
	if !ok || leader != 2 {
		t.Fatalf("SelectSourceLeaderReplica = (%d, %v), want (2, true)", leader, ok)
	}
	// If the higher-term leader did not answer, a follower reporting an elected
	// leader at a strictly higher term proves the lower-term leader is deposed.
	if leader, ok := SelectSourceLeaderReplica([]raftmember.RuntimeStatus{
		{MemberID: 1, LeaderID: 1, Term: 5, RaftState: raft.StateLeader},
		{MemberID: 3, LeaderID: 2, Term: 6, RaftState: raft.StateFollower},
	}); ok || leader != 0 {
		t.Fatalf("deposed leader with higher-term follower = (%d, %v), want (0, false)", leader, ok)
	}
	// No leader when all followers/candidates.
	if _, ok := SelectSourceLeaderReplica([]raftmember.RuntimeStatus{
		{MemberID: 1, LeaderID: 0, Term: 7, RaftState: raft.StateCandidate},
		{MemberID: 2, LeaderID: 0, Term: 7, RaftState: raft.StateFollower},
	}); ok {
		t.Fatal("expected no leader during election")
	}
}

func TestCoherentPlanObserverAndResumeFollowHighestTermSourceLeader(t *testing.T) {
	plan, catalog, _, _ := testPlan(t)
	state := testSourceState(plan)
	state.ReplicaSetVersion = 1

	// Scenario A: Pre-owner capture observation. Member 1 (first in slice) is a
	// stale deposed leader in term 5; Member 2 won leadership in term 6.
	obsCatalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: new(memoryReplicatedOperationJournal),
		snapshots:                        []*gateway.Snapshot{catalog},
	}
	member1Stale := SourcePlanObservation{
		State:   state,
		Status:  raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 5, Commit: state.Applied, Applied: state.Applied, RaftState: raft.StateLeader},
		Serving: testSourceServingState(plan, state, 1, 1, 5, raft.StateLeader),
	}
	member2NewLeader := SourcePlanObservation{
		State:   state,
		Status:  raftmember.RuntimeStatus{MemberID: 2, LeaderID: 2, Term: 6, Commit: state.Applied, Applied: state.Applied, RaftState: raft.StateLeader},
		Serving: testSourceServingState(plan, state, 2, 2, 6, raft.StateLeader),
	}
	member3Follower := SourcePlanObservation{
		State:   state,
		Status:  raftmember.RuntimeStatus{MemberID: 3, LeaderID: 2, Term: 6, Commit: state.Applied, Applied: state.Applied, RaftState: raft.StateFollower},
		Serving: testSourceServingState(plan, state, 3, 2, 6, raft.StateFollower),
	}
	client := &coherentObservationClient{
		members: []SourcePlanObservation{member1Stale, member2NewLeader, member3Follower},
	}
	observer, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: obsCatalog, Observations: client, CatalogDrain: new(coherentDrainAuthority),
		MaxConcurrent: 2, MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	view, err := observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhasePreparation})
	if err != nil {
		t.Fatalf("ObservePlan(pre-owner failover): %v", err)
	}
	if view.Member != 2 || view.Leader != 2 || view.Observed.SourceStatus.Term != 6 {
		t.Fatalf("pre-owner failover chose member=%d leader=%d term=%d, want 2/2/6",
			view.Member, view.Leader, view.Observed.SourceStatus.Term)
	}
	decision, err := Resume(plan, gateway.ReplicatedOperationRecord{Kind: gateway.ReplicatedOperationSplit}, view)
	if err != nil || decision.Waiting() || decision.Action.Kind != ActionStartCapture {
		t.Fatalf("Resume(pre-owner failover) = (%+v, %v), want ActionStartCapture", decision, err)
	}

	// Scenario B: Evidence owner is Member 1, who is still claiming StateLeader
	// in stale term 5 while Member 2 is the real leader in term 6.
	// - ObservePlan must still read Member 1's evidence (view.Member == 1) AND
	//   identify Member 2 as the real highest-term leader (view.Leader == 2).
	// - Resume must block leader-requiring ActionSealSource with
	//   BarrierSourceOwnerNotLeader instead of dispatching a doomed seal to the
	//   deposed owner!
	// - Once leadership returns to Member 1 in term 7, Resume must proceed with
	//   ActionSealSource.
	src := newFlowSource(t, plan)
	if _, err := src.machine.InstallSnapshot(src.bootstrap); err != nil {
		t.Fatal(err)
	}
	flowState := flowSourceState(t, src.machine)
	snap, err := src.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	opts := rangesplit.ChildArtifactOptions{TargetChunkBytes: rangesplit.MinChildArtifactChunkBytes}
	opts.Writers[1] = &artifact
	opts.PayloadBuffers[1] = make([]byte, 0, rangesplit.MaxChildArtifactChunkBytes)
	var artifactWS rangesplit.ChildArtifactWorkspace
	artifacts, err := plan.partitioner.WriteChildArtifacts(snap, opts, &artifactWS)
	closeErr := snap.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("WriteChildArtifacts = %v, close = %v", err, closeErr)
	}
	childDB, err := durable.OpenDatabase(t.TempDir(), durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = childDB.Close() })
	childCol, err := childDB.CreateTable("child", durable.Options{MaxBatchDocuments: 4})
	if err != nil {
		t.Fatal(err)
	}
	stage, err := rangesplit.NewChildStage(plan.partitioner, artifacts.Children[1], childCol, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stage.ReceiveArtifact(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	stageCursor, ok := stage.Cursor()
	if !ok {
		t.Fatal("missing child stage cursor")
	}
	tail, err := plan.partitioner.InitialTailCursor(artifacts)
	if err != nil {
		t.Fatal(err)
	}
	member1WithEvidence := SourcePlanObservation{
		State:       flowState,
		Status:      raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 5, Commit: flowState.Applied, Applied: flowState.Applied, RaftState: raft.StateLeader},
		Serving:     testSourceServingState(plan, flowState, 1, 1, 5, raft.StateLeader),
		CaptureHead: flowState.Applied,
		Artifacts:   &artifacts,
		Tail:        &tail,
	}
	member2StageLeader := SourcePlanObservation{
		State:   flowState,
		Status:  raftmember.RuntimeStatus{MemberID: 2, LeaderID: 2, Term: 6, Commit: flowState.Applied, Applied: flowState.Applied, RaftState: raft.StateLeader},
		Serving: testSourceServingState(plan, flowState, 2, 2, 6, raft.StateLeader),
	}
	member3StageFollower := SourcePlanObservation{
		State:   flowState,
		Status:  raftmember.RuntimeStatus{MemberID: 3, LeaderID: 2, Term: 6, Commit: flowState.Applied, Applied: flowState.Applied, RaftState: raft.StateFollower},
		Serving: testSourceServingState(plan, flowState, 3, 2, 6, raft.StateFollower),
	}

	stageClient := &coherentObservationClient{
		members: []SourcePlanObservation{member1WithEvidence, member2StageLeader, member3StageFollower},
	}
	stageObserver, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: obsCatalog, Observations: stageClient, CatalogDrain: new(coherentDrainAuthority),
		MaxConcurrent: 2, MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	ownerView, err := stageObserver.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseStage, Owner: 1})
	if err != nil {
		t.Fatalf("ObservePlan(deposed owner): %v", err)
	}
	if ownerView.Member != 1 || ownerView.Leader != 2 {
		t.Fatalf("deposed owner view = (member=%d, leader=%d), want (1, 2)", ownerView.Member, ownerView.Leader)
	}
	ownerView.Observed.Stages[1] = &stageCursor
	ownerRow := gateway.ReplicatedOperationRecord{
		Kind:   gateway.ReplicatedOperationSplit,
		Cursor: operationCursor(Action{Kind: ActionStageChild, Child: 1}, PhaseStage, 1),
	}
	sealDecision, err := Resume(plan, ownerRow, ownerView)
	if err != nil || sealDecision.Barrier != BarrierSourceOwnerNotLeader {
		t.Fatalf("Resume(deposed owner seal) = (%+v, %v), want BarrierSourceOwnerNotLeader", sealDecision, err)
	}

	// Non-leader action (ActionCatchUpTail) still proceeds on owner Member 1
	// while Member 2 leads.
	catchUpView := ownerView
	catchUpView.Observed.SourceState.Applied = flowState.Applied + 1
	catchUpView.Observed.SourceStatus.Applied = flowState.Applied + 1
	catchUpView.Observed.SourceStatus.Commit = flowState.Applied + 1
	catchUpView.Observed.CaptureHead = flowState.Applied + 1
	catchUpDecision, err := Resume(plan, ownerRow, catchUpView)
	if err != nil || catchUpDecision.Waiting() || catchUpDecision.Action.Kind != ActionCatchUpTail {
		t.Fatalf("Resume(deposed owner catchup) = (%+v, %v), want ActionCatchUpTail", catchUpDecision, err)
	}

	// After leadership transfers back to owner Member 1 in term 7, Resume
	// immediately emits ActionSealSource.
	member1Restored := member1WithEvidence
	member1Restored.Status = raftmember.RuntimeStatus{MemberID: 1, LeaderID: 1, Term: 7, Commit: flowState.Applied, Applied: flowState.Applied, RaftState: raft.StateLeader}
	member1Restored.Serving = testSourceServingState(plan, flowState, 1, 1, 7, raft.StateLeader)
	member2SteppedDown := member2StageLeader
	member2SteppedDown.Status = raftmember.RuntimeStatus{MemberID: 2, LeaderID: 1, Term: 7, Commit: flowState.Applied, Applied: flowState.Applied, RaftState: raft.StateFollower}
	member2SteppedDown.Serving = testSourceServingState(plan, flowState, 2, 1, 7, raft.StateFollower)
	stageClient.members = []SourcePlanObservation{member1Restored, member2SteppedDown, member3StageFollower}

	restoredView, err := stageObserver.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseStage, Owner: 1})
	if err != nil || restoredView.Member != 1 || restoredView.Leader != 1 {
		t.Fatalf("ObservePlan(restored owner) = (%d, %d, %v), want (1, 1, nil)", restoredView.Member, restoredView.Leader, err)
	}
	restoredView.Observed.Stages[1] = &stageCursor
	restoredDecision, err := Resume(plan, ownerRow, restoredView)
	if err != nil || restoredDecision.Waiting() || restoredDecision.Action.Kind != ActionSealSource {
		t.Fatalf("Resume(restored owner) = (%+v, %v), want ActionSealSource", restoredDecision, err)
	}

	// Scenario C: Higher-term leader (Member 2) is unreachable; only deposed
	// term-5 leader (Member 1) and term-6 follower (Member 3 reporting
	// LeaderID=2) answer. Observer must report Leader == 0 and Resume must wait
	// with BarrierSourceLeaderUnknown rather than acting on the deposed leader.
	stageClient.members = []SourcePlanObservation{member1WithEvidence, member3StageFollower}
	unknownView, err := stageObserver.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseStage, Owner: 1})
	if err != nil || unknownView.Member != 1 || unknownView.Leader != 0 {
		t.Fatalf("ObservePlan(unreachable higher-term leader) = (%d, %d, %v), want (1, 0, nil)",
			unknownView.Member, unknownView.Leader, err)
	}
	unknownView.Observed.Stages[1] = &stageCursor
	unknownDecision, err := Resume(plan, ownerRow, unknownView)
	if err != nil || unknownDecision.Barrier != BarrierSourceLeaderUnknown {
		t.Fatalf("Resume(unreachable higher-term leader) = (%+v, %v), want BarrierSourceLeaderUnknown",
			unknownDecision, err)
	}
}
