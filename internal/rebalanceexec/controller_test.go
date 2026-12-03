package rebalanceexec

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

type moveControllerJournal struct {
	mu      sync.Mutex
	records map[[32]byte]gateway.ReplicatedOperationRecord
	extra   map[[32]byte]gateway.ReplicatedOperationRecord
}

func (journal *moveControllerJournal) idsLocked() [][32]byte {
	ids := make([][32]byte, 0, len(journal.records)+len(journal.extra))
	for id := range journal.records {
		ids = append(ids, id)
	}
	for id := range journal.extra {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(left, right int) bool {
		return string(ids[left][:]) < string(ids[right][:])
	})
	return ids
}

func (journal *moveControllerJournal) ReadOperationIDs(context.Context) ([][32]byte, error) {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	return journal.idsLocked(), nil
}

func (journal *moveControllerJournal) ReadOperation(
	_ context.Context, id [32]byte,
) (gateway.ReplicatedOperationRecord, error) {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if record, ok := journal.records[id]; ok {
		return record, nil
	}
	if record, ok := journal.extra[id]; ok {
		return record, nil
	}
	return gateway.ReplicatedOperationRecord{}, gateway.ErrReplicatedOperationMissing
}

func (journal *moveControllerJournal) SubmitOperation(
	_ context.Context, record gateway.ReplicatedOperationRecord,
) error {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if _, exists := journal.records[record.ID]; exists {
		return gateway.ErrReplicatedCatalogConflict
	}
	journal.records[record.ID] = record
	return nil
}

func (journal *moveControllerJournal) PublishOperation(
	_ context.Context, expected uint64, record gateway.ReplicatedOperationRecord,
) error {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	current, exists := journal.records[record.ID]
	if !exists || current.Revision != expected || record.Revision != expected+1 {
		return gateway.ErrReplicatedCatalogConflict
	}
	journal.records[record.ID] = record
	return nil
}

func (journal *moveControllerJournal) DeleteOperation(
	_ context.Context, id [32]byte, expected uint64,
) error {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	current, exists := journal.records[id]
	if !exists {
		return nil
	}
	if current.Revision != expected || current.State != gateway.ReplicatedOperationComplete {
		return gateway.ErrReplicatedCatalogConflict
	}
	delete(journal.records, id)
	return nil
}

func (*moveControllerJournal) RetryPending(context.Context) error { return nil }

func (journal *moveControllerJournal) SubmitOperationsIfDirectory(
	ctx context.Context, records []gateway.ReplicatedOperationRecord, expected [][32]byte,
) error {
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if !slices.Equal(journal.idsLocked(), expected) {
		return gateway.ErrReplicatedCatalogConflict
	}
	for _, record := range records {
		if _, exists := journal.records[record.ID]; exists {
			return gateway.ErrReplicatedCatalogConflict
		}
		journal.records[record.ID] = record
	}
	return nil
}

func TestControllerSubmitSetRefusesSecondOperationForMovingGroup(t *testing.T) {
	plan, fixture := newExecutorFixture(t)
	executor, err := New(Options{
		Routes: fixture, Grants: fixture, Membership: fixture, Snapshots: fixture,
		Bootstrap: fixture, Awaiter: fixture, Ownership: fixture, Catalog: fixture,
		Drainer: fixture, Retirer: fixture,
	})
	if err != nil {
		t.Fatal(err)
	}
	publication := raftmodel.Publication{Applied: 5, ReplicaSetVersion: 4,
		ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}}}
	observer := &controllerObserver{cut: rebalance.ReplicatedMoveCut{Observation: rebalance.Observation{
		Catalog: fixture.cut.Catalog, Publication: publication, LeaderStatus: leaderStatusForController(1, 5),
	}}}
	journal := &moveControllerJournal{records: make(map[[32]byte]gateway.ReplicatedOperationRecord)}
	controller, err := NewController(journal, journal, observer, executor)
	if err != nil {
		t.Fatal(err)
	}
	prepared, directory, err := controller.Prepare(t.Context(), plan)
	if err != nil || prepared.ID != [32]byte(plan.OperationID()) || prepared.State != gateway.ReplicatedOperationPlanned ||
		len(directory) != 0 || len(journal.records) != 0 || len(fixture.membershipRequests) != 0 {
		t.Fatalf("prepare published or executed before enrollment handoff: record=%+v directory=%x records=%d membership=%d err=%v",
			prepared, directory, len(journal.records), len(fixture.membershipRequests), err)
	}
	if _, err = controller.SubmitSet(context.Background(), []*rebalance.Plan{plan}); err != nil {
		t.Fatal(err)
	}
	request := plan.Request()
	request.SnapshotSourceMember = 4
	newPlan, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, request)
	if err != nil || newPlan.OperationID() == plan.OperationID() {
		t.Fatalf("expected distinct replacement intent: %v", err)
	}
	if _, err = controller.SubmitSet(context.Background(), []*rebalance.Plan{newPlan}); !errors.Is(err, ErrAwaitMoveSet) {
		t.Fatalf("overlapping admission: %v", err)
	}
	if len(journal.records) != 1 || len(fixture.membershipRequests) != 1 {
		t.Fatalf("competing replacement admitted: records=%d membership=%d", len(journal.records), len(fixture.membershipRequests))
	}
}

func TestControllerDiscoversOnlyMovesAndResumesFromJournal(t *testing.T) {
	plan, fixture := newExecutorFixture(t)
	executor, err := New(Options{
		Routes: fixture, Grants: fixture, Membership: fixture, Snapshots: fixture,
		Bootstrap: fixture, Awaiter: fixture, Ownership: fixture, Catalog: fixture,
		Drainer: fixture, Retirer: fixture,
	})
	if err != nil {
		t.Fatal(err)
	}
	observer := &controllerObserver{cut: rebalance.ReplicatedMoveCut{Observation: rebalance.Observation{
		Catalog: fixture.cut.Catalog,
		Publication: raftmodel.Publication{
			Applied: 5, ReplicaSetVersion: 4,
			ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}},
		},
		LeaderStatus: leaderStatusForController(1, 5),
	}}}
	journal := &moveControllerJournal{
		records: make(map[[32]byte]gateway.ReplicatedOperationRecord),
		extra: map[[32]byte]gateway.ReplicatedOperationRecord{
			{1}: {ID: [32]byte{1}, Kind: gateway.ReplicatedOperationSplit},
		},
	}
	fixture.bootstrapHook = func() { installTestSnapshotBase(t, &observer.cut, plan, fixture.cut.Catalog) }
	controller, err := NewController(journal, journal, observer, executor)
	if err != nil {
		t.Fatal(err)
	}
	action, err := controller.Submit(context.Background(), plan)
	if err != nil || action.Kind != rebalance.ActionAddLearner ||
		len(fixture.membershipRequests) != 1 {
		t.Fatalf("submit action=%+v membership=%d err=%v",
			action, len(fixture.membershipRequests), err)
	}
	observer.cut.Publication = raftmodel.Publication{
		Applied: 6, ReplicaSetVersion: 6,
		ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}, Learners: []uint64{2}},
	}
	observer.cut.LeaderStatus.Commit = 6
	observer.cut.LeaderStatus.Applied = 6
	fixture.bootstrapErr = ErrExecutionFence
	if _, err := controller.RunPass(context.Background()); !errors.Is(err, ErrExecutionFence) ||
		controller.LastFailure([32]byte(plan.OperationID())) == "" || controller.LastFailure([32]byte{0xff}) != "" {
		t.Fatalf("missing or misattributed active move diagnostic: %v", err)
	}
	failedDiagnostic := controller.DiagnosticSnapshot(context.Background())
	if !failedDiagnostic.LastPassAvailable || !failedDiagnostic.LastAttemptAvailable ||
		failedDiagnostic.LastAttempt.Action != "create-snapshot-base" ||
		!strings.Contains(failedDiagnostic.LastAttempt.Error, ErrExecutionFence.Error()) ||
		!failedDiagnostic.CurrentMoveAvailable ||
		!strings.Contains(failedDiagnostic.CurrentMove.LastFailure, "failure_at=") {
		t.Fatalf("failed move diagnostic omitted action, cursor, or timestamp: %+v", failedDiagnostic)
	}
	fixture.bootstrapErr = nil
	pass, err := controller.RunPass(context.Background())
	if err != nil || pass.Discovered != 2 || pass.Moves != 1 || pass.Advanced != 1 ||
		pass.Completed != 0 || len(fixture.snapshotRequests) != 2 || controller.LastFailure([32]byte(plan.OperationID())) != "" {
		t.Fatalf("pass=%+v snapshots=%d err=%v", pass, len(fixture.snapshotRequests), err)
	}
	diagnostic := controller.DiagnosticSnapshot(context.Background())
	record := journal.records[[32]byte(plan.OperationID())]
	if !diagnostic.LastPassAvailable || diagnostic.LastPass.Pass.Moves != 1 ||
		diagnostic.LastPass.FinishedAt.IsZero() || !diagnostic.LastAttemptAvailable ||
		diagnostic.LastAttempt.Action != "create-snapshot-base" || diagnostic.LastAttempt.Error != "" ||
		!diagnostic.CurrentMoveAvailable || diagnostic.CurrentMove.OperationID != fmt.Sprintf("%x", record.ID) ||
		diagnostic.CurrentMove.Revision != record.Revision || diagnostic.CurrentMove.Cursor != record.Cursor ||
		diagnostic.CurrentMove.LastFailure != "" {
		t.Fatalf("successful move diagnostic=%+v durable=%+v", diagnostic, record)
	}
}

func TestControllerRejectsIncompleteComposition(t *testing.T) {
	if _, err := NewController(nil, nil, nil, nil); !errors.Is(err, ErrControllerConfig) {
		t.Fatalf("NewController error = %v", err)
	}
	var controller *Controller
	if _, err := controller.RunPass(context.Background()); !errors.Is(err, ErrControllerConfig) {
		t.Fatalf("nil RunPass error = %v", err)
	}
}

func leaderStatusForController(member, applied uint64) raftmember.RuntimeStatus {
	return raftmember.RuntimeStatus{
		MemberID: member, LeaderID: member, Term: 3, Commit: applied, Applied: applied,
		RaftState: raft.StateLeader,
	}
}

type parallelMoveTestObserver struct {
	mu   sync.RWMutex
	cuts map[raftmember.GroupKey]rebalance.ReplicatedMoveCut
}

func (o *parallelMoveTestObserver) ObserveReplicaMove(
	_ context.Context, _ rebalance.OperationID, record gateway.ReplicatedOperationRecord, plan *rebalance.Plan,
) (rebalance.ReplicatedMoveCut, error) {
	var group raftmember.GroupKey
	if plan != nil {
		group = plan.Group()
	} else {
		identity, err := rebalance.InspectReplicaMoveIntent(record.Intent)
		if err != nil {
			return rebalance.ReplicatedMoveCut{}, err
		}
		group = identity.Request.Group
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	cut, ok := o.cuts[group]
	if !ok {
		return rebalance.ReplicatedMoveCut{}, ErrExecutionFence
	}
	return cut, nil
}

type parallelBarrierExecutor struct {
	expectedConcurrency int32
	inFlight            atomic.Int32
	peak                atomic.Int32
	allEntered          chan struct{}
	once                sync.Once
	failOp              map[rebalance.OperationID]error
}

func (e *parallelBarrierExecutor) ExecuteReplicaMove(
	ctx context.Context, op rebalance.OperationID, _ *rebalance.Plan, _ rebalance.ReplicatedMoveExecution,
) error {
	cur := e.inFlight.Add(1)
	defer e.inFlight.Add(-1)
	for {
		prev := e.peak.Load()
		if cur <= prev || e.peak.CompareAndSwap(prev, cur) {
			break
		}
	}
	if cur >= e.expectedConcurrency {
		e.once.Do(func() { close(e.allEntered) })
	}
	select {
	case <-e.allEntered:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return errors.New("timed out waiting for concurrent shard-disjoint move execution")
	}
	if err, fail := e.failOp[op]; fail {
		return err
	}
	return nil
}

func TestControllerRunPassExecutesDisjointMovesConcurrentlyWithDeterministicOrder(t *testing.T) {
	const moveCount = 4
	journal := &moveControllerJournal{records: make(map[[32]byte]gateway.ReplicatedOperationRecord)}
	observer := &parallelMoveTestObserver{cuts: make(map[raftmember.GroupKey]rebalance.ReplicatedMoveCut)}
	publication := raftmodel.Publication{
		Applied: 5, ReplicaSetVersion: 4,
		ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}},
	}
	plans := make([]*rebalance.Plan, 0, moveCount)
	for i := 0; i < moveCount; i++ {
		basePlan, fixture := newExecutorFixture(t)
		req := basePlan.Request()
		req.Group.GroupID[0] = byte(i + 1)
		req.Group.ShardIncarnation[0] = byte(i + 1)
		plan, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, req)
		if err != nil {
			t.Fatalf("plan %d: %v", i, err)
		}
		observer.cuts[plan.Group()] = rebalance.ReplicatedMoveCut{
			Observation: rebalance.Observation{
				Catalog: fixture.cut.Catalog, Publication: publication,
				LeaderStatus: leaderStatusForController(1, 5),
			},
		}
		record, err := rebalance.PrepareReplicatedMoveRecord(context.Background(), plan, observer)
		if err != nil {
			t.Fatalf("prepare %d: %v", i, err)
		}
		if err := journal.SubmitOperation(context.Background(), record); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
		plans = append(plans, plan)
	}

	// Sort plans by directory OperationID order so we can assert deterministic
	// failure attribution and lastAttempt ordering.
	sort.Slice(plans, func(i, j int) bool {
		a, b := plans[i].OperationID(), plans[j].OperationID()
		return string(a[:]) < string(b[:])
	})

	errOp1 := errors.New("injected-failure-op-1")
	executor := &parallelBarrierExecutor{
		expectedConcurrency: moveCount,
		allEntered:          make(chan struct{}),
		failOp: map[rebalance.OperationID]error{
			plans[1].OperationID(): errOp1,
		},
	}
	controller, err := NewController(journal, journal, observer, executor)
	if err != nil {
		t.Fatal(err)
	}
	pass, runErr := controller.RunPass(context.Background())
	if !errors.Is(runErr, errOp1) {
		t.Fatalf("RunPass err = %v, want %v", runErr, errOp1)
	}
	if executor.peak.Load() < moveCount {
		t.Fatalf("peak concurrent moves = %d, want %d", executor.peak.Load(), moveCount)
	}
	if pass.Discovered != moveCount || pass.Moves != moveCount || pass.Advanced != moveCount-1 {
		t.Fatalf("pass = %+v, want Discovered=%d Moves=%d Advanced=%d", pass, moveCount, moveCount, moveCount-1)
	}
	if controller.LastFailure([32]byte(plans[1].OperationID())) == "" {
		t.Fatal("missing failure diagnostic for failed move")
	}
	if controller.LastFailure([32]byte(plans[0].OperationID())) != "" {
		t.Fatal("unexpected failure diagnostic for succeeded move")
	}
	// Deterministic aggregation stores lastAttempt in directory order, so the
	// final operation ID in sorted order must be recorded as LastAttempt.
	snap := controller.DiagnosticSnapshot(context.Background())
	wantLastOp := fmt.Sprintf("%x", [32]byte(plans[moveCount-1].OperationID()))
	if !snap.LastAttemptAvailable || snap.LastAttempt.OperationID != wantLastOp {
		t.Fatalf("LastAttempt.OperationID = %q, want deterministic final directory op %q",
			snap.LastAttempt.OperationID, wantLastOp)
	}
}

type sameGroupTrackingExecutor struct {
	mu           sync.Mutex
	activeGroups map[raftmember.GroupKey]int
	overlapFound atomic.Bool
	cancelOnOp   rebalance.OperationID
	cancel       context.CancelFunc
}

func (e *sameGroupTrackingExecutor) ExecuteReplicaMove(
	ctx context.Context, op rebalance.OperationID, plan *rebalance.Plan, _ rebalance.ReplicatedMoveExecution,
) error {
	group := plan.Group()
	e.mu.Lock()
	e.activeGroups[group]++
	if e.activeGroups[group] > 1 {
		e.overlapFound.Store(true)
	}
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.activeGroups[group]--
		e.mu.Unlock()
	}()
	time.Sleep(10 * time.Millisecond)
	if e.cancel != nil && op == e.cancelOnOp {
		e.cancel()
		return ctx.Err()
	}
	return nil
}

func TestControllerRunPassSerializesSameGroupAndHandlesCancellation(t *testing.T) {
	observer := &parallelMoveTestObserver{cuts: make(map[raftmember.GroupKey]rebalance.ReplicatedMoveCut)}
	publication := raftmodel.Publication{
		Applied: 5, ReplicaSetVersion: 4,
		ConfState: &pb.ConfState{Voters: []uint64{1, 3, 4}},
	}
	basePlan, fixture := newExecutorFixture(t)
	sharedReq := basePlan.Request()
	sharedReq.Group.GroupID[0] = 0xAA
	sharedReq.Group.ShardIncarnation[0] = 0xAA

	// Submit two distinct operations targeting the SAME GroupKey plus one disjoint group.
	sharedPlanA, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, sharedReq)
	if err != nil {
		t.Fatal(err)
	}
	sharedReqB := sharedReq
	sharedReqB.TargetMember = 5
	sharedPlanB, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, sharedReqB)
	if err != nil {
		t.Fatal(err)
	}
	disjointReq := sharedReq
	disjointReq.Group.GroupID[0] = 0xCC
	disjointReq.Group.ShardIncarnation[0] = 0xCC
	disjointPlan, err := rebalance.PlanReplicaMove(fixture.cut.Catalog, publication, disjointReq)
	if err != nil {
		t.Fatal(err)
	}
	seedJournal := func() *moveControllerJournal {
		j := &moveControllerJournal{records: make(map[[32]byte]gateway.ReplicatedOperationRecord)}
		for _, p := range []*rebalance.Plan{sharedPlanA, sharedPlanB, disjointPlan} {
			record, prepErr := rebalance.PrepareReplicatedMoveRecord(context.Background(), p, observer)
			if prepErr != nil {
				t.Fatal(prepErr)
			}
			if subErr := j.SubmitOperation(context.Background(), record); subErr != nil {
				t.Fatal(subErr)
			}
		}
		return j
	}
	for _, p := range []*rebalance.Plan{sharedPlanA, sharedPlanB, disjointPlan} {
		observer.cuts[p.Group()] = rebalance.ReplicatedMoveCut{
			Observation: rebalance.Observation{
				Catalog: fixture.cut.Catalog, Publication: publication,
				LeaderStatus: leaderStatusForController(1, 5),
			},
		}
	}

	// Subtest 1: same-group records never overlap concurrently.
	journal1 := seedJournal()
	exec1 := &sameGroupTrackingExecutor{activeGroups: make(map[raftmember.GroupKey]int)}
	ctrl1, err := NewController(journal1, journal1, observer, exec1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl1.RunPass(context.Background()); err != nil {
		t.Fatalf("RunPass same-group serialization: %v", err)
	}
	if exec1.overlapFound.Load() {
		t.Fatal("moves targeting the same GroupKey executed concurrently")
	}

	// Subtest 2: mid-pass context cancellation returns cleanly with context.Canceled.
	journal2 := seedJournal()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec2 := &sameGroupTrackingExecutor{
		activeGroups: make(map[raftmember.GroupKey]int),
		cancelOnOp:   sharedPlanA.OperationID(),
		cancel:       cancel,
	}
	ctrl2, err := NewController(journal2, journal2, observer, exec2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl2.RunPass(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunPass cancelled err = %v, want context.Canceled", err)
	}
	if exec2.overlapFound.Load() {
		t.Fatal("moves targeting the same GroupKey executed concurrently under cancellation")
	}
}
