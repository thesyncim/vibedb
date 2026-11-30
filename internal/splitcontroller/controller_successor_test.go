package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/shardcontrol"
	"go.etcd.io/raft/v3"
)

// detachFlowObservation copies every member-local pointer of a flow
// observation, so later flow steps cannot change a recorded boundary. The live
// capture is replaced by its head, the representation the network observer
// returns.
func detachFlowObservation(observed Observation) Observation {
	detached := observed
	if observed.Capture != nil {
		detached.CaptureHead, detached.Capture = observed.Capture.Head(), nil
	}
	detached.Artifacts = cloneObservationPointer(observed.Artifacts)
	detached.Tail = cloneObservationPointer(observed.Tail)
	detached.Certificate = cloneObservationPointer(observed.Certificate)
	detached.Prune = cloneObservationPointer(observed.Prune)
	for child := range observed.Stages {
		detached.Stages[child] = cloneObservationPointer(observed.Stages[child])
		detached.Children[child] = cloneChildPlanRuntime(observed.Children[child])
	}
	return detached
}

// withoutSourceEvidence is the same cut read from a source member that never
// executed a source action: the replicated state and release rows agree, the
// member-local capture, artifacts, tail, certificate and prune cursor are
// absent.
func withoutSourceEvidence(observed Observation) Observation {
	observed.Capture, observed.CaptureHead = nil, 0
	observed.Artifacts, observed.Tail, observed.Certificate, observed.Prune = nil, nil, nil, nil
	observed.RetainedPruneCertificate = gateway.RetainedPruneCertificate{}
	return observed
}

type frameRecordingRouter struct {
	mu       sync.Mutex
	frames   [][]byte
	routeErr error
	// fail is returned by every send; code, when set, replaces Accepted.
	fail error
	code shardcontrol.ResultCode
}

func (router *frameRecordingRouter) RouteShardControl(context.Context, Action, shardcontrol.Request) error {
	return router.routeErr
}

func (router *frameRecordingRouter) ExecuteShardControl(
	_ context.Context, _ Action, request shardcontrol.Request,
) (shardcontrol.Response, error) {
	raw, err := shardcontrol.AppendRequest(nil, &request)
	if err != nil {
		return shardcontrol.Response{}, err
	}
	router.mu.Lock()
	router.frames = append(router.frames, raw)
	router.mu.Unlock()
	// The production router resolves the route inside every send as well.
	if router.routeErr != nil {
		return shardcontrol.Response{}, router.routeErr
	}
	if router.fail != nil {
		return shardcontrol.Response{}, router.fail
	}
	code := shardcontrol.ResultAccepted
	if router.code != 0 {
		code = router.code
	}
	return shardcontrol.Response{Code: code, Operation: request.Operation,
		Step: request.Step, ResultDigest: sha256.Sum256(request.Payload)}, nil
}

func (router *frameRecordingRouter) sent() [][]byte {
	router.mu.Lock()
	defer router.mu.Unlock()
	return append([][]byte(nil), router.frames...)
}

type recordingGatewayActions struct{ calls []ActionKind }

func (actions *recordingGatewayActions) ExecuteGatewaySplitAction(
	_ context.Context, _ *Plan, _ Observation, action Action,
) error {
	actions.calls = append(actions.calls, action.Kind)
	return nil
}

type viewPlanObserver struct {
	operation OperationID
	view      SourceView
	calls     int
}

func (observer *viewPlanObserver) ObservePlan(_ context.Context, plan *Plan, _ SourceSelection) (SourceView, error) {
	if plan.OperationID() != observer.operation {
		return SourceView{}, ErrControllerTrigger
	}
	observer.calls++
	return observer.view, nil
}

func sortedFrames(frames [][]byte) [][]byte {
	sorted := append([][]byte(nil), frames...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i], sorted[j]) < 0 })
	return sorted
}

func sameFrames(left, right [][]byte) bool {
	left, right = sortedFrames(left), sortedFrames(right)
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !bytes.Equal(left[index], right[index]) {
			return false
		}
	}
	return true
}

// TestSuccessorResumesAtEveryStepBoundary runs a fresh controller at every
// step boundary of the real proof flow, with no wave, an outcome-unknown wave,
// or a settled wave retained in the row. From the artifact phase on the row
// names member 1 as the evidence owner, and the source is read from:
//   - the owner as leader, which acts;
//   - an evidence-less leader (member 3), which is not the owner, so the split
//     waits for the owner;
//   - the owner without its evidence, which is behind the cursor;
//   - the owner as a follower of member 3, which waits only for actions that
//     need the leader, until the restore hands leadership back and the next
//     pass acts.
//
// Every row it writes passes the catalog's successor rule. The flow's plan
// prepares one replica per child, so the controller runs the shard-routed
// composition, in which every action but Complete is a shard request.
func TestSuccessorResumesAtEveryStepBoundary(t *testing.T) {
	var plan *Plan
	var boundaries []flowBoundary
	runRealProofFlow(t, func(recorded *Plan, boundary flowBoundary) {
		plan = recorded
		boundaries = append(boundaries, boundary)
	})
	if len(boundaries) < 15 {
		t.Fatalf("flow recorded %d boundaries", len(boundaries))
	}
	id := [32]byte(plan.OperationID())
	const owner, otherLeader = 1, 3
	for index, boundary := range boundaries {
		phase, ok := phaseOf(plan, boundary.action, boundary.observed)
		if !ok {
			t.Fatalf("boundary %d action %d has no phase", index, boundary.action.Kind)
		}
		if boundary.observed.SourceStatus.MemberID != owner {
			t.Fatalf("boundary %d is not read from member %d", index, owner)
		}
		rowOwner := uint64(0)
		if phase >= PhaseArtifacts {
			rowOwner = owner
		}
		remote := boundary.action.Kind != ActionComplete
		for _, wave := range []string{"no wave", "unsettled", "settled"} {
			if wave != "no wave" && !remote {
				continue
			}
			for _, source := range []string{"owner", "evidence-less leader", "owner without evidence", "owner as follower"} {
				if rowOwner == 0 && (source == "owner without evidence" || source == "owner as follower") {
					continue
				}
				name := fmt.Sprintf("%02d-%d-phase%d/%s/%s", index, boundary.action.Kind, phase, wave, source)
				t.Run(name, func(t *testing.T) {
					catalogSnapshot := boundary.observed.Catalog
					intent, err := AppendPlanIntent(nil, catalogSnapshot, plan)
					if err != nil {
						t.Fatal(err)
					}
					cursor := operationCursor(boundary.action, phase, rowOwner)
					row := gateway.ReplicatedOperationRecord{
						ID: id, Kind: gateway.ReplicatedOperationSplit,
						State: gateway.ReplicatedOperationRunning, Revision: 7,
						CatalogGeneration: catalogSnapshot.Generation(), Cursor: cursor,
						Proof: operationProof(id, cursor), IntentDigest: sha256.Sum256(intent), Intent: intent,
					}
					var retained [][]byte
					if wave != "no wave" {
						requests, execution, err := buildRemoteExecution(plan, boundary.observed, boundary.action, row.Revision, false)
						if err != nil {
							t.Fatal(err)
						}
						row.Execution, row.ExecutionRevision, row.ExecutionSettled = execution, row.Revision, wave == "settled"
						for index := range requests {
							raw, err := shardcontrol.AppendRequest(nil, &requests[index])
							if err != nil {
								t.Fatal(err)
							}
							retained = append(retained, raw)
						}
					}
					view := testView(boundary.observed)
					switch source {
					case "evidence-less leader":
						leader := withoutSourceEvidence(boundary.observed)
						leader.SourceStatus.MemberID, leader.SourceStatus.LeaderID = otherLeader, otherLeader
						view = testView(leader)
					case "owner without evidence":
						view = testView(withoutSourceEvidence(boundary.observed))
					case "owner as follower":
						follower := boundary.observed
						follower.SourceStatus.LeaderID, follower.SourceStatus.RaftState = otherLeader, raft.StateFollower
						view = SourceView{Observed: follower, Member: owner, Leader: otherLeader}
					}
					journal := &memoryReplicatedOperationJournal{record: row, present: true}
					catalog := &testControllerCatalog{memoryReplicatedOperationJournal: journal, catalog: catalogSnapshot}
					observer := &viewPlanObserver{operation: plan.OperationID(), view: view}
					router := new(frameRecordingRouter)
					service, err := NewControllerService(catalog, observer, router)
					if err != nil {
						t.Fatal(err)
					}
					// The restore hands leadership to the owner; the transfer
					// takes effect after the pass that offered it.
					restorer := &leadershipRestorer{}
					restorer.restore = func(calls int) {
						if calls == 2 && source == "owner as follower" {
							observer.view = testView(boundary.observed)
						}
					}
					service.owners = restorer
					pass, err := RunDirectControllerPass(t.Context(), catalog, service)
					if err != nil {
						t.Fatalf("pass=%+v err=%v", pass, err)
					}
					if rowOwner != 0 && (len(restorer.owners) != 1 || restorer.owners[0] != owner) ||
						rowOwner == 0 && len(restorer.owners) != 0 {
						t.Fatalf("restore offered to %v, row owner %d", restorer.owners, rowOwner)
					}
					assertMonotonic := func() {
						t.Helper()
						previous := row
						for _, written := range journal.published {
							if SplitRowPhase(written) < SplitRowPhase(previous) || SplitRowOwner(written) != rowOwner &&
								!(rowOwner == 0 && SplitRowPhase(written) >= PhaseArtifacts) {
								t.Fatalf("row regressed: %v -> %v", previous.Cursor, written.Cursor)
							}
							previous = written
						}
					}
					assertMonotonic()
					final := journal.record
					sent := router.sent()
					if wave == "unsettled" {
						// The retained wave replays exactly, before any observation.
						if observer.calls != 0 || !sameFrames(sent, retained) || !final.ExecutionSettled ||
							cursorWithoutBarrier(final.Cursor) != cursor || len(pass.Waiting) != 0 {
							t.Fatalf("replay observer=%d frames=%d/%d settled=%t cursor=%v pass=%+v",
								observer.calls, len(sent), len(retained), final.ExecutionSettled, final.Cursor, pass)
						}
						return
					}
					wantBarrier := BarrierNone
					switch {
					case source == "evidence-less leader" && rowOwner != 0:
						wantBarrier = BarrierSourceOwnerUnreachable
					case source == "owner without evidence":
						wantBarrier = BarrierObservationBehindCursor
					case source == "owner as follower":
						if action, _ := Reconcile(plan, view.Observed); action.Kind == ActionAwaitSourceLeader {
							wantBarrier = BarrierSourceOwnerNotLeader
						}
					}
					if wantBarrier != BarrierNone {
						want := row
						want.Revision++
						want.Cursor[gateway.SplitCursorBarrier] = uint64(wantBarrier)
						if pass.Barriers[wantBarrier] != 1 || pass.Triggered != 0 || pass.Progressed != 0 ||
							len(sent) != 0 || len(journal.published) != 1 || !final.Equal(want) {
							t.Fatalf("barrier %s pass=%+v frames=%d rows=%d\nrow=%+v\nfinal=%+v",
								wantBarrier, pass, len(sent), len(journal.published), row, final)
						}
						if wantBarrier != BarrierSourceOwnerNotLeader {
							return
						}
						// The next pass offers the restore again; leadership is
						// back on the owner and the decided action is sent.
						if pass, err = RunDirectControllerPass(t.Context(), catalog, service); err != nil {
							t.Fatalf("restored pass=%+v err=%v", pass, err)
						}
						assertMonotonic()
						final, sent = journal.record, router.sent()
						if named, ok := rowAction(final); pass.Barriers != ([BarrierReasonCount]uint16{}) || !ok ||
							named != boundary.action || len(restorer.owners) != 2 || wave == "no wave" && len(sent) == 0 ||
							final.Cursor[gateway.SplitCursorBarrier] != 0 {
							t.Fatalf("restored pass=%+v cursor=%v restores=%v frames=%d", pass, final.Cursor, restorer.owners, len(sent))
						}
						return
					}
					named, ok := rowAction(final)
					if pass.Barriers != ([BarrierReasonCount]uint16{}) || !ok || named != boundary.action ||
						SplitRowPhase(final) != phase {
						t.Fatalf("pass=%+v final cursor=%v want action=%+v phase=%d", pass, final.Cursor, boundary.action, phase)
					}
					switch {
					case !remote && len(sent) != 0:
						t.Fatalf("local action sent %d frames", len(sent))
					case remote && wave == "settled" && source == "owner" && len(sent) != 0:
						t.Fatalf("settled wave for the same cut was resent: %d frames", len(sent))
					case remote && wave == "no wave" && (len(sent) == 0 || !final.ExecutionSettled):
						t.Fatalf("decided action sent %d frames, settled=%t", len(sent), final.ExecutionSettled)
					}
				})
			}
		}
	}
}

func TestUnroutableWaveIsNotJournaled(t *testing.T) {
	_, catalog, observer, _, initial := newDirectControllerLoopFixture(t)
	// StartCapture ran and the source now carries a capture: the next action
	// is BuildArtifacts.
	initial.State = gateway.ReplicatedOperationRunning
	catalog.record = initial
	observer.observed.CaptureHead = observer.observed.SourceState.Applied
	plan, err := OpenPlanIntent(initial.Intent, catalog.catalog)
	if err != nil {
		t.Fatal(err)
	}
	if action, err := Reconcile(plan, observer.observed); err != nil || action.Kind != ActionBuildArtifacts {
		t.Fatalf("fixture action=%+v err=%v", action, err)
	}
	router := &frameRecordingRouter{routeErr: fmt.Errorf("%w: operation has no admitted route set", ErrShardControlRoute)}
	controller, err := NewControllerService(catalog, observer, router)
	if err != nil {
		t.Fatal(err)
	}
	controller.gateway = new(recordingGatewayActions)
	pass, err := RunDirectControllerPass(t.Context(), catalog, controller)
	if err != nil || pass.Barriers[BarrierActionUnroutable] != 1 || pass.Triggered != 0 || pass.Progressed != 0 {
		t.Fatalf("pass=%+v err=%v", pass, err)
	}
	final := catalog.record
	if len(router.sent()) != 0 || len(final.Execution) != 0 || final.ExecutionRevision != 0 ||
		cursorWithoutBarrier(final.Cursor) != initial.Cursor || final.Proof != initial.Proof ||
		final.Cursor[gateway.SplitCursorBarrier] != uint64(BarrierActionUnroutable) || final.State != initial.State {
		t.Fatalf("unroutable action was journaled: frames=%d initial=%+v final=%+v", len(router.sent()), initial, final)
	}
	if !errors.Is(pass.Waiting[0].Cause, ErrShardControlRoute) {
		t.Fatalf("barrier cause=%v", pass.Waiting[0].Cause)
	}
	// Once the route resolves, the action is journaled and sent.
	router.routeErr = nil
	if pass, err = RunDirectControllerPass(t.Context(), catalog, controller); err != nil || pass.Triggered != 1 ||
		len(router.sent()) != 1 || !catalog.record.ExecutionSettled {
		t.Fatalf("routable pass=%+v frames=%d record=%+v err=%v", pass, len(router.sent()), catalog.record, err)
	}
	if action, ok := rowAction(catalog.record); !ok || action.Kind != ActionBuildArtifacts ||
		catalog.record.Cursor[gateway.SplitCursorBarrier] != 0 {
		t.Fatalf("routable cursor=%v", catalog.record.Cursor)
	}
}

// A proposed seal that a racing write keeps from applying sends the split
// back to tail catch-up. That is not a regression: the seal attempt and the
// unsealed tail share the stage phase.
func TestUnappliedSealReturnsToTailCatchUp(t *testing.T) {
	var plan *Plan
	var boundaries []flowBoundary
	runRealProofFlow(t, func(recorded *Plan, boundary flowBoundary) {
		plan = recorded
		boundaries = append(boundaries, boundary)
	})
	seal, catchUp := -1, -1
	for index, boundary := range boundaries {
		switch {
		case boundary.action.Kind == ActionSealSource && seal < 0:
			seal = index
		case boundary.action.Kind == ActionCatchUpTail && seal < 0:
			catchUp = index
		}
	}
	if seal < 0 || catchUp < 0 {
		t.Fatalf("flow has no seal (%d) after an unsealed catch-up (%d)", seal, catchUp)
	}
	sealPhase, _ := phaseOf(plan, boundaries[seal].action, boundaries[seal].observed)
	row := gateway.ReplicatedOperationRecord{ID: [32]byte(plan.OperationID()), Kind: gateway.ReplicatedOperationSplit,
		Cursor: operationCursor(boundaries[seal].action, sealPhase, 0)}
	decision, err := Resume(plan, row, testView(boundaries[catchUp].observed))
	if err != nil || decision.Waiting() || decision.Action.Kind != ActionCatchUpTail || decision.Phase != sealPhase {
		t.Fatalf("seal phase %d then unsealed tail: decision=%+v err=%v", sealPhase, decision, err)
	}
}

type terminalAdmission struct{ calls int }

func (admission *terminalAdmission) AdmitPlan(context.Context, *gateway.Snapshot, *Plan, PlanAdmission) error {
	admission.calls++
	return ErrRuntimeTerminal
}

func TestCompleteRowIsDeletedWithoutAdmission(t *testing.T) {
	_, catalog, observer, router, record := newDirectControllerLoopFixture(t)
	complete := Action{Kind: ActionComplete}
	record.State = gateway.ReplicatedOperationComplete
	record.Cursor = operationCursor(complete, PhaseComplete, 0)
	record.Proof = operationProof(record.ID, record.Cursor)
	catalog.record = record
	admission := new(terminalAdmission)
	service := &ControllerService{catalog: catalog, observer: observer, router: router, admission: admission}
	pass, err := RunDirectControllerPass(t.Context(), catalog, service)
	if err != nil || catalog.present || pass.Completed != 1 || pass.Progressed != 1 ||
		admission.calls != 0 || observer.calls != 0 || router.calls != 0 {
		t.Fatalf("pass=%+v present=%t admission=%d observer=%d router=%d err=%v",
			pass, catalog.present, admission.calls, observer.calls, router.calls, err)
	}
}

func TestEvidenceBearingCutPreferredOverLeaderCut(t *testing.T) {
	plan, snapshot, _, _ := testPlan(t)
	state := testSourceState(plan)
	leader := SourcePlanObservation{State: state, Status: testLeaderStatus(state)}
	follower := SourcePlanObservation{State: state, Status: raftmember.RuntimeStatus{
		MemberID: 2, LeaderID: 1, Term: state.LastTerm, Commit: state.Applied, Applied: state.Applied,
		RaftState: raft.StateFollower,
	}}
	follower.CaptureHead = state.Applied
	follower.Artifacts = new(rangesplit.ChildArtifactSet)
	follower.Tail = new(rangesplit.TailCursor)
	catalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: new(memoryReplicatedOperationJournal),
		snapshots:                        []*gateway.Snapshot{snapshot},
	}
	client := &coherentObservationClient{members: []SourcePlanObservation{leader, follower}}
	observer, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: catalog, Observations: client, CatalogDrain: new(coherentDrainAuthority),
		MaxConcurrent: 2, MaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		phase  SplitPhase
		member uint64
	}{
		// Through the capture phase the leader's cut is read: the capture
		// starts there.
		{PhasePreparation, 1}, {PhaseCapture, 1},
		// Past it, the follower is the only member carrying the evidence.
		{PhaseArtifacts, 2}, {PhaseStage, 2}, {PhaseSeal, 2},
	} {
		view, err := observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: check.phase})
		if err != nil || view.Member != check.member || view.Leader != 1 ||
			view.Observed.SourceStatus.MemberID != check.member {
			t.Fatalf("phase %d view member=%d leader=%d err=%v", check.phase, view.Member, view.Leader, err)
		}
		if check.member == 2 && (view.Observed.Tail == nil || view.Observed.CaptureHead != state.Applied) {
			t.Fatalf("phase %d chose the evidence holder without its evidence", check.phase)
		}
	}
	// The leader is used whenever it carries the implied evidence.
	client.members[0].CaptureHead = state.Applied
	if view, err := observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseArtifacts}); err != nil || view.Member != 1 {
		t.Fatalf("evidence-bearing leader not preferred: member=%d err=%v", view.Member, err)
	}
	// A view carrying no implied evidence is behind the cursor, never a new
	// capture.
	client.members = []SourcePlanObservation{leader}
	view, err := observer.ObservePlan(t.Context(), plan, SourceSelection{Phase: PhaseSeal})
	if err != nil {
		t.Fatal(err)
	}
	row := gateway.ReplicatedOperationRecord{Kind: gateway.ReplicatedOperationSplit,
		Cursor: operationCursor(Action{Kind: ActionCatchUpTail}, PhaseSeal, 0)}
	if decision, err := Resume(plan, row, view); err != nil || decision.Barrier != BarrierObservationBehindCursor {
		t.Fatalf("evidence-less leader decision=%+v err=%v", decision, err)
	}
}
