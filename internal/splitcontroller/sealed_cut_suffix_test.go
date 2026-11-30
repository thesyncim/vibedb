package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// sealedFlowFixture is a real source whose seal applied and whose child tail
// translated it, so the tail is sealed at the source's applied cut.
type sealedFlowFixture struct {
	plan     *Plan
	catalog  *gateway.Snapshot
	target   ChildTarget
	split    *autosplit.SplitPlan
	source   flowSource
	capture  *rangesplit.SourceCapture
	tail     rangesplit.TailCursor
	stage    rangesplit.ChildStageCursor
	store    *DurableRuntimeStore
	local    *LocalSourceActions
	observed Observation
}

func newSealedFlowFixture(t *testing.T) *sealedFlowFixture {
	t.Helper()
	plan, catalog, target, split := testPlan(t)
	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	capture, err := rangesplit.NewSourceCapture(plan.partitioner, "sealed-suffix-capture", source.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err = source.machine.BeginTransitionCapture(capture); err != nil {
		t.Fatal(err)
	}
	// The capture is activated through the source group, as a split's start
	// does: a capture-session Open, the activation entry, then the session is
	// retired and released before the artifacts are built.
	activate := sealedFlowShard(t, source.machine, plan)
	epoch := activate.openSession(t, replication.CommandAuthorityTopology, activate.topoTenant, activate.topoClient)
	body, err := plan.AppendSourceCaptureActivation(nil, activate.currentState(t))
	if err != nil {
		t.Fatal(err)
	}
	command := activate.topologyCommand(t, replication.CommandSplitCaptureActivate, activate.topoTenant, activate.topoClient, epoch, 2, 1)
	command.Fingerprint, command.SplitCaptureActivation = sha256.Sum256(body), body
	activate.applyEncodedCommand(t, command)
	if err = activate.settleTopologySession(t, activate.topoTenant, activate.topoClient, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if release := activate.release(t, plan.OperationID()); release != (SourceRelease{Observed: true, CaptureActive: true}) {
		t.Fatalf("activated source release=%+v", release)
	}
	cut, err := source.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	artifactOptions := rangesplit.ChildArtifactOptions{TargetChunkBytes: rangesplit.MinChildArtifactChunkBytes}
	artifactOptions.Writers[1] = &artifact
	artifactOptions.PayloadBuffers[1] = make([]byte, 0, rangesplit.MaxChildArtifactChunkBytes)
	var artifactWorkspace rangesplit.ChildArtifactWorkspace
	artifacts, err := plan.partitioner.WriteChildArtifacts(cut, artifactOptions, &artifactWorkspace)
	closeErr := cut.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("build artifacts = %v, close = %v", err, closeErr)
	}
	childDatabase, err := durable.OpenDatabase(t.TempDir(), durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = childDatabase.Close() })
	childCollection, err := childDatabase.CreateCollection("child", durable.Options{MaxBatchDocuments: 4})
	if err != nil {
		t.Fatal(err)
	}
	stage, err := rangesplit.NewChildStage(plan.partitioner, artifacts.Children[1], childCollection, nil)
	if err != nil {
		t.Fatal(err)
	}
	persist := func([]byte) error { return nil }
	if _, err = stage.ReceiveArtifact(bytes.NewReader(artifact.Bytes()), persist); err != nil {
		t.Fatal(err)
	}
	tail, err := plan.partitioner.InitialTailCursor(artifacts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: flowSourceState(t, source.machine).Applied + 1, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persist)
	state := flowSourceState(t, source.machine)
	seal, err := plan.AppendSourceSeal(
		make([]byte, 0, replicatedstate.MaxOwnershipTransitionBytes), state, tail, 1, 2,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: state.Applied + 1, Term: 2, Type: pb.EntryNormal,
	}, seal); err != nil {
		t.Fatal(err)
	}
	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persist)
	if !tail.Sealed() {
		t.Fatal("translated source seal did not seal tail")
	}
	stageCursor, ok := stage.Cursor()
	if !ok {
		t.Fatal("missing child stage cursor")
	}
	store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), testManifestDigest("sealed-suffix"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err = store.PersistTailCursor(1, tail); err != nil {
		t.Fatal(err)
	}
	local, err := NewLocalSourceActions(store, source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	local.active = capture
	f := &sealedFlowFixture{
		plan: plan, catalog: catalog, target: target, split: split,
		source: source, capture: capture, tail: tail, stage: stageCursor,
		store: store, local: local,
	}
	f.observed = Observation{
		Catalog: catalog, Capture: capture, Artifacts: &artifacts,
		SourceNode: rafttransport.NodeID{1}, Tail: &f.tail,
	}
	f.observed.Stages[1] = &f.stage
	f.refresh(t)
	assertFlowAction(t, plan, f.observed, ActionCertifyCutover)
	return f
}

// sealedFlowShard drives the flow source's topology sessions through the e2e
// session helpers at the source's next index.
func sealedFlowShard(t *testing.T, machine *replicatedstate.Machine, plan *Plan) *e2eShard {
	t.Helper()
	state := flowSourceState(t, machine)
	shard := &e2eShard{machine: machine, nextIndex: state.Applied + 1, term: state.LastTerm}
	shard.bindOperation(plan.OperationID())
	return shard
}

func (f *sealedFlowFixture) refresh(t *testing.T) {
	t.Helper()
	state := flowSourceState(t, f.source.machine)
	f.observed.SourceState = state
	f.observed.SourceStatus = testLeaderStatus(state)
	f.observed.Release = sealedFlowShard(t, f.source.machine, f.plan).release(t, f.plan.OperationID())
}

// applyElectionEntry applies the empty entry a newly elected leader commits.
func (f *sealedFlowFixture) applyElectionEntry(t *testing.T) {
	t.Helper()
	state := flowSourceState(t, f.source.machine)
	if _, err := f.source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: state.Applied + 1, Term: state.LastTerm + 1, Type: pb.EntryNormal,
	}, nil); err != nil {
		t.Fatal(err)
	}
	f.refresh(t)
	after := f.observed.SourceState
	if after.Applied != state.Applied+1 || after.DataChainDigest != state.DataChainDigest ||
		after.SnapshotBaseDigest != state.SnapshotBaseDigest || after.Binding != state.Binding ||
		after.LastEntryDigest == state.LastEntryDigest ||
		f.source.machine.ActiveTransitionCapture() != nil && f.capture.Head() != after.Applied {
		t.Fatalf("empty entry state %+v from %+v capture head %d", after, state, f.capture.Head())
	}
}

func (f *sealedFlowFixture) certify(t *testing.T) rangesplit.CutoverCertificate {
	t.Helper()
	assertFlowAction(t, f.plan, f.observed, ActionCertifyCutover)
	certificate, err := f.local.ExecuteCertifyCutover(
		f.plan, f.capture, f.tail, []rangesplit.ChildStageCursor{f.stage},
	)
	if err != nil {
		t.Fatalf("certify cutover: %v", err)
	}
	f.observed.Certificate = &certificate
	return certificate
}

// Points in the retained-prune walk where a non-data entry can apply.
const (
	beforeFirstPrune       = "before-first-prune"
	betweenPruneSteps      = "between-prune-steps"
	beforeRetire           = "before-retire"
	betweenRetireAndSettle = "between-retire-and-settle"
	beforeComplete         = "before-complete"
)

// driveToComplete takes a certified split through child activation,
// publication, drain, every retained-prune step, the capture retirement and
// the session settlement to completion through the real source actions. at
// runs at each named point of the walk.
func (f *sealedFlowFixture) driveToComplete(
	t *testing.T,
	certificate rangesplit.CutoverCertificate,
	at func(point string),
) {
	t.Helper()
	if at == nil {
		at = func(string) {}
	}
	action := assertFlowAction(t, f.plan, f.observed, ActionActivateChild)
	if action.Child != 1 {
		t.Fatalf("activation child = %d, want 1", action.Child)
	}
	child := &ChildObservation{
		Child: 1, Phase: ChildPhaseActivated,
		ApplyIdentity: sqldriver.ReplicatedApplyIdentity{
			Storage: "apply", ValidationDigest: sha256.Sum256([]byte("flow-apply")),
			MaxSessions: 8, RetryWindow: 8,
		},
		ApplyProfile: sqldriver.ReplicatedApplyCapacityProfile{
			Binding: f.target.SQL.Binding, Initialized: true,
			RelationManifestDigest: f.target.RelationManifestDigest,
			Applied:                certificate.SourceCut().Applied,
			SessionEpochHighWater:  certificate.SourceCut().Applied,
			MaxSessions:            8, RetryWindow: 8,
		},
	}
	f.observed.Children[1] = child
	assertFlowAction(t, f.plan, f.observed, ActionCreateChildWAL)
	child.Phase = ChildPhaseWALCreated
	child.WALBinding = f.target.SQL.Binding
	assertFlowAction(t, f.plan, f.observed, ActionAdoptChildRuntime)
	child.Phase = ChildPhaseRuntimeAdopted
	child.RuntimeIdentity = testRuntimeIdentity(f.target)
	child.ReadyReplicas = testReadyServingStates(
		f.target, child.ApplyProfile, int(f.plan.leaderCounts[1]), certificate.SourceCut().Applied,
	)
	assertFlowAction(t, f.plan, f.observed, ActionPublishCatalog)
	next, err := f.plan.BuildCatalogTransition(f.catalog, f.observed.SourceState, certificate)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	f.observed.Catalog = next
	assertFlowAction(t, f.plan, f.observed, ActionAwaitCatalogDrain)
	f.observed.OlderCatalogDrained = true
	f.observed.RetainedPruneCertificate = testRetainedPruneCertificate(t, f.plan, next, certificate)
	at(beforeFirstPrune)
	// The retained-prune session opens before the first batch.
	pruneSession := sealedFlowShard(t, f.source.machine, f.plan)
	pruneSession.openSession(t, replication.CommandAuthorityTopology, pruneSession.pruneTenant, pruneSession.pruneClient)
	f.refresh(t)
	pruned, retired, settled := 0, false, false
	for steps := 0; ; steps++ {
		if steps > 16 {
			t.Fatal("retained prune, retirement and settlement did not complete")
		}
		action, err := Reconcile(f.plan, f.observed)
		if err != nil {
			t.Fatalf("step %d release=%+v: %v", steps, f.observed.Release, err)
		}
		if action.Kind == ActionComplete {
			break
		}
		if action.Kind != ActionPruneRetained {
			t.Fatalf("step %d action=%+v", steps, action)
		}
		step, err := f.plan.retainedSourceStep(f.observed)
		if err != nil {
			t.Fatal(err)
		}
		// A non-data entry never changes the selected step.
		reselect := func(point string) {
			t.Helper()
			at(point)
			f.refresh(t)
			again, err := f.plan.retainedSourceStep(f.observed)
			if err != nil || again != step {
				t.Fatalf("%s: step %d became %d err=%v", point, step, again, err)
			}
			if action, err := Reconcile(f.plan, f.observed); err != nil || action.Kind != ActionPruneRetained {
				t.Fatalf("%s: action=%+v err=%v", point, action, err)
			}
		}
		witness := f.observed
		witness.Capture, witness.CaptureHead = nil, f.observed.SourceState.Applied
		witness.Children = [autosplit.MaxSplitChildren]*ChildObservation{}
		witness.SourceServing = sourceServingState(t, f.source.machine, witness.SourceState)
		switch step {
		case retainedStepPrune:
			if err = f.local.ExecuteCertifiedPruneRetained(
				t.Context(), f.plan, witness, witness.SourceServing,
				testRetainedPruneProposer{}, rangesplit.RetainedPruneLimits{},
			); err != nil {
				t.Fatalf("prune step %d: %v", steps, err)
			}
			cursor, _, present, err := f.store.LoadRetainedPrune(f.plan.partitioner, certificate)
			if err != nil || !present {
				t.Fatalf("prune step %d cursor present=%t err=%v", steps, present, err)
			}
			f.observed.Prune = &cursor
			if pruned++; pruned == 1 {
				at(betweenPruneSteps)
			}
		case retainedStepRetire:
			if !retired {
				retired = true
				reselect(beforeRetire)
				continue
			}
			retire := &e2eRetireProposer{t: t, shard: sealedFlowShard(t, f.source.machine, f.plan)}
			if err = f.local.ExecuteRetireCapture(t.Context(), f.plan, witness,
				func(context.Context) (SourceCaptureRetireProposer, func() error, error) {
					return retire, func() error { return nil }, nil
				}); err != nil {
				t.Fatalf("retire: %v", err)
			}
		case retainedStepSettle:
			if !settled {
				settled = true
				reselect(betweenRetireAndSettle)
				continue
			}
			settle := &e2eRetireProposer{t: t, shard: sealedFlowShard(t, f.source.machine, f.plan)}
			if err = settle.SettleSourceTopologySessions(t.Context(), f.plan, witness); err != nil {
				t.Fatalf("settle: %v", err)
			}
			at(beforeComplete)
		default:
			t.Fatalf("step %d retained step %d", steps, step)
		}
		f.refresh(t)
	}
	if !retired || !settled {
		t.Fatalf("completed without retirement=%t settlement=%t", retired, settled)
	}
	if f.observed.Release != (SourceRelease{Observed: true}) {
		t.Fatalf("completed with source release %+v", f.observed.Release)
	}
	if err = f.plan.partitioner.VerifyRetainedPruneCompletion(
		certificate, [32]byte(f.plan.OperationID()), *f.observed.Prune,
	); err != nil {
		t.Fatalf("retained prune completion: %v", err)
	}
}

// TestSplitReleaseToleratesNonDataEntries applies a leader's empty entry at
// each point of the post-publication walk. None of them may change the
// selected step or stop the split before its capture and sessions are gone.
func TestSplitReleaseToleratesNonDataEntries(t *testing.T) {
	points := []string{beforeFirstPrune, betweenPruneSteps, beforeRetire, betweenRetireAndSettle, beforeComplete}
	for _, point := range append(points, "every-point") {
		t.Run(point, func(t *testing.T) {
			f := newSealedFlowFixture(t)
			certificate := f.certify(t)
			hit := false
			f.driveToComplete(t, certificate, func(at string) {
				if at == point || point == "every-point" {
					hit = true
					f.applyElectionEntry(t)
				}
			})
			if !hit {
				t.Fatalf("walk never reached %s", point)
			}
		})
	}
}

func TestReconcileToleratesEmptyEntryAfterSeal(t *testing.T) {
	t.Run("before-certification", func(t *testing.T) {
		f := newSealedFlowFixture(t)
		f.applyElectionEntry(t)
		certificate := f.certify(t)
		if certificate.SourceCut() != f.tail.SourceCut() {
			t.Fatalf("certificate cut %+v, sealed tail cut %+v", certificate.SourceCut(), f.tail.SourceCut())
		}
		f.driveToComplete(t, certificate, nil)
	})
	t.Run("after-certification", func(t *testing.T) {
		f := newSealedFlowFixture(t)
		certificate := f.certify(t)
		f.applyElectionEntry(t)
		f.driveToComplete(t, certificate, nil)
	})
	t.Run("after-publication", func(t *testing.T) {
		f := newSealedFlowFixture(t)
		certificate := f.certify(t)
		f.driveToComplete(t, certificate, func(point string) {
			if point == beforeFirstPrune {
				f.applyElectionEntry(t)
			}
		})
	})
}

// A sealed cut holds only under a non-data suffix. The flow source validator
// has no ownership profile, so a real write on the narrowed binding applies as
// a wrong-shard refusal; the data-chain advance is therefore derived from the
// real post-seal state.
func TestReconcileRefusesDataEntryAfterSeal(t *testing.T) {
	dataChanged := func(f *sealedFlowFixture) Observation {
		observed := f.observed
		observed.SourceState.DataChainDigest[0] ^= 0xff
		return observed
	}
	assertConflict := func(t *testing.T, plan *Plan, observed Observation) {
		t.Helper()
		if action, err := Reconcile(plan, observed); action != (Action{}) ||
			!errors.Is(err, ErrTopologyConflict) {
			t.Fatalf("data entry after seal action=%+v err=%v", action, err)
		}
	}
	t.Run("certify", func(t *testing.T) {
		f := newSealedFlowFixture(t)
		f.applyElectionEntry(t)
		assertConflict(t, f.plan, dataChanged(f))
	})
	t.Run("certified", func(t *testing.T) {
		f := newSealedFlowFixture(t)
		certificate := f.certify(t)
		f.applyElectionEntry(t)
		changed := dataChanged(f)
		assertConflict(t, f.plan, changed)
		if _, err := f.plan.BuildCatalogTransition(
			f.catalog, changed.SourceState, certificate,
		); !errors.Is(err, ErrTopologyConflict) {
			t.Fatalf("publish after data entry err=%v", err)
		}
	})
}

func TestSealReplayAfterAppliedSeal(t *testing.T) {
	plan, _, _, _ := testPlan(t)
	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), testManifestDigest("seal-replay"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	actions, err := NewLocalSourceActions(store, source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	capture, err := actions.ExecuteStartCapture(plan)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := actions.ExecuteBuildArtifacts(plan, capture, rangesplit.MinChildArtifactChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	discard := func(rangesplit.TailBatch) error { return nil }
	tail, _, err := actions.ExecuteCatchUpTail(
		plan, capture, artifacts, []rangesplit.TailSink{discard, discard},
	)
	if err != nil || tail.Sealed() || tail.SourceCut().Applied != 2 {
		t.Fatalf("tail=%+v err=%v", tail, err)
	}
	witness := flowSourceState(t, source.machine)
	serving := sourceServingState(t, source.machine, witness)
	proposer := new(capturingSealProposer)
	if err = actions.ExecuteSealSource(context.Background(), plan, witness, tail, serving, proposer); err != nil {
		t.Fatal(err)
	}
	if _, err = source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryNormal,
	}, proposer.command); err != nil {
		t.Fatal(err)
	}
	if !plan.SourceAdmissionIsSealed(flowSourceState(t, source.machine)) {
		t.Fatal("seal did not apply")
	}
	// The journal re-executes the action with its original pre-seal witness.
	if err = actions.ExecuteSealSource(context.Background(), plan, witness, tail, serving, proposer); err != nil {
		t.Fatalf("seal replay after the seal applied: %v", err)
	}
	if proposer.calls != 1 {
		t.Fatalf("seal replay proposed again: calls=%d", proposer.calls)
	}
	// A leader change after the seal does not change the replay's outcome.
	if _, err = source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 4, Term: 3, Type: pb.EntryNormal,
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err = actions.ExecuteSealSource(context.Background(), plan, witness, tail, serving, proposer); err != nil {
		t.Fatalf("seal replay after a later empty entry: %v", err)
	}
	// A restarted executor has not opened the capture; the replay proves the
	// witness from the capture attached to the source.
	restarted, err := NewLocalSourceActions(store, source.machine, source.capture)
	if err != nil {
		t.Fatal(err)
	}
	if err = restarted.ExecuteSealSource(context.Background(), plan, witness, tail, serving, proposer); err != nil {
		t.Fatalf("seal replay on a restarted executor: %v", err)
	}
	if proposer.calls != 1 {
		t.Fatalf("restarted seal replay proposed again: calls=%d", proposer.calls)
	}
	forged := witness
	forged.LastEntryDigest[0] ^= 0xff
	if err = actions.ExecuteSealSource(
		context.Background(), plan, forged, tail, serving, proposer,
	); !errors.Is(err, ErrTopologyConflict) || proposer.calls != 1 {
		t.Fatalf("forged pre-seal witness calls=%d err=%v", proposer.calls, err)
	}
	foreignData := witness
	foreignData.DataChainDigest[0] ^= 0xff
	if err = actions.ExecuteSealSource(
		context.Background(), plan, foreignData, tail, serving, proposer,
	); !errors.Is(err, ErrTopologyConflict) || proposer.calls != 1 {
		t.Fatalf("pre-seal witness with a different data chain calls=%d err=%v", proposer.calls, err)
	}
}

// Reconcile asks for tail catch-up on a sealed tail while a child stage lags;
// an empty entry the capture holds past the seal must not fail that step.
func TestSealedTailCatchUpToleratesEmptyEntry(t *testing.T) {
	for _, emptyBeforeTailSeal := range []bool{true, false} {
		plan, _, _, _ := testPlan(t)
		source := newFlowSource(t, plan)
		if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
			t.Fatal(err)
		}
		store, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), testManifestDigest("sealed-tail"))
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		actions, err := NewLocalSourceActions(store, source.machine, source.capture)
		if err != nil {
			t.Fatal(err)
		}
		capture, err := actions.ExecuteStartCapture(plan)
		if err != nil {
			t.Fatal(err)
		}
		artifacts, err := actions.ExecuteBuildArtifacts(plan, capture, rangesplit.MinChildArtifactChunkBytes)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
			Index: 2, Term: 2, Type: pb.EntryConfChange,
		}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
			t.Fatal(err)
		}
		discard := func(rangesplit.TailBatch) error { return nil }
		sinks := []rangesplit.TailSink{discard, discard}
		tail, _, err := actions.ExecuteCatchUpTail(plan, capture, artifacts, sinks)
		if err != nil {
			t.Fatal(err)
		}
		state := flowSourceState(t, source.machine)
		proposer := new(capturingSealProposer)
		if err = actions.ExecuteSealSource(
			context.Background(), plan, state, tail, sourceServingState(t, source.machine, state), proposer,
		); err != nil {
			t.Fatal(err)
		}
		if _, err = source.machine.ApplyNormal(raftmodel.ApplyMeta{
			Index: 3, Term: 2, Type: pb.EntryNormal,
		}, proposer.command); err != nil {
			t.Fatal(err)
		}
		applyEmpty := func() {
			if _, err := source.machine.ApplyNormal(raftmodel.ApplyMeta{
				Index: 4, Term: 3, Type: pb.EntryNormal,
			}, nil); err != nil {
				t.Fatal(err)
			}
		}
		if emptyBeforeTailSeal {
			applyEmpty()
		}
		sealed, advanced, err := actions.ExecuteCatchUpTail(plan, capture, artifacts, sinks)
		if err != nil || !advanced || !sealed.Sealed() || sealed.SourceCut().Applied != 3 {
			t.Fatalf("seal translation tail=%+v advanced=%t err=%v", sealed, advanced, err)
		}
		if !emptyBeforeTailSeal {
			applyEmpty()
		}
		again, advanced, err := actions.ExecuteCatchUpTail(plan, capture, artifacts, sinks)
		if err != nil || advanced || again != sealed || capture.Head() != 4 {
			t.Fatalf("sealed tail catch-up past the seal advanced=%t err=%v head=%d", advanced, err, capture.Head())
		}
	}
}
