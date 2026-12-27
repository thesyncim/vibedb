package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardcontrol"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestReconcileRealProofFlowSurvivesUnrelatedCatalogPublications(t *testing.T) {
	plan, catalog19, target, _ := testPlan(t)
	origIntent, err := AppendPlanIntent(nil, catalog19, plan)
	if err != nil {
		t.Fatal(err)
	}
	origDigest := sha256.Sum256(origIntent)

	assertOpenAndReconcile := func(observed Observation, want ActionKind, wantGen uint64) (*Plan, Action) {
		t.Helper()
		// Original un-rebased plan must reconcile cleanly via internal rebase.
		action, reconcileErr := Reconcile(plan, observed)
		if reconcileErr != nil || action.Kind != want || action.CatalogGeneration != wantGen {
			t.Fatalf("Reconcile(origPlan) at gen=%d => (%+v, %v), want kind=%v gen=%d",
				observed.Catalog.Generation(), action, reconcileErr, want, wantGen)
		}
		// Restart recovery from immutable PlanIntent must also reconstruct the
		// exact same operation and derive the exact same action.
		reopened, openErr := OpenPlanIntent(origIntent, observed.Catalog)
		if openErr != nil {
			t.Fatalf("OpenPlanIntent at gen=%d: %v", observed.Catalog.Generation(), openErr)
		}
		if reopened.OperationID() != plan.OperationID() {
			t.Fatalf("OpenPlanIntent changed OperationID at gen=%d", observed.Catalog.Generation())
		}
		reencoded, encodeErr := AppendPlanIntent(nil, observed.Catalog, reopened)
		if encodeErr != nil || !bytes.Equal(reencoded, origIntent) || sha256.Sum256(reencoded) != origDigest {
			t.Fatalf("AppendPlanIntent digest drifted at gen=%d: err=%v", observed.Catalog.Generation(), encodeErr)
		}
		reopenedAction, reopenedErr := Reconcile(reopened, observed)
		if reopenedErr != nil || reopenedAction != action {
			t.Fatalf("Reconcile(reopened) at gen=%d => (%+v, %v), want %+v",
				observed.Catalog.Generation(), reopenedAction, reopenedErr, action)
		}
		return reopened, action
	}

	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	state := flowSourceState(t, source.machine)
	observed := Observation{
		Catalog: catalog19, SourceState: state, SourceStatus: testLeaderStatus(state),
		SourceNode: rafttransport.NodeID{1},
	}
	assertOpenAndReconcile(observed, ActionStartCapture, 0)

	capture, err := rangesplit.NewSourceCapture(
		plan.partitioner, "rebase-flow-capture", source.capture,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.machine.BeginTransitionCapture(capture); err != nil {
		t.Fatal(err)
	}
	observed.Capture = capture

	// Unrelated CREATE TABLE bumps catalog by +1 (19 -> 20 == origNext) before
	// artifacts/seal! Split must rebase to target 21 instead of failing closed.
	catalog20 := snapshotWithUnrelatedTable(t, catalog19, "ddl_before_artifacts", "ddl_before_artifacts", 20)
	observed.Catalog = catalog20
	assertOpenAndReconcile(observed, ActionBuildArtifacts, 0)

	cut, err := source.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	artifactOptions := rangesplit.ChildArtifactOptions{
		TargetChunkBytes: rangesplit.MinChildArtifactChunkBytes,
	}
	artifactOptions.Writers[1] = &artifact
	artifactOptions.PayloadBuffers[1] = make([]byte, 0, rangesplit.MaxChildArtifactChunkBytes)
	var artifactWorkspace rangesplit.ChildArtifactWorkspace
	artifacts, err := plan.partitioner.WriteChildArtifacts(
		cut, artifactOptions, &artifactWorkspace,
	)
	closeErr := cut.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("build artifacts = %v, close = %v", err, closeErr)
	}
	observed.Artifacts = &artifacts
	assertOpenAndReconcile(observed, ActionStageChild, 0)

	childDatabase, err := durable.OpenDatabase(t.TempDir(), durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = childDatabase.Close() })
	childTable, err := childDatabase.CreateTable(
		"child", durable.Options{MaxBatchDocuments: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := rangesplit.NewChildStage(
		plan.partitioner, artifacts.Children[1], childTable, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	var stageRaw []byte
	persistStage := func(raw []byte) error {
		stageRaw = append(stageRaw[:0], raw...)
		return nil
	}
	if _, err := stage.ReceiveArtifact(bytes.NewReader(artifact.Bytes()), persistStage); err != nil {
		t.Fatal(err)
	}
	stageCursor, ok := stage.Cursor()
	if !ok {
		t.Fatal("missing child stage cursor")
	}
	observed.Stages[1] = &stageCursor
	tail, err := plan.partitioner.InitialTailCursor(artifacts)
	if err != nil {
		t.Fatal(err)
	}
	observed.Tail = &tail

	// Advance source with a real conf-change entry and translate it across the
	// +1 unrelated DDL before sealing.
	if _, err := source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	assertOpenAndReconcile(observed, ActionCatchUpTail, 0)
	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persistStage)
	stageCursor, _ = stage.Cursor()
	observed.Stages[1] = &stageCursor

	// Another unrelated DDL advances catalog by +2 (20 -> 22) right before seal.
	catalog22 := snapshotWithUnrelatedTable(t, catalog20, "ddl_before_seal", "ddl_before_seal", 22)
	observed.Catalog = catalog22
	rebasedAt22, _ := assertOpenAndReconcile(observed, ActionSealSource, 0)

	// AppendSourceSeal from the rebased plan must still seal to originNext (20)
	// so partitioner/certificate RouteGeneration invariants hold end-to-end.
	seal, err := rebasedAt22.AppendSourceSeal(
		make([]byte, 0, replicatedstate.MaxOwnershipTransitionBytes), state, tail, 1, 2,
	)
	if err != nil {
		t.Fatalf("AppendSourceSeal(rebased): %v", err)
	}
	if _, err := source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryNormal,
	}, seal); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	assertOpenAndReconcile(observed, ActionCatchUpTail, 0)

	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persistStage)
	if !tail.Sealed() {
		t.Fatal("translated source seal did not seal tail")
	}
	stageCursor, _ = stage.Cursor()
	observed.Stages[1] = &stageCursor
	assertOpenAndReconcile(observed, ActionCertifyCutover, 0)

	var cutoverWorkspace rangesplit.CutoverWorkspace
	certificate, err := plan.partitioner.CertifyCutover(
		capture, tail, []rangesplit.ChildStageCursor{stageCursor}, &cutoverWorkspace,
	)
	if err != nil {
		t.Fatalf("CertifyCutover: %v", err)
	}
	observed.Certificate = &certificate
	assertOpenAndReconcile(observed, ActionActivateChild, 0)

	child := &ChildObservation{
		Child: 1, Phase: ChildPhaseRuntimeAdopted,
		ApplyIdentity: sqldriver.ReplicatedApplyIdentity{
			Storage: "apply", ValidationDigest: sha256.Sum256([]byte("rebase-apply")),
			MaxSessions: 8, RetryWindow: 8,
		},
		ApplyProfile: sqldriver.ReplicatedApplyCapacityProfile{
			Binding: target.SQL.Binding, Initialized: true,
			RelationManifestDigest: target.RelationManifestDigest,
			Applied:                certificate.SourceCut().Applied,
			SessionEpochHighWater:  certificate.SourceCut().Applied,
			MaxSessions:            8, RetryWindow: 8,
		},
		WALBinding:      target.SQL.Binding,
		RuntimeIdentity: testRuntimeIdentity(target),
	}
	child.ReadyReplicas = testReadyServingStates(
		target, child.ApplyProfile, int(plan.leaderCounts[1]), certificate.SourceCut().Applied,
	)
	observed.Children[1] = child

	// Yet another unrelated DDL advances catalog (22 -> 23) right before
	// publication! Publish must target generation 24 and preserve all prior
	// unrelated distributions.
	catalog23 := snapshotWithUnrelatedTable(t, catalog22, "ddl_before_publish", "ddl_before_publish", 23)
	observed.Catalog = catalog23
	assertOpenAndReconcile(observed, ActionPublishCatalog, 24)

	catalogAuth := &memorySplitCatalogAuthority{current: catalog23}
	if err := ExecutePublishCatalog(t.Context(), plan, observed, catalogAuth); err != nil {
		t.Fatalf("ExecutePublishCatalog(rebased 23->24): %v", err)
	}
	published24 := catalogAuth.current
	if published24.Generation() != 24 {
		t.Fatalf("published generation = %d, want 24", published24.Generation())
	}
	for _, dist := range []distribution.DistributionName{"ddl_before_artifacts", "ddl_before_seal", "ddl_before_publish"} {
		if _, ok := published24.Manifest(dist); !ok {
			t.Fatalf("published snapshot dropped unrelated distribution %q", dist)
		}
	}

	// Post-publish drain at 24, then an unrelated DDL advances catalog 24 -> 26
	// before drain finishes! Split must keep draining at 26 instead of stalling.
	observed.Catalog = published24
	assertOpenAndReconcile(observed, ActionAwaitCatalogDrain, 24)

	catalog26 := snapshotWithUnrelatedTable(t, published24, "ddl_during_drain", "ddl_during_drain", 26)
	observed.Catalog = catalog26
	assertOpenAndReconcile(observed, ActionAwaitCatalogDrain, 26)

	// Verify CoherentPlanObserver collects the cluster catalog drain proof at
	// post-publish generation 26 (using immutable CurrentGeneration=19 and
	// NextGeneration=26) and derives a valid RetainedPruneCertificate.
	pruneCert26 := testRetainedPruneCertificateAt(t, plan, catalog26, certificate)
	postDrainAuth := &coherentDrainAuthority{
		proof: PlanCatalogDrainProof{Certificate: pruneCert26.CatalogDrain()},
	}
	postObsClient := &coherentObservationClient{
		state: SourcePlanObservation{
			State:       observed.SourceState,
			Status:      observed.SourceStatus,
			CaptureHead: capture.Head(),
			Artifacts:   observed.Artifacts,
			Tail:        observed.Tail,
			Certificate: observed.Certificate,
			Release:     SourceRelease{Observed: true, CaptureActive: true, PruneSession: true},
		},
	}
	postObsCatalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: new(memoryReplicatedOperationJournal),
		snapshots:                        []*gateway.Snapshot{catalog26},
	}
	postObserver, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: postObsCatalog, Observations: postObsClient, CatalogDrain: postDrainAuth,
		MaxConcurrent: 2, MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	postView, err := postObserver.ObservePlan(t.Context(), plan, SourceSelection{})
	if err != nil {
		t.Fatalf("CoherentPlanObserver.ObservePlan(post-publish 26): %v", err)
	}
	if postView.Observed.Catalog.Generation() != 26 || !postView.Observed.OlderCatalogDrained {
		t.Fatalf("postView gen=%d drained=%v, want 26 & true",
			postView.Observed.Catalog.Generation(), postView.Observed.OlderCatalogDrained)
	}
	if len(postDrainAuth.requests) != 1 ||
		postDrainAuth.requests[0].CurrentGeneration != 19 ||
		postDrainAuth.requests[0].NextGeneration != 26 {
		t.Fatalf("post-publish drain requests = %+v, want Current=19 Next=26", postDrainAuth.requests)
	}
	postView.Observed.SourceNode = rafttransport.NodeID{1}
	postView.Observed.Stages = observed.Stages
	postView.Observed.Children = observed.Children
	if postAction, postErr := Reconcile(plan, postView.Observed); postErr != nil || postAction.Kind != ActionPruneRetained {
		t.Fatalf("Reconcile(CoherentPlanObserver post-publish 26) = (%+v, %v), want ActionPruneRetained",
			postAction, postErr)
	}

	// Drain certified at 26 enables retained prune and remote witness validation.
	observed.OlderCatalogDrained = true
	observed.CatalogDrainCertificate = pruneCert26.CatalogDrain()
	observed.RetainedPruneCertificate = pruneCert26
	observed.Release = SourceRelease{Observed: true, CaptureActive: true, PruneSession: true}
	assertOpenAndReconcile(observed, ActionPruneRetained, 0)

	pruneReq, err := appendRemoteStepRequest(nil, plan, observed, Action{Kind: ActionPruneRetained})
	if err != nil {
		t.Fatalf("appendRemoteStepRequest(prune at 26): %v", err)
	}
	prunePayload, err := openRemoteStepPayload(pruneReq)
	if err != nil {
		t.Fatalf("openRemoteStepPayload(prune at 26): %v", err)
	}
	decodedCert, err := gateway.OpenRetainedPruneCertificate(prunePayload.RetainedPrune)
	if err != nil || !validRetainedPruneCertificate(plan, catalog26, certificate, decodedCert) ||
		!validSourceTopologyPruneCertificate(plan, prunePayload, observed, decodedCert) {
		t.Fatalf("post-publish rebased prune certificate rejected: err=%v", err)
	}

	// Run real RetainedPruner using planTargetRouteGeneration() (20) to
	// completion, retire capture, release sessions, and observe ActionComplete
	// even after another unrelated DDL (26 -> 27)!
	publishedManifest, _ := catalog26.Manifest(plan.source.Distribution)
	pruneAuth, err := rangesplit.NewRetainedPruneAuthorityProof(
		plan.partitioner, certificate, publishedManifest, plan.planTargetRouteGeneration(), [32]byte(plan.OperationID()),
	)
	if err != nil {
		t.Fatalf("NewRetainedPruneAuthorityProof: %v", err)
	}
	pruner, err := rangesplit.NewCertifiedRetainedPruner(plan.partitioner, certificate, pruneAuth, nil)
	if err != nil {
		t.Fatal(err)
	}
	var pruneRaw []byte
	var pruneWorkspace rangesplit.RetainedPruneWorkspace
	for steps := 0; pruner.Cursor().Phase() != rangesplit.RetainedPruneComplete; steps++ {
		if steps > 8 {
			t.Fatal("retained pruner did not complete")
		}
		pruneCut, snapErr := source.machine.Snapshot("docs")
		if snapErr != nil {
			t.Fatal(snapErr)
		}
		_, hasBatch, advErr := pruner.Advance(
			pruneCut, capture, rangesplit.RetainedPruneLimits{},
			func(raw []byte) error { pruneRaw = append(pruneRaw[:0], raw...); return nil },
			&pruneWorkspace,
		)
		closeErr = pruneCut.Close()
		if advErr != nil || closeErr != nil || hasBatch {
			t.Fatalf("pruner advance hasBatch=%v err=%v close=%v", hasBatch, advErr, closeErr)
		}
		pruner, err = rangesplit.NewCertifiedRetainedPruner(plan.partitioner, certificate, pruneAuth, pruneRaw)
		if err != nil {
			t.Fatal(err)
		}
	}
	completePrune := pruner.Cursor()
	observed.Prune = &completePrune
	assertOpenAndReconcile(observed, ActionPruneRetained, 0)

	// Simulate retirement entry advancing source past prune cut and releasing
	// capture & sessions, followed by another unrelated DDL (26 -> 27).
	if _, err := source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 4, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	observed.Release = SourceRelease{Observed: true, CaptureActive: false, PruneSession: false, CaptureSession: false}
	catalog27 := snapshotWithUnrelatedTable(t, catalog26, "ddl_at_complete", "ddl_at_complete", 27)
	observed.Catalog = catalog27
	observed.RetainedPruneCertificate = testRetainedPruneCertificateAt(t, plan, catalog27, certificate)
	observed.CatalogDrainCertificate = observed.RetainedPruneCertificate.CatalogDrain()
	assertOpenAndReconcile(observed, ActionComplete, 0)

	// Conflicting mutation to the split's OWN distribution after publish must
	// still fail closed with ErrTopologyConflict.
	mutatedOwn, err := distribution.NewManifest(plan.source.Distribution, plan.targetManifest.Version()+1, []distribution.Shard{{
		ID: plan.source.Shard, Range: plan.source.Range,
		AllocationGeneration: plan.source.AllocationGeneration + 9,
		Epoch:                plan.source.OwnershipEpoch + 9,
		Leaders:              []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	conflictingPost, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: plan.source.Distribution, Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{mutatedOwn},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, 28)
	if err != nil {
		t.Fatal(err)
	}
	badObserved := observed
	badObserved.Catalog = conflictingPost
	if _, err := Reconcile(plan, badObserved); !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("conflicting post-publish Reconcile err = %v, want ErrTopologyConflict", err)
	}
}

func TestControllerServiceAndWitnessedExecutionSurviveUnrelatedCatalogRebase(t *testing.T) {
	plan, catalog19, sourceDesc := testReplicatedProjectionPlan(t)
	state := testSourceState(plan)
	state.ReplicaSetVersion = sourceDesc.Command.ReplicaSetVersion
	serving := testSourceServingState(plan, state, 1, 1, state.LastTerm, raft.StateLeader)
	serving.Identity.StoreID = sourceDesc.Replicas[0].StoreID
	serving.Identity.NodeIncarnation = sourceDesc.Replicas[0].NodeIncarnation

	// 1. Simulate unrelated catalog advance (19 -> 22) happening between
	// catalog.Read and observer.ObservePlan inside ControllerService.
	catalog22 := snapshotWithUnrelatedTable(t, catalog19, "concurrent_ddl", "concurrent_ddl", 22)
	journal := &memoryReplicatedOperationJournal{}
	if _, err := AdmitReplicatedPlan(t.Context(), journal, catalog19, plan); err != nil {
		t.Fatalf("AdmitReplicatedPlan: %v", err)
	}
	// Mark preparation settled (State=Running) as prepareCommittedPlan does.
	journal.record.State = gateway.ReplicatedOperationRunning
	journal.record.Revision++
	journal.record.Cursor = preparationCursor(preparationSettled)
	journal.record.Proof = preparationProof(journal.record.ID, journal.record.IntentDigest, preparationSettled)

	obsAt22 := Observation{
		Catalog: catalog22, SourceState: state, SourceStatus: serving.Status,
		SourceServing: serving,
	}
	target, err := remoteActionTarget(plan, obsAt22, Action{Kind: ActionStartCapture})
	if err != nil {
		t.Fatal(err)
	}

	// Set up durable shard-side admission persistence + dynamic grants +
	// witnessed RemoteActionService.
	storeRoot := filepath.Join(t.TempDir(), "runtime")
	if err := os.Mkdir(storeRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	registry, err := OpenRuntimeStoreRegistry(storeRoot, [32]byte{9}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	lease, err := registry.Acquire(plan.OperationID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lease.Release() })

	executor := &witnessedActionExecutorStub{}
	grants, err := NewDynamicShardActionGrants(2)
	if err != nil {
		t.Fatal(err)
	}
	admission19, err := NewPlanAdmission(catalog19, plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := PersistPlanAdmission(lease, admission19); err != nil {
		t.Fatalf("PersistPlanAdmission(19): %v", err)
	}
	binder, err := NewBoundPlanAdmissionBinder(&planAdmissionGrantFactoryStub{
		grants: []ShardActionGrant{{
			Operation: plan.OperationID(), PlanDigest: admission19.PlanDigest,
			Target: target, Plan: plan, Executor: executor,
			Actions: actionBit(ActionStartCapture), Admission: admission19,
			Catalog: catalog19, Leases: []*RuntimeStoreLease{lease},
		}},
	}, grants)
	if err != nil {
		t.Fatal(err)
	}
	if err := binder.BindPlanAdmission(t.Context(), catalog19, plan, admission19, []*RuntimeStoreLease{lease}); err != nil {
		t.Fatalf("BindPlanAdmission(19): %v", err)
	}
	dispatcher, err := NewShardActionRuntimeDispatcher(grants)
	if err != nil {
		t.Fatal(err)
	}
	remoteService, err := NewRemoteActionService(dispatcher)
	if err != nil {
		t.Fatal(err)
	}

	// Admission coordinator passed to ControllerService persists and rebinds
	// the admission on the shard whenever catalog advances.
	var admittedGens []uint64
	admitter := testPlanAdmissionCoordinatorFunc(func(
		ctx context.Context, cat *gateway.Snapshot, p *Plan, adm PlanAdmission,
	) error {
		admittedGens = append(admittedGens, adm.CatalogGeneration)
		stepLease, acqErr := registry.Acquire(p.OperationID())
		if acqErr != nil {
			return acqErr
		}
		if err := PersistPlanAdmission(stepLease, adm); err != nil {
			_ = stepLease.Release()
			return err
		}
		return binder.BindPlanAdmission(ctx, cat, p, adm, []*RuntimeStoreLease{stepLease})
	})

	// Router dispatches directly to the witnessed RemoteActionService.
	router := &witnessedTestRouter{service: remoteService}
	// Catalog returns 19 on Read(), while CoherentPlanObserver observes 22!
	coherentCatalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: journal,
		snapshots:                        []*gateway.Snapshot{catalog22},
	}
	obsClient := &coherentObservationClient{
		state: SourcePlanObservation{
			State: state, Status: serving.Status, Serving: serving,
		},
	}
	observer, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: coherentCatalog, Observations: obsClient,
		CatalogDrain: new(coherentDrainAuthority), MaxConcurrent: 2, MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrlCatalog := &testControllerCatalog{memoryReplicatedOperationJournal: journal, catalog: catalog19}
	controller := &ControllerService{
		catalog: ctrlCatalog, observer: observer, router: router, admission: admitter,
	}

	decision, err := controller.ExecuteReplicatedOperation(t.Context(), journal.record.ID)
	if err != nil {
		t.Fatalf("ExecuteReplicatedOperation(raced +3 DDL): %v", err)
	}
	if decision.Action.Kind != ActionStartCapture || executor.calls != 1 {
		t.Fatalf("decision=%+v executor.calls=%d, want ActionStartCapture & 1 call", decision, executor.calls)
	}
	if len(admittedGens) != 2 || admittedGens[0] != 19 || admittedGens[1] != 22 {
		t.Fatalf("admitted generations = %v, want [19 22]", admittedGens)
	}

	// 2. Verify replay of an unsettled pre-rebase wave (created at gen 22,
	// before an unrelated DDL advanced shard admission to gen 25) succeeds
	// cleanly, while a regressed wave below the settled witness (gen 19 < 22)
	// is still rejected.
	catalog25 := snapshotWithUnrelatedTable(t, catalog22, "ddl_during_wave", "ddl_during_wave", 25)
	rebased25, changed, err := plan.RebaseUnrelatedCatalog(catalog25)
	if err != nil || !changed {
		t.Fatalf("RebaseUnrelatedCatalog(25): %v", err)
	}
	admission25, err := NewPlanAdmission(catalog25, rebased25)
	if err != nil {
		t.Fatal(err)
	}
	lease25, err := registry.Acquire(plan.OperationID())
	if err != nil {
		t.Fatal(err)
	}
	if err := PersistPlanAdmission(lease25, admission25); err != nil {
		t.Fatalf("PersistPlanAdmission(25): %v", err)
	}
	if err := binder.BindPlanAdmission(t.Context(), catalog25, rebased25, admission25, []*RuntimeStoreLease{lease25}); err != nil {
		t.Fatalf("BindPlanAdmission(25): %v", err)
	}
	wave22Req, err := appendRemoteStepRequest(nil, plan, obsAt22, Action{Kind: ActionStartCapture})
	if err != nil {
		t.Fatal(err)
	}
	wave22Req, err = bindRemoteExecutionRevision(wave22Req, Action{Kind: ActionStartCapture}, 9)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := remoteService.ExecuteAction(t.Context(), rafttransport.PeerIdentity{}, wave22Req)
	if err != nil || resp.Code != shardcontrol.ResultAccepted || executor.calls != 2 {
		t.Fatalf("unsettled pre-rebase wave replay resp=%+v calls=%d err=%v", resp, executor.calls, err)
	}
	obsAt19 := obsAt22
	obsAt19.Catalog = catalog19
	regressedReq, err := appendRemoteStepRequest(nil, plan, obsAt19, Action{Kind: ActionStartCapture})
	if err != nil {
		t.Fatal(err)
	}
	regressedReq, err = bindRemoteExecutionRevision(regressedReq, Action{Kind: ActionStartCapture}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remoteService.ExecuteAction(t.Context(), rafttransport.PeerIdentity{}, regressedReq); err == nil {
		t.Fatal("regressed catalog generation wave below settled witness was accepted")
	}

	// 3. Verify CoherentPlanObserver observes a post-publish replicated
	// snapshot at gen 26 (after unrelated DDL bumped past published gen 20),
	// requests catalog drain for gen 26 with immutable CurrentGeneration=19,
	// and supports post-publish PlanAdmission rebinding across +6 generations.
	descriptors, err := plan.projectReplicatedSplitDescriptors(catalog19, [32]byte{9})
	if err != nil {
		t.Fatal(err)
	}
	published20, err := gateway.BuildManifestTransitionsWithReplicatedMetadata(
		catalog19, []*distribution.Manifest{plan.targetManifest}, plan.next, descriptors,
	)
	if err != nil {
		t.Fatal(err)
	}
	postPublish26 := snapshotWithUnrelatedTable(t, published20, "ddl_post_publish", "ddl_post_publish", 26)
	postDigest26, err := gateway.CatalogSnapshotDigest(postPublish26)
	if err != nil {
		t.Fatal(err)
	}
	drainAuthority := &coherentDrainAuthority{}
	postCatalog := &coherentObserverCatalog{
		memoryReplicatedOperationJournal: new(memoryReplicatedOperationJournal),
		snapshots:                        []*gateway.Snapshot{postPublish26},
	}
	postObserver, err := NewCoherentPlanObserver(CoherentPlanObserverOptions{
		Catalog: postCatalog, Observations: obsClient, CatalogDrain: drainAuthority,
		MaxConcurrent: 2, MaxAttempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Drain authority returns empty certificate here (not yet drained); verify
	// observer accepted catalogTarget at gen 26 and requested drain at gen 26.
	_, _ = postObserver.ObservePlan(t.Context(), plan, SourceSelection{})
	if len(drainAuthority.requests) != 1 ||
		drainAuthority.requests[0].CurrentGeneration != 19 ||
		drainAuthority.requests[0].NextGeneration != 26 ||
		drainAuthority.requests[0].CatalogDigest != postDigest26 {
		t.Fatalf("drain requests = %+v, want Current=19 Next=26 Digest=%x", drainAuthority.requests, postDigest26)
	}
	admission26, err := NewPlanAdmission(postPublish26, plan)
	if err != nil {
		t.Fatalf("NewPlanAdmission(post-publish 26): %v", err)
	}
	lease26, err := registry.Acquire(plan.OperationID())
	if err != nil {
		t.Fatal(err)
	}
	if err := PersistPlanAdmission(lease26, admission26); err != nil {
		t.Fatalf("PersistPlanAdmission(post-publish 26): %v", err)
	}
	if err := binder.BindPlanAdmission(t.Context(), postPublish26, plan, admission26, []*RuntimeStoreLease{lease26}); err != nil {
		t.Fatalf("BindPlanAdmission(post-publish 26): %v", err)
	}
}

type memorySplitCatalogAuthority struct {
	current *gateway.Snapshot
}

func (a *memorySplitCatalogAuthority) Read(context.Context) (*gateway.Snapshot, error) {
	return a.current, nil
}

func (a *memorySplitCatalogAuthority) Publish(_ context.Context, expected uint64, next *gateway.Snapshot) error {
	if a.current == nil || a.current.Generation() != expected {
		return gateway.ErrReplicatedCatalogConflict
	}
	a.current = next
	return nil
}

func (a *memorySplitCatalogAuthority) RetryPending(context.Context) error { return nil }

type testPlanAdmissionCoordinatorFunc func(context.Context, *gateway.Snapshot, *Plan, PlanAdmission) error

func (fn testPlanAdmissionCoordinatorFunc) AdmitPlan(
	ctx context.Context, catalog *gateway.Snapshot, plan *Plan, admission PlanAdmission,
) error {
	return fn(ctx, catalog, plan, admission)
}

type witnessedTestRouter struct {
	service *RemoteActionService
}

func (r *witnessedTestRouter) RouteShardControl(context.Context, Action, shardcontrol.Request) error {
	return nil
}

func (r *witnessedTestRouter) ExecuteShardControl(
	ctx context.Context, _ Action, request shardcontrol.Request,
) (shardcontrol.Response, error) {
	return r.service.ExecuteAction(ctx, rafttransport.PeerIdentity{}, request)
}
