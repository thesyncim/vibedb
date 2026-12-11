package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/shardcontrol"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestPlanRebaseUnrelatedCatalogPublication(t *testing.T) {
	plan, catalog, _, _ := testPlan(t)
	origCurrent, origNext := plan.CatalogGeneration()

	// Unrelated +1 catalog advance (gen == origNext while split is NOT yet
	// published) must rebase instead of treating the snapshot as published or
	// failing closed.
	plusOne := snapshotWithUnrelatedTable(t, catalog, "unrelated_one", "unrelated_one", origCurrent+1)
	rebasedOne, changed, err := plan.RebaseUnrelatedCatalog(plusOne)
	if err != nil {
		t.Fatalf("RebaseUnrelatedCatalog(+1): %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true for +1 unrelated catalog advance")
	}
	if cur, next := rebasedOne.CatalogGeneration(); cur != origCurrent+1 || next != origCurrent+2 {
		t.Fatalf("rebased(+1) generations = %d/%d, want %d/%d", cur, next, origCurrent+1, origCurrent+2)
	}
	if rebasedOne.planSourceGeneration() != origCurrent || rebasedOne.planTargetRouteGeneration() != origNext {
		t.Fatalf("origin generations mutated on +1 rebase: %d/%d, want %d/%d",
			rebasedOne.planSourceGeneration(), rebasedOne.planTargetRouteGeneration(), origCurrent, origNext)
	}

	// Advance catalog by +3 via an unrelated distribution/table addition while
	// keeping the split's own distribution manifest byte-identical.
	advanced := snapshotWithUnrelatedTable(t, plusOne, "unrelated", "unrelated", origCurrent+3)
	rebased, changed, err := plan.RebaseUnrelatedCatalog(advanced)
	if err != nil {
		t.Fatalf("RebaseUnrelatedCatalog: %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true for unrelated catalog advance")
	}
	gotCurrent, gotNext := rebased.CatalogGeneration()
	if gotCurrent != origCurrent+3 || gotNext != origCurrent+4 || origNext != origCurrent+1 {
		t.Fatalf("rebased generations = %d/%d, want %d/%d", gotCurrent, gotNext, origCurrent+3, origCurrent+4)
	}
	if rebased.OperationID() != plan.OperationID() {
		t.Fatal("rebase changed operation identity")
	}

	// No-op when already at current generation.
	same, changed, err := rebased.RebaseUnrelatedCatalog(advanced)
	if err != nil || changed || same != rebased {
		t.Fatalf("idempotent rebase = (%v, %v, %v)", same, changed, err)
	}

	// Must fail closed if the split's own distribution manifest actually changed.
	mutatedManifest, err := distribution.NewManifest(plan.source.Distribution, plan.sourceManifest.Version()+1, []distribution.Shard{{
		ID: plan.source.Shard, Range: plan.source.Range,
		AllocationGeneration: plan.source.AllocationGeneration + 1,
		Epoch:                plan.source.OwnershipEpoch + 1,
		Leaders:              []distribution.EndpointID{"node-b"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	conflicting, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: plan.source.Distribution, Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{mutatedManifest},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, origCurrent+4)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := plan.RebaseUnrelatedCatalog(conflicting); !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("conflicting rebase err = %v, want ErrTopologyConflict", err)
	}

	// Must fail closed if the split table's placement is moved or dropped.
	otherManifest, err := distribution.NewManifest("other_dist", 1, []distribution.Shard{{
		ID: "o-0", Range: plan.source.Range, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	reassigned, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "other_dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: "other_dist", Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{plan.sourceManifest, otherManifest},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, origCurrent+5)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := plan.RebaseUnrelatedCatalog(reassigned); !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("reassigned table placement err = %v, want ErrTopologyConflict", err)
	}
}

func TestReplicatedPlanRebasePreservesAppliedSourceFenceAndRejectsSourceMutation(t *testing.T) {
	plan, catalog, _ := testReplicatedProjectionPlan(t)
	origCurrent, origNext := plan.CatalogGeneration()
	origIntent, err := AppendPlanIntent(nil, catalog, plan)
	if err != nil {
		t.Fatal(err)
	}
	origDigest := sha256.Sum256(origIntent)

	// Unrelated +1 and +3 table publications on a replicated catalog snapshot.
	cat20 := snapshotWithUnrelatedTable(t, catalog, "unrelated_a", "unrelated_a", origCurrent+1)
	cat22 := snapshotWithUnrelatedTable(t, cat20, "unrelated_b", "unrelated_b", origCurrent+3)

	rebased, changed, err := plan.RebaseUnrelatedCatalog(cat22)
	if err != nil || !changed {
		t.Fatalf("replicated RebaseUnrelatedCatalog = (%v, %v, %v)", rebased, changed, err)
	}
	if cur, next := rebased.CatalogGeneration(); cur != 22 || next != 23 {
		t.Fatalf("rebased generations = %d/%d, want 22/23", cur, next)
	}
	if rebased.planSourceGeneration() != origCurrent || rebased.planTargetRouteGeneration() != origNext {
		t.Fatalf("rebased origin generations = %d/%d, want %d/%d",
			rebased.planSourceGeneration(), rebased.planTargetRouteGeneration(), origCurrent, origNext)
	}

	// Canonical intent bytes and PlanDigest remain identical across rebases.
	rebasedIntent, err := AppendPlanIntent(nil, cat22, rebased)
	if err != nil || !bytes.Equal(rebasedIntent, origIntent) || sha256.Sum256(rebasedIntent) != origDigest {
		t.Fatalf("rebased intent diverged: err=%v equal=%v", err, bytes.Equal(rebasedIntent, origIntent))
	}
	openedPre, err := OpenPlanIntent(origIntent, cat22)
	if err != nil {
		t.Fatalf("OpenPlanIntent(rebased pre-publish): %v", err)
	}
	if cur, next := openedPre.CatalogGeneration(); cur != 22 || next != 23 || openedPre.OperationID() != plan.OperationID() {
		t.Fatalf("openedPre generations=%d/%d opMatch=%v", cur, next, openedPre.OperationID() == plan.OperationID())
	}

	// Projecting replicated split descriptors at rebased generation 23 keeps
	// the retained shard's applied RouteGeneration pinned to origNext (20) so
	// it matches the sealed Raft binding.
	descriptors, err := rebased.projectReplicatedSplitDescriptors(cat22, [32]byte{9})
	if err != nil {
		t.Fatalf("projectReplicatedSplitDescriptors(rebased): %v", err)
	}
	published23, err := gateway.BuildManifestTransitionsWithReplicatedMetadata(
		cat22, []*distribution.Manifest{rebased.targetManifest}, rebased.next, descriptors,
	)
	if err != nil {
		t.Fatalf("BuildManifestTransitionsWithReplicatedMetadata(23): %v", err)
	}
	if stage, err := plan.catalogStage(published23); err != nil || stage != catalogTarget {
		t.Fatalf("catalogStage(published23) = (%d, %v), want catalogTarget", stage, err)
	}

	// Another unrelated DDL after publication (23 -> 25) still resolves cleanly
	// as catalogTarget and survives OpenPlanIntent restart recovery.
	postDDL25 := snapshotWithUnrelatedTable(t, published23, "unrelated_c", "unrelated_c", 25)
	if stage, err := plan.catalogStage(postDDL25); err != nil || stage != catalogTarget {
		t.Fatalf("catalogStage(postDDL25) = (%d, %v), want catalogTarget", stage, err)
	}
	if unchanged, changed, err := plan.RebaseUnrelatedCatalog(postDDL25); err != nil || changed || unchanged != plan {
		t.Fatalf("post-publish RebaseUnrelatedCatalog = (%v, %v, %v), want (plan, false, nil)", unchanged, changed, err)
	}
	openedPost, err := OpenPlanIntent(origIntent, postDDL25)
	if err != nil || openedPost.OperationID() != plan.OperationID() {
		t.Fatalf("OpenPlanIntent(post-publish +2): err=%v", err)
	}
	if again, err := AppendPlanIntent(nil, postDDL25, openedPost); err != nil || !bytes.Equal(again, origIntent) {
		t.Fatalf("AppendPlanIntent(post-publish +2) diverged: err=%v", err)
	}

	// Mutating the split's own replicated source authority (e.g. SchemaGeneration
	// or ReplicaSetVersion) at a newer catalog generation must fail closed.
	for name, mutate := range map[string]func(*gateway.ReplicatedShardDescriptor){
		"schema generation":   func(d *gateway.ReplicatedShardDescriptor) { d.Command.SchemaGeneration++ },
		"replica set version": func(d *gateway.ReplicatedShardDescriptor) { d.Command.ReplicaSetVersion++ },
		"protection epoch":    func(d *gateway.ReplicatedShardDescriptor) { d.Command.ProtectionEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			mutated := snapshotWithMutatedReplicatedSource(t, cat22, plan.source.Distribution, plan.source.Shard, 24, mutate)
			if _, _, err := plan.RebaseUnrelatedCatalog(mutated); !errors.Is(err, ErrTopologyConflict) {
				t.Fatalf("mutated %s rebase err = %v, want ErrTopologyConflict", name, err)
			}
			if _, err := OpenPlanIntent(origIntent, mutated); !errors.Is(err, ErrPlanIntent) {
				t.Fatalf("mutated %s OpenPlanIntent err = %v, want ErrPlanIntent", name, err)
			}
		})
	}
}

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
	childCollection, err := childDatabase.CreateCollection(
		"child", durable.Options{MaxBatchDocuments: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := rangesplit.NewChildStage(
		plan.partitioner, artifacts.Children[1], childCollection, nil,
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
	pruner, err := rangesplit.NewRetainedPruner(plan.partitioner, certificate, pruneAuth, nil)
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
		pruner, err = rangesplit.NewRetainedPruner(plan.partitioner, certificate, pruneAuth, pruneRaw)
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
	childCol, err := childDB.CreateCollection("child", durable.Options{MaxBatchDocuments: 4})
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

func snapshotWithUnrelatedTable(
	t testing.TB,
	base *gateway.Snapshot,
	table string,
	dist distribution.DistributionName,
	nextGen uint64,
) *gateway.Snapshot {
	t.Helper()
	var (
		specs      []distribution.DistributionSpec
		placements []distribution.TablePlacement
		manifests  []*distribution.Manifest
		endpoints  = make(map[distribution.EndpointID]string)
	)
	for i := 0; i < base.DistributionCount(); i++ {
		spec, _ := base.DistributionAt(i)
		specs = append(specs, spec)
	}
	for i := 0; i < base.PlacementCount(); i++ {
		placement, _ := base.PlacementAt(i)
		placements = append(placements, placement)
	}
	var leaderEndpoint distribution.EndpointID
	for i := 0; i < base.ManifestCount(); i++ {
		manifest, _ := base.ManifestAt(i)
		manifests = append(manifests, manifest)
		for s := 0; s < manifest.ShardCount(); s++ {
			info, _ := manifest.ShardInfo(s)
			for _, leader := range info.Leaders {
				if leaderEndpoint == "" {
					leaderEndpoint = leader
				}
				if addr, err := base.Address(leader); err == nil {
					endpoints[leader] = addr
				}
			}
		}
	}
	descriptors := base.ReplicatedShardDescriptors()
	for _, d := range descriptors {
		for _, r := range d.Replicas {
			for _, ep := range []distribution.EndpointID{r.Endpoint, r.NativeEndpoint, r.ControlEndpoint} {
				if addr, err := base.Address(ep); err == nil {
					endpoints[ep] = addr
				}
			}
		}
	}
	// Preserve any child target endpoints referenced in base's endpoint table
	// (e.g. node-b..node-d from testPlan / testReplicatedProjectionPlan).
	for _, ep := range []distribution.EndpointID{
		"node-a", "node-b", "node-c", "node-d",
		"node-b-peer", "node-c-peer", "node-d-peer",
		"node-b-native", "node-c-native", "node-d-native",
		"node-b-control", "node-c-control", "node-d-control",
		"source-a", "source-b", "source-c",
		"source-a-native", "source-b-native", "source-c-native",
		"source-a-control", "source-b-control", "source-c-control",
	} {
		if addr, err := base.Address(ep); err == nil {
			endpoints[ep] = addr
		}
	}
	unrelatedManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID:                   distribution.ShardID("u-" + strconv.FormatUint(nextGen, 10)),
		Range:                distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		AllocationGeneration: 1,
		Epoch:                1,
		Leaders:              []distribution.EndpointID{leaderEndpoint},
	}})
	if err != nil {
		t.Fatal(err)
	}
	specs = append(specs, distribution.DistributionSpec{
		Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
	})
	placements = append(placements, distribution.TablePlacement{
		Table: table, Distribution: dist, Columns: []string{"/id"},
	})
	manifests = append(manifests, unrelatedManifest)
	cfg := distribution.ClusterConfig{
		Distributions: specs,
		Placements:    placements,
		Manifests:     manifests,
	}
	if len(descriptors) > 0 {
		snap, err := gateway.NewSnapshotWithReplicatedTableMetadata(
			cfg, endpoints, nextGen, nil, nil, descriptors, base.ReplicatedTableProfiles(),
		)
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}
	snap, err := gateway.NewSnapshot(cfg, endpoints, nextGen)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func snapshotWithMutatedReplicatedSource(
	t testing.TB,
	base *gateway.Snapshot,
	dist distribution.DistributionName,
	shard distribution.ShardID,
	nextGen uint64,
	mutate func(*gateway.ReplicatedShardDescriptor),
) *gateway.Snapshot {
	t.Helper()
	var (
		specs      []distribution.DistributionSpec
		placements []distribution.TablePlacement
		manifests  []*distribution.Manifest
		endpoints  = make(map[distribution.EndpointID]string)
	)
	for i := 0; i < base.DistributionCount(); i++ {
		spec, _ := base.DistributionAt(i)
		specs = append(specs, spec)
	}
	for i := 0; i < base.PlacementCount(); i++ {
		placement, _ := base.PlacementAt(i)
		placements = append(placements, placement)
	}
	for i := 0; i < base.ManifestCount(); i++ {
		manifest, _ := base.ManifestAt(i)
		manifests = append(manifests, manifest)
		for s := 0; s < manifest.ShardCount(); s++ {
			info, _ := manifest.ShardInfo(s)
			for _, leader := range info.Leaders {
				if addr, err := base.Address(leader); err == nil {
					endpoints[leader] = addr
				}
			}
		}
	}
	descriptors := base.ReplicatedShardDescriptors()
	profiles := base.ReplicatedTableProfiles()
	mutated := false
	for i := range descriptors {
		for _, r := range descriptors[i].Replicas {
			for _, ep := range []distribution.EndpointID{r.Endpoint, r.NativeEndpoint, r.ControlEndpoint} {
				if addr, err := base.Address(ep); err == nil {
					endpoints[ep] = addr
				}
			}
		}
		if descriptors[i].Distribution == dist && descriptors[i].Shard == shard {
			mutate(&descriptors[i])
			mutated = true
			for p := range profiles {
				if pl, ok := base.Placement(profiles[p].Table); ok && pl.Distribution == dist {
					profiles[p].SchemaGeneration = descriptors[i].Command.SchemaGeneration
				}
			}
		}
	}
	if !mutated {
		t.Fatalf("source descriptor %s/%s not found", dist, shard)
	}
	for _, ep := range []distribution.EndpointID{
		"node-a", "node-b", "node-c", "node-d",
		"node-b-peer", "node-c-peer", "node-d-peer",
		"node-b-control", "node-c-control", "node-d-control",
	} {
		if addr, err := base.Address(ep); err == nil {
			endpoints[ep] = addr
		}
	}
	snap, err := gateway.NewSnapshotWithReplicatedTableMetadata(
		distribution.ClusterConfig{
			Distributions: specs, Placements: placements, Manifests: manifests,
		},
		endpoints, nextGen, nil, nil, descriptors, profiles,
	)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func testRetainedPruneCertificateAt(
	t testing.TB, plan *Plan, published *gateway.Snapshot, cutover rangesplit.CutoverCertificate,
) gateway.RetainedPruneCertificate {
	t.Helper()
	member := gateway.ClusterCatalogDrainMember{Node: rafttransport.NodeID{3}, Incarnation: 4}
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	coordinator, err := gateway.NewClusterCatalogDrainCoordinator(
		trust, []gateway.ClusterCatalogDrainMember{member},
		localCatalogDrainCollector{holder: gateway.NewCatalogHolder(published), member: member},
	)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := gateway.CatalogSnapshotDigest(published)
	if err != nil {
		t.Fatal(err)
	}
	drain, err := coordinator.CertifyClusterCatalogDrain(
		context.Background(),
		clusterPlanCatalogDrainRequest(planCatalogDrainRequestAt(plan, published.Generation(), digest)),
	)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := deriveRetainedPruneCertificate(plan, published, cutover, drain)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func testSourceServingState(
	plan *Plan,
	state replicatedstate.State,
	member, leader, term uint64,
	raftState raft.StateType,
) raftservice.ServingState {
	binding := state.Binding
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: raftmember.GroupKey{
				ClusterID: [16]byte(binding.ClusterID), ClusterIncarnation: [16]byte(binding.ClusterIncarnation),
				TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
				ShardIncarnation:      [16]byte(binding.ShardIncarnation), GroupID: [16]byte(binding.GroupID),
			},
			Distribution: binding.Distribution, Shard: binding.Shard,
			AllocationGeneration: binding.AllocationGeneration,
			MemberID:             member, StoreID: [16]byte{byte(member + 7)}, NodeIncarnation: 1,
		},
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      state.ReplicaSetVersion,
			ActivePolicyGeneration: binding.ActivePolicyGeneration, ProtectionEpoch: binding.ProtectionEpoch,
			OwnershipEpoch: binding.OwnershipEpoch, SchemaGeneration: binding.SchemaGeneration,
			RelationManifestDigest: planRelationManifestDigest(plan), RoutingVersion: binding.RoutingVersion,
			RouteGeneration: binding.RouteGeneration,
		},
		Status: raftmember.RuntimeStatus{
			MemberID: member, LeaderID: leader, Term: term,
			Commit: state.Applied, Applied: state.Applied, RaftState: raftState,
		},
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
