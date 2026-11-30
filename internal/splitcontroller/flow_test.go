package splitcontroller

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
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

func TestReconcileRealProofFlowRecoversAtEveryPublishBeforePrunePhase(t *testing.T) {
	runRealProofFlow(t, nil)
}

// flowBoundary is one step boundary of the real proof flow: the observation
// a controller reads there and the action it must derive.
type flowBoundary struct {
	observed Observation
	action   Action
}

// runRealProofFlow drives one split from capture to its retained prune
// through real source, artifact, tail, stage, certificate and prune
// authorities, asserting the derived action at every step boundary. record,
// when set, receives a detached copy of each boundary.
func runRealProofFlow(t *testing.T, record func(*Plan, flowBoundary)) {
	plan, catalog, target, split := testPlan(t)
	assertCrashRecovery := func(observed Observation, want ActionKind) Action {
		t.Helper()
		recovered, recoverErr := RecoverPlan(
			observed.Catalog, 19, split, plan.partitioner, []ChildTarget{target},
		)
		if recoverErr != nil {
			t.Fatalf("recover before %v: %v", want, recoverErr)
		}
		if recovered.OperationID() != plan.OperationID() {
			t.Fatalf("operation identity changed before %v", want)
		}
		action := assertFlowAction(t, recovered, observed, want)
		if record != nil {
			record(plan, flowBoundary{observed: detachFlowObservation(observed), action: action})
		}
		return action
	}
	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	state := flowSourceState(t, source.machine)
	observed := Observation{
		Catalog: catalog, SourceState: state, SourceStatus: testLeaderStatus(state),
		SourceNode: rafttransport.NodeID{1},
	}
	assertCrashRecovery(observed, ActionStartCapture)

	capture, err := rangesplit.NewSourceCapture(
		plan.partitioner, "controller-flow-capture", source.capture,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.machine.BeginTransitionCapture(capture); err != nil {
		t.Fatal(err)
	}
	observed.Capture = capture
	assertCrashRecovery(observed, ActionBuildArtifacts)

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
	action := assertCrashRecovery(observed, ActionStageChild)
	if action.Child != 1 {
		t.Fatalf("stage child = %d, want 1", action.Child)
	}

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
	assertCrashRecovery(observed, ActionCatchUpTail)

	tail, err := plan.partitioner.InitialTailCursor(artifacts)
	if err != nil {
		t.Fatal(err)
	}
	observed.Tail = &tail
	if _, err := source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	assertCrashRecovery(observed, ActionCatchUpTail)

	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persistStage)
	stageCursor, _ = stage.Cursor()
	observed.Stages[1] = &stageCursor
	sessionState := observed.SourceState
	sessionState.SessionCount = 1
	sessionState.SessionSlotCount = 1
	observed.SourceState = sessionState
	if action, reconcileErr := Reconcile(plan, observed); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrSessionTransferRequired) {
		t.Fatalf("seal with retained session action=%+v err=%v", action, reconcileErr)
	}
	observed.SourceState = state
	assertCrashRecovery(observed, ActionSealSource)

	seal, err := plan.AppendSourceSeal(
		make([]byte, 0, replicatedstate.MaxOwnershipTransitionBytes), state, tail, 1, 2,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryNormal,
	}, seal); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	assertCrashRecovery(observed, ActionCatchUpTail)

	flowTranslateNext(t, plan.partitioner, capture, &tail, stage, persistStage)
	if !tail.Sealed() {
		t.Fatal("translated source seal did not seal tail")
	}
	stageCursor, _ = stage.Cursor()
	observed.Stages[1] = &stageCursor
	assertCrashRecovery(observed, ActionCertifyCutover)

	var cutoverWorkspace rangesplit.CutoverWorkspace
	certificate, err := plan.partitioner.CertifyCutover(
		capture, tail, []rangesplit.ChildStageCursor{stageCursor}, &cutoverWorkspace,
	)
	if err != nil {
		t.Fatal(err)
	}
	observed.Certificate = &certificate
	action = assertCrashRecovery(observed, ActionActivateChild)
	if action.Child != 1 {
		t.Fatalf("activation child = %d, want 1", action.Child)
	}
	if err := stage.CheckActivationCoordinates(
		certificate, flowTargetBinding(target.SQL.Binding, plan.children[action.Child].Range),
	); err != nil {
		t.Fatal(err)
	}

	child := &ChildObservation{
		Child: 1, Phase: ChildPhaseActivated,
		ApplyIdentity: sqldriver.ReplicatedApplyIdentity{
			Storage: "apply", ValidationDigest: sha256.Sum256([]byte("flow-apply")),
			MaxSessions: 8, RetryWindow: 8,
		},
		ApplyProfile: sqldriver.ReplicatedApplyCapacityProfile{
			Binding: target.SQL.Binding, Initialized: true,
			RelationManifestDigest: target.RelationManifestDigest,
			Applied:                certificate.SourceCut().Applied,
			SessionEpochHighWater:  certificate.SourceCut().Applied,
			MaxSessions:            8, RetryWindow: 8,
		},
	}
	observed.Children[1] = child
	for _, sessionFence := range []uint64{0, certificate.SourceCut().Applied - 1} {
		child.ApplyProfile.SessionEpochHighWater = sessionFence
		if action, reconcileErr := Reconcile(plan, observed); action != (Action{}) ||
			!errors.Is(reconcileErr, ErrTopologyConflict) {
			t.Fatalf(
				"activation with session fence %d action=%+v err=%v",
				sessionFence, action, reconcileErr,
			)
		}
	}
	child.ApplyProfile.SessionEpochHighWater = certificate.SourceCut().Applied
	assertCrashRecovery(observed, ActionCreateChildWAL)
	child.Phase = ChildPhaseWALCreated
	child.WALBinding = target.SQL.Binding
	assertCrashRecovery(observed, ActionAdoptChildRuntime)
	child.Phase = ChildPhaseRuntimeAdopted
	child.RuntimeIdentity = testRuntimeIdentity(target)
	child.ReadyReplicas = testReadyServingStates(
		target, child.ApplyProfile, int(plan.leaderCounts[1]), certificate.SourceCut().Applied,
	)
	sessionState = observed.SourceState
	sessionState.SessionCount = 1
	sessionState.SessionSlotCount = 1
	observed.SourceState = sessionState
	if action, reconcileErr := Reconcile(plan, observed); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrSessionTransferRequired) {
		t.Fatalf("publication with retained session action=%+v err=%v", action, reconcileErr)
	}
	observed.SourceState = state
	prematurePrune := observed
	prematurePrune.Prune = &rangesplit.RetainedPruneCursor{}
	if action, reconcileErr := Reconcile(plan, prematurePrune); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrTopologyConflict) {
		t.Fatalf("pre-publication prune action=%+v err=%v", action, reconcileErr)
	}
	assertCrashRecovery(observed, ActionPublishCatalog)

	next, err := plan.BuildCatalogTransition(catalog, state, certificate)
	if err != nil {
		t.Fatal(err)
	}
	batched, err := BuildCertifiedRangeSplitBatch(
		catalog, 20, []CertifiedRangeSplit{{
			Target: split.Manifest(), Partitioner: plan.partitioner,
			Certificate: certificate,
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	batchedManifest, ok := batched.Manifest(split.Source.Distribution)
	if !ok || !batchedManifest.Equal(split.Manifest()) {
		t.Fatal("certified batch did not publish the exact split manifest")
	}
	observed.Catalog = next
	assertCrashRecovery(observed, ActionAwaitCatalogDrain)
	observed.OlderCatalogDrained = true
	observed.RetainedPruneCertificate = testRetainedPruneCertificate(t, plan, next, certificate)
	unobserved := observed
	if action, reconcileErr := Reconcile(plan, unobserved); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrTopologyConflict) {
		t.Fatalf("post-publication step without source release rows action=%+v err=%v", action, reconcileErr)
	}
	observed.Release = SourceRelease{Observed: true, CaptureActive: true, PruneSession: true}
	assertCrashRecovery(observed, ActionPruneRetained)
	pruneRequest, err := appendRemoteStepRequest(
		nil, plan, observed, Action{Kind: ActionPruneRetained},
	)
	if err != nil {
		t.Fatalf("certified remote prune request: %v", err)
	}
	prunePayload, err := openRemoteStepPayload(pruneRequest)
	if err != nil || len(prunePayload.RetainedPrune) != gateway.RetainedPruneCertificateBytes {
		t.Fatalf("remote prune certificate bytes=%d err=%v", len(prunePayload.RetainedPrune), err)
	}
	forgedPrune := append([]byte(nil), prunePayload.RetainedPrune...)
	forgedPrune[24] ^= 1
	if _, err = gateway.OpenRetainedPruneCertificate(forgedPrune); err == nil {
		t.Fatal("remote prune accepted forged operation certificate")
	}
	publishedManifest, ok := next.Manifest(split.Source.Distribution)
	if !ok {
		t.Fatal("published manifest absent")
	}
	authority, err := rangesplit.NewRetainedPruneAuthorityProof(
		plan.partitioner, certificate, publishedManifest, next.Generation(), [32]byte(plan.OperationID()),
	)
	if err != nil {
		t.Fatal(err)
	}
	wrongOperation := [32]byte(plan.OperationID())
	wrongOperation[0] ^= 0xff
	wrongAuthority, err := rangesplit.NewRetainedPruneAuthorityProof(
		plan.partitioner, certificate, publishedManifest, next.Generation(), wrongOperation,
	)
	if err != nil {
		t.Fatal(err)
	}
	wrongPruner, err := rangesplit.NewRetainedPruner(
		plan.partitioner, certificate, wrongAuthority, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	wrongCursor := wrongPruner.Cursor()
	wrongObserved := observed
	wrongObserved.Prune = &wrongCursor
	if action, reconcileErr := Reconcile(plan, wrongObserved); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrTopologyConflict) {
		t.Fatalf("cross-operation prune action=%+v err=%v", action, reconcileErr)
	}
	pruner, err := rangesplit.NewRetainedPruner(
		plan.partitioner, certificate, authority, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	var pruneRaw []byte
	var pruneWorkspace rangesplit.RetainedPruneWorkspace
	pruneCut, err := source.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	batch, hasBatch, advanceErr := pruner.Advance(
		pruneCut, capture, rangesplit.RetainedPruneLimits{},
		func(raw []byte) error {
			pruneRaw = append(pruneRaw[:0], raw...)
			return nil
		},
		&pruneWorkspace,
	)
	closeErr = pruneCut.Close()
	if advanceErr != nil || closeErr != nil || hasBatch || batch.Count != 0 || len(pruneRaw) == 0 {
		t.Fatalf(
			"empty retained prune = %+v, batch=%v, bytes=%d, err=%v, close=%v",
			pruner.Cursor(), hasBatch, len(pruneRaw), advanceErr, closeErr,
		)
	}
	verifying := pruner.Cursor()
	observed.Prune = &verifying
	assertCrashRecovery(observed, ActionPruneRetained)
	progressRequest, err := appendRemoteStepRequest(nil, plan, observed, Action{Kind: ActionPruneRetained})
	if err != nil {
		t.Fatal(err)
	}
	progressPayload, err := openRemoteStepPayload(progressRequest)
	if err != nil {
		t.Fatal(err)
	}
	progressObserved, err := openRemoteWitnessObservation(progressPayload)
	if err != nil || progressObserved.Prune == nil {
		t.Fatalf("remote prune lost its durable progress cursor: %v", err)
	}
	progressRaw, err := rangesplit.AppendRetainedPruneCursor(nil, progressObserved.Prune)
	if err != nil || !bytes.Equal(progressRaw, pruneRaw) {
		t.Fatalf("remote prune cursor differs from the observed durable cut: %v", err)
	}
	progressPayload.Prune = bytes.Clone(progressPayload.Prune)
	progressPayload.Prune[len(progressPayload.Prune)-1] ^= 1
	if remoteStepPredecessorDigest(progressPayload) == progressPayload.PredecessorDigest {
		t.Fatal("prune cursor was not bound to the exact action predecessor")
	}
	pruner, err = rangesplit.NewRetainedPruner(
		plan.partitioner, certificate, authority, pruneRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	for steps := 0; pruner.Cursor().Phase() != rangesplit.RetainedPruneComplete; steps++ {
		if steps > 8 {
			t.Fatal("bounded retained verification did not complete")
		}
		verifyCut, snapshotErr := source.machine.Snapshot("docs")
		if snapshotErr != nil {
			t.Fatal(snapshotErr)
		}
		_, has, verifyErr := pruner.Advance(
			verifyCut, capture, rangesplit.RetainedPruneLimits{},
			func(raw []byte) error { pruneRaw = append(pruneRaw[:0], raw...); return nil },
			&pruneWorkspace,
		)
		closeErr = verifyCut.Close()
		if verifyErr != nil || closeErr != nil || has {
			t.Fatalf("verify has=%v err=%v close=%v", has, verifyErr, closeErr)
		}
		pruner, err = rangesplit.NewRetainedPruner(
			plan.partitioner, certificate, authority, pruneRaw,
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	prune := pruner.Cursor()
	observed.Prune = &prune
	divergent := observed
	divergent.SourceState.LastEntryDigest[0] ^= 0xff
	if action, err := Reconcile(plan, divergent); action != (Action{}) ||
		!errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("divergent completion action=%+v err=%v", action, err)
	}
	// The prune is complete at the exact cut while the capture is still
	// active: the next step retires it, not completion.
	assertCrashRecovery(observed, ActionPruneRetained)
	if step, stepErr := plan.retainedSourceStep(observed); stepErr != nil || step != retainedStepRetire {
		t.Fatalf("complete prune step=%d err=%v", step, stepErr)
	}
	retiredAtCut := observed
	retiredAtCut.Release = SourceRelease{Observed: true}
	if action, reconcileErr := Reconcile(plan, retiredAtCut); action != (Action{}) ||
		!errors.Is(reconcileErr, ErrTopologyConflict) {
		t.Fatalf("capture retired without a retirement entry action=%+v err=%v", action, reconcileErr)
	}
	if _, err := source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 4, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	state = flowSourceState(t, source.machine)
	observed.SourceState = state
	observed.SourceStatus = testLeaderStatus(state)
	assertCrashRecovery(observed, ActionPruneRetained)
	lagging := observed
	lagging.Prune = &verifying
	assertCrashRecovery(lagging, ActionPruneRetained)
	lateCut, err := source.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	if _, has, advanceErr := pruner.Advance(
		lateCut, capture, rangesplit.RetainedPruneLimits{},
		func(raw []byte) error { pruneRaw = append(pruneRaw[:0], raw...); return nil },
		&pruneWorkspace,
	); advanceErr != nil || has {
		t.Fatalf("late complete suffix has=%v err=%v", has, advanceErr)
	}
	if err := lateCut.Close(); err != nil {
		t.Fatal(err)
	}
	pruner, err = rangesplit.NewRetainedPruner(
		plan.partitioner, certificate, authority, pruneRaw,
	)
	if err != nil {
		t.Fatal(err)
	}
	prune = pruner.Cursor()
	observed.Prune = &prune
	assertCrashRecovery(observed, ActionPruneRetained)
	if _, err := plan.BuildCatalogTransition(next, state, certificate); err == nil {
		t.Fatal("already-published catalog accepted as a new transition source")
	}
	if record != nil {
		return
	}
	t.Run("certified-source-action-after-session-open", func(t *testing.T) {
		root := t.TempDir()
		runtimeStore, err := OpenDurableRuntimeStore(root, plan.OperationID(), testManifestDigest("prune-local"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = runtimeStore.Close() }()
		if err = runtimeStore.PersistRetainedPrune(1, prune); err != nil {
			t.Fatal(err)
		}
		local, err := NewLocalSourceActions(runtimeStore, source.machine, source.capture)
		if err != nil {
			t.Fatal(err)
		}
		local.active = capture
		witness := observed
		witness.Capture, witness.CaptureHead = nil, observed.SourceState.Applied
		witness.Children = [autosplit.MaxSplitChildren]*ChildObservation{}
		witness.SourceServing = sourceServingState(t, source.machine, witness.SourceState)
		// Session admission occurs after the exact remote action was frozen.
		if _, err := source.machine.ApplyNormal(raftmodel.ApplyMeta{
			Index: state.Applied + 1, Term: state.LastTerm, Type: pb.EntryNormal,
		}, nil); err != nil {
			t.Fatal(err)
		}
		if !activeCaptureContainsObservation(capture, witness) {
			t.Fatal("exact predecessor was not proved from the capture")
		}
		forged := witness
		forged.SourceState.LastEntryDigest[0]++
		if activeCaptureContainsObservation(capture, forged) {
			t.Fatal("capture accepted a forged predecessor entry")
		}
		if err = local.ExecuteCertifiedPruneRetained(t.Context(), plan, witness, witness.SourceServing,
			testRetainedPruneProposer{}, rangesplit.RetainedPruneLimits{}); err != nil {
			t.Fatalf("certified local prune required remote readiness or a stale applied cut: %v", err)
		}
		advanced, revision, present, err := runtimeStore.LoadRetainedPrune(plan.partitioner, certificate)
		if err != nil || !present || advanced.SourceCut().Applied != state.Applied+1 {
			t.Fatalf("prune did not verify the intervening entry: present=%t err=%v", present, err)
		}
		// Lose the action reply after the cursor commit, then reopen. The
		// durable gateway replays its original witness, not the new cursor.
		if err = runtimeStore.Close(); err != nil {
			t.Fatal(err)
		}
		runtimeStore, err = OpenDurableRuntimeStore(root, plan.OperationID(), testManifestDigest("prune-local"))
		if err != nil {
			t.Fatal(err)
		}
		local, err = NewLocalSourceActions(runtimeStore, source.machine, source.capture)
		if err != nil {
			t.Fatal(err)
		}
		local.active = capture
		if err = local.ExecuteCertifiedPruneRetained(t.Context(), plan, witness, witness.SourceServing,
			testRetainedPruneProposer{}, rangesplit.RetainedPruneLimits{}); err != nil {
			t.Fatalf("lost prune reply stranded the exact durable action: %v", err)
		}
		_, replayRevision, _, err := runtimeStore.LoadRetainedPrune(plan.partitioner, certificate)
		if err != nil || replayRevision != revision {
			t.Fatalf("replayed prune performed another step: revision=%d want=%d err=%v", replayRevision, revision, err)
		}
	})
}

type flowSource struct {
	machine   *replicatedstate.Machine
	bootstrap *pb.Snapshot
	capture   *durable.Collection
}

type flowSourceValidator struct{}

func (flowSourceValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (flowSourceValidator) ValidateDelete(
	_, _ []byte,
	_ bool,
) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func newFlowSource(t testing.TB, plan *Plan) flowSource {
	t.Helper()
	dir := t.TempDir()
	create := func(name string, options durable.Options) *durable.Collection {
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		collection, err := durable.Create(file, options)
		if err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close(); _ = file.Close() })
		return collection
	}
	systemCollection := create("system", durable.Options{OpaqueValues: true})
	userCollection := create("user", durable.Options{
		MaxDocumentBytes: 4096, MaxBatchDocuments: 4, MaxBatchBytes: 32 << 10,
	})
	captureCollection := create("capture", durable.Options{
		OpaqueValues:     true,
		MaxDocumentBytes: 128 << 10, MaxBatchDocuments: 1, MaxBatchBytes: 256 << 10,
	})
	target := func(collection *durable.Collection) replicatedstate.CollectionTarget {
		return replicatedstate.CollectionTarget{
			Collection: collection, Validation: replicatedstate.ValidationDeterministicMutation,
			ValidationDigest: sha256.Sum256([]byte("split-controller-flow")),
			Validator:        flowSourceValidator{},
			Limits: replicatedstate.CollectionLimits{
				MaxKeyBytes: collection.MaxKeyBytes(), MaxDocumentBytes: collection.MaxDocumentBytes(),
				MaxDistinctMutations: collection.MaxBatchDocuments(),
				MaxBatchBytes:        collection.MaxBatchBytes(),
			},
		}
	}
	system := target(systemCollection)
	system.Validation = replicatedstate.ValidationOpaqueBinary
	system.ValidationDigest = [32]byte{}
	system.Validator = nil
	user := target(userCollection)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	binding := replicatedstate.Binding{
		ClusterID: replication.ID128(testID(1)), ClusterIncarnation: replication.ID128(testID(2)),
		TopologyRecoveryEpoch: 1,
		Distribution:          string(plan.source.Distribution), Shard: string(plan.source.Shard),
		AllocationGeneration: uint64(plan.source.AllocationGeneration),
		ShardIncarnation:     replication.ID128(testID(7)), GroupID: replication.ID128(testID(8)),
		ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: uint64(plan.source.OwnershipEpoch), SchemaGeneration: 1,
		RoutingVersion: uint64(plan.source.RoutingVersion), RouteGeneration: plan.current,
		OwnedRange: plan.source.Range,
	}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("split-controller-flow-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1}},
		},
	}
	maxDocuments, err := replicatedstate.RequiredBundleTransactionDocuments(
		user.Limits.MaxDistinctMutations, 8, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := replicatedstate.Open(
		binding, bootstrap, system,
		replicatedstate.UserCollection{Name: "docs", Target: user}, log,
		replicatedstate.Options{
			TxnLimits: durable.TxnLimits{
				MaxCollections: 3,
				MaxDocuments:   maxDocuments,
				MaxBytes:       64 << 20,
			},
			MaxSessions: 128,
			RetryWindow: 8,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return flowSource{machine: machine, bootstrap: bootstrap, capture: captureCollection}
}

func flowSourceState(t testing.TB, machine *replicatedstate.Machine) replicatedstate.State {
	t.Helper()
	snapshot, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	state := snapshot.State()
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	return state
}

func flowTranslateNext(
	t testing.TB,
	partitioner *rangesplit.Partitioner,
	capture *rangesplit.SourceCapture,
	tail *rangesplit.TailCursor,
	stage *rangesplit.ChildStage,
	persist rangesplit.ChildStageCursorPersistence,
) {
	t.Helper()
	var captureWorkspace rangesplit.SourceCaptureWorkspace
	entry, ok, err := capture.NextTailEntry(*tail, &captureWorkspace)
	if err != nil || !ok {
		t.Fatalf("next captured entry ok=%v err=%v", ok, err)
	}
	sinks := []rangesplit.TailSink{
		func(rangesplit.TailBatch) error { return nil },
		func(batch rangesplit.TailBatch) error { return stage.ApplyTailBatch(batch, persist) },
	}
	var tailWorkspace rangesplit.TailWorkspace
	next, _, err := partitioner.TranslateTailEntry(*tail, entry, sinks, &tailWorkspace)
	if err != nil {
		t.Fatal(err)
	}
	*tail = next
}

func assertFlowAction(
	t testing.TB,
	plan *Plan,
	observed Observation,
	want ActionKind,
) Action {
	t.Helper()
	action, err := Reconcile(plan, observed)
	if err != nil || action.Kind != want {
		t.Fatalf("action = %+v, want %v, err = %v", action, want, err)
	}
	return action
}

func flowTargetBinding(
	binding sqldriver.ReplicatedShardStoreBinding,
	owned distribution.KeyRange,
) replicatedstate.Binding {
	return replicatedstate.Binding{
		ClusterID:              replication.ID128(binding.ClusterID),
		ClusterIncarnation:     replication.ID128(binding.ClusterIncarnation),
		TopologyRecoveryEpoch:  binding.TopologyRecoveryEpoch,
		Distribution:           binding.Distribution,
		Shard:                  binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		ShardIncarnation:       replication.ID128(binding.ShardIncarnation),
		GroupID:                replication.ID128(binding.GroupID),
		ActivePolicyGeneration: binding.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        binding.Authority.ProtectionEpoch,
		OwnershipEpoch:         binding.Authority.OwnershipEpoch,
		SchemaGeneration:       binding.Authority.SchemaGeneration,
		RoutingVersion:         binding.Authority.RoutingVersion,
		RouteGeneration:        binding.Authority.RouteGeneration,
		OwnedRange:             owned,
	}
}
