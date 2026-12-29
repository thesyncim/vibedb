//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	pb "go.etcd.io/raft/v3/raftpb"
)

// A serving claim minted by a stage (split-child activation, snapshot install,
// restore) must apply a replicated split-capture activation exactly like a
// claim opened from disk: the activation attaches the capture its command
// names, later writes are captured, and a reopen recovers the same capture.

func TestReplicatedChildStageActivatedChildAppliesSplitCaptureActivation(t *testing.T) {
	fixture := newReplicatedChildSourceFixture(t)
	targetBinding := testReplicatedBinding(91)
	targetBinding.Distribution = string(fixture.partitioner.SourceDistribution())
	targetBinding.Shard = "right"
	targetBinding.AllocationGeneration = 5
	targetBinding.Authority.OwnershipEpoch = 17
	targetBinding.Authority.RoutingVersion = 23
	targetBinding.Authority.RouteGeneration = 29

	path := filepath.Join(t.TempDir(), "child.vdb")
	db, err := InitializeShardStore(path, ShardStoreBinding{
		Distribution:         distribution.DistributionName(targetBinding.Distribution),
		Shard:                distribution.ShardID(targetBinding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(targetBinding.AllocationGeneration),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	session, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := testRuntimeExec(session, `CREATE TABLE docs (PRIMARY KEY (id))`, nil); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	base, err := db.BindReplicatedShardStore(targetBinding, "docs")
	rejectReplicatedStrictAllocationUnsupported(t, db, base, err)
	if err != nil {
		t.Fatal(err)
	}
	applyOptions := testReplicatedApplyOptions()
	applyOptions.Placement.Range = fixture.childRange
	reservedApply := newReplicatedApplyMeta(
		base, strings.Repeat("c", storageIdentityBytes*2),
		strings.Repeat("d", storageIdentityBytes*2), applyOptions,
	).identity()
	if err := db.ReserveReplicatedChildApply(base, reservedApply); err != nil {
		t.Fatal(err)
	}
	stage, err := db.OpenReplicatedChildStage(
		base, fixture.partitioner, fixture.artifactManifest, nil,
		applyOptions, rangesplit.ChildStageOptions{},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage.Close() })
	persist := func([]byte) error { return nil }
	if _, err := stage.ReceiveArtifact(bytes.NewReader(fixture.artifact), persist); err != nil {
		t.Fatal(err)
	}
	fixture.catchUpAndSeal(t, func(batch rangesplit.TailBatch) error {
		return stage.ApplyTailBatch(batch, persist)
	})
	cursor, ok := stage.Cursor()
	if !ok || cursor.Phase() != rangesplit.ChildStageSealed {
		t.Fatalf("sealed cursor = %+v, %v", cursor, ok)
	}
	activated, err := stage.Activate(
		fixture.certify(t, cursor), fixture.targetBootstrap,
		replicatedstate.SnapshotArtifactOptions{},
	)
	if err != nil || activated.Apply == nil {
		t.Fatalf("child activation = %+v, %v", activated, err)
	}
	if _, err := activated.Apply.InstallSnapshot(activated.SnapshotBase); err != nil {
		t.Fatal(err)
	}
	requireStageMintedSplitSource(t, stageSplitSource{
		database: db, claim: activated.Apply, base: base, identity: activated.ApplyIdentity,
		options: applyOptions, bootstrap: fixture.targetBootstrap,
		partitioner: replicatedApplyOwnedRangePartitioner(t, base, fixture.childRange),
		release:     stage.Close,
	})
}

func TestReplicatedChildStageBundleActivatedChildAppliesSplitCaptureActivation(t *testing.T) {
	testReplicatedChildStageBundleMovesIndexRelationRows(t, false, true)
}

func TestReplicatedSnapshotStageInstalledReplicaAppliesSplitCaptureActivation(t *testing.T) {
	stage, target, bootstrap, _, _ := newReplicatedSnapshotStageSourceFixture(t, false)
	t.Cleanup(func() { _ = target.Close() })
	t.Cleanup(func() { _ = stage.Close() })
	activation, err := stage.Activate(bootstrap)
	if err != nil || activation.Apply == nil {
		t.Fatalf("snapshot activation = %+v, %v", activation, err)
	}
	if _, err := activation.Apply.InstallSnapshot(activation.SnapshotBase); err != nil {
		t.Fatal(err)
	}
	requireStageMintedSplitSource(t, stageSplitSource{
		database: target, claim: activation.Apply, base: stage.base, identity: activation.ApplyIdentity,
		options: testReplicatedApplyOptions(), bootstrap: bootstrap,
		partitioner: replicatedApplyCapturePartitioner(t, stage.base),
		release:     stage.Close,
	})
}

func TestReplicatedSnapshotStageResumedActivationAppliesSplitCaptureActivation(t *testing.T) {
	stage, target, bootstrap, _, _ := newReplicatedSnapshotStageSourceFixture(t, false)
	path := target.connector.db.path
	base, identity, manifest := stage.base, stage.identity, stage.expected
	fault := errors.New("snapshot activation after snapshot install")
	previous := repldriver.SnapshotStageFaultHook
	repldriver.SnapshotStageFaultHook = func(point replicatedSnapshotStageFaultPoint) error {
		if point == replicatedSnapshotStageAfterSnapshotInstall {
			return fault
		}
		return nil
	}
	_, err := stage.Activate(bootstrap)
	repldriver.SnapshotStageFaultHook = previous
	if !errors.Is(err, fault) {
		t.Fatalf("faulted activation err=%v", err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, identity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	activation, resumed, err := reopened.ResumeReplicatedSnapshotActivation(
		base, manifest, bootstrap, testReplicatedApplyOptions(),
	)
	if err != nil || !resumed || activation.Apply == nil {
		t.Fatalf("resumed snapshot activation = %+v, resumed=%v, %v", activation, resumed, err)
	}
	if _, err := activation.Apply.InstallSnapshot(activation.SnapshotBase); err != nil {
		t.Fatal(err)
	}
	requireStageMintedSplitSource(t, stageSplitSource{
		database: reopened, claim: activation.Apply, base: base, identity: activation.ApplyIdentity,
		options: testReplicatedApplyOptions(), bootstrap: bootstrap,
		partitioner: replicatedApplyCapturePartitioner(t, base),
	})
}

func TestReplicatedRestoreStageRestoredReplicaAppliesSplitCaptureActivation(t *testing.T) {
	snapshotStage, snapshotTarget, _, artifact, _ := newReplicatedSnapshotStageFixture(t)
	source := snapshotStage.expected.Clone()
	if err := snapshotStage.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snapshotTarget.Close(); err != nil {
		t.Fatal(err)
	}
	target, base := openRestoreSingletonRoot(t, "restore-split-source", 81)
	t.Cleanup(func() { _ = target.Close() })
	stage, _, err := target.OpenReplicatedRestoreStage(base, source, nil, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage.Close() })
	if _, err := stage.Receive(bytes.NewReader(artifact), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	bootstrap := restoreBootstrap(81)
	activation, err := stage.Activate(
		bootstrap,
		replicatedstate.StagedSnapshotCut{
			Applied: 2, Term: 1, EntryDigest: sha256.Sum256([]byte("restore-split-source-cut")),
		},
		replicatedstate.SnapshotArtifactOptions{},
	)
	if err != nil || activation.Apply == nil {
		t.Fatalf("restore activation = %+v, %v", activation, err)
	}
	if _, err := activation.Apply.InstallSnapshot(activation.SnapshotBase); err != nil {
		t.Fatal(err)
	}
	requireStageMintedSplitSource(t, stageSplitSource{
		database: target, claim: activation.Apply, base: base, identity: activation.ApplyIdentity,
		options: testReplicatedApplyOptions(), bootstrap: bootstrap,
		partitioner: replicatedApplyCapturePartitioner(t, base),
		release:     stage.Close,
	})
}

// stageSplitSource is one serving claim to prove as a split source. release
// closes whatever still pins the store (the minting stage) before the
// database itself closes for the reopen proof.
type stageSplitSource struct {
	database    *Database
	claim       *ReplicatedApply
	base        ReplicatedShardStoreIdentity
	identity    ReplicatedApplyIdentity
	options     ReplicatedApplyOptions
	bootstrap   *pb.Snapshot
	partitioner *rangesplit.Partitioner
	release     func() error
}

// requireStageMintedSplitSource applies a split-capture activation to the
// serving claim at its next log index and proves that the machine stays
// usable, that the attached capture carries the activation's partitioner, that
// a later ordinary write is captured, and that reopening the store through the
// ordinary open path recovers the same capture head and digest.
func requireStageMintedSplitSource(t *testing.T, s stageSplitSource) {
	t.Helper()
	claim, base := s.claim, s.base
	if bindsEveryRelation := s.base.RelationCount > 1; bindsEveryRelation {
		s.partitioner = bindReplicatedApplyCapturePartitioner(t, claim, base, s.partitioner)
	}
	index := claim.Published().Applied + 1
	dataClient, topologyClient := replication.ID128{0xd1}, replication.ID128{0xd7}
	dataEpoch := openStageSplitSession(t, claim, base, dataClient, replication.CommandAuthorityData, index)
	index++
	topologyEpoch := openStageSplitSession(t, claim, base, topologyClient, replication.CommandAuthorityTopology, index)
	index++
	capture := applyStageSplitCaptureActivation(t, claim, base, s.partitioner, topologyClient, topologyEpoch, index)
	activationIndex := index
	index++

	write := stageSplitCommandValue(base, dataClient, dataEpoch, 2)
	write.Batches = stageSplitSourceWrite(t, s.database, base, s.options.Placement.Range, "split-source")
	rawWrite, err := replication.AppendCommand(nil, write)
	if err != nil {
		t.Fatal(err)
	}
	if publication, err := claim.ApplyNormal(testReplicatedApplyMeta(index), rawWrite); err != nil ||
		publication.Applied != index {
		t.Fatalf("write after activation = %+v, %v", publication, err)
	}
	if code := completionResultCode(t, claim, rawWrite); code != replicatedstate.ResultApplied {
		t.Fatalf("write after activation result = %d", code)
	}
	head := capture.Head()
	if head != index {
		t.Fatalf("capture head after write = %d, want %d", head, index)
	}

	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if s.release != nil {
		if err := s.release(); err != nil {
			t.Fatal(err)
		}
	}
	path := s.database.connector.db.path
	if err := s.database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, base, s.identity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	reopenedClaim, _, err := reopened.OpenReplicatedApply(base, s.bootstrap, s.options)
	if err != nil {
		t.Fatalf("reopen split source: %v", err)
	}
	t.Cleanup(func() { _ = reopenedClaim.Close() })
	recovered, err := reopenedClaim.ActiveRangeSplitCapture(s.partitioner)
	if err != nil || recovered == nil || recovered.Head() != head ||
		recovered.PartitionerDigest() != s.partitioner.Digest() ||
		reopenedClaim.Published().Applied != index {
		t.Fatalf("reopened capture = %v, %v (applied %d)", recovered, err, reopenedClaim.Published().Applied)
	}
	if witness, ok := reopenedClaim.machine.SplitCaptureActivation(); !ok ||
		witness.Applied != activationIndex || witness.Command.PartitionerDigest != s.partitioner.Digest() {
		t.Fatalf("reopened activation witness = %+v, %v", witness, ok)
	}
}

// applyStageSplitCaptureActivation applies, at index, an activation of
// partitioner cut at the claim's current publication, and returns the capture
// the activation attached.
func applyStageSplitCaptureActivation(
	t *testing.T, claim *ReplicatedApply, base ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner, topologyClient replication.ID128, topologyEpoch, index uint64,
) *rangesplit.SourceCapture {
	t.Helper()
	cut, err := claim.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	state := cut.State()
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	spec, err := rangesplit.AppendPortablePartitioner(nil, partitioner)
	if err != nil {
		t.Fatal(err)
	}
	body, err := splitcapture.AppendCommand(nil, splitcapture.Command{
		Operation:         sha256.Sum256([]byte("stage-split-source-operation")),
		PlanDigest:        sha256.Sum256([]byte("stage-split-source-plan")),
		PartitionerDigest: partitioner.Digest(), RelationManifestDigest: manifest,
		LineageDigest:    sha256.Sum256([]byte("stage-split-source-lineage")),
		BindingDigest:    replicatedstate.SplitCaptureBindingDigest(state.Binding),
		PriorEntryDigest: state.LastEntryDigest, PriorDataChainDigest: state.DataChainDigest,
		PriorApplied: state.Applied, PriorTerm: state.LastTerm,
		SourceGeneration: state.Binding.RouteGeneration, SchemaGeneration: state.Binding.SchemaGeneration,
		Spec: spec,
	})
	if err != nil {
		t.Fatal(err)
	}
	activate := stageSplitCommandValue(base, topologyClient, topologyEpoch, 2)
	activate.AuthorityClass = replication.CommandAuthorityTopology
	activate.Kind = replication.CommandSplitCaptureActivate
	activate.Batches = nil
	activate.SplitCaptureActivation = body
	raw, err := replication.AppendCommand(nil, activate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(index), raw); err != nil {
		t.Fatalf("apply split-capture activation at %d: %v", index, err)
	}
	if code := completionResultCode(t, claim, raw); code != replicatedstate.ResultApplied {
		t.Fatalf("split-capture activation result = %d", code)
	}
	capture, err := claim.ActiveRangeSplitCapture(partitioner)
	if err != nil || capture == nil || capture.PartitionerDigest() != partitioner.Digest() ||
		claim.machine.ActiveTransitionCapture() != capture {
		t.Fatalf("active capture after activation = %v, %v", capture, err)
	}
	if witness, ok := claim.machine.SplitCaptureActivation(); !ok || witness.Applied != index ||
		witness.Command.PartitionerDigest != partitioner.Digest() {
		t.Fatalf("activation witness = %+v, %v", witness, ok)
	}
	return capture
}

func stageSplitCommandValue(
	base ReplicatedShardStoreIdentity, client replication.ID128, epoch, sequence uint64,
) replication.Command {
	command := testReplicatedApplyCommandValue(base, epoch, sequence, nil)
	command.ClientID = client
	command.Fingerprint = sha256.Sum256(append(client[:], byte(sequence)))
	return command
}

func openStageSplitSession(
	t *testing.T, claim *ReplicatedApply, base ReplicatedShardStoreIdentity,
	client replication.ID128, authority replication.CommandAuthorityClass, index uint64,
) uint64 {
	t.Helper()
	open := testReplicatedApplySessionOpenValue(base)
	open.ClientID = client
	open.AuthorityClass = authority
	raw, err := replication.AppendCommand(nil, open)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(index), raw); err != nil {
		t.Fatalf("session open at %d: %v", index, err)
	}
	lookup, err := claim.LookupCompletion(raw)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultCode != replicatedstate.ResultSessionOpened {
		t.Fatalf("session open at %d = %+v, %v", index, completion, err)
	}
	return completion.ClientEpoch
}

// stageSplitSourceWrite returns one fresh row named after label, plus its
// global-index entry on a bundle store, whose every relation key lies inside
// owned.
func stageSplitSourceWrite(
	t *testing.T, database *Database, base ReplicatedShardStoreIdentity, owned distribution.KeyRange,
	label string,
) []replication.RelationMutationBatch {
	t.Helper()
	program, err := distribution.CompileDocumentPointProgram(
		[]string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	var workspace distribution.DocumentPointWorkspace
	for sequence := 0; sequence < 100_000; sequence++ {
		id, email := fmt.Sprintf("%s-%d", label, sequence), fmt.Sprintf("%s-%d@example", label, sequence)
		document := []byte(fmt.Sprintf(`{"email":%q,"id":%q}`, email, id))
		point, err := program.Point(document, &workspace)
		if err != nil {
			t.Fatal(err)
		}
		if !owned.Contains(point) {
			continue
		}
		batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: testReplicatedApplyKey(t, database, document), Value: document,
		}}}}
		if base.RelationCount == 1 {
			return batches
		}
		indexKey := testReplicatedGlobalIndexKey(t, base.Relations[1], email)
		indexPoint, ok := base.Relations[1].GlobalIndexStorageKeyPoint(indexKey)
		if !ok || !owned.Contains(indexPoint) {
			continue
		}
		return append(batches, replication.RelationMutationBatch{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: indexKey, Value: []byte(fmt.Sprintf(`[%q]`, id)),
		}}})
	}
	t.Fatal("no fresh row inside the owned range")
	return nil
}

// replicatedApplyOwnedRangePartitioner plans a descendant split of a shard
// that owns [owned.Start, max) beside a sibling holding the lower keyspace, at
// the midpoint of the owned range.
func replicatedApplyOwnedRangePartitioner(
	t testing.TB, base ReplicatedShardStoreIdentity, owned distribution.KeyRange,
) *rangesplit.Partitioner {
	t.Helper()
	if owned.Start != (distribution.KeyspacePoint{owned.Start[0]}) || owned.Start[0] == 0 || !owned.End.Max {
		t.Fatalf("owned range %+v is not an upper single-byte suffix", owned)
	}
	boundary := distribution.KeyspacePoint{owned.Start[0] + (0xff-owned.Start[0])/2 + 1}
	distributionName := distribution.DistributionName(base.Binding.Distribution)
	routing := distribution.RoutingVersion(base.Binding.Authority.RoutingVersion)
	generation := distribution.ShardAllocationGeneration(base.Binding.AllocationGeneration)
	epoch := distribution.OwnershipEpoch(base.Binding.Authority.OwnershipEpoch)
	manifest, err := distribution.NewManifest(distributionName, routing, []distribution.Shard{
		{
			ID: "owned-range-sibling", AllocationGeneration: generation - 1,
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Point: owned.Start}},
			Leaders: []distribution.EndpointID{"sibling"}, Epoch: epoch,
		},
		{
			ID: distribution.ShardID(base.Binding.Shard), AllocationGeneration: generation,
			Range: owned, Leaders: []distribution.EndpointID{"source"}, Epoch: epoch,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := autosplit.PlanSplit(manifest, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution: distributionName, Shard: distribution.ShardID(base.Binding.Shard),
				AllocationGeneration: generation, Range: owned,
				BucketBits: distribution.DefaultVirtualBucketBits, RoutingVersion: routing, OwnershipEpoch: epoch,
			},
			Kind:       autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{boundary}, BoundaryCount: 1,
			CandidateBin: 32, BenefitPPM: 1,
		},
		RetainChild: 0, NextRoutingVersion: routing + 1, AllocationHighWater: generation,
		Destinations: []autosplit.Destination{{
			Shard: "owned-range-right", AllocationGeneration: generation + 1,
			Leaders: []distribution.EndpointID{"destination"}, OwnershipEpoch: epoch + 1,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(
		plan, base.UserTable, []string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	return partitioner
}
