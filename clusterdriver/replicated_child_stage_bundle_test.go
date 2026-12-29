package clusterdriver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// bundleSplitRow is one base document and its global-index entry. The base
// row is placed by its primary key; the index row is placed by its own stored
// key, so the two may belong to different split children.
type bundleSplitRow struct {
	document, baseKey, indexKey, locator []byte
	baseChild, indexChild                bool
}

var bundleSplitGlobalIndex = ReplicatedGlobalIndexRelation{
	Relation: 2, Table: "email_claims", IndexID: 41,
	Incarnation: 7, LocatorCount: 1, Unique: true,
	KeyEncoding: ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
	TupleVersion:  distribution.CurrentTupleVersion,
	MapperVersion: distribution.NativeMapperVersion,
	BucketBits:    distribution.DefaultVirtualBucketBits,
}

func createBundleSplitTables(t *testing.T, database *Database) {
	t.Helper()
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`CREATE INDEX by_email ON docs (email)`,
		`CREATE TABLE email_claims (PRIMARY KEY (key))`,
	} {
		if err := testRuntimeExec(session, statement, nil); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
}

// bundleSplitRows returns rows covering all four base/index child placements,
// two per placement, so the artifact and the tail each carry every case.
func bundleSplitRows(
	t *testing.T, database *Database, relation ReplicatedShardRelationIdentity,
	child distribution.KeyRange,
) []bundleSplitRow {
	t.Helper()
	program, err := distribution.CompileDocumentPointProgram(
		[]string{"/id"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatal(err)
	}
	var workspace distribution.DocumentPointWorkspace
	var counts [4]int
	var rows []bundleSplitRow
	for sequence := 0; len(rows) < 8 && sequence < 100_000; sequence++ {
		id, email := fmt.Sprintf("doc-%d", sequence), fmt.Sprintf("user-%d@example", sequence)
		document := []byte(fmt.Sprintf(`{"email":%q,"id":%q}`, email, id))
		basePoint, err := program.Point(document, &workspace)
		if err != nil {
			t.Fatal(err)
		}
		indexKey := testReplicatedGlobalIndexKey(t, relation, email)
		indexPoint, ok := relation.GlobalIndexStorageKeyPoint(indexKey)
		if !ok {
			t.Fatalf("global key %x has no placement", indexKey)
		}
		row := bundleSplitRow{
			document: document, baseKey: testReplicatedApplyKey(t, database, document),
			indexKey: indexKey, locator: []byte(fmt.Sprintf(`[%q]`, id)),
			baseChild: child.Contains(basePoint), indexChild: child.Contains(indexPoint),
		}
		placement := 0
		if row.baseChild {
			placement |= 1
		}
		if row.indexChild {
			placement |= 2
		}
		if counts[placement] == 2 {
			continue
		}
		counts[placement]++
		rows = append(rows, row)
	}
	if len(rows) != 8 {
		t.Fatalf("found %d of 8 placement fixtures", len(rows))
	}
	return rows
}

// bindReplicatedApplyCapturePartitioner binds a split recipe to every dense
// relation of a live multi-relation source.
func bindReplicatedApplyCapturePartitioner(
	t *testing.T, claim *ReplicatedApply, base ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
) *rangesplit.Partitioner {
	t.Helper()
	sourceManifest, err := claim.machine.RelationManifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := ReplicatedSplitRelationProfiles(base)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := partitioner.BindRelations(rangesplit.BundleProfile{
		SchemaGeneration: base.Binding.Authority.SchemaGeneration,
		SourceManifest:   sourceManifest,
		ChildManifests:   [][32]byte{sourceManifest, sourceManifest},
		Relations:        profiles,
	})
	if err != nil {
		t.Fatal(err)
	}
	return bound
}

func applyBundleSplitRow(
	t *testing.T, claim *ReplicatedApply, base ReplicatedShardStoreIdentity,
	epoch, sequence, index uint64, row bundleSplitRow,
) {
	t.Helper()
	value := testReplicatedApplyCommandValue(base, epoch, sequence, nil)
	value.Fingerprint = sha256.Sum256(row.document)
	value.Batches = []replication.RelationMutationBatch{
		{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPut, Key: row.baseKey, Value: row.document,
		}}},
		{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: row.indexKey, Value: row.locator,
		}}},
	}
	command, err := replication.AppendCommand(nil, value)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(index), command); err != nil {
		t.Fatal(err)
	}
	if got := completionResultCode(t, claim, command); got != replicatedstate.ResultApplied {
		t.Fatalf("row %s result = %d", row.document, got)
	}
}

// TestReplicatedChildStageBundleMovesIndexRelationRows drives one split of a
// multi-relation SQL shard store through the shipped SQL source capture and
// child stage. It proves that an index row reaches the child that owns its own
// stored key, from both the artifact and the tail, that activation certifies
// every relation image as one checkpoint group across a resume, and that a
// recipe routing only the base relation is refused before any state moves.
func TestReplicatedChildStageBundleMovesIndexRelationRows(t *testing.T) {
	for _, unknownPublication := range []bool{false, true} {
		t.Run(fmt.Sprintf("unknown_publication=%t", unknownPublication), func(t *testing.T) {
			testReplicatedChildStageBundleMovesIndexRelationRows(t, unknownPublication, false)
		})
	}
}

// splitSource stops after the activated child's base install and proves that
// child as the source of a further split instead of checking its rows.
func testReplicatedChildStageBundleMovesIndexRelationRows(t *testing.T, unknownPublication, splitSource bool) {
	_, source, binding, _ := prepareReplicatedTestRoot(t, "bundle-split-source", false)
	createBundleSplitTables(t, source)
	base, err := source.BindReplicatedShardStoreBundle(
		binding, "docs", []ReplicatedGlobalIndexRelation{bundleSplitGlobalIndex},
	)
	rejectReplicatedStrictAllocationUnsupported(t, source, base, err)
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := testReplicatedApplyBootstrap()
	sourceOptions := testReplicatedApplyOptions()
	claim, _, err := source.OpenReplicatedApply(base, bootstrap, sourceOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = claim.Close() })
	if _, err := claim.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, claim, base, 2)

	singleton := replicatedApplyCapturePartitioner(t, base)
	// replicatedApplyCapturePartitioner splits the full keyspace at 0x80 and
	// retains the lower child.
	boundary := distribution.KeyspacePoint{0x80}
	childRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	retainedRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rows := bundleSplitRows(t, source, base.Relations[1], childRange)
	if capture, err := claim.BeginRangeSplitCapture(singleton); capture != nil ||
		!errors.Is(err, ErrReplicatedApplyMismatch) {
		t.Fatalf("base-only recipe over a bundle source = %v, %v", capture, err)
	}
	partitioner := bindReplicatedApplyCapturePartitioner(t, claim, base, singleton)

	index := uint64(3)
	sequence := uint64(2)
	for _, row := range rows[:4] {
		applyBundleSplitRow(t, claim, base, epoch, sequence, index, row)
		index, sequence = index+1, sequence+1
	}
	capture, err := claim.BeginRangeSplitCapture(partitioner)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := claim.machine.Snapshot()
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
	set, err := partitioner.WriteChildArtifacts(cut, artifactOptions, &artifactWorkspace)
	closeErr := cut.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("write child artifact=%v close=%v", err, closeErr)
	}
	tail, err := partitioner.InitialTailCursor(set)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows[4:] {
		applyBundleSplitRow(t, claim, base, epoch, sequence, index, row)
		index, sequence = index+1, sequence+1
	}

	// Child SQL store with the same dense relation manifest.
	targetBinding := testReplicatedBinding(91)
	targetBinding.Distribution = base.Binding.Distribution
	targetBinding.Shard = "capture-right"
	targetBinding.AllocationGeneration = base.Binding.AllocationGeneration + 1
	targetBinding.Authority.OwnershipEpoch = base.Binding.Authority.OwnershipEpoch + 1
	targetBinding.Authority.RoutingVersion = base.Binding.Authority.RoutingVersion + 1
	targetBinding.Authority.RouteGeneration = base.Binding.Authority.RouteGeneration + 1
	targetBinding.Authority.SchemaGeneration = base.Binding.Authority.SchemaGeneration
	path := filepath.Join(t.TempDir(), "child.vdb")
	db, err := InitializeShardStore(path, ShardStoreBinding{
		Distribution: distribution.DistributionName(targetBinding.Distribution),
		Shard:        distribution.ShardID(targetBinding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(
			targetBinding.AllocationGeneration,
		),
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
	createBundleSplitTables(t, db)
	childBase, err := db.BindReplicatedShardStoreBundle(
		targetBinding, "docs", []ReplicatedGlobalIndexRelation{bundleSplitGlobalIndex},
	)
	if err != nil {
		t.Fatal(err)
	}
	applyOptions := testReplicatedApplyOptions()
	applyOptions.Placement.Range = childRange
	reservedApply := newReplicatedApplyMeta(
		childBase, strings.Repeat("c", storageIdentityBytes*2),
		strings.Repeat("d", storageIdentityBytes*2), applyOptions,
	).identity()
	if err = db.ReserveReplicatedChildApply(childBase, reservedApply); err != nil {
		t.Fatal(err)
	}
	if stage, err := db.OpenReplicatedChildStage(
		childBase, singleton, set.Children[1], nil, applyOptions, rangesplit.ChildStageOptions{},
	); stage != nil || !errors.Is(err, ErrReplicatedChildStageProof) {
		t.Fatalf("base-only recipe over a bundle child = %v, %v", stage, err)
	}
	stage, err := db.OpenReplicatedChildStage(
		childBase, partitioner, set.Children[1], nil, applyOptions, rangesplit.ChildStageOptions{},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage.Close() })
	var persisted []byte
	persist := func(raw []byte) error {
		persisted = append(persisted[:0], raw...)
		return nil
	}
	if _, err := stage.ReceiveArtifact(bytes.NewReader(artifact.Bytes()), persist); err != nil {
		t.Fatal(err)
	}

	// Seal the source: membership change, then the ownership transition.
	if _, err := claim.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: index, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		t.Fatal(err)
	}
	confIndex := index
	index++
	transition, err := replicatedstate.AppendOwnershipTransition(nil, replicatedstate.OwnershipTransition{
		From:                      replicatedStateBindingAt(base, sourceOptions.Placement.Range),
		ExpectedReplicaSetVersion: confIndex, SourceMember: 1, TargetMember: 2,
		ToOwnershipEpoch:  base.Binding.Authority.OwnershipEpoch + 1,
		ToRoutingVersion:  base.Binding.Authority.RoutingVersion + 1,
		ToRouteGeneration: base.Binding.Authority.RouteGeneration + 1,
		ToOwnedRange:      retainedRange,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claim.ApplyNormal(testReplicatedApplyMeta(index), transition); err != nil {
		t.Fatal(err)
	}
	var captureWorkspace rangesplit.SourceCaptureWorkspace
	var tailWorkspace rangesplit.TailWorkspace
	sinks := []rangesplit.TailSink{
		func(rangesplit.TailBatch) error { return nil },
		func(batch rangesplit.TailBatch) error { return stage.ApplyTailBatch(batch, persist) },
	}
	for {
		entry, more, err := capture.NextTailEntry(tail, &captureWorkspace)
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			break
		}
		if tail, _, err = partitioner.TranslateTailEntry(tail, entry, sinks, &tailWorkspace); err != nil {
			t.Fatal(err)
		}
	}
	cursor, ok := stage.Cursor()
	if !ok || cursor.Phase() != rangesplit.ChildStageSealed {
		t.Fatalf("sealed cursor = %+v, %v", cursor, ok)
	}
	var cutoverWorkspace rangesplit.CutoverWorkspace
	certificate, err := partitioner.CertifyCutover(
		capture, tail, []rangesplit.ChildStageCursor{cursor}, &cutoverWorkspace,
	)
	if err != nil {
		t.Fatal(err)
	}
	targetIndex, targetTerm := uint64(1), uint64(1)
	targetBootstrap := &pb.Snapshot{
		Data: []byte("bundle-split-target-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &targetIndex, Term: &targetTerm,
			ConfState: &pb.ConfState{Voters: []uint64{9}},
		},
	}

	var publication func(*database) (bool, error)
	if unknownPublication {
		publication = func(database *database) (bool, error) {
			published, persistErr := sqldriver.DatabaseCoreStoreOps(database).PersistCatalogLocked()
			if persistErr != nil {
				return published, persistErr
			}
			return true, durable.ErrCommitOutcomeUnknown
		}
	}
	first, err := stage.activate(
		certificate, targetBootstrap, replicatedstate.SnapshotArtifactOptions{}, publication,
	)
	if unknownPublication {
		if first.Apply != nil || !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			t.Fatalf("unknown descriptor publication = %+v, %v", first, err)
		}
	} else {
		if err != nil || first.Apply == nil || !first.ArtifactManifest.Bundle ||
			len(first.ArtifactManifest.Relations) != 2 {
			t.Fatalf("bundle activation = %+v, %v", first, err)
		}
		if err := first.Apply.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Resume after the crash point and activate again from the sealed cursor.
	resumed, resumedIdentity, err := OpenReplicatedShardStoreForChildStageResume(
		path, childBase, applyOptions,
	)
	if err != nil || !resumedIdentity.Equal(reservedApply) {
		t.Fatalf("bundle child-stage resume = %+v, %v", resumedIdentity, err)
	}
	db = resumed
	stage, err = db.OpenReplicatedChildStage(
		childBase, partitioner, set.Children[1], persisted, applyOptions, rangesplit.ChildStageOptions{},
	)
	if err != nil {
		t.Fatalf("reclaim sealed bundle stage: %v", err)
	}
	activated, err := stage.Activate(
		certificate, targetBootstrap, replicatedstate.SnapshotArtifactOptions{},
	)
	if err != nil || activated.Apply == nil || !activated.ApplyIdentity.Equal(reservedApply) ||
		!activated.ArtifactManifest.Bundle || len(activated.ArtifactManifest.Relations) != 2 ||
		activated.ArtifactManifest.State.Applied != certificate.SourceCut().Applied {
		t.Fatalf("resumed bundle activation = %+v, %v", activated, err)
	}
	if !unknownPublication && activated.ArtifactManifest.Digest != first.ArtifactManifest.Digest {
		t.Fatal("resumed activation certified a different bundle image")
	}
	var wantBase, wantIndex uint64
	for _, row := range rows {
		if row.baseChild {
			wantBase++
		}
		if row.indexChild {
			wantIndex++
		}
	}
	if got := activated.ArtifactManifest.Relations; got[0].Rows != wantBase || got[1].Rows != wantIndex {
		t.Fatalf("certified relation rows = %d/%d, want %d/%d",
			got[0].Rows, got[1].Rows, wantBase, wantIndex)
	}
	core := t2aStoreOps(db)
	core.RLock()
	members, membersErr := replicatedApplyCheckpointMembers(childBase, core)
	group := core.CheckpointGroup()
	baseTable := t2aTableHost(core, "docs").Durable()
	indexTable := t2aTableHost(core, "email_claims").Durable()
	core.RUnlock()
	if membersErr != nil || group == nil || len(members) != 3 || !group.Owns(members) {
		t.Fatalf("bundle child checkpoint group members=%d err=%v", len(members), membersErr)
	}
	if _, err := activated.Apply.InstallSnapshot(activated.SnapshotBase); err != nil {
		t.Fatal(err)
	}
	if splitSource {
		requireStageMintedSplitSource(t, stageSplitSource{
			database: db, claim: activated.Apply, base: childBase, identity: activated.ApplyIdentity,
			options: applyOptions, bootstrap: targetBootstrap,
			partitioner: replicatedApplyOwnedRangePartitioner(t, childBase, childRange),
			release:     stage.Close,
		})
		return
	}
	if err := activated.Apply.Close(); err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		value, found, err := baseTable.AppendRaw(nil, row.baseKey)
		if err != nil || found != row.baseChild || found && !bytes.Equal(value, row.document) {
			t.Fatalf("child base row %s found=%v want=%v err=%v", row.document, found, row.baseChild, err)
		}
		value, found, err = indexTable.AppendRaw(nil, row.indexKey)
		if err != nil || found != row.indexChild || found && !bytes.Equal(value, row.locator) {
			t.Fatalf("child index row for %s found=%v want=%v err=%v", row.document, found, row.indexChild, err)
		}
	}
	if baseTable.Len() != wantBase || indexTable.Len() != wantIndex {
		t.Fatalf("child relation sizes = %d/%d, want %d/%d",
			baseTable.Len(), indexTable.Len(), wantBase, wantIndex)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenReplicatedShardStoreWithApply(path, childBase, reservedApply)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	reopenedApply, _, err := reopened.OpenReplicatedApply(childBase, targetBootstrap, applyOptions)
	if err != nil || reopenedApply.Published().Applied != certificate.SourceCut().Applied {
		t.Fatalf("reopened bundle child apply = %v", err)
	}
	if err := reopenedApply.Close(); err != nil {
		t.Fatal(err)
	}
}
