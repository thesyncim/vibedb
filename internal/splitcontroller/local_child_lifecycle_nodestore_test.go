package splitcontroller

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type recordingSplitChildAdopter struct {
	adopted []PreparedChildRuntime
	err     error
}

func (a *recordingSplitChildAdopter) AdoptSplitChild(
	_ context.Context, _ OperationID, _ uint8, prepared PreparedChildRuntime,
) error {
	if a.err != nil {
		return a.err
	}
	a.adopted = append(a.adopted, prepared)
	return nil
}

func testSharedNodeKey() raftstore.Key {
	var material [32]byte
	for i := range material {
		material[i] = byte(0x41 + i)
	}
	return raftstore.Key{ID: "shared-node-wal-key", Material: material, Wrapped: []byte("wrapped-shared-node-key")}
}

func dirTotalBytes(t *testing.T, root string) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", root, err)
	}
	return total
}

type stagedSplitChildFixture struct {
	plan            *Plan
	target          ChildTarget
	database        *sqldriver.Database
	stage           *clusterdriver.ReplicatedChildStage
	staticBootstrap *pb.Snapshot
	certificate     rangesplit.CutoverCertificate
}

// newStagedSplitChildFixture builds a complete real sealed ReplicatedChildStage
// and CutoverCertificate for a unique child GroupID/StoreID derived from salt.
func newStagedSplitChildFixture(t *testing.T, salt byte) stagedSplitChildFixture {
	t.Helper()
	plan, _, _, _ := testPlan(t)
	// Make each child's GroupID, StoreID, ShardIncarnation, and Shard unique while
	// preserving ClusterID & ClusterIncarnation so multiple children share one NodeStore.
	target, ok := plan.Target(1)
	if !ok {
		t.Fatal("missing child target 1")
	}
	target.WAL.GroupID[15] ^= salt
	target.WAL.StoreID[15] ^= salt
	target.WAL.ShardIncarnation[15] ^= salt
	target.SQL.Binding.GroupID = target.WAL.GroupID
	target.SQL.Binding.StoreID = target.WAL.StoreID
	target.SQL.Binding.ShardIncarnation = target.WAL.ShardIncarnation
	for i := range target.Replicas {
		target.Replicas[i].WAL.GroupID = target.WAL.GroupID
		target.Replicas[i].WAL.ShardIncarnation = target.WAL.ShardIncarnation
		target.Replicas[i].SQL.Binding.GroupID = target.WAL.GroupID
		target.Replicas[i].SQL.Binding.ShardIncarnation = target.WAL.ShardIncarnation
		if target.Replicas[i].Member == target.WAL.MemberID {
			target.Replicas[i].StoreID = target.WAL.StoreID
			target.Replicas[i].WAL.StoreID = target.WAL.StoreID
			target.Replicas[i].SQL.Binding.StoreID = target.WAL.StoreID
		}
	}
	plan.targets[1] = target

	source := newFlowSource(t, plan)
	if _, err := source.machine.InstallSnapshot(source.bootstrap); err != nil {
		t.Fatal(err)
	}
	sourceStore, err := OpenDurableRuntimeStore(t.TempDir(), plan.OperationID(), testManifestDigest("source-nodestore-"+string([]byte{'a' + salt})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sourceStore.Close() })
	actions, err := sourceStore.NewLocalSourceActions(source.machine, source.capture)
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

	childDBPath := filepath.Join(t.TempDir(), "child.vdb")
	db, err := clusterdriver.InitializeShardStore(childDBPath, clusterdriver.ShardStoreBinding{
		Distribution:         distribution.DistributionName(target.SQL.Binding.Distribution),
		Shard:                distribution.ShardID(target.SQL.Binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(target.SQL.Binding.AllocationGeneration),
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := db.NewSession(context.Background())
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	stmt, err := session.Prepare(context.Background(), `CREATE TABLE docs (PRIMARY KEY (tenant))`)
	if err != nil {
		_ = session.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := stmt.Exec(context.Background(), nil); err != nil {
		_ = stmt.Close()
		_ = session.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	_ = stmt.Close()
	if err := session.Close(); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	base, err := db.BindReplicatedShardStore(target.SQL.Binding, "docs")
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		_ = db.Close()
		t.Skipf("strict allocation unsupported: %v", err)
	}
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	target.SQL = base
	plan.targets[1] = target

	applyOpts := clusterdriver.ReplicatedApplyOptions{
		MaxSessions: 4,
		RetryWindow: 8,
		TxnLimits:   durable.TxnLimits{MaxTables: 16, MaxDocuments: 1024, MaxBytes: 384 << 20},
		Placement: clusterdriver.ReplicatedPlacementProfile{
			Format:        clusterdriver.ReplicatedPlacementProfileFormat,
			ShardKeys:     []string{"/tenant"},
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range:         plan.children[1].Range,
		},
	}
	reservedApply, err := clusterdriver.NewReplicatedChildApplyIdentity(
		base, strings.Repeat("a", 64), strings.Repeat("b", 64), applyOpts,
	)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.ReserveReplicatedChildApply(base, reservedApply); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	stage, err := db.OpenReplicatedChildStage(
		base, plan.partitioner, artifacts.Children[1], nil,
		applyOpts, rangesplit.ChildStageOptions{},
	)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}

	artifactReader, err := actions.OpenChildArtifact(plan, artifacts, 1)
	if err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	persistCursor := func([]byte) error { return nil }
	if _, err := stage.ReceiveArtifact(artifactReader, persistCursor); err != nil {
		_ = artifactReader.Close()
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	_ = artifactReader.Close()

	if _, err := source.machine.ApplyConfiguration(raftmodel.ApplyMeta{
		Index: 2, Term: 2, Type: pb.EntryConfChange,
	}, &pb.ConfState{Voters: []uint64{1, 2}}); err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	sinks := []rangesplit.TailSink{
		func(rangesplit.TailBatch) error { return nil },
		func(batch rangesplit.TailBatch) error {
			return stage.ApplyTailBatch(batch, persistCursor)
		},
	}
	tail, _, err := actions.ExecuteCatchUpTail(plan, capture, artifacts, sinks)
	if err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	state := flowSourceState(t, source.machine)
	serving := sourceServingState(t, source.machine, state)
	proposer := new(capturingSealProposer)
	if err := actions.ExecuteSealSource(context.Background(), plan, state, tail, serving, proposer); err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := source.machine.ApplyNormal(raftmodel.ApplyMeta{
		Index: 3, Term: 2, Type: pb.EntryNormal,
	}, proposer.command); err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	tail, _, err = actions.ExecuteCatchUpTail(plan, capture, artifacts, sinks)
	if err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	cursor, ok := stage.Cursor()
	if !ok || cursor.Phase() != rangesplit.ChildStageSealed {
		_ = stage.Close()
		_ = db.Close()
		t.Fatalf("expected sealed stage cursor, got %+v ok=%t", cursor, ok)
	}
	certificate, err := actions.ExecuteCertifyCutover(plan, capture, tail, []rangesplit.ChildStageCursor{cursor})
	if err != nil {
		_ = stage.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	idx, term := uint64(1), uint64(1)
	staticBootstrap := &pb.Snapshot{
		Data: []byte("child-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &idx,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{target.WAL.MemberID, target.WAL.MemberID + 10, target.WAL.MemberID + 20}},
		},
	}
	return stagedSplitChildFixture{
		plan:            plan,
		target:          target,
		database:        db,
		stage:           stage,
		staticBootstrap: staticBootstrap,
		certificate:     certificate,
	}
}

func TestLocalChildLifecycleSharedNodeStoreWALAndDiskFootprint(t *testing.T) {
	child0 := newStagedSplitChildFixture(t, 1)
	child1 := newStagedSplitChildFixture(t, 2)

	nodeDir := filepath.Join(t.TempDir(), "shared-node-log")
	nodeID := raftstore.NodeIdentity{
		ClusterID:          child0.target.WAL.ClusterID,
		ClusterIncarnation: child0.target.WAL.ClusterIncarnation,
		NodeID:             [16]byte{0x77},
	}
	nodeKey := testSharedNodeKey()
	nodeOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        4,
		MaxGroups:          32,
	}
	nodeStore, err := raftstore.CreateNodeStore(nodeDir, nodeID, nodeKey, nil, nodeOpts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	sequencer, err := raftstore.NewNodeSubmissionSequencer(nodeStore, 32)
	if err != nil {
		_ = nodeStore.Close()
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}

	// Ensure a standalone WAL directory for these children is NEVER created.
	unusedWALDir := filepath.Join(t.TempDir(), "unused-standalone-wals")
	adopter := &recordingSplitChildAdopter{}

	children := []stagedSplitChildFixture{child0, child1}
	expectedSnaps := make([]*pb.Snapshot, len(children))
	for i, fx := range children {
		unusedWALPath := filepath.Join(unusedWALDir, "child-"+string([]byte{'0' + byte(i)})+".wal")
		lifecycle, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
			Child:                 1,
			Stage:                 fx.stage,
			Database:              fx.database,
			StaticBootstrap:       fx.staticBootstrap,
			ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
			NodeStore:             nodeStore,
			NodeSequencer:         sequencer,
			WALPath:               unusedWALPath,
			WALIdentity:           fx.target.WAL,
			WALKey:                nodeKey,
			TopologyRecoveryEpoch: fx.target.TopologyRecoveryEpoch,
			Authority:             fx.target.Authority,
			SQL:                   fx.target.SQL,
			Adopter:               adopter,
		})
		if err != nil {
			t.Fatalf("child %d NewLocalChildLifecycle: %v", i, err)
		}
		if err := lifecycle.ExecuteActivateChild(fx.plan, fx.certificate); err != nil {
			_ = lifecycle.Close()
			t.Fatalf("child %d ExecuteActivateChild: %v", i, err)
		}
		if err := lifecycle.ExecuteCreateChildWAL(fx.plan, fx.certificate); err != nil {
			_ = lifecycle.Close()
			t.Fatalf("child %d ExecuteCreateChildWAL: %v", i, err)
		}
		// Idempotent replay of ExecuteCreateChildWAL must succeed.
		if err := lifecycle.ExecuteCreateChildWAL(fx.plan, fx.certificate); err != nil {
			_ = lifecycle.Close()
			t.Fatalf("child %d ExecuteCreateChildWAL replay: %v", i, err)
		}
		if err := lifecycle.ExecuteAdoptChildRuntime(context.Background(), fx.plan); err != nil {
			_ = lifecycle.Close()
			t.Fatalf("child %d ExecuteAdoptChildRuntime: %v", i, err)
		}
		// Post-adoption Close must be a no-op and must NOT retire the adopted group.
		if err := lifecycle.Close(); err != nil {
			t.Fatalf("child %d post-adoption Close: %v", i, err)
		}
		if _, err := os.Stat(unusedWALPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("child %d unexpectedly created standalone WAL %s: %v", i, unusedWALPath, err)
		}
		group, ok := nodeStore.GroupByID(fx.target.WAL.GroupID)
		if !ok {
			t.Fatalf("child %d group missing from shared NodeStore", i)
		}
		snap, err := group.Snapshot()
		if err != nil {
			t.Fatalf("child %d Snapshot: %v", i, err)
		}
		expectedSnaps[i] = snap
	}

	if _, err := os.Stat(unusedWALDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unused standalone WAL directory should not exist: %v", err)
	}
	if len(adopter.adopted) != len(children) {
		t.Fatalf("adopted count = %d, want %d", len(adopter.adopted), len(children))
	}
	for i, adopted := range adopter.adopted {
		if adopted.WAL != nil || adopted.NodeGroup == nil || adopted.Runtime == nil {
			t.Fatalf("child %d PreparedChildRuntime = %+v, want nil WAL and non-nil NodeGroup/Runtime", i, adopted)
		}
	}

	// Persist Raft entries & hard states on each split child through the shared NodeStore sequencer.
	for i, fx := range children {
		group, ok := nodeStore.GroupByID(fx.target.WAL.GroupID)
		if !ok {
			t.Fatalf("child %d group missing", i)
		}
		desc, err := group.Descriptor()
		if err != nil {
			t.Fatalf("child %d Descriptor: %v", i, err)
		}
		inc, err := group.NodeIncarnation()
		if err != nil {
			t.Fatalf("child %d NodeIncarnation: %v", i, err)
		}
		baseIdx := expectedSnaps[i].GetMetadata().GetIndex()
		baseTerm := expectedSnaps[i].GetMetadata().GetTerm()
		typ := pb.EntryNormal
		var sub raftstore.Submission
		if err := sub.Initialize(); err != nil {
			t.Fatal(err)
		}
		if err := sub.Prepare(raftstore.NodeReady{
			GroupID: desc.LogKey,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: inc,
				ReadyID:         1,
				HardState: &pb.HardState{
					Term:   proto.Uint64(baseTerm),
					Vote:   proto.Uint64(desc.MemberID),
					Commit: proto.Uint64(baseIdx + 1),
				},
				Entries: []*pb.Entry{{
					Index: proto.Uint64(baseIdx + 1),
					Term:  proto.Uint64(baseTerm),
					Type:  &typ,
					Data:  []byte("shared-wal-child-" + string([]byte{'0' + byte(i)})),
				}},
			},
		}); err != nil {
			t.Fatalf("child %d Prepare: %v", i, err)
		}
		if _, err := sequencer.TrySubmit(&sub); err != nil {
			t.Fatalf("child %d TrySubmit: %v", i, err)
		}
		if _, err := sub.Wait(); err != nil {
			t.Fatalf("child %d Wait: %v", i, err)
		}
	}

	// Close adopted runtimes, sequencer, and NodeStore, then measure disk footprint.
	for _, adopted := range adopter.adopted {
		if err := adopted.Runtime.Close(); err != nil {
			t.Fatalf("adopted Runtime.Close: %v", err)
		}
	}
	if err := sequencer.Close(); err != nil {
		t.Fatalf("sequencer.Close: %v", err)
	}
	if err := nodeStore.Close(); err != nil {
		t.Fatalf("nodeStore.Close: %v", err)
	}

	sharedBytes := dirTotalBytes(t, nodeDir)

	// Measure standalone per-child WAL disk footprint for 2 children for comparison.
	standaloneDir := filepath.Join(t.TempDir(), "standalone-wals")
	if err := os.MkdirAll(standaloneDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i, fx := range children {
		walPath := filepath.Join(standaloneDir, "child-"+string([]byte{'0' + byte(i)})+".wal")
		wal, err := raftstore.Create(walPath, fx.target.WAL, nodeKey, raftstore.Bootstrap{
			TopologyRecoveryEpoch: fx.target.TopologyRecoveryEpoch,
			Snapshot:              expectedSnaps[i],
		}, raftstore.Options{})
		if err != nil {
			t.Fatalf("standalone raftstore.Create(%d): %v", i, err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("standalone wal.Close(%d): %v", i, err)
		}
	}
	standaloneBytes := dirTotalBytes(t, standaloneDir)
	t.Logf("Disk footprint for %d split children: shared NodeStore=%d bytes (%.2f MiB), standalone per-child WALs=%d bytes (%.2f MiB), savings=%.2f MiB (%.1f%%)",
		len(children),
		sharedBytes, float64(sharedBytes)/(1<<20),
		standaloneBytes, float64(standaloneBytes)/(1<<20),
		float64(standaloneBytes-sharedBytes)/(1<<20),
		100.0*float64(standaloneBytes-sharedBytes)/float64(standaloneBytes),
	)
	if sharedBytes >= standaloneBytes {
		t.Fatalf("expected shared NodeStore (%d bytes) < standalone per-child WALs (%d bytes)", sharedBytes, standaloneBytes)
	}

	// Reopen NodeStore (simulating crash recovery) and verify all split children recover intact.
	reopened, err := raftstore.OpenNodeStore(nodeDir, nodeID, nodeKey, nodeOpts)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer reopened.Close()

	descs, err := reopened.GroupDescriptors()
	if err != nil || len(descs) != len(children) {
		t.Fatalf("reopened GroupDescriptors = %d, %v", len(descs), err)
	}
	for i, fx := range children {
		group, ok := reopened.GroupByID(fx.target.WAL.GroupID)
		if !ok {
			t.Fatalf("child %d missing after NodeStore reopen", i)
		}
		gotSnap, err := group.Snapshot()
		if err != nil || !proto.Equal(gotSnap, expectedSnaps[i]) {
			t.Fatalf("child %d recovered snapshot mismatch: err=%v", i, err)
		}
		baseIdx := expectedSnaps[i].GetMetadata().GetIndex()
		hs, _, err := group.InitialState()
		if err != nil || hs.GetCommit() != baseIdx+1 {
			t.Fatalf("child %d recovered HardState = %+v, err=%v", i, hs, err)
		}
		entries, err := group.Entries(baseIdx+1, baseIdx+2, 1<<20)
		wantData := "shared-wal-child-" + string([]byte{'0' + byte(i)})
		if err != nil || len(entries) != 1 || string(entries[0].GetData()) != wantData {
			t.Fatalf("child %d recovered entries = %+v, err=%v", i, entries, err)
		}
	}
}

func TestLocalChildLifecycleSharedNodeStoreRollbackAndAbort(t *testing.T) {
	sibling := newStagedSplitChildFixture(t, 11)
	aborted := newStagedSplitChildFixture(t, 12)

	nodeDir := filepath.Join(t.TempDir(), "rollback-node-log")
	nodeID := raftstore.NodeIdentity{
		ClusterID:          sibling.target.WAL.ClusterID,
		ClusterIncarnation: sibling.target.WAL.ClusterIncarnation,
		NodeID:             [16]byte{0x88},
	}
	nodeKey := testSharedNodeKey()
	nodeOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        4,
		MaxGroups:          32,
	}
	nodeStore, err := raftstore.CreateNodeStore(nodeDir, nodeID, nodeKey, nil, nodeOpts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	sequencer, err := raftstore.NewNodeSubmissionSequencer(nodeStore, 32)
	if err != nil {
		_ = nodeStore.Close()
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}

	// Fully adopt sibling child into shared NodeStore.
	adopter := &recordingSplitChildAdopter{}
	siblingLC, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 sibling.stage,
		Database:              sibling.database,
		StaticBootstrap:       sibling.staticBootstrap,
		ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
		NodeStore:             nodeStore,
		NodeSequencer:         sequencer,
		WALIdentity:           sibling.target.WAL,
		WALKey:                nodeKey,
		TopologyRecoveryEpoch: sibling.target.TopologyRecoveryEpoch,
		Authority:             sibling.target.Authority,
		SQL:                   sibling.target.SQL,
		Adopter:               adopter,
	})
	if err != nil {
		t.Fatalf("sibling NewLocalChildLifecycle: %v", err)
	}
	if err := siblingLC.ExecuteActivateChild(sibling.plan, sibling.certificate); err != nil {
		t.Fatalf("sibling ExecuteActivateChild: %v", err)
	}
	if err := siblingLC.ExecuteCreateChildWAL(sibling.plan, sibling.certificate); err != nil {
		t.Fatalf("sibling ExecuteCreateChildWAL: %v", err)
	}
	if err := siblingLC.ExecuteAdoptChildRuntime(context.Background(), sibling.plan); err != nil {
		t.Fatalf("sibling ExecuteAdoptChildRuntime: %v", err)
	}
	siblingGroup, ok := nodeStore.GroupByID(sibling.target.WAL.GroupID)
	if !ok {
		t.Fatal("sibling missing from NodeStore")
	}
	siblingSnap, err := siblingGroup.Snapshot()
	if err != nil {
		t.Fatalf("sibling Snapshot: %v", err)
	}

	// Start aborted child: activate + register in shared NodeStore, then abort/rollback before adoption.
	abortedLC, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 aborted.stage,
		Database:              aborted.database,
		StaticBootstrap:       aborted.staticBootstrap,
		ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
		NodeStore:             nodeStore,
		NodeSequencer:         sequencer,
		WALIdentity:           aborted.target.WAL,
		WALKey:                nodeKey,
		TopologyRecoveryEpoch: aborted.target.TopologyRecoveryEpoch,
		Authority:             aborted.target.Authority,
		SQL:                   aborted.target.SQL,
		Adopter:               rejectingSplitChildAdopter{err: errors.New("abort before adoption")},
	})
	if err != nil {
		t.Fatalf("aborted NewLocalChildLifecycle: %v", err)
	}
	if err := abortedLC.ExecuteActivateChild(aborted.plan, aborted.certificate); err != nil {
		t.Fatalf("aborted ExecuteActivateChild: %v", err)
	}
	if err := abortedLC.ExecuteCreateChildWAL(aborted.plan, aborted.certificate); err != nil {
		t.Fatalf("aborted ExecuteCreateChildWAL: %v", err)
	}
	if _, ok := nodeStore.GroupByID(aborted.target.WAL.GroupID); !ok {
		t.Fatal("aborted child should be registered before rollback")
	}
	// Rollback/abort via Close() before adoption.
	if err := abortedLC.Close(); err != nil {
		t.Fatalf("aborted Close (rollback): %v", err)
	}
	if _, ok := nodeStore.GroupByID(aborted.target.WAL.GroupID); ok {
		t.Fatal("aborted child still registered in NodeStore after rollback Close")
	}
	descs, err := nodeStore.GroupDescriptors()
	if err != nil || len(descs) != 1 || descs[0].GroupID != sibling.target.WAL.GroupID {
		t.Fatalf("GroupDescriptors after rollback = %+v, %v", descs, err)
	}

	// Close runtime + NodeStore and reopen to verify rollback durability and sibling integrity.
	for _, adopted := range adopter.adopted {
		if err := adopted.Runtime.Close(); err != nil {
			t.Fatalf("sibling Runtime.Close: %v", err)
		}
	}
	if err := sequencer.Close(); err != nil {
		t.Fatalf("sequencer.Close: %v", err)
	}
	if err := nodeStore.Close(); err != nil {
		t.Fatalf("nodeStore.Close: %v", err)
	}

	reopened, err := raftstore.OpenNodeStore(nodeDir, nodeID, nodeKey, nodeOpts)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer reopened.Close()

	if _, ok := reopened.GroupByID(aborted.target.WAL.GroupID); ok {
		t.Fatal("aborted child reappeared after NodeStore reopen")
	}
	gotSibling, ok := reopened.GroupByID(sibling.target.WAL.GroupID)
	if !ok {
		t.Fatal("sibling missing after NodeStore reopen")
	}
	gotSnap, err := gotSibling.Snapshot()
	if err != nil || !proto.Equal(gotSnap, siblingSnap) {
		t.Fatalf("sibling snapshot corrupted after rollback + reopen: err=%v", err)
	}
}

func TestLocalChildLifecycleSharedNodeStoreValidation(t *testing.T) {
	plan, _, _, _ := testPlan(t)
	target, _ := plan.Target(1)

	nodeDir := filepath.Join(t.TempDir(), "val-node-log")
	nodeID := raftstore.NodeIdentity{
		ClusterID:          target.WAL.ClusterID,
		ClusterIncarnation: target.WAL.ClusterIncarnation,
		NodeID:             [16]byte{0x99},
	}
	nodeOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          16,
	}
	nodeStore, err := raftstore.CreateNodeStore(nodeDir, nodeID, testSharedNodeKey(), nil, nodeOpts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	defer nodeStore.Close()

	baseOpts := LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 new(clusterdriver.ReplicatedChildStage),
		Database:              new(sqldriver.Database),
		StaticBootstrap:       new(pb.Snapshot),
		NodeStore:             nodeStore,
		WALPath:               "", // empty WALPath must be allowed when NodeStore != nil
		WALIdentity:           target.WAL,
		TopologyRecoveryEpoch: target.TopologyRecoveryEpoch,
		Authority:             target.Authority,
		SQL:                   target.SQL,
		Adopter:               rejectingSplitChildAdopter{},
	}
	if _, err := NewLocalChildLifecycle(baseOpts); err != nil {
		t.Fatalf("empty WALPath with NodeStore should succeed, got %v", err)
	}

	// Wrong cluster identity must be rejected.
	wrongCluster := baseOpts
	wrongCluster.WALIdentity.ClusterID[0] ^= 0xff
	if _, err := NewLocalChildLifecycle(wrongCluster); !errors.Is(err, ErrRuntimeStore) {
		t.Fatalf("wrong cluster = %v, want ErrRuntimeStore", err)
	}

	// Relative WALPath when provided with NodeStore must still be rejected.
	relWAL := baseOpts
	relWAL.WALPath = "relative.wal"
	if _, err := NewLocalChildLifecycle(relWAL); !errors.Is(err, ErrRuntimeStore) {
		t.Fatalf("relative WALPath = %v, want ErrRuntimeStore", err)
	}

	// Sequencer without NodeStore must be rejected.
	seq, err := raftstore.NewNodeSubmissionSequencer(nodeStore, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer seq.Close()
	seqOnly := baseOpts
	seqOnly.NodeStore = nil
	seqOnly.NodeSequencer = seq
	seqOnly.WALPath = filepath.Join(t.TempDir(), "child.wal")
	if _, err := NewLocalChildLifecycle(seqOnly); !errors.Is(err, ErrRuntimeStore) {
		t.Fatalf("sequencer without NodeStore = %v, want ErrRuntimeStore", err)
	}

	// Child >= MaxSplitChildren must still be rejected.
	badChild := baseOpts
	badChild.Child = autosplit.MaxSplitChildren
	if _, err := NewLocalChildLifecycle(badChild); !errors.Is(err, ErrRuntimeStore) {
		t.Fatalf("bad child = %v, want ErrRuntimeStore", err)
	}
}

func TestLocalChildLifecycleSharedNodeStoreFailedAdoptRetiresCleanly(t *testing.T) {
	sibling := newStagedSplitChildFixture(t, 21)
	failing := newStagedSplitChildFixture(t, 22)

	nodeDir := filepath.Join(t.TempDir(), "failed-adopt-node-log")
	nodeID := raftstore.NodeIdentity{
		ClusterID:          sibling.target.WAL.ClusterID,
		ClusterIncarnation: sibling.target.WAL.ClusterIncarnation,
		NodeID:             [16]byte{0xaa},
	}
	nodeKey := testSharedNodeKey()
	nodeOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        4,
		MaxGroups:          32,
	}
	nodeStore, err := raftstore.CreateNodeStore(nodeDir, nodeID, nodeKey, nil, nodeOpts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	defer nodeStore.Close()
	sequencer, err := raftstore.NewNodeSubmissionSequencer(nodeStore, 32)
	if err != nil {
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}
	defer sequencer.Close()

	adopter := &recordingSplitChildAdopter{}
	siblingLC, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 sibling.stage,
		Database:              sibling.database,
		StaticBootstrap:       sibling.staticBootstrap,
		ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
		NodeStore:             nodeStore,
		NodeSequencer:         sequencer,
		WALIdentity:           sibling.target.WAL,
		WALKey:                nodeKey,
		TopologyRecoveryEpoch: sibling.target.TopologyRecoveryEpoch,
		Authority:             sibling.target.Authority,
		SQL:                   sibling.target.SQL,
		Adopter:               adopter,
	})
	if err != nil {
		t.Fatalf("sibling NewLocalChildLifecycle: %v", err)
	}
	if err := siblingLC.ExecuteActivateChild(sibling.plan, sibling.certificate); err != nil {
		t.Fatalf("sibling ExecuteActivateChild: %v", err)
	}
	if err := siblingLC.ExecuteCreateChildWAL(sibling.plan, sibling.certificate); err != nil {
		t.Fatalf("sibling ExecuteCreateChildWAL: %v", err)
	}
	if err := siblingLC.ExecuteAdoptChildRuntime(context.Background(), sibling.plan); err != nil {
		t.Fatalf("sibling ExecuteAdoptChildRuntime: %v", err)
	}
	defer func() {
		for _, adopted := range adopter.adopted {
			_ = adopted.Runtime.Close()
		}
	}()

	adoptErr := errors.New("injected adopt failure")
	failingLC, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 failing.stage,
		Database:              failing.database,
		StaticBootstrap:       failing.staticBootstrap,
		ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
		NodeStore:             nodeStore,
		NodeSequencer:         sequencer,
		WALIdentity:           failing.target.WAL,
		WALKey:                nodeKey,
		TopologyRecoveryEpoch: failing.target.TopologyRecoveryEpoch,
		Authority:             failing.target.Authority,
		SQL:                   failing.target.SQL,
		Adopter:               rejectingSplitChildAdopter{err: adoptErr},
	})
	if err != nil {
		t.Fatalf("failing NewLocalChildLifecycle: %v", err)
	}
	if err := failingLC.ExecuteActivateChild(failing.plan, failing.certificate); err != nil {
		t.Fatalf("failing ExecuteActivateChild: %v", err)
	}
	if err := failingLC.ExecuteCreateChildWAL(failing.plan, failing.certificate); err != nil {
		t.Fatalf("failing ExecuteCreateChildWAL: %v", err)
	}
	if err := failingLC.ExecuteAdoptChildRuntime(context.Background(), failing.plan); !errors.Is(err, adoptErr) {
		t.Fatalf("failing ExecuteAdoptChildRuntime = %v, want %v", err, adoptErr)
	}
	// Close after a failed adoption must succeed cleanly (no double-close) and retire the group.
	if err := failingLC.Close(); err != nil {
		t.Fatalf("failing Close after failed adoption: %v", err)
	}
	if _, ok := nodeStore.GroupByID(failing.target.WAL.GroupID); ok {
		t.Fatal("failed-adopt child still registered in NodeStore after Close")
	}
	if _, ok := nodeStore.GroupByID(sibling.target.WAL.GroupID); !ok {
		t.Fatal("sibling missing after failed-adopt rollback")
	}
}

func TestLocalChildLifecycleSharedNodeStoreReopenAfterIncarnationBump(t *testing.T) {
	fx := newStagedSplitChildFixture(t, 23)

	nodeDir := filepath.Join(t.TempDir(), "reopen-inc-node-log")
	nodeID := raftstore.NodeIdentity{
		ClusterID:          fx.target.WAL.ClusterID,
		ClusterIncarnation: fx.target.WAL.ClusterIncarnation,
		NodeID:             [16]byte{0xbb},
	}
	nodeKey := testSharedNodeKey()
	nodeOpts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   512,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        4,
		MaxGroups:          32,
	}
	nodeStore, err := raftstore.CreateNodeStore(nodeDir, nodeID, nodeKey, nil, nodeOpts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	defer nodeStore.Close()
	sequencer, err := raftstore.NewNodeSubmissionSequencer(nodeStore, 32)
	if err != nil {
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}
	defer sequencer.Close()

	// Activate and create the child group once.
	adopter := &recordingSplitChildAdopter{}
	lc, err := NewLocalChildLifecycle(LocalChildLifecycleOptions{
		Child:                 1,
		Stage:                 fx.stage,
		Database:              fx.database,
		StaticBootstrap:       fx.staticBootstrap,
		ArtifactOptions:       replicatedstate.SnapshotArtifactOptions{},
		NodeStore:             nodeStore,
		NodeSequencer:         sequencer,
		WALIdentity:           fx.target.WAL,
		WALKey:                nodeKey,
		TopologyRecoveryEpoch: fx.target.TopologyRecoveryEpoch,
		Authority:             fx.target.Authority,
		SQL:                   fx.target.SQL,
		Adopter:               adopter,
	})
	if err != nil {
		t.Fatalf("NewLocalChildLifecycle: %v", err)
	}
	if err := lc.ExecuteActivateChild(fx.plan, fx.certificate); err != nil {
		t.Fatalf("ExecuteActivateChild: %v", err)
	}
	if err := lc.ExecuteCreateChildWAL(fx.plan, fx.certificate); err != nil {
		t.Fatalf("ExecuteCreateChildWAL: %v", err)
	}
	group, ok := nodeStore.GroupByID(fx.target.WAL.GroupID)
	if !ok {
		t.Fatal("child group missing after ExecuteCreateChildWAL")
	}
	desc, err := group.Descriptor()
	if err != nil {
		t.Fatalf("Descriptor: %v", err)
	}
	// Simulate a crash after BeginIncarnations bumped NodeIncarnation > 1.
	var incSub raftstore.Submission
	if err := incSub.Initialize(); err != nil {
		t.Fatal(err)
	}
	if err := incSub.PrepareBeginIncarnations([]uint64{desc.LogKey}); err != nil {
		t.Fatal(err)
	}
	if _, err := sequencer.TrySubmit(&incSub); err != nil {
		t.Fatal(err)
	}
	if _, err := incSub.Wait(); err != nil {
		t.Fatal(err)
	}
	// Reset lc.nodeGroup to simulate a fresh lifecycle instance recovering after crash.
	lc.mu.Lock()
	lc.nodeGroup = nil
	lc.mu.Unlock()
	if err := lc.ExecuteCreateChildWAL(fx.plan, fx.certificate); err != nil {
		t.Fatalf("ExecuteCreateChildWAL recovery with bumped incarnation: %v", err)
	}
	if err := lc.ExecuteAdoptChildRuntime(context.Background(), fx.plan); err != nil {
		t.Fatalf("ExecuteAdoptChildRuntime after recovery: %v", err)
	}
	for _, adopted := range adopter.adopted {
		if err := adopted.Runtime.Close(); err != nil {
			t.Fatalf("Runtime.Close: %v", err)
		}
	}
}
