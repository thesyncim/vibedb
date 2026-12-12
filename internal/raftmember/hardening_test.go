package raftmember

import (
	"os"
	"path/filepath"
	gort "runtime"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftstore"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestNodeCheckpointIdleTicksUseZeroIOCheckpointIndex verifies that periodic
// checkpoint ticks on an idle node group consult GroupView.CheckpointIndex()
// without reading, decrypting, or unmarshaling the on-disk checkpoint file.
func TestNodeCheckpointIdleTicksUseZeroIOCheckpointIndex(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	legacy := testWALIdentity(47)
	var nodeID [16]byte
	copy(nodeID[:], []byte("runtime-node-047"))
	node := raftstore.NodeIdentity{
		ClusterID:          legacy.ClusterID,
		ClusterIncarnation: legacy.ClusterIncarnation,
		NodeID:             nodeID,
	}
	descriptor := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: testTopologyRecoveryEpoch,
		AllocationGeneration:  legacy.AllocationGeneration,
		MemberID:              legacy.MemberID,
		GroupID:               legacy.GroupID,
		ShardIncarnation:      legacy.ShardIncarnation,
		StoreID:               legacy.StoreID,
		Distribution:          legacy.Distribution,
		Shard:                 legacy.Shard,
	}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("raftmember-static-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &index,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{legacy.MemberID}},
		},
	}
	options := raftstore.NodeStoreOptions{
		MaxWaveBytes: 1 << 20, MaxSegmentEvents: 256, RecentWaves: 64,
		MaxEntriesPerGroup: 64, ReaderSlots: 1, MaxGroups: 8,
	}
	store, err := raftstore.CreateNodeStore(dir, node, testWALKey(),
		[]raftstore.NodeBootstrap{{Descriptor: descriptor, Snapshot: bootstrap}}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err = store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	group := store.Group(1)
	_, database, _ := prepareSQLRoot(t, legacy, "node-zero-io-tick")
	authority := testAuthorityProfile()
	base, err := BindPreparedNodeSQL(group, database, authority, "docs")
	skipIfStrictAllocationUnsupported(t, "bind node runtime SQL", err)
	if err != nil {
		t.Fatal(err)
	}
	apply, _, err := OpenPreparedNodeApply(group, database, authority, base, testApplyOptions())
	skipIfStrictAllocationUnsupported(t, "open node runtime apply", err)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	identity, err := RuntimeIdentityFromNodeGroup(group, apply)
	if err != nil {
		t.Fatal(err)
	}
	sequencer, err := raftstore.NewNodeSubmissionSequencer(store, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()
	persistence, err := BindNodeRuntimePersistence(store, sequencer, identity)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := AdoptNodeRuntime(persistence, database, apply)
	if err != nil {
		if runtime != nil {
			_ = runtime.Close()
		}
		t.Fatal(err)
	}
	defer runtime.Close()
	coordinator, err := NewNodeCheckpointCoordinator(sequencer, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer coordinator.Close()

	if err = runtime.ConfigureNodeCheckpointing(coordinator, NodeCheckpointOptions{IntervalTicks: 1}); err != nil {
		t.Fatal(err)
	}
	if err = runtime.Campaign(); err != nil {
		t.Fatal(err)
	}
	var workspace ReadyWorkspace
	drain := func() {
		for step := 0; step < 1000; step++ {
			result, driveErr := runtime.DriveReady(&workspace, func(OutboundMessage) error { return nil }, settleTestApplied)
			if driveErr != nil {
				t.Fatal(driveErr)
			}
			if runtime.pipelined.nodeSubmission {
				if _, waitErr := persistence.Wait(); waitErr != nil {
					t.Fatal(waitErr)
				}
				continue
			}
			if !result.Progressed() {
				return
			}
		}
	}
	drain()

	// Advance checkpoint to current Applied index first.
	wantApplied := apply.Applied()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err = runtime.Tick(); err != nil {
			t.Fatal(err)
		}
		drain()
		cpIdx, cpErr := group.CheckpointIndex()
		if cpErr != nil {
			t.Fatal(cpErr)
		}
		if cpIdx >= wantApplied {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint did not advance to %d (got %d)", wantApplied, cpIdx)
		}
		gort.Gosched()
	}

	// Reclaim any superseded checkpoint first, then move the active checkpoint
	// file aside; if idle checkpoint ticks still called Snapshot() instead of
	// CheckpointIndex(), Tick() would fail with os.ErrNotExist.
	if err := store.ReclaimCheckpoints(); err != nil {
		t.Fatal(err)
	}
	cpDir := filepath.Join(dir, "checkpoints")
	entries, err := os.ReadDir(cpDir)
	if err != nil {
		t.Fatal(err)
	}
	type movedFile struct{ src, dst string }
	var moved []movedFile
	backupDir := t.TempDir()
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), "0000000000000001-") && strings.HasSuffix(ent.Name(), ".chk") {
			src := filepath.Join(cpDir, ent.Name())
			dst := filepath.Join(backupDir, ent.Name())
			if err := os.Rename(src, dst); err != nil {
				if os.IsNotExist(err) {
					continue
				}
				t.Fatal(err)
			}
			moved = append(moved, movedFile{src: src, dst: dst})
		}
	}
	if len(moved) == 0 {
		t.Fatal("expected active group 1 checkpoint file on disk")
	}
	defer func() {
		for _, m := range moved {
			_ = os.Rename(m.dst, m.src)
		}
	}()

	// Run 10 idle checkpoint ticks: every tick must succeed with zero disk read.
	for i := 0; i < 10; i++ {
		if err = runtime.Tick(); err != nil {
			t.Fatalf("idle Tick %d attempted disk checkpoint read: %v", i, err)
		}
		drain()
	}
}

// TestRuntimeCloseCleansUpHandlesAndMemoryBudget verifies that Runtime.Close
// always closes its database and WAL and releases its nodemem Raft grant even
// when a sub-handle close fails or is already closed.
func TestRuntimeCloseCleansUpHandlesAndMemoryBudget(t *testing.T) {
	id := testWALIdentity(48)
	fixture := newRuntimeFixtureWithPipeline(t, 48, []uint64{id.MemberID}, testWALOptions(), false)
	runtime := fixture.runtime

	ledger := nodemem.NewLedger(nodemem.PlanFor(256 << 20))
	if ledger == nil {
		t.Fatal("nodemem.NewLedger returned nil")
	}
	grant, err := ledger.Raft.ReserveAtLeast(1<<20, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	runtime.memory = ledger
	runtime.memoryBaseGrant = grant

	if err := runtime.Close(); err != nil {
		t.Fatalf("Runtime.Close: %v", err)
	}
	if runtime.state != runtimeClosed || runtime.apply != nil || runtime.database != nil || runtime.wal != nil {
		t.Fatalf("Runtime.Close left uncleaned handles: state=%v apply=%v db=%v wal=%v",
			runtime.state, runtime.apply != nil, runtime.database != nil, runtime.wal != nil)
	}
	if used := ledger.Raft.Used(); used != 0 {
		t.Fatalf("Runtime.Close leaked Raft memory budget: used=%d, want 0", used)
	}
	// Closing a second time must be idempotent.
	if err := runtime.Close(); err != nil {
		t.Fatalf("second Runtime.Close: %v", err)
	}
}
