package raftmember

import (
	"path/filepath"
	gort "runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftstore"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestNodeCheckpointHoldDefersLogTruncation proves the hold is the only
// thing standing between a captured checkpoint and log truncation: while held
// the group's first index does not move past entries the holder has not
// released, and releasing it publishes the same checkpoint.
func TestNodeCheckpointHoldDefersLogTruncation(t *testing.T) {
	legacy := testWALIdentity(23)
	var nodeID [16]byte
	copy(nodeID[:], []byte("runtime-node-023"))
	node := raftstore.NodeIdentity{ClusterID: legacy.ClusterID, ClusterIncarnation: legacy.ClusterIncarnation, NodeID: nodeID}
	descriptor := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: testTopologyRecoveryEpoch, AllocationGeneration: legacy.AllocationGeneration,
		MemberID: legacy.MemberID, GroupID: legacy.GroupID, ShardIncarnation: legacy.ShardIncarnation,
		StoreID: legacy.StoreID, Distribution: legacy.Distribution, Shard: legacy.Shard,
	}
	index, term := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{Data: []byte("raftmember-static-bootstrap"), Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{legacy.MemberID}},
	}}
	options := raftstore.NodeStoreOptions{MaxWaveBytes: 1 << 20, MaxSegmentEvents: 256, RecentWaves: 64, MaxEntriesPerGroup: 64, ReaderSlots: 1, MaxGroups: 8}
	store, err := raftstore.CreateNodeStore(filepath.Join(t.TempDir(), "node"), node, testWALKey(),
		[]raftstore.NodeBootstrap{{Descriptor: descriptor, Snapshot: bootstrap}}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err = store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	group := store.Group(1)
	_, database, _ := prepareSQLRoot(t, legacy, "node-hold")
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

	var held atomic.Bool
	held.Store(true)
	var heldKey, heldIndex atomic.Uint64
	coordinator.SetCheckpointHold(func(logKey, checkpointIndex uint64) bool {
		heldKey.Store(logKey)
		heldIndex.Store(checkpointIndex)
		return held.Load()
	})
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
	wantCheckpoint := apply.Applied()
	if wantCheckpoint <= 1 {
		t.Fatalf("campaign did not advance applied index: %d", wantCheckpoint)
	}
	firstBefore, err := group.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}

	// Held: the capture is offered to the hold at its index and never published.
	deadline := time.Now().Add(10 * time.Second)
	for heldIndex.Load() < wantCheckpoint {
		if err = runtime.Tick(); err != nil {
			t.Fatal(err)
		}
		drain()
		if time.Now().After(deadline) {
			t.Fatalf("checkpoint never reached the hold: offered %d, want >= %d", heldIndex.Load(), wantCheckpoint)
		}
		gort.Gosched()
	}
	for range 50 {
		if err = runtime.Tick(); err != nil {
			t.Fatal(err)
		}
		drain()
	}
	if heldKey.Load() != persistence.group {
		t.Fatalf("hold saw log key %d, want %d", heldKey.Load(), persistence.group)
	}
	if first, err := group.FirstIndex(); err != nil || first != firstBefore {
		t.Fatalf("held checkpoint truncated the log: first=%d (was %d) err=%v", first, firstBefore, err)
	}
	if snap, err := group.Snapshot(); err != nil || snap.GetMetadata().GetIndex() >= wantCheckpoint {
		t.Fatalf("held checkpoint was published: index=%d err=%v", snap.GetMetadata().GetIndex(), err)
	}

	// Released: the pending capture publishes and truncates.
	held.Store(false)
	deadline = time.Now().Add(10 * time.Second)
	for {
		if err = runtime.Tick(); err != nil {
			t.Fatal(err)
		}
		drain()
		snap, snapErr := group.Snapshot()
		if snapErr != nil {
			t.Fatal(snapErr)
		}
		if snap.GetMetadata().GetIndex() >= wantCheckpoint {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("released checkpoint stayed at %d, want >= %d", snap.GetMetadata().GetIndex(), wantCheckpoint)
		}
		gort.Gosched()
	}
	if first, err := group.FirstIndex(); err != nil || first < wantCheckpoint+1 {
		t.Fatalf("released checkpoint did not truncate: first=%d err=%v", first, err)
	}
}

// The checkpoint path consults the hold on every pending attempt. With no hold
// installed (archiving disabled) and with a non-allocating hold it must not
// allocate.
func TestNodeCheckpointHoldCheckDoesNotAllocate(t *testing.T) {
	coordinator := &NodeCheckpointCoordinator{}
	if allocs := testing.AllocsPerRun(1000, func() { _ = coordinator.checkpointHeld(7, 100) }); allocs != 0 {
		t.Fatalf("unset hold check allocated %.1f times", allocs)
	}
	var floor atomic.Uint64
	floor.Store(50)
	coordinator.SetCheckpointHold(func(_ uint64, index uint64) bool { return index >= floor.Load() })
	if allocs := testing.AllocsPerRun(1000, func() { _ = coordinator.checkpointHeld(7, 100) }); allocs != 0 {
		t.Fatalf("installed hold check allocated %.1f times", allocs)
	}
	coordinator.SetCheckpointHold(nil)
	if coordinator.checkpointHeld(7, 100) {
		t.Fatal("removed hold still held")
	}
}
