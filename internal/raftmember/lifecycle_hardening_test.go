package raftmember

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestNodeCheckpointCoordinatorCloseReleasesWorkspace(t *testing.T) {
	legacy := testWALIdentity(99)
	var nodeID [16]byte
	copy(nodeID[:], []byte("runtime-node-099"))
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
		MaxWaveBytes:       1 << 20,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        1,
		MaxGroups:          8,
	}
	store, err := raftstore.CreateNodeStore(
		filepath.Join(t.TempDir(), "node"),
		node,
		testWALKey(),
		[]raftstore.NodeBootstrap{{Descriptor: descriptor, Snapshot: bootstrap}},
		options,
	)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	seq, err := raftstore.NewNodeSubmissionSequencer(store, 4)
	if err != nil {
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}
	defer func() { _ = seq.Close() }()

	coord, err := NewNodeCheckpointCoordinator(seq, 4)
	if err != nil {
		t.Fatalf("NewNodeCheckpointCoordinator: %v", err)
	}
	coord.SetCheckpointHold(func(uint64, uint64) bool { return false })
	if cap(coord.workspace) < replicatedstate.DefaultSnapshotArtifactChunkBytes {
		t.Fatalf("workspace cap = %d, want >= %d", cap(coord.workspace), replicatedstate.DefaultSnapshotArtifactChunkBytes)
	}
	if err := coord.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if coord.workspace != nil {
		t.Fatalf("workspace retained after Close (cap=%d)", cap(coord.workspace))
	}
	if coord.hold.Load() != nil {
		t.Fatalf("hold closure retained after Close")
	}
	if err := coord.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestStopWALGenerationReleasesWorkspace(t *testing.T) {
	var key raftstore.Key
	key.ID = "k1"
	key.Material[0] = 1
	rt := &Runtime{
		walGeneration: newWALGenerationDriver(WALGenerationDriverOptions{
			IntervalTicks: 10,
			Key:           key,
		}),
	}
	if cap(rt.walGeneration.workspace) < replicatedstate.DefaultSnapshotArtifactChunkBytes {
		t.Fatalf("workspace cap = %d, want >= %d", cap(rt.walGeneration.workspace), replicatedstate.DefaultSnapshotArtifactChunkBytes)
	}
	rt.stopWALGeneration()
	if rt.walGeneration.workspace != nil {
		t.Fatalf("workspace retained after stopWALGeneration (cap=%d)", cap(rt.walGeneration.workspace))
	}
}

func TestRuntimeCloseReleasesPendingAuthoritySlots(t *testing.T) {
	slot := raftauthority.TakeMessage(raftauthority.Message{Kind: raftauthority.MessageRequest})
	state := &runtimeAuthority{
		round:   new(raftauthority.AuthorityRound),
		renewal: new(raftauthority.AuthorityRound),
		queue:   make([]OutboundMessage, 0, 2),
	}
	state.outbound = append(state.queue[:0], OutboundMessage{
		Authority:     &slot.Message,
		AuthoritySlot: slot,
	})
	rt := &Runtime{
		authority: state,
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(state.outbound) != 0 {
		t.Fatalf("outbound authority messages retained after Close: %d", len(state.outbound))
	}
	if state.round != nil || state.renewal != nil {
		t.Fatalf("authority round/renewal retained after Close: round=%v renewal=%v", state.round != nil, state.renewal != nil)
	}
	if rt.authority == nil {
		t.Fatalf("runtime.authority unexpectedly cleared; post-close evidence must remain readable")
	}
}
