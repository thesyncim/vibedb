package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestRF3AdoptedReceiptWithoutStandaloneWALInNodeStoreMode(t *testing.T) {
	template := rf3ManifestSplitChildRegistry{Root: t.TempDir()}
	operation := [32]byte{0x42}
	paths, err := template.childPaths(operation, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(paths.Root, 0o700); err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(paths.Root, rf3ChildPrepareReceiptName)
	for _, path := range []string{receiptPath, paths.Database} {
		if err := os.WriteFile(path, []byte("node-store-child-fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Standalone mode (requireWAL=true) must reject missing child.wal.
	if _, err := readRF3AdoptedReceipt(template, operation, 1); err == nil {
		t.Fatal("readRF3AdoptedReceipt accepted missing child.wal when requireWAL=true")
	}
	// NodeStore mode (requireWAL=false) must accept missing child.wal.
	raw, err := readRF3AdoptedReceiptWithWALPolicy(template, operation, 1, false)
	if err != nil || string(raw) != "node-store-child-fixture" {
		t.Fatalf("readRF3AdoptedReceiptWithWALPolicy(requireWAL=false) = %q, %v", raw, err)
	}
	// Even in NodeStore mode, a symlink placed at paths.WAL must be rejected.
	target := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, paths.WAL); err != nil {
		t.Fatal(err)
	}
	if _, err := readRF3AdoptedReceiptWithWALPolicy(template, operation, 1, false); err == nil {
		t.Fatal("readRF3AdoptedReceiptWithWALPolicy accepted symlinked child.wal")
	}
}

func TestRF3NodeOwnerRecoversSharedNodeStoreSplitChildWithoutStandaloneWAL(t *testing.T) {
	root := t.TempDir()
	nodeDir := filepath.Join(root, "node-log")
	var material [32]byte
	for i := range material {
		material[i] = byte(0x55 + i)
	}
	key := raftstore.Key{ID: "rf3-shared-key", Material: material, Wrapped: []byte("wrapped-rf3-shared")}
	nodeID := raftstore.NodeIdentity{
		ClusterID:          [16]byte{1},
		ClusterIncarnation: [16]byte{2},
		NodeID:             [16]byte{3},
	}
	opts := raftstore.NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          16,
	}

	store, err := raftstore.CreateNodeStore(nodeDir, nodeID, key, nil, opts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	owner, err := newRF3NodeOwner(store)
	if err != nil {
		_ = store.Close()
		t.Fatalf("newRF3NodeOwner: %v", err)
	}

	// Register a split child group directly into the shared NodeStore via sequencer
	// (no standalone child.wal, no node-bootstrap.pb).
	childDesc := raftstore.GroupDescriptor{
		TopologyRecoveryEpoch: 7,
		AllocationGeneration:  3,
		MemberID:              2,
		GroupID:               [16]byte{0x09, 0x08},
		ShardIncarnation:      [16]byte{0x04, 0x05},
		StoreID:               [16]byte{0x06, 0x07},
		Distribution:          "data",
		Shard:                 "child-1",
	}
	idx, term := uint64(47), uint64(19)
	childSnap := &pb.Snapshot{
		Data: []byte("shared-nodestore-split-child"),
		Metadata: &pb.SnapshotMetadata{
			Index:     &idx,
			Term:      &term,
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	var sub raftstore.Submission
	if err := sub.Initialize(); err != nil {
		t.Fatal(err)
	}
	if err := sub.PrepareRegisterGroupWithSnapshot(childDesc, childSnap); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.sequencer.TrySubmit(&sub); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	// Reopen NodeStore and verify rf3NodeOwner resolves the split child directly
	// from the shared NodeStore with exact binding and snapshot intact.
	reopenedStore, err := raftstore.OpenNodeStore(nodeDir, nodeID, key, opts)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	reopenedOwner, err := newRF3NodeOwner(reopenedStore)
	if err != nil {
		_ = reopenedStore.Close()
		t.Fatalf("reopened newRF3NodeOwner: %v", err)
	}
	defer reopenedOwner.Close()

	authority := sqldriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         1,
		SchemaGeneration:       1,
		RoutingVersion:         12,
		RouteGeneration:        20,
	}
	expectedBinding, err := raftmember.BindingForNewWAL(
		childDesc.Identity(nodeID), childDesc.TopologyRecoveryEpoch, authority,
	)
	if err != nil {
		t.Fatalf("BindingForNewWAL: %v", err)
	}
	group, err := reopenedOwner.group(expectedBinding)
	if err != nil {
		t.Fatalf("reopenedOwner.group: %v", err)
	}
	gotSnap, err := group.Snapshot()
	if err != nil || !proto.Equal(gotSnap, childSnap) {
		t.Fatalf("recovered snapshot mismatch: got=%+v err=%v", gotSnap, err)
	}
	if !bytes.Equal(gotSnap.GetData(), []byte("shared-nodestore-split-child")) {
		t.Fatalf("recovered snapshot data = %q", gotSnap.GetData())
	}
}
