package raftstore

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// TestNodeCheckpointRefusalsNameTheStateAndSeparateSupersededFromInvalid
// pins the classification a node Runtime relies on: a checkpoint built from
// group state the store has moved past is ErrGroupSuperseded, never ErrInvalid,
// and nothing is written; a checkpoint that contradicts the durable log stays
// ErrInvalid, as does an incarnation on a fenced log key. Every refusal names the
// operation, the log key, and the state that refused it.
func TestNodeCheckpointRefusalsNameTheStateAndSeparateSupersededFromInvalid(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	options := NodeStoreOptions{MaxWaveBytes: 1 << 20, MaxSegmentEvents: 64, RecentWaves: 16, MaxEntriesPerGroup: 16, ReaderSlots: 1}
	retiring := testGroupDescriptor(20)
	store, err := CreateNodeStore(dir, testNodeIdentity(), testKey(), []NodeBootstrap{
		{Descriptor: testGroupDescriptor(10), Snapshot: nodeSnapshot(10, 1, 1)},
		{Descriptor: retiring, Snapshot: nodeSnapshot(20, 1, 1)},
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err = store.BeginIncarnations([]uint64{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err = store.Group(1).Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, HardState: hard(2, 4),
		Entries: []*pb.Entry{entry(2, 2, "a"), entry(3, 2, "b"), entry(4, 2, "c")}, MustSync: true}); err != nil {
		t.Fatal(err)
	}
	if err = store.publishGroupCheckpointSequenced(1, nodeSnapshot(10, 3, 2)); err != nil {
		t.Fatalf("checkpoint at 3: %v", err)
	}
	if err = store.RetireGroup(retiring.GroupID); err != nil {
		t.Fatal(err)
	}
	removed := nodeSnapshot(10, 4, 2)
	removed.Metadata.ConfState = &pb.ConfState{Voters: []uint64{2}}

	for _, tc := range []struct {
		name     string
		group    uint64
		snapshot *pb.Snapshot
		class    error
		state    string
	}{
		{"below published base", 1, nodeSnapshot(10, 2, 2), ErrGroupSuperseded, "below the published base 3/2"},
		{"local member removed", 1, removed, ErrGroupSuperseded, "excludes local member 1"},
		{"retired log key", 2, nodeSnapshot(20, 1, 1), ErrGroupSuperseded, "log key was retired"},
		{"above durable commit", 1, nodeSnapshot(10, 5, 2), ErrInvalid, "above the durable commit 4"},
		{"term contradicts log", 1, nodeSnapshot(10, 4, 3), ErrInvalid, "does not match the log"},
		{"unknown log key", 99, nodeSnapshot(10, 4, 2), ErrInvalid, "not registered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := store.publishGroupCheckpointSequenced(tc.group, tc.snapshot)
			if !errors.Is(err, tc.class) {
				t.Fatalf("error = %v, want %v", err, tc.class)
			}
			if tc.class == ErrGroupSuperseded && errors.Is(err, ErrInvalid) {
				t.Fatalf("superseded refusal is also ErrInvalid: %v", err)
			}
			for _, want := range []string{"publish group checkpoint", "log key", tc.state} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not name %q", err, want)
				}
			}
			snapshot, err := store.Group(1).Snapshot()
			if err != nil || snapshot.GetMetadata().GetIndex() != 3 {
				t.Fatalf("refused checkpoint moved the base: %v, %v", snapshot.GetMetadata(), err)
			}
		})
	}
	// A retired log key fences incarnations: that refusal stays invalid.
	if _, err = store.BeginIncarnations([]uint64{2}); !errors.Is(err, ErrInvalid) || errors.Is(err, ErrGroupSuperseded) ||
		!strings.Contains(err.Error(), "begin group incarnation: log key 2: log key was retired") {
		t.Fatalf("incarnation on retired log key = %v", err)
	}
}
