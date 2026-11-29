package raftstore

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func testRetireKey() Key {
	var material [32]byte
	for i := range material {
		material[i] = byte(0x31 + i)
	}
	return Key{ID: "retire-test-key", Material: material, Wrapped: []byte("wrapped-retire-key")}
}

func testRetireHardState(term, vote, commit uint64) *pb.HardState {
	return &pb.HardState{
		Term:   proto.Uint64(term),
		Vote:   proto.Uint64(vote),
		Commit: proto.Uint64(commit),
	}
}

func testRetireEntry(index, term uint64, data string) *pb.Entry {
	typ := pb.EntryNormal
	return &pb.Entry{
		Index: proto.Uint64(index),
		Term:  proto.Uint64(term),
		Type:  &typ,
		Data:  []byte(data),
	}
}

func TestNodeStoreRetireGroupDurabilityAndCrashRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node-log")
	nodeID := testNodeIdentity()
	key := testRetireKey()
	opts := NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          16,
	}

	d1 := testGroupDescriptor(1)
	d2 := testGroupDescriptor(2)
	d3 := testGroupDescriptor(3)
	snap1 := nodeSnapshot(1, 5, 2)
	snap2 := nodeSnapshot(2, 10, 3)
	snap3 := nodeSnapshot(3, 15, 4)

	store, err := CreateNodeStore(dir, nodeID, key, []NodeBootstrap{{Descriptor: d1, Snapshot: snap1}}, opts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	inc1, err := store.BeginIncarnations([]uint64{1})
	if err != nil || len(inc1) != 1 {
		t.Fatalf("BeginIncarnations: %+v %v", inc1, err)
	}
	inc2, err := store.RegisterGroupWithSnapshot(d2, snap2)
	if err != nil {
		t.Fatalf("RegisterGroupWithSnapshot(d2): %v", err)
	}
	inc3, err := store.RegisterGroupWithSnapshot(d3, snap3)
	if err != nil {
		t.Fatalf("RegisterGroupWithSnapshot(d3): %v", err)
	}

	// Persist Raft entries & hard states on sibling groups 1 and 2.
	if err := store.PersistWave([]NodeReady{
		{
			GroupID: inc1[0].GroupID,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: inc1[0].Incarnation,
				ReadyID:         1,
				HardState:       testRetireHardState(2, 1, 6),
				Entries:         []*pb.Entry{testRetireEntry(6, 2, "sibling-1-entry")},
			},
		},
		{
			GroupID: inc2.GroupID,
			Batch: raftmodel.PersistBatch{
				NodeIncarnation: inc2.Incarnation,
				ReadyID:         1,
				HardState:       testRetireHardState(3, 2, 11),
				Entries:         []*pb.Entry{testRetireEntry(11, 3, "sibling-2-entry")},
			},
		},
	}); err != nil {
		t.Fatalf("PersistWave siblings: %v", err)
	}

	// Retire group 3 (rollback/abort).
	if err := store.RetireGroup(d3.GroupID); err != nil {
		t.Fatalf("RetireGroup(d3): %v", err)
	}
	// Idempotent second retire must succeed.
	if err := store.RetireGroup(d3.GroupID); err != nil {
		t.Fatalf("RetireGroup(d3) idempotent: %v", err)
	}
	if _, ok := store.GroupByID(d3.GroupID); ok {
		t.Fatal("retired group still returned by GroupByID")
	}
	descs, err := store.GroupDescriptors()
	if err != nil || len(descs) != 2 {
		t.Fatalf("GroupDescriptors after retire = %d, %v", len(descs), err)
	}
	// Stale write to retired group's old incarnation must be fenced.
	if err := store.PersistWave([]NodeReady{{
		GroupID: inc3.GroupID,
		Batch: raftmodel.PersistBatch{
			NodeIncarnation: inc3.Incarnation,
			ReadyID:         1,
			HardState:       testRetireHardState(4, 3, 16),
			Entries:         []*pb.Entry{testRetireEntry(16, 4, "stale-retired")},
		},
	}}); err == nil {
		t.Fatal("stale incarnation write to retired group succeeded")
	}
	// Minting a new incarnation or reading descriptor/identity on the retired LogKey must fail.
	if _, err := store.BeginIncarnations([]uint64{inc3.GroupID}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("BeginIncarnations on retired LogKey = %v, want ErrInvalid", err)
	}
	if _, err := store.Group(inc3.GroupID).Descriptor(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Group(retired).Descriptor() = %v, want ErrInvalid", err)
	}
	if _, err := store.Group(inc3.GroupID).NodeIdentity(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Group(retired).NodeIdentity() = %v, want ErrInvalid", err)
	}
	// Even a write claiming the bumped incarnation must be rejected for a retired LogKey.
	if err := store.PersistWave([]NodeReady{{
		GroupID: inc3.GroupID,
		Batch: raftmodel.PersistBatch{
			NodeIncarnation: inc3.Incarnation + 1,
			ReadyID:         1,
			HardState:       testRetireHardState(4, 3, 16),
			Entries:         []*pb.Entry{testRetireEntry(16, 4, "bumped-retired")},
		},
	}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("PersistWave with bumped incarnation on retired LogKey = %v, want ErrInvalid", err)
	}

	// Re-registering d3 after retirement must succeed cleanly (retry after rollback).
	inc3Retry, err := store.RegisterGroupWithSnapshot(d3, snap3)
	if err != nil {
		t.Fatalf("re-register d3 after retire: %v", err)
	}
	if inc3Retry.GroupID <= inc3.GroupID {
		t.Fatalf("expected new LogKey for re-registered d3: old=%d new=%d", inc3.GroupID, inc3Retry.GroupID)
	}
	if _, ok := store.GroupByID(d3.GroupID); !ok {
		t.Fatal("re-registered d3 missing from GroupByID")
	}
	// Retire d3 again and checkpoint descriptor catalog before crash/reopen.
	if err := store.RetireGroup(d3.GroupID); err != nil {
		t.Fatalf("RetireGroup(d3) second time: %v", err)
	}
	if err := store.CheckpointDescriptorCatalog(); err != nil {
		t.Fatalf("CheckpointDescriptorCatalog: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify retired group stays absent while siblings recover intact.
	reopened, err := OpenNodeStore(dir, nodeID, key, opts)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer reopened.Close()

	if _, ok := reopened.GroupByID(d3.GroupID); ok {
		t.Fatal("retired group reappeared after reopen")
	}
	if _, err := reopened.BeginIncarnations([]uint64{inc3.GroupID}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("reopened BeginIncarnations on retired LogKey = %v, want ErrInvalid", err)
	}
	if _, err := reopened.Group(inc3.GroupID).Descriptor(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("reopened Group(retired).Descriptor() = %v, want ErrInvalid", err)
	}
	descs, err = reopened.GroupDescriptors()
	if err != nil || len(descs) != 2 {
		t.Fatalf("GroupDescriptors after reopen = %d, %v", len(descs), err)
	}
	for _, check := range []struct {
		groupID [16]byte
		wantIdx uint64
		wantDat string
		snap    *pb.Snapshot
	}{
		{d1.GroupID, 6, "sibling-1-entry", snap1},
		{d2.GroupID, 11, "sibling-2-entry", snap2},
	} {
		g, ok := reopened.GroupByID(check.groupID)
		if !ok {
			t.Fatalf("sibling group %x missing after reopen", check.groupID)
		}
		hs, _, err := g.InitialState()
		if err != nil || hs.GetCommit() != check.wantIdx {
			t.Fatalf("sibling %x hard state = %+v, %v", check.groupID, hs, err)
		}
		entries, err := g.Entries(check.wantIdx, check.wantIdx+1, 1<<20)
		if err != nil || len(entries) != 1 || string(entries[0].GetData()) != check.wantDat {
			t.Fatalf("sibling %x entries = %+v, %v", check.groupID, entries, err)
		}
		gotSnap, err := g.Snapshot()
		if err != nil || !proto.Equal(gotSnap, check.snap) {
			t.Fatalf("sibling %x snapshot mismatch: err=%v", check.groupID, err)
		}
	}
}

func TestNodeStoreSequencedRetireGroup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node-log")
	nodeID := testNodeIdentity()
	key := testRetireKey()
	opts := NodeStoreOptions{
		SegmentBytes:       2 << 20,
		MaxWaveBytes:       256 << 10,
		MaxSegmentEvents:   256,
		RecentWaves:        64,
		MaxEntriesPerGroup: 64,
		ReaderSlots:        2,
		MaxGroups:          16,
	}

	d1 := testGroupDescriptor(1)
	d2 := testGroupDescriptor(2)
	snap1 := nodeSnapshot(1, 5, 2)
	snap2 := nodeSnapshot(2, 10, 3)

	store, err := CreateNodeStore(dir, nodeID, key, []NodeBootstrap{{Descriptor: d1, Snapshot: snap1}}, opts)
	if err != nil {
		t.Fatalf("CreateNodeStore: %v", err)
	}
	seq, err := NewNodeSubmissionSequencer(store, 16)
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewNodeSubmissionSequencer: %v", err)
	}

	// Direct RetireGroup must be rejected while sequencer owns store.
	if err := store.RetireGroup(d1.GroupID); !errors.Is(err, ErrSequencerActive) {
		t.Fatalf("direct RetireGroup while sequenced = %v, want ErrSequencerActive", err)
	}

	var reg Submission
	if err := reg.Initialize(); err != nil {
		t.Fatal(err)
	}
	if err := reg.PrepareRegisterGroupWithSnapshot(d2, snap2); err != nil {
		t.Fatal(err)
	}
	if _, err := seq.TrySubmit(&reg); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.GroupByID(d2.GroupID); !ok {
		t.Fatal("d2 not registered")
	}

	var retire Submission
	if err := retire.Initialize(); err != nil {
		t.Fatal(err)
	}
	if err := retire.PrepareRetireGroup(d2.GroupID); err != nil {
		t.Fatal(err)
	}
	if _, err := seq.TrySubmit(&retire); err != nil {
		t.Fatal(err)
	}
	if _, err := retire.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.GroupByID(d2.GroupID); ok {
		t.Fatal("d2 still present after sequenced retirement")
	}

	if err := seq.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenNodeStore(dir, nodeID, key, opts)
	if err != nil {
		t.Fatalf("OpenNodeStore: %v", err)
	}
	defer reopened.Close()
	if _, ok := reopened.GroupByID(d2.GroupID); ok {
		t.Fatal("retired d2 reappeared after reopen")
	}
	if _, ok := reopened.GroupByID(d1.GroupID); !ok {
		t.Fatal("sibling d1 missing after reopen")
	}
}
