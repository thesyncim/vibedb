package pitr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

func newTestPITRMachine(t testing.TB) (*replicatedstate.Machine, replicatedstate.Binding, *durable.Collection) {
	t.Helper()
	dir := t.TempDir()
	openCol := func(name string, opts durable.Options) *durable.Collection {
		f, err := os.OpenFile(filepath.Join(dir, name+".vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		col, err := durable.Create(f, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = col.Close() })
		return col
	}
	sysOpts := durable.Options{
		OpaqueValues:      true,
		MaxDocumentBytes:  1 << 20,
		MaxBatchDocuments: 256,
		MaxBatchBytes:     8 << 20,
	}
	userOpts := durable.Options{}
	sysCol := openCol("system", sysOpts)
	userCol := openCol("user", userOpts)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })

	binding := replicatedstate.Binding{
		ClusterID:              replication.ID128{1},
		ClusterIncarnation:     replication.ID128{2},
		TopologyRecoveryEpoch:  1,
		GroupID:                replication.ID128{3},
		ShardIncarnation:       replication.ID128{4},
		Distribution:           "users",
		Shard:                  "s0",
		AllocationGeneration:   1,
		OwnershipEpoch:         1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		SchemaGeneration:       1,
		OwnedRange:             distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	bootIndex, bootTerm := uint64(1), uint64(1)
	bootstrap := &pb.Snapshot{
		Data: []byte("pitr-test-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &bootIndex,
			Term:  &bootTerm,
			ConfState: &pb.ConfState{
				Voters: []uint64{1},
			},
		},
	}
	targetOf := func(col *durable.Collection) replicatedstate.CollectionTarget {
		return replicatedstate.CollectionTarget{
			Collection: col,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits: replicatedstate.CollectionLimits{
				MaxKeyBytes:          col.MaxKeyBytes(),
				MaxDocumentBytes:     col.MaxDocumentBytes(),
				MaxDistinctMutations: col.MaxBatchDocuments(),
				MaxBatchBytes:        col.MaxBatchBytes(),
			},
		}
	}
	opts := replicatedstate.Options{
		TxnLimits: durable.TxnLimits{
			MaxCollections: 2,
			MaxDocuments:   userCol.MaxBatchDocuments() + sysCol.MaxBatchDocuments(),
			MaxBytes:       int64(userCol.MaxBatchBytes() + sysCol.MaxBatchBytes()),
		},
		MaxSessions: 64,
		RetryWindow: 8,
	}
	machine, err := replicatedstate.Open(
		binding, bootstrap, targetOf(sysCol),
		replicatedstate.UserCollection{Name: "docs", Target: userColTarget(targetOf(userCol))},
		log, opts,
	)
	if err != nil {
		t.Fatalf("Open machine: %v", err)
	}
	if _, err := machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	return machine, binding, userCol
}

type pitrAcceptAllValidator struct{}

func (pitrAcceptAllValidator) ValidatePut(_, _ []byte) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func (pitrAcceptAllValidator) ValidateDelete(_, _ []byte, _ bool) replicatedstate.MutationValidation {
	return replicatedstate.MutationValidationAccept
}

func userColTarget(t replicatedstate.CollectionTarget) replicatedstate.CollectionTarget {
	t.Validation = replicatedstate.ValidationDeterministicMutation
	t.ValidationDigest = sha256.Sum256([]byte("pitr-test-validator"))
	t.Validator = pitrAcceptAllValidator{}
	return t
}

func pitrTestSessionOpenCommand(t testing.TB, binding replicatedstate.Binding) []byte {
	t.Helper()
	cmd := replication.Command{
		Kind:                   replication.CommandSessionOpen,
		ClusterID:              binding.ClusterID,
		ClusterIncarnation:     binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  binding.TopologyRecoveryEpoch,
		GroupID:                binding.GroupID,
		ShardIncarnation:       binding.ShardIncarnation,
		ReplicaSetVersion:      1,
		Distribution:           binding.Distribution,
		Shard:                  binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		OwnershipEpoch:         binding.OwnershipEpoch,
		RoutingVersion:         binding.RoutingVersion,
		RouteGeneration:        binding.RouteGeneration,
		ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch:        binding.ProtectionEpoch,
		SchemaGeneration:       binding.SchemaGeneration,
		ClientID:               replication.ID128{0xaa},
		ClientEpoch:            0,
		ClientSequence:         1,
		NextDeadlineUnixNano:   2_000_000_000_000_000_000,
		Tenant:                 []byte("tenant-a"),
		Fingerprint:            sha256.Sum256([]byte("pitr-test-session-open")),
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatalf("AppendCommand(session open): %v", err)
	}
	return raw
}

func pitrTestMutationCommand(t testing.TB, binding replicatedstate.Binding, epoch, seq uint64, muts ...replication.Mutation) []byte {
	t.Helper()
	cmd := replication.Command{
		Kind:                   replication.CommandMutationBatch,
		ClusterID:              binding.ClusterID,
		ClusterIncarnation:     binding.ClusterIncarnation,
		TopologyRecoveryEpoch:  binding.TopologyRecoveryEpoch,
		GroupID:                binding.GroupID,
		ShardIncarnation:       binding.ShardIncarnation,
		ReplicaSetVersion:      1,
		Distribution:           binding.Distribution,
		Shard:                  binding.Shard,
		AllocationGeneration:   binding.AllocationGeneration,
		OwnershipEpoch:         binding.OwnershipEpoch,
		RoutingVersion:         binding.RoutingVersion,
		RouteGeneration:        binding.RouteGeneration,
		ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch:        binding.ProtectionEpoch,
		SchemaGeneration:       binding.SchemaGeneration,
		ClientID:               replication.ID128{0xaa},
		ClientEpoch:            epoch,
		ClientSequence:         seq,
		Tenant:                 []byte("tenant-a"),
		Fingerprint:            sha256.Sum256([]byte{byte(seq), 0x55}),
		Batches:                []replication.RelationMutationBatch{{Relation: 1, Mutations: muts}},
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	return raw
}

func TestReplayArchiveIntoReplicatedStateMachinePointInTime(t *testing.T) {
	ctx := context.Background()
	refMachine, binding, refUser := newTestPITRMachine(t)

	baseTS := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).UnixNano()
	// Session opens at Raft index 2 (ClientEpoch = 2), followed by mutations at 3, 4, 5, and bad write at 6.
	entries := []struct {
		index uint64
		ts    int64
		data  []byte
	}{
		{
			index: 2,
			ts:    baseTS + int64(500*time.Millisecond),
			data:  pitrTestSessionOpenCommand(t, binding),
		},
		{
			index: 3,
			ts:    baseTS + int64(1*time.Second),
			data: pitrTestMutationCommand(t, binding, 2, 2,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("user:1"), Value: []byte(`{"name":"alice"}`)}),
		},
		{
			index: 4,
			ts:    baseTS + int64(2*time.Second),
			data: pitrTestMutationCommand(t, binding, 2, 3,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("user:2"), Value: []byte(`{"name":"bob"}`)}),
		},
		{
			index: 5,
			ts:    baseTS + int64(3*time.Second),
			data: pitrTestMutationCommand(t, binding, 2, 4,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("user:3"), Value: []byte(`{"name":"carol"}`)}),
		},
		{
			// Bad write / accidental drop at index 6 that PITR must stop before!
			index: 6,
			ts:    baseTS + int64(4*time.Second),
			data: pitrTestMutationCommand(t, binding, 2, 5,
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("user:1")},
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("user:2"), Value: []byte(`{"name":"CORRUPTED"}`)}),
		},
	}

	// Drive reference machine through index 5 (exact state before the bad write).
	for _, e := range entries[:4] {
		meta := raftmodel.ApplyMeta{
			Index: e.index,
			Term:  1,
			Type:  pb.EntryNormal,
			Stamp: raftmodel.EntryStamp{Wall: e.ts, Form: raftmodel.EntryStampAbsolute},
		}
		if _, err := refMachine.ApplyNormal(meta, e.data); err != nil {
			t.Fatalf("ref ApplyNormal(%d): %v", e.index, err)
		}
	}

	// Archive all 5 entries into a FileStore VPIT archive.
	archiveDir := t.TempDir()
	store, err := NewFileStore(archiveDir)
	if err != nil {
		t.Fatal(err)
	}
	archiver := NewArchiver(store)
	enc := NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, DefaultCompression)
	for i, e := range entries {
		if err := enc.AppendRecord(WALRecord{
			LSN:               uint64(i + 1),
			TimestampUnixNano: e.ts,
			Kind:              RecordPut,
			Key:               EntryKey("group-users-s0", e.index),
			Value:             e.data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	segRaw, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, segRaw); err != nil {
		t.Fatal(err)
	}

	// 1. Restore by --until-index=5 into a fresh Machine and verify deterministic bit-for-bit match!
	targetByIndex, _, userByIndex := newTestPITRMachine(t)
	resIdx, err := RestoreToPointInTime(ctx, store, RestoreOptions{
		Group:      "group-users-s0",
		UntilIndex: 5,
		Machine:    targetByIndex,
	})
	if err != nil {
		t.Fatalf("RestoreToPointInTime(untilIndex=5): %v", err)
	}
	if resIdx.Replay.AppliedCount != 4 || resIdx.Replay.FirstIndex != 2 || resIdx.Replay.FinalIndex != 5 ||
		resIdx.Replay.FinalTimestampUnixNano != entries[3].ts {
		t.Fatalf("unexpected replay result: %+v", resIdx.Replay)
	}
	refPub := refMachine.Published()
	idxPub := targetByIndex.Published()
	if idxPub.Applied != refPub.Applied || idxPub.DataChainDigest != refPub.DataChainDigest {
		t.Fatalf("deterministic state mismatch: got applied=%d digest=%x, want applied=%d digest=%x",
			idxPub.Applied, idxPub.DataChainDigest[:8],
			refPub.Applied, refPub.DataChainDigest[:8])
	}
	if got, found, err := userByIndex.AppendRaw(nil, []byte("user:1")); err != nil || !found || string(got) != `{"name":"alice"}` {
		t.Fatalf("user:1 after PITR = (%q, %v, %v)", got, found, err)
	}
	if got, found, err := userByIndex.AppendRaw(nil, []byte("user:2")); err != nil || !found || string(got) != `{"name":"bob"}` {
		t.Fatalf("user:2 after PITR = (%q, %v, %v)", got, found, err)
	}
	if userByIndex.Len() != refUser.Len() {
		t.Fatalf("restored collection len=%d, want %d", userByIndex.Len(), refUser.Len())
	}

	// 2. Restore by --until-time (exactly entries[3].ts) into another fresh Machine -> exact same state!
	targetByTime, _, _ := newTestPITRMachine(t)
	resTime, err := RestoreToPointInTime(ctx, store, RestoreOptions{
		Group:             "group-users-s0",
		UntilTimeUnixNano: entries[3].ts,
		Machine:           targetByTime,
	})
	if err != nil {
		t.Fatalf("RestoreToPointInTime(untilTime): %v", err)
	}
	timePub := targetByTime.Published()
	if resTime.Replay.AppliedCount != 4 || resTime.Replay.FinalIndex != 5 ||
		timePub.DataChainDigest != refPub.DataChainDigest {
		t.Fatalf("time-bounded restore mismatch: res=%+v digest=%x want=%x",
			resTime.Replay, timePub.DataChainDigest[:8], refPub.DataChainDigest[:8])
	}
}

func TestReplayArchiveGapRejectionAndBoundedBeforeGap(t *testing.T) {
	ctx := context.Background()
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	archiver := NewArchiver(store)
	baseTS := time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC).UnixNano()

	enc := NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, DefaultCompression)
	records := []WALRecord{
		{LSN: 1, TimestampUnixNano: baseTS + 1000, Kind: RecordPut, Key: EntryKey("g1", 2), Value: []byte("e2")},
		{LSN: 2, TimestampUnixNano: baseTS + 2000, Kind: RecordPut, Key: EntryKey("g1", 3), Value: []byte("e3")},
		{LSN: 3, TimestampUnixNano: baseTS + 3000, Kind: RecordPut, Key: EntryKey("g1", 4), Value: []byte("e4")},
		{LSN: 4, TimestampUnixNano: baseTS + 4000, Kind: RecordGap, Key: GapKey("g1"), Value: EncodeGap(5, 6)},
		{LSN: 5, TimestampUnixNano: baseTS + 5000, Kind: RecordPut, Key: EntryKey("g1", 7), Value: []byte("e7")},
	}
	for _, r := range records {
		if err := enc.AppendRecord(r); err != nil {
			t.Fatal(err)
		}
	}
	seg, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg); err != nil {
		t.Fatal(err)
	}

	// 1. Unbounded replay MUST reject the unbridged gap with ErrArchiveGap without invoking sink!
	var applied []uint64
	sink := RestoreSinkFunc(func(_ context.Context, e ArchivedEntry) error {
		applied = append(applied, e.Index)
		return nil
	})
	if _, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1"}, sink); !errors.Is(err, ErrArchiveGap) {
		t.Fatalf("unbounded replay err = %v, want ErrArchiveGap", err)
	}
	if len(applied) != 0 {
		t.Fatalf("failed gap validation must not apply any entries, got %v", applied)
	}

	// 2. Bounded AFTER the gap (UntilIndex=7) MUST reject with ErrArchiveGap!
	if _, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1", UntilIndex: 7}, sink); !errors.Is(err, ErrArchiveGap) {
		t.Fatalf("post-gap replay err = %v, want ErrArchiveGap", err)
	}

	// 3. Explicitly bounded BEFORE the gap (UntilIndex=4) MUST succeed cleanly!
	res, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1", UntilIndex: 4}, sink)
	if err != nil {
		t.Fatalf("pre-gap UntilIndex=4 failed: %v", err)
	}
	if res.AppliedCount != 3 || res.FinalIndex != 4 || !res.StoppedBeforeGap {
		t.Fatalf("pre-gap result = %+v", res)
	}
	if len(applied) != 3 || applied[0] != 2 || applied[2] != 4 {
		t.Fatalf("applied indexes = %v, want [2 3 4]", applied)
	}

	// 4. Explicitly bounded BEFORE the gap by time (baseTS+3000) MUST succeed cleanly!
	applied = nil
	resTime, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1", UntilTimeUnixNano: baseTS + 3000}, sink)
	if err != nil {
		t.Fatalf("pre-gap UntilTime failed: %v", err)
	}
	if resTime.AppliedCount != 3 || resTime.FinalIndex != 4 || !resTime.StoppedBeforeGap {
		t.Fatalf("pre-gap time result = %+v", resTime)
	}
}

func TestReplayArchiveMultiGroupRequiresGroupSelection(t *testing.T) {
	ctx := context.Background()
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	archiver := NewArchiver(store)
	baseTS := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC).UnixNano()

	enc := NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, DefaultCompression)
	_ = enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: baseTS + 1, Kind: RecordPut, Key: EntryKey("gA", 2), Value: []byte("a2")})
	_ = enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: baseTS + 2, Kind: RecordPut, Key: EntryKey("gB", 2), Value: []byte("b2")})
	_ = enc.AppendRecord(WALRecord{LSN: 3, TimestampUnixNano: baseTS + 3, Kind: RecordPut, Key: EntryKey("gB", 3), Value: []byte("b3")})
	seg, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg); err != nil {
		t.Fatal(err)
	}

	noopSink := RestoreSinkFunc(func(context.Context, ArchivedEntry) error { return nil })
	if _, err := ReplayArchive(ctx, store, ReplayOptions{}, noopSink); !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("multi-group without Group err = %v, want ErrInvalidTarget", err)
	}

	var got []string
	res, err := ReplayArchive(ctx, store, ReplayOptions{Group: "gB"}, RestoreSinkFunc(func(_ context.Context, e ArchivedEntry) error {
		got = append(got, string(e.Data))
		return nil
	}))
	if err != nil {
		t.Fatalf("Group=gB replay: %v", err)
	}
	if res.AppliedCount != 2 || res.FinalIndex != 3 || len(got) != 2 || got[0] != "b2" || got[1] != "b3" {
		t.Fatalf("unexpected gB replay: res=%+v got=%v", res, got)
	}
}

type mutateOnSecondGetStore struct {
	ObjectStore
	mu        sync.Mutex
	targetKey string
	gets      map[string]int
}

func (s *mutateOnSecondGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.ObjectStore.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.gets[key]++
	count := s.gets[key]
	s.mu.Unlock()
	if key == s.targetKey && count == 2 && len(data) > 0 {
		tampered := append([]byte(nil), data...)
		tampered[len(tampered)-1] ^= 0xff
		return tampered, nil
	}
	return data, nil
}

func TestReplayArchiveStreamingFailBeforeApplyAndCutoffs(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	baseTS := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC).UnixNano()

	// Write 3 chained segments, 3 records each (Raft indexes 2..10, LSNs 1..9).
	var (
		prevSHA [32]byte
		segKeys []string
		lsn     uint64 = 1
		raftIdx uint64 = 2
	)
	for segID := uint64(1); segID <= 3; segID++ {
		enc := NewSegmentEncoder()
		enc.Reset(segID, prevSHA, DefaultCompression)
		for j := 0; j < 3; j++ {
			ts := baseTS + int64(lsn)*int64(time.Second)
			val := []byte(fmt.Sprintf("payload-idx-%d", raftIdx))
			if err := enc.AppendRecord(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: ts,
				Kind:              RecordPut,
				Key:               EntryKey("g1", raftIdx),
				Value:             val,
			}); err != nil {
				t.Fatalf("AppendRecord: %v", err)
			}
			lsn++
			raftIdx++
		}
		seg, sum, err := enc.Finalize()
		if err != nil {
			t.Fatalf("Finalize seg %d: %v", segID, err)
		}
		hdr, _, err := archiver.ArchiveWALSegment(ctx, seg)
		if err != nil {
			t.Fatalf("ArchiveWALSegment %d: %v", segID, err)
		}
		segKeys = append(segKeys, walSegmentObjectKey(hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID))
		prevSHA = sum
	}

	// 1. Mid-segment UntilIndex cutoff (index 6 lies inside segment 2: indexes 5,6,7).
	var gotIdx []uint64
	var gotData []string
	res, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1", UntilIndex: 6}, RestoreSinkFunc(func(_ context.Context, e ArchivedEntry) error {
		gotIdx = append(gotIdx, e.Index)
		gotData = append(gotData, string(e.Data))
		return nil
	}))
	if err != nil {
		t.Fatalf("UntilIndex=6 replay: %v", err)
	}
	if res.AppliedCount != 5 || res.FirstIndex != 2 || res.FinalIndex != 6 || res.FinalLSN != 5 {
		t.Fatalf("UntilIndex=6 result = %+v", res)
	}
	if len(gotIdx) != 5 || gotIdx[0] != 2 || gotIdx[4] != 6 || gotData[4] != "payload-idx-6" {
		t.Fatalf("UntilIndex=6 entries = %v %v", gotIdx, gotData)
	}

	// 2. Mid-segment UntilTimeUnixNano cutoff (LSN 4 -> index 5).
	gotIdx = nil
	resTime, err := ReplayArchive(ctx, store, ReplayOptions{
		Group:             "g1",
		UntilTimeUnixNano: baseTS + 4*int64(time.Second),
	}, RestoreSinkFunc(func(_ context.Context, e ArchivedEntry) error {
		gotIdx = append(gotIdx, e.Index)
		return nil
	}))
	if err != nil {
		t.Fatalf("UntilTime replay: %v", err)
	}
	if resTime.AppliedCount != 4 || resTime.FinalIndex != 5 || resTime.FinalLSN != 4 {
		t.Fatalf("UntilTime result = %+v", resTime)
	}

	// 3. Mutation between Pass 1 and Pass 2 must be caught via SHA-256 verification.
	mutStore := &mutateOnSecondGetStore{
		ObjectStore: store,
		targetKey:   segKeys[1],
		gets:        map[string]int{},
	}
	if _, err := ReplayArchive(ctx, mutStore, ReplayOptions{Group: "g1"}, RestoreSinkFunc(func(context.Context, ArchivedEntry) error {
		return nil
	})); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("mutated pass-2 segment err = %v, want ErrCorrupted", err)
	}

	// 4. Corrupting segment 3 must fail atomically in Pass 1 BEFORE applying a single entry!
	raw3, err := store.Get(ctx, segKeys[2])
	if err != nil {
		t.Fatal(err)
	}
	corrupt3 := append([]byte(nil), raw3...)
	corrupt3[len(corrupt3)-1] ^= 0xff
	if err := store.Put(ctx, segKeys[2], corrupt3); err != nil {
		t.Fatal(err)
	}
	appliedCalls := 0
	if _, err := ReplayArchive(ctx, store, ReplayOptions{Group: "g1"}, RestoreSinkFunc(func(context.Context, ArchivedEntry) error {
		appliedCalls++
		return nil
	})); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("corrupt segment 3 err = %v, want ErrCorrupted", err)
	}
	if appliedCalls != 0 {
		t.Fatalf("corrupt later segment applied %d entries before failing, want 0 (fail-before-apply)", appliedCalls)
	}
}

func pitrTestMinimalBinding() replicatedstate.Binding {
	return replicatedstate.Binding{
		ClusterID:              replication.ID128{1},
		ClusterIncarnation:     replication.ID128{2},
		TopologyRecoveryEpoch:  1,
		GroupID:                replication.ID128{3},
		ShardIncarnation:       replication.ID128{4},
		Distribution:           "users",
		Shard:                  "s0",
		AllocationGeneration:   1,
		OwnershipEpoch:         1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		SchemaGeneration:       1,
	}
}

type countingGetStore struct {
	ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func (s *countingGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.gets[key]++
	s.mu.Unlock()
	return s.ObjectStore.Get(ctx, key)
}

func TestRestoreToPointInTimeSinglePassNoDoubleDownload(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	archiver := NewArchiver(mem)
	binding := pitrTestMinimalBinding()
	baseTS := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC).UnixNano()

	var (
		prevSHA [32]byte
		segKeys []string
		lsn     uint64
		raftIdx uint64 = 1
	)
	enc := NewSegmentEncoder()
	for segID := uint64(1); segID <= 5; segID++ {
		enc.Reset(segID, prevSHA, DefaultCompression)
		for j := 0; j < 4; j++ {
			lsn++
			raftIdx++
			cmd := pitrTestMutationCommand(t, binding, 1, lsn,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("k-%03d", raftIdx)),
					Value: []byte(fmt.Sprintf("v-%03d", raftIdx)),
				})
			if err := enc.AppendRecord(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: baseTS + int64(lsn)*int64(time.Millisecond),
				Kind:              RecordPut,
				Key:               EntryKey("g1", raftIdx),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, sum, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		hdr, _, err := archiver.ArchiveWALSegment(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		segKeys = append(segKeys, walSegmentObjectKey(hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID))
		prevSHA = sum
	}

	counting := &countingGetStore{ObjectStore: mem, gets: make(map[string]int)}
	outDir := filepath.Join(t.TempDir(), "single-pass-out")
	res, err := RestoreToPointInTime(ctx, counting, RestoreOptions{
		Group:     "g1",
		OutputDir: outDir,
	})
	if err != nil {
		t.Fatalf("RestoreToPointInTime(OutputDir): %v", err)
	}
	if res.Replay.AppliedCount != 20 || res.RestoredKeys != 20 {
		t.Fatalf("unexpected restore result: %+v", res)
	}
	for _, key := range segKeys {
		if got := counting.gets[key]; got != 1 {
			t.Fatalf("segment %q downloaded %d times, want 1 (single-pass OutputDir restore)", key, got)
		}
	}

	// Corrupt the last segment -> single-pass OutputDir restore MUST fail closed and leave no artifacts!
	rawLast, err := mem.Get(ctx, segKeys[len(segKeys)-1])
	if err != nil {
		t.Fatal(err)
	}
	corruptLast := append([]byte(nil), rawLast...)
	corruptLast[len(corruptLast)-1] ^= 0xFF
	if err := mem.Put(ctx, segKeys[len(segKeys)-1], corruptLast); err != nil {
		t.Fatal(err)
	}

	failOut := filepath.Join(t.TempDir(), "fail-closed-out")
	if _, err := RestoreToPointInTime(ctx, mem, RestoreOptions{
		Group:     "g1",
		OutputDir: failOut,
	}); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("corrupt last segment err = %v, want ErrCorrupted", err)
	}
	if _, statErr := os.Stat(failOut); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected failed OutputDir %q not to exist, statErr=%v", failOut, statErr)
	}
}

func TestRestoreToPointInTimeChunkedAndOver64MiB(t *testing.T) {
	t.Run("SmallChunkThresholdAndValidation", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		binding := pitrTestMinimalBinding()
		baseTS := time.Date(2026, 7, 1, 11, 0, 0, 0, time.UTC).UnixNano()

		enc := NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, DefaultCompression)
		const total = 24
		for i := uint64(1); i <= total; i++ {
			cmd := pitrTestMutationCommand(t, binding, 1, i,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("item/%04d", i)),
					Value: bytes.Repeat([]byte(fmt.Sprintf("val-%04d-", i)), 16),
				})
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: baseTS + int64(i)*int64(time.Millisecond),
				Kind:              RecordPut,
				Key:               EntryKey("g1", i+1),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}

		// Reject MaxOutputSegmentBytes exceeding decoder limit fail-closed.
		if _, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:                 "g1",
			OutputDir:             filepath.Join(t.TempDir(), "too-large"),
			MaxOutputSegmentBytes: DefaultMaxDecompressedSize + 1,
		}); !errors.Is(err, ErrInvalidTarget) {
			t.Fatalf("oversized MaxOutputSegmentBytes err = %v, want ErrInvalidTarget", err)
		}

		outDir := filepath.Join(t.TempDir(), "chunked-restore")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:                 "g1",
			OutputDir:             outDir,
			MaxOutputSegmentBytes: 1024,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(chunked): %v", err)
		}
		if res.ReplayedSegments < 3 || res.RestoredKeys != total {
			t.Fatalf("unexpected chunked restore result: segments=%d keys=%d", res.ReplayedSegments, res.RestoredKeys)
		}

		var decoded uint64
		hdrs, finalSum, err := NewSegmentDecoder().DecodeFile(res.ReplayedSegmentPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("replayed LSN=%d, want %d", rec.LSN, decoded)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(replayed.vpit): %v", err)
		}
		if len(hdrs) != res.ReplayedSegments || decoded != total {
			t.Fatalf("DecodeFile: hdrs=%d decoded=%d, want %d/%d", len(hdrs), decoded, res.ReplayedSegments, total)
		}
		if gotSHA := hex.EncodeToString(finalSum[:]); gotSHA != res.ReplayedSHA256 {
			t.Fatalf("ReplayedSHA256 mismatch: result=%s decoded=%s", res.ReplayedSHA256, gotSHA)
		}

		rawManifest, err := os.ReadFile(res.ManifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var manifest RestoreManifest
		if err := vibejson.Unmarshal(rawManifest, &manifest); err != nil {
			t.Fatal(err)
		}
		if manifest.ReplayedSegments != res.ReplayedSegments || manifest.ReplayedSHA256 != res.ReplayedSHA256 {
			t.Fatalf("manifest mismatch: %+v", manifest)
		}
	})

	t.Run("Over64MiBDefaultChunkCap", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		binding := pitrTestMinimalBinding()
		baseTS := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC).UnixNano()

		// Archive 70 entries of ~1 MiB each (~70 MiB total uncompressed > 64 MiB DefaultMaxDecompressedSize)
		// rotating across 4 keys so restored.vdb also exercises arena flushing & same-key coalescing.
		const (
			segs        = 10
			recsPerSeg  = 7
			totalRecs   = segs * recsPerSeg
			payloadSize = 1 << 20
		)
		valBuf := bytes.Repeat([]byte("R"), payloadSize)
		enc := NewSegmentEncoder()
		var prevSHA [32]byte
		var lsn uint64
		for s := uint64(1); s <= segs; s++ {
			enc.Reset(s, prevSHA, CompressionLZ4)
			for j := 0; j < recsPerSeg; j++ {
				lsn++
				tag := byte(lsn)
				valBuf[0] = tag
				valBuf[len(valBuf)-1] = ^tag
				keyName := fmt.Sprintf("hot-key-%d", lsn%4)
				cmd := pitrTestMutationCommand(t, binding, 1, lsn,
					replication.Mutation{Kind: replication.MutationPut, Key: []byte(keyName), Value: valBuf})
				if err := enc.AppendRecord(WALRecord{
					LSN:               lsn,
					TimestampUnixNano: baseTS + int64(lsn)*int64(time.Millisecond),
					Kind:              RecordPut,
					Key:               EntryKey("g-large", lsn+1),
					Value:             cmd,
				}); err != nil {
					t.Fatal(err)
				}
			}
			raw, sum, err := enc.Finalize()
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
				t.Fatal(err)
			}
			prevSHA = sum
		}

		outDir := filepath.Join(t.TempDir(), "restore-over-64mib")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:     "g-large",
			OutputDir: outDir,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(>64 MiB): %v", err)
		}
		if res.ReplayedSegments < 3 || res.Replay.AppliedCount != totalRecs || res.RestoredKeys != 4 {
			t.Fatalf("unexpected >64 MiB restore result: segments=%d applied=%d keys=%d",
				res.ReplayedSegments, res.Replay.AppliedCount, res.RestoredKeys)
		}

		// Default SegmentDecoder (64 MiB cap) MUST decode all >64 MiB cleanly!
		var (
			decoded           uint64
			totalUncompressed uint64
		)
		hdrs, finalSum, err := NewSegmentDecoder().DecodeFile(res.ReplayedSegmentPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("LSN=%d, want %d", rec.LSN, decoded)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(>64 MiB replayed.vpit): %v", err)
		}
		if decoded != totalRecs || len(hdrs) != res.ReplayedSegments {
			t.Fatalf("decoded=%d hdrs=%d, want %d/%d", decoded, len(hdrs), totalRecs, res.ReplayedSegments)
		}
		if hex.EncodeToString(finalSum[:]) != res.ReplayedSHA256 {
			t.Fatalf("ReplayedSHA256 mismatch after >64 MiB decode")
		}
		for i, h := range hdrs {
			totalUncompressed += uint64(h.UncompressedLen)
			if int(h.UncompressedLen) > DefaultOutputSegmentBytes {
				t.Fatalf("chunk %d UncompressedLen=%d exceeds DefaultOutputSegmentBytes=%d",
					i, h.UncompressedLen, DefaultOutputSegmentBytes)
			}
		}
		if totalUncompressed <= DefaultMaxDecompressedSize {
			t.Fatalf("total uncompressed %d did not exceed DefaultMaxDecompressedSize %d",
				totalUncompressed, DefaultMaxDecompressedSize)
		}

		// Verify restored.vdb holds exact final values for all 4 rotating keys (LSNs 67..70).
		dbFile, err := os.OpenFile(res.RestoredDBPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dbFile.Close() }()
		col, err := durable.Open(dbFile, RestoredDBOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = col.Close() }()
		for lastLSN := uint64(totalRecs - 3); lastLSN <= totalRecs; lastLSN++ {
			k := []byte(fmt.Sprintf("hot-key-%d", lastLSN%4))
			got, found, err := col.AppendRaw(nil, k)
			if err != nil || !found || len(got) != payloadSize {
				t.Fatalf("key %q = (len=%d, found=%v, err=%v)", k, len(got), found, err)
			}
			tag := byte(lastLSN)
			if got[0] != tag || got[len(got)-1] != ^tag {
				t.Fatalf("key %q tag mismatch: got (%x,%x), want (%x,%x)", k, got[0], got[len(got)-1], tag, ^tag)
			}
		}
	})
}

func TestRestoreCollectionBatcherOrderingAcrossBoundaries(t *testing.T) {
	binding := pitrTestMinimalBinding()
	mkPut := func(seq uint64, k, v string) ArchivedEntry {
		return ArchivedEntry{
			Group: "g1", Index: seq, LSN: seq,
			Data: pitrTestMutationCommand(t, binding, 1, seq,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: []byte(v)}),
		}
	}
	mkDel := func(seq uint64, k string) ArchivedEntry {
		return ArchivedEntry{
			Group: "g1", Index: seq, LSN: seq,
			Data: pitrTestMutationCommand(t, binding, 1, seq,
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte(k)}),
		}
	}

	// Build a tricky sequence covering Put->Put->Delete->Put, Put->Delete, Delete->Put,
	// multi-mutation commands, and opaque entries across tiny batch limits (maxDocs=2, 3, 5).
	entries := []ArchivedEntry{
		mkPut(1, "alpha", "v1"),
		mkPut(2, "beta", "b1"),
		mkPut(3, "alpha", "v2"),       // overwrite across/within batch
		mkPut(4, "gamma", "g1"),       // triggers flush at maxDocs=2 or 3
		mkDel(5, "alpha"),             // delete key that may live on disk or in batch
		mkPut(6, "delta", "d1"),       // triggers flush
		mkPut(7, "alpha", "v3-final"), // re-insert after delete across batch boundary!
		mkDel(8, "beta"),              // delete key flushed in batch 1 -> must NOT survive
		mkDel(9, "never-existed"),     // delete absent key
		mkPut(10, "epsilon", "e1"),
		mkDel(11, "epsilon"), // put then delete -> must NOT survive
		{
			// Single command doing Put -> Delete -> Put on same key "zeta" + Delete "gamma"
			Group: "g1", Index: 12, LSN: 12,
			Data: pitrTestMutationCommand(t, binding, 1, 12,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("zeta"), Value: []byte("z1")},
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("zeta")},
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("zeta"), Value: []byte("z2")},
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("gamma")},
			),
		},
		{Group: "g1", Index: 13, LSN: 13, Data: []byte("opaque-raft-cmd")},
	}

	openTempCol := func(name string) (*durable.Collection, func()) {
		f, col, err := openStagedRestoreDB(filepath.Join(t.TempDir(), name+".vdb"))
		if err != nil {
			t.Fatal(err)
		}
		return col, func() {
			_ = col.Close()
			_ = f.Close()
		}
	}

	// Build reference collection via per-entry commits.
	refCol, closeRef := openTempCol("ref")
	defer closeRef()
	for _, e := range entries {
		if err := applyEntryToRestoredCollection(refCol, e); err != nil {
			t.Fatalf("ref apply %d: %v", e.Index, err)
		}
	}

	// Verify batched replay matches reference identically for every tiny batch size!
	for _, tc := range []struct {
		name     string
		maxDocs  int
		maxBytes int
	}{
		{"MaxDocs1", 1, 16 << 20},
		{"MaxDocs2", 2, 16 << 20},
		{"MaxDocs3", 3, 16 << 20},
		{"SmallMaxBytes", 1024, 32},
		{"DefaultLimits", 1024, 16 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, closeCol := openTempCol(tc.name)
			defer closeCol()
			batcher := newRestoreCollectionBatcherWithLimits(col, tc.maxDocs, tc.maxBytes)
			for _, e := range entries {
				if err := batcher.ApplyEntry(e); err != nil {
					t.Fatalf("batcher ApplyEntry(%d): %v", e.Index, err)
				}
			}
			if err := batcher.Flush(); err != nil {
				t.Fatalf("batcher Flush: %v", err)
			}

			if col.Len() != refCol.Len() {
				t.Fatalf("Len=%d, want %d", col.Len(), refCol.Len())
			}
			checkKeys := [][]byte{
				[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta"),
				[]byte("epsilon"), []byte("zeta"), []byte("never-existed"), EntryKey("g1", 13),
			}
			for _, k := range checkKeys {
				gotV, gotOK, err := col.AppendRaw(nil, k)
				if err != nil {
					t.Fatalf("col.AppendRaw(%q): %v", k, err)
				}
				wantV, wantOK, err := refCol.AppendRaw(nil, k)
				if err != nil {
					t.Fatalf("refCol.AppendRaw(%q): %v", k, err)
				}
				if gotOK != wantOK || !bytes.Equal(gotV, wantV) {
					t.Fatalf("key %q: got (%q, %v), want (%q, %v)", k, gotV, gotOK, wantV, wantOK)
				}
			}
			if tc.name == "DefaultLimits" && batcher.flushCount != 1 {
				t.Fatalf("DefaultLimits flushCount = %d, want 1", batcher.flushCount)
			}
		})
	}

	// End-to-end RestoreToPointInTime crossing multiple 1024-doc MaxBatchDocuments boundaries (2500 entries).
	t.Run("EndToEndMultiBatch2500Entries", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		baseTS := time.Date(2026, 7, 2, 10, 0, 0, 0, time.UTC).UnixNano()

		enc := NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, DefaultCompression)
		const total = 2500
		expected := make(map[string]string, 1500)
		for i := uint64(1); i <= total; i++ {
			var mut replication.Mutation
			switch {
			case i%5 == 0:
				// Delete a previously written key across batch boundaries.
				targetKey := fmt.Sprintf("row-%04d", i-1)
				mut = replication.Mutation{Kind: replication.MutationDelete, Key: []byte(targetKey)}
				delete(expected, targetKey)
			case i%7 == 0:
				// Overwrite a hot key repeatedly across all 3 batches.
				hotKey := "hot-counter"
				val := fmt.Sprintf("v-%d", i)
				mut = replication.Mutation{Kind: replication.MutationPut, Key: []byte(hotKey), Value: []byte(val)}
				expected[hotKey] = val
			default:
				k := fmt.Sprintf("row-%04d", i)
				v := fmt.Sprintf("val-%04d", i)
				mut = replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: []byte(v)}
				expected[k] = v
			}
			cmd := pitrTestMutationCommand(t, binding, 1, i, mut)
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: baseTS + int64(i)*int64(time.Microsecond),
				Kind:              RecordPut,
				Key:               EntryKey("g-batch", i+1),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(t.TempDir(), "restore-2500")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:     "g-batch",
			OutputDir: outDir,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(2500): %v", err)
		}
		if res.Replay.AppliedCount != total || res.RestoredKeys != uint64(len(expected)) {
			t.Fatalf("result applied=%d keys=%d, want %d/%d", res.Replay.AppliedCount, res.RestoredKeys, total, len(expected))
		}

		dbFile, err := os.OpenFile(res.RestoredDBPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dbFile.Close() }()
		col, err := durable.Open(dbFile, RestoredDBOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = col.Close() }()
		for k, wantV := range expected {
			gotV, found, err := col.AppendRaw(nil, []byte(k))
			if err != nil || !found || string(gotV) != wantV {
				t.Fatalf("key %q: got (%q, %v, %v), want %q", k, gotV, found, err, wantV)
			}
		}
		// Spot-check deleted keys are absent.
		for i := 5; i <= total; i += 5 {
			k := fmt.Sprintf("row-%04d", i-1)
			if _, exists := expected[k]; !exists {
				if _, found, err := col.AppendRaw(nil, []byte(k)); err != nil || found {
					t.Fatalf("deleted key %q still present: found=%v err=%v", k, found, err)
				}
			}
		}
	})
}

func BenchmarkRestoreCollectionBatching(b *testing.B) {
	binding := pitrTestMinimalBinding()
	const numEntries = 500
	entries := make([]ArchivedEntry, numEntries)
	for i := 0; i < numEntries; i++ {
		seq := uint64(i + 1)
		entries[i] = ArchivedEntry{
			Group: "g-bench",
			Index: seq + 1,
			LSN:   seq,
			Data: pitrTestMutationCommand(b, binding, 1, seq,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("user/%06d", i)),
					Value: []byte(fmt.Sprintf(`{"id":%d,"status":"active","payload":"pitr-restore-benchmark"}`, i)),
				}),
		}
	}

	b.Run("PerEntryUpdate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			f, col, err := openStagedRestoreDB(filepath.Join(b.TempDir(), "per-entry.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			for _, e := range entries {
				if err := applyEntryToRestoredCollection(col, e); err != nil {
					b.Fatal(err)
				}
			}
			if err := col.Flush(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = col.Close()
			_ = f.Close()
		}
	})

	b.Run("BatchedUpdate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			f, col, err := openStagedRestoreDB(filepath.Join(b.TempDir(), "batched.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			batcher := newRestoreCollectionBatcher(col)
			b.StartTimer()
			for _, e := range entries {
				if err := batcher.ApplyEntry(e); err != nil {
					b.Fatal(err)
				}
			}
			if err := batcher.Flush(); err != nil {
				b.Fatal(err)
			}
			if err := col.Flush(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = col.Close()
			_ = f.Close()
		}
	})
}
