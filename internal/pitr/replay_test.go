package pitr

import (
	"context"
	"crypto/sha256"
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
	pb "go.etcd.io/raft/v3/raftpb"
)

func newTestPITRMachine(t testing.TB) (*replicatedstate.Machine, replicatedstate.Binding, *durable.Table) {
	t.Helper()
	dir := t.TempDir()
	openCol := func(name string, opts durable.Options) *durable.Table {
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
	targetOf := func(col *durable.Table) replicatedstate.TableTarget {
		return replicatedstate.TableTarget{
			Table:      col,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits: replicatedstate.TableLimits{
				MaxKeyBytes:          col.MaxKeyBytes(),
				MaxDocumentBytes:     col.MaxDocumentBytes(),
				MaxDistinctMutations: col.MaxBatchDocuments(),
				MaxBatchBytes:        col.MaxBatchBytes(),
			},
		}
	}
	opts := replicatedstate.Options{
		TxnLimits: durable.TxnLimits{
			MaxTables:    2,
			MaxDocuments: userCol.MaxBatchDocuments() + sysCol.MaxBatchDocuments(),
			MaxBytes:     int64(userCol.MaxBatchBytes() + sysCol.MaxBatchBytes()),
		},
		MaxSessions: 64,
		RetryWindow: 8,
	}
	machine, err := replicatedstate.Open(
		binding, bootstrap, targetOf(sysCol),
		replicatedstate.UserTable{Name: "docs", Target: userColTarget(targetOf(userCol))},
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

func userColTarget(t replicatedstate.TableTarget) replicatedstate.TableTarget {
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
