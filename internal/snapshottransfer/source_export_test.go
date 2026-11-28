package snapshottransfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestExportPinnedSnapshotPublishesExactCertifiedArtifact(t *testing.T) {
	cut, plan := sourceExportFixture(t, sourceExportLimits())
	defer cut.Close()

	descriptor, manifest, err := ExportPinnedSnapshot(plan)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.SnapshotIndex != cut.Fence().Applied ||
		descriptor.SnapshotTerm != cut.Fence().LastTerm ||
		descriptor.Lineage != cut.Fence().LastEntryDigest ||
		descriptor.ArtifactBytes != manifest.EncodedBytes {
		t.Fatalf("descriptor=%+v manifest=%+v fence=%+v", descriptor, manifest, cut.Fence())
	}
	opened, err := plan.Repository.Manifest(descriptor)
	if err != nil || opened.Digest != manifest.Digest ||
		opened.ImageDigest != manifest.ImageDigest || opened.EncodedBytes != manifest.EncodedBytes {
		t.Fatalf("opened=%+v manifest=%+v err=%v", opened, manifest, err)
	}
	if stats := plan.Repository.Stats(); stats.Published != 1 || stats.Staged != 0 {
		t.Fatalf("repository stats=%+v", stats)
	}
}

func TestExportPinnedSnapshotResumesExactRepositoryPrefix(t *testing.T) {
	cut, sourcePlan := sourceExportFixture(t, sourceExportLimits())
	defer cut.Close()
	descriptor, manifest, err := ExportPinnedSnapshot(sourcePlan)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := sourcePlan.Repository.OpenPublished(descriptor, 0)
	if err != nil {
		t.Fatal(err)
	}
	payload, readErr := io.ReadAll(artifact)
	err = errors.Join(readErr, artifact.Close())
	if err != nil || uint64(len(payload)) != descriptor.ArtifactBytes {
		t.Fatalf("read artifact bytes=%d err=%v", len(payload), err)
	}

	target, err := OpenRepository(filepath.Join(t.TempDir(), "resume"), sourceExportLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	prefix := len(payload) / 2
	if prefix == 0 {
		t.Fatal("empty artifact")
	}
	if _, complete, appendErr := target.Append(
		descriptor, 0, payload[:prefix], sha256Bytes(payload[:prefix]),
	); appendErr != nil || complete {
		t.Fatalf("stage prefix complete=%t err=%v", complete, appendErr)
	}
	sourcePlan.Repository = target
	retriedDescriptor, retriedManifest, err := ExportPinnedSnapshot(sourcePlan)
	if err != nil || retriedDescriptor != descriptor ||
		retriedManifest.Digest != manifest.Digest {
		t.Fatalf("retry descriptor=%+v manifest=%+v err=%v", retriedDescriptor, retriedManifest, err)
	}
	if offset, complete, offsetErr := target.Offset(descriptor); offsetErr != nil ||
		!complete || offset != descriptor.ArtifactBytes {
		t.Fatalf("offset=%d complete=%t err=%v", offset, complete, offsetErr)
	}
}

func TestExportPinnedSnapshotSettlesPublishOutcomeUnknown(t *testing.T) {
	cut, plan := sourceExportFixture(t, sourceExportLimits())
	defer cut.Close()
	fault := errors.New("publish boundary")
	fired := false
	plan.Repository.fault = func(point repositoryFault) error {
		if point == faultAfterPublishRename && !fired {
			fired = true
			return fault
		}
		return nil
	}
	descriptor, _, err := ExportPinnedSnapshot(plan)
	if err != nil || !fired {
		t.Fatalf("descriptor=%+v fired=%t err=%v", descriptor, fired, err)
	}
	if _, complete, offsetErr := plan.Repository.Offset(descriptor); offsetErr != nil || !complete {
		t.Fatalf("complete=%t err=%v", complete, offsetErr)
	}
}

func TestExportPinnedSnapshotRejectsStaleCutAndRepositoryBound(t *testing.T) {
	cut, plan := sourceExportFixture(t, sourceExportLimits())
	defer cut.Close()
	plan.ExpectedFence.Applied++
	if _, _, err := ExportPinnedSnapshot(plan); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("stale fence err=%v", err)
	}
	plan.ExpectedFence = cut.Fence()
	bounded, err := OpenRepository(filepath.Join(t.TempDir(), "bounded"), Limits{
		MaxArtifacts: 1, MaxArtifactBytes: 512, MaxDiskBytes: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bounded.Close()
	plan.Repository = bounded
	if _, _, err = ExportPinnedSnapshot(plan); !errors.Is(err, ErrDescriptor) {
		t.Fatalf("artifact bound err=%v", err)
	}
	if stats := bounded.Stats(); stats.Artifacts != 0 || stats.DiskBytes != 0 {
		t.Fatalf("bounded repository retained state=%+v", stats)
	}
}

func sourceExportFixture(t testing.TB, limits Limits) (
	*replicatedstate.ReadSnapshot,
	SourceExportPlan,
) {
	cut, _, plan := sourceExportFixtureWithMachine(t, limits)
	return cut, plan
}

func sourceExportFixtureWithMachine(t testing.TB, limits Limits) (
	*replicatedstate.ReadSnapshot,
	*replicatedstate.Machine,
	SourceExportPlan,
) {
	t.Helper()
	root := t.TempDir()
	open := func(name string, options durable.Options) *durable.Collection {
		file, err := os.OpenFile(filepath.Join(root, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return collection
	}
	systemCollection := open("system.vdb", durable.Options{OpaqueValues: true})
	userCollection := open("user.vdb", durable.Options{})
	system := replicatedstate.CollectionTarget{
		Collection: systemCollection, Validation: replicatedstate.ValidationOpaqueBinary,
		Limits: replicatedstate.CollectionLimits{
			MaxKeyBytes: systemCollection.MaxKeyBytes(), MaxDocumentBytes: systemCollection.MaxDocumentBytes(),
			MaxDistinctMutations: systemCollection.MaxBatchDocuments(), MaxBatchBytes: systemCollection.MaxBatchBytes(),
		},
	}
	validation := sha256Bytes([]byte("source-export"))
	user := replicatedstate.CollectionTarget{
		Collection: userCollection, Validation: replicatedstate.ValidationDeterministicMutation,
		ValidationDigest: validation, Validator: snapshotAcceptAll{},
		Limits: replicatedstate.CollectionLimits{
			MaxKeyBytes: userCollection.MaxKeyBytes(), MaxDocumentBytes: userCollection.MaxDocumentBytes(),
			MaxDistinctMutations: userCollection.MaxBatchDocuments(), MaxBatchBytes: userCollection.MaxBatchBytes(),
		},
	}
	log, err := durable.NewTxnLog(root, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	id := func(seed byte) (out replication.ID128) {
		for index := range out {
			out[index] = seed + byte(index)
		}
		return out
	}
	binding := replicatedstate.Binding{
		ClusterID: id(1), ClusterIncarnation: id(2), TopologyRecoveryEpoch: 3,
		Distribution: "export", Shard: "all", AllocationGeneration: 4,
		ShardIncarnation: id(5), GroupID: id(6), ActivePolicyGeneration: 7,
		ProtectionEpoch: 8, OwnershipEpoch: 9, SchemaGeneration: 10,
		RoutingVersion: 11, RouteGeneration: 12,
		OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}
	index, term := uint64(1), uint64(1)
	conf := &pb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	bootstrap := &pb.Snapshot{Data: []byte("source-export-bootstrap"), Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: conf,
	}}
	machine, err := replicatedstate.Open(
		binding, bootstrap, system,
		replicatedstate.UserCollection{Name: "docs", Target: user}, log,
		replicatedstate.Options{
			TxnLimits:   durable.TxnLimits{MaxCollections: 2, MaxDocuments: user.Limits.MaxDistinctMutations + 4, MaxBytes: 64 << 20},
			MaxSessions: 8, RetryWindow: 4,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	cut, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	repository, err := OpenRepository(filepath.Join(t.TempDir(), "artifacts"), limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repository.Close() })
	group := raftmember.GroupKey{
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
	}
	return cut, machine, SourceExportPlan{
		Repository: repository, Snapshot: cut, ExpectedFence: cut.Fence(), Group: group,
		SourceMember: 1, TargetMember: 2, TargetStore: id(20), TargetIncarnation: 21,
		ChunkBytes:        MinChunkBytes,
		ArtifactWorkspace: make([]byte, 0, MinChunkBytes),
		TransferWorkspace: make([]byte, 0, MinChunkBytes),
	}
}

func sourceExportLimits() Limits {
	return Limits{MaxArtifacts: 2, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 2 << 20}
}

func sha256Bytes(src []byte) (digest [32]byte) {
	return sha256.Sum256(src)
}

func BenchmarkSnapshotExportAndImport(b *testing.B) {
	_, machine, basePlan := sourceExportFixtureWithMachine(b, Limits{
		MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20,
	})
	binding := basePlan.ExpectedFence.Binding
	openCmd := replication.Command{
		Kind:      replication.CommandSessionOpen,
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration, Tenant: []byte("bench"),
		ClientID: replication.ID128{9}, ClientEpoch: 0, ClientSequence: 1,
		NextDeadlineUnixNano: 2_000_000_000_000_000_000,
		Fingerprint:          sha256.Sum256([]byte("bench-session")),
	}
	encodedOpen, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryNormal}, encodedOpen); err != nil {
		b.Fatalf("ApplyNormal(open): %v", err)
	}
	payloadBody := bytes.Repeat([]byte(`"field":"value_0123456789abcdef",`), 30)
	const numDocs = 200
	for i := uint64(1); i <= numDocs; i++ {
		key := []byte(fmt.Sprintf("doc-%06d", i))
		val := []byte(fmt.Sprintf(`{"id":%d,%s"tail":"ok"}`, i, payloadBody))
		cmd := replication.Command{
			ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			Distribution:          binding.Distribution, Shard: binding.Shard,
			AllocationGeneration: binding.AllocationGeneration,
			ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
			ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
			ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
			SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
			RouteGeneration: binding.RouteGeneration, Tenant: []byte("bench"),
			ClientID: replication.ID128{9}, ClientEpoch: 2, ClientSequence: i + 1,
			Fingerprint: sha256.Sum256(val),
			Batches: []replication.RelationMutationBatch{{
				Relation:  1,
				Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: key, Value: val}},
			}},
		}
		encoded, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			b.Fatal(err)
		}
		meta := raftmodel.ApplyMeta{Index: i + 2, Term: 1, Type: pb.EntryNormal}
		if _, err := machine.ApplyNormal(meta, encoded); err != nil {
			b.Fatalf("ApplyNormal(%d): %v", i, err)
		}
	}
	cut, err := machine.Snapshot("docs")
	if err != nil {
		b.Fatal(err)
	}
	defer cut.Close()

	// Measure raw vs LZ4 artifact size once.
	var rawBuf, lz4Buf bytes.Buffer
	rawManifest, err := replicatedstate.WriteSnapshotArtifact(&rawBuf, cut, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: 64 << 10,
	})
	if err != nil {
		b.Fatal(err)
	}
	if rawManifest.UserRows != numDocs {
		b.Fatalf("expected %d user rows, got %d", numDocs, rawManifest.UserRows)
	}
	lz4Manifest, err := replicatedstate.WriteSnapshotArtifact(&lz4Buf, cut, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: 64 << 10,
		CompressLZ4:      true,
	})
	if err != nil {
		b.Fatal(err)
	}
	ratio := float64(rawManifest.EncodedBytes) / float64(lz4Manifest.EncodedBytes)

	b.Run("StreamWriteRaw", func(b *testing.B) {
		ws := make([]byte, 0, 64<<10)
		b.ReportAllocs()
		b.SetBytes(int64(rawManifest.EncodedBytes))
		b.ResetTimer()
		for b.Loop() {
			if _, err := replicatedstate.WriteSnapshotArtifact(io.Discard, cut, replicatedstate.SnapshotArtifactOptions{
				TargetChunkBytes: 64 << 10,
				PayloadBuffer:    ws,
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rawManifest.EncodedBytes), "raw_B")
	})

	b.Run("StreamWriteLZ4", func(b *testing.B) {
		ws := make([]byte, 0, 64<<10)
		b.ReportAllocs()
		b.SetBytes(int64(rawManifest.EncodedBytes))
		b.ResetTimer()
		for b.Loop() {
			if _, err := replicatedstate.WriteSnapshotArtifact(io.Discard, cut, replicatedstate.SnapshotArtifactOptions{
				TargetChunkBytes: 64 << 10,
				PayloadBuffer:    ws,
				CompressLZ4:      true,
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(rawManifest.EncodedBytes), "raw_B")
		b.ReportMetric(float64(lz4Manifest.EncodedBytes), "lz4_B")
		b.ReportMetric(ratio, "ratio")
	})

	b.Run("ExportSinglePassLZ4", func(b *testing.B) {
		artifactWS := make([]byte, 0, 64<<10)
		transferWS := make([]byte, 0, 64<<10)
		b.ReportAllocs()
		b.SetBytes(int64(rawManifest.EncodedBytes))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			repo, err := OpenRepository(filepath.Join(b.TempDir(), "exp"), Limits{
				MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20,
			})
			if err != nil {
				b.Fatal(err)
			}
			plan := basePlan
			plan.Repository = repo
			plan.Snapshot = cut
			plan.ExpectedFence = cut.Fence()
			plan.ChunkBytes = 64 << 10
			plan.ArtifactWorkspace = artifactWS
			plan.TransferWorkspace = transferWS
			b.StartTimer()
			if _, _, err := ExportPinnedSnapshot(plan); err != nil {
				_ = repo.Close()
				b.Fatal(err)
			}
			b.StopTimer()
			_ = repo.Close()
		}
		b.StartTimer()
		b.ReportMetric(float64(rawManifest.EncodedBytes), "raw_B")
		b.ReportMetric(float64(lz4Manifest.EncodedBytes), "lz4_B")
		b.ReportMetric(ratio, "ratio")
	})

	b.Run("ImportVerifyLZ4", func(b *testing.B) {
		compressed := lz4Buf.Bytes()
		b.ReportAllocs()
		b.SetBytes(int64(rawManifest.EncodedBytes))
		b.ResetTimer()
		for b.Loop() {
			if _, err := replicatedstate.VerifySnapshotArtifact(
				bytes.NewReader(compressed), replicatedstate.SnapshotArtifactCallbacks{},
			); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(lz4Manifest.EncodedBytes), "lz4_B")
		b.ReportMetric(ratio, "ratio")
	})
}

func TestExportStageAbortAndCrashRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "repo")
	limits := sourceExportLimits()
	repo, err := OpenRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Open stage, write bytes, abort -> temp file removed immediately.
	stage1, err := repo.openExportStage()
	if err != nil {
		t.Fatal(err)
	}
	if err := stage1.writeChunk(bytes.Repeat([]byte("a"), 1024)); err != nil {
		t.Fatal(err)
	}
	temp1 := stage1.tempName
	stage1.abort()
	if _, err := os.Stat(filepath.Join(dir, temp1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("aborted temp file %s still exists: err=%v", temp1, err)
	}

	// 2. Open stage, write bytes, simulate crash (close fd without abort), reopen -> recover() cleans up t-*.
	stage2, err := repo.openExportStage()
	if err != nil {
		t.Fatal(err)
	}
	if err := stage2.writeChunk(bytes.Repeat([]byte("b"), 2048)); err != nil {
		t.Fatal(err)
	}
	temp2 := stage2.tempName
	_ = stage2.file.Close()
	stage2.file = nil
	stage2.aborted = true // simulate crash without unlink
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, temp2)); err != nil {
		t.Fatalf("expected crash leftover temp file %s: %v", temp2, err)
	}

	reopened, err := OpenRepository(dir, limits)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer reopened.Close()
	if _, err := os.Stat(filepath.Join(dir, temp2)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recover() did not remove leftover export stage %s: err=%v", temp2, err)
	}
	stats := reopened.Stats()
	if stats.DiskBytes != 0 || stats.Artifacts != 0 || stats.Staged != 0 || stats.Published != 0 {
		t.Fatalf("unexpected stats after recovery: %+v", stats)
	}
}

func TestExportStageCommitRejectsConcurrentFinishingRecord(t *testing.T) {
	cut, plan := sourceExportFixture(t, sourceExportLimits())
	defer cut.Close()

	// Stream once to obtain the exact valid artifact bytes and descriptor.
	var buf bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&buf, cut, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: int(plan.ChunkBytes),
		CompressLZ4:      true,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	_, _ = h.Write(buf.Bytes())
	descriptor := sourceDescriptor(plan, cut.Fence(), manifest, h)

	// Install a staged record marked finishing=true for the same ArtifactHash.
	stageName, _, _, publishedName := artifactNames(descriptor.ArtifactHash)
	plan.Repository.mu.Lock()
	plan.Repository.records[descriptor.ArtifactHash] = &record{
		descriptor: descriptor,
		stage:      stageName,
		published:  publishedName,
		finishing:  true,
	}
	plan.Repository.mu.Unlock()

	stage, err := plan.Repository.openExportStage()
	if err != nil {
		t.Fatal(err)
	}
	defer stage.abort()
	if err := stage.writeChunk(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	err = stage.commit(context.Background(), nil, descriptor)
	if !errors.Is(err, ErrArtifactBusy) {
		t.Fatalf("commit while existing.finishing=true: got %v, want ErrArtifactBusy", err)
	}
}
