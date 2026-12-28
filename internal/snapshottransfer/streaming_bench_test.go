package snapshottransfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

func buildBenchReplicatedArtifact(b *testing.B, numDocs int, compressLZ4 bool) (Descriptor, []byte) {
	b.Helper()
	cut, machine, basePlan := sourceExportFixtureWithMachine(b, Limits{
		MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20,
	})
	_ = cut.Close()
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
		ClientID: replication.ID128{19}, ClientEpoch: 0, ClientSequence: 1,
		NextDeadlineUnixNano: 2_000_000_000_000_000_000,
		Fingerprint:          sha256.Sum256([]byte("bench-verify-session")),
	}
	encodedOpen, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryNormal}, encodedOpen); err != nil {
		b.Fatal(err)
	}
	payloadBody := bytes.Repeat([]byte(`"k":"0123456789abcdef0123456789abcdef",`), 40)
	const batchSize = 50
	seq := uint64(2)
	idx := uint64(3)
	for base := uint64(1); base <= uint64(numDocs); base += batchSize {
		end := min(base+batchSize-1, uint64(numDocs))
		mutations := make([]replication.Mutation, 0, end-base+1)
		h := sha256.New()
		for i := base; i <= end; i++ {
			key := []byte(fmt.Sprintf("doc-%06d", i))
			val := []byte(fmt.Sprintf(`{"id":%d,%s"tail":"ok"}`, i, payloadBody))
			_, _ = h.Write(key)
			_, _ = h.Write(val)
			mutations = append(mutations, replication.Mutation{Kind: replication.MutationPut, Key: key, Value: val})
		}
		var fp [32]byte
		h.Sum(fp[:0])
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
			ClientID: replication.ID128{19}, ClientEpoch: 2, ClientSequence: seq,
			Fingerprint: fp,
			Batches:     []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}},
		}
		encoded, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{Index: idx, Term: 1, Type: pb.EntryNormal}, encoded); err != nil {
			b.Fatal(err)
		}
		seq++
		idx++
	}
	snap, err := machine.Snapshot("docs")
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	var buf bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&buf, snap, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: 64 << 10,
		CompressLZ4:      compressLZ4,
	})
	if err != nil {
		b.Fatal(err)
	}
	payload := buf.Bytes()
	h := sha256.New()
	_, _ = h.Write(payload)
	plan := basePlan
	plan.ChunkBytes = 64 << 10
	descriptor := sourceDescriptor(plan, snap.Fence(), manifest, h)
	return descriptor, payload
}

// BenchmarkRepositoryVerifyArtifactFile isolates the artifact file verification
// pass (without directory fsyncs) to measure single-pass buffered verification
// directly against a two-pass (hash + verify) baseline on the same open file.
func BenchmarkRepositoryVerifyArtifactFile(b *testing.B) {
	descriptor, payload := buildBenchReplicatedArtifact(b, 500, false)
	dir := filepath.Join(b.TempDir(), "verify-file")
	limits := Limits{MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20}
	repo, err := OpenRepository(dir, limits)
	if err != nil {
		b.Fatal(err)
	}
	appendAll(b, repo, descriptor, payload, 0)
	rec := repo.recordGetLocked(descriptor.ArtifactHash)
	f := rec.file
	defer repo.Close()

	b.Run("FusedSinglePass", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(payload)))
		b.ResetTimer()
		for b.Loop() {
			if err := verifyReplicatedArtifactWithHashBudgeted(context.Background(), nil, nil, f, descriptor); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(payload)), "file_read_B/op")
	})

	b.Run("LegacyTwoPass", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(payload)))
		b.ResetTimer()
		for b.Loop() {
			if err := verifyFileHashBudgeted(context.Background(), nil, nil, f, descriptor); err != nil {
				b.Fatal(err)
			}
			if _, err := f.Seek(DescriptorBytes, 0); err != nil {
				b.Fatal(err)
			}
			if _, err := replicatedstate.VerifySnapshotArtifact(
				io.LimitReader(f, int64(descriptor.ArtifactBytes)),
				replicatedstate.SnapshotArtifactCallbacks{},
			); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(2*len(payload)), "file_read_B/op")
	})
}

// BenchmarkRepositoryReopenVerifyPublished measures full-artifact verification
// on repository open (two-pass file hash + manifest verify vs fused single pass).
func BenchmarkRepositoryReopenVerifyPublished(b *testing.B) {
	descriptor, payload := buildBenchReplicatedArtifact(b, 500, false)
	dir := filepath.Join(b.TempDir(), "verify-repo")
	limits := Limits{MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20}
	repo, err := OpenRepository(dir, limits)
	if err != nil {
		b.Fatal(err)
	}
	appendAll(b, repo, descriptor, payload, 0)
	if err := repo.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for b.Loop() {
		reopened, err := OpenRepository(dir, limits)
		if err != nil {
			b.Fatal(err)
		}
		if err := reopened.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRepositoryAppendAndFinish measures multi-chunk Append + Finish on a
// real replicated-state snapshot artifact.
func BenchmarkRepositoryAppendAndFinish(b *testing.B) {
	descriptor, payload := buildBenchReplicatedArtifact(b, 200, false)
	limits := Limits{MaxArtifacts: 4, MaxArtifactBytes: 64 << 20, MaxDiskBytes: 128 << 20}
	// Precompute chunk digests so we isolate repository Append + Finish cost.
	type chunkItem struct {
		offset uint64
		data   []byte
		digest [sha256.Size]byte
	}
	var chunks []chunkItem
	for off := uint64(0); off < uint64(len(payload)); {
		end := min(off+uint64(descriptor.ChunkBytes), uint64(len(payload)))
		part := payload[off:end]
		chunks = append(chunks, chunkItem{offset: off, data: part, digest: sha256.Sum256(part)})
		off = end
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		repo, err := OpenRepository(filepath.Join(b.TempDir(), "repo"), limits)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		for _, c := range chunks {
			if _, _, err := repo.Append(descriptor, c.offset, c.data, c.digest); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		_ = repo.Close()
	}
}

// BenchmarkReceiverTransferBudgeted measures end-to-end budgeted Receiver.Receive
// (which previously SHA-256 hashed every chunk 3x and held r.mu across fsyncs).
func BenchmarkReceiverTransferBudgeted(b *testing.B) {
	payload := bytesForTransferBudget(512 << 10)
	d := testDescriptor(payload)
	d.ChunkBytes = 64 << 10
	source := openTestRepository(b, filepath.Join(b.TempDir(), "source"))
	appendAll(b, source, d, payload, 0)
	registry, sourceIdentity, targetIdentity := testRegistry(b)
	deadline := func() time.Time { return time.Now().Add(time.Minute) }
	service, err := NewService(ServiceOptions{
		Repository: source, Registry: registry,
		Authorize:      func(got Descriptor) bool { return got == d },
		ReadDeadline:   deadline,
		WriteDeadline:  deadline,
		MaxConnections: 2, MaxChunkBytes: 64 << 10, MaxInflightBytes: 128 << 10,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		target := openTestRepository(b, filepath.Join(b.TempDir(), "target"))
		cfg := transferBudgetConfig(2, 1<<34, 64<<10)
		cfg.BufferBytes = 512 << 10
		budget, err := migrationbudget.New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		receiver := Receiver{
			Repository:    target,
			Budget:        budget,
			Opener:        &sourceProviderTestOpener{service: service, source: sourceIdentity, target: targetIdentity},
			ReadDeadline:  deadline,
			WriteDeadline: deadline,
		}
		b.StartTimer()
		if err := receiver.Receive(context.Background(), sourceIdentity.Node, d); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = target.Close()
	}
}

// BenchmarkRepositoryReadChunkDuringConcurrentAppend measures ReadChunk latency
// while another goroutine continuously appends chunks to a separate artifact.
func BenchmarkRepositoryReadChunkDuringConcurrentAppend(b *testing.B) {
	pubPayload := bytes.Repeat([]byte{0x5a}, 64<<10)
	pubDesc := testDescriptor(pubPayload)
	pubDesc.ChunkBytes = 64 << 10
	repo := openTestRepository(b, filepath.Join(b.TempDir(), "concurrent"))
	appendAll(b, repo, pubDesc, pubPayload, 0)

	// Build a large staged artifact to append chunks continuously in background.
	stagePayload := bytes.Repeat([]byte{0x3c}, 1<<20)
	stageDesc := testDescriptor(stagePayload)
	stageDesc.ChunkBytes = MinChunkBytes
	stageDesc.SnapshotIndex++

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var off uint64
		for {
			select {
			case <-stop:
				return
			default:
			}
			if off >= uint64(len(stagePayload))-uint64(stageDesc.ChunkBytes) {
				// Re-read idempotent chunk or stop before finishing so stage stays active.
				off = 0
			}
			chunk := stagePayload[off : off+uint64(stageDesc.ChunkBytes)]
			_, _, _ = repo.Append(stageDesc, off, chunk, sha256.Sum256(chunk))
			off += uint64(stageDesc.ChunkBytes)
		}
	}()
	// Let writer warm up and enter Append loop.
	time.Sleep(10 * time.Millisecond)

	ws := make([]byte, 0, pubDesc.ChunkBytes)
	b.ReportAllocs()
	b.SetBytes(int64(pubDesc.ChunkBytes))
	b.ResetTimer()
	for b.Loop() {
		got, _, err := repo.ReadChunk(pubDesc, 0, ws)
		if err != nil || len(got) != int(pubDesc.ChunkBytes) {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
}
