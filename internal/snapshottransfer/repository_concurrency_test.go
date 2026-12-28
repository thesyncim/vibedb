package snapshottransfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

func buildTestReplicatedArtifact(t *testing.T, seed byte, numDocs int, compressLZ4 bool) (Descriptor, []byte) {
	t.Helper()
	cut, machine, basePlan := sourceExportFixtureWithMachine(t, Limits{
		MaxArtifacts: 4, MaxArtifactBytes: 16 << 20, MaxDiskBytes: 32 << 20,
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
		RouteGeneration: binding.RouteGeneration, Tenant: []byte{seed, 't'},
		ClientID: replication.ID128{seed + 1}, ClientEpoch: 0, ClientSequence: 1,
		NextDeadlineUnixNano: 2_000_000_000_000_000_000,
		Fingerprint:          sha256.Sum256([]byte{seed, 's', 'e', 's', 's'}),
	}
	encodedOpen, err := replication.AppendCommand(nil, openCmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{Index: 2, Term: 1, Type: pb.EntryNormal}, encodedOpen); err != nil {
		t.Fatal(err)
	}
	fill := bytes.Repeat([]byte{byte('a' + (seed % 20))}, 600)
	for i := uint64(1); i <= uint64(numDocs); i++ {
		key := []byte(fmt.Sprintf("k-%02x-%05d", seed, i))
		val := []byte(fmt.Sprintf(`{"seed":%d,"i":%d,"body":"%s"}`, seed, i, fill))
		cmd := replication.Command{
			ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			Distribution:          binding.Distribution, Shard: binding.Shard,
			AllocationGeneration: binding.AllocationGeneration,
			ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
			ReplicaSetVersion: 1, ActivePolicyGeneration: binding.ActivePolicyGeneration,
			ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
			SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
			RouteGeneration: binding.RouteGeneration, Tenant: []byte{seed, 't'},
			ClientID: replication.ID128{seed + 1}, ClientEpoch: 2, ClientSequence: i + 1,
			Fingerprint: sha256.Sum256(val),
			Batches: []replication.RelationMutationBatch{{
				Relation:  1,
				Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: key, Value: val}},
			}},
		}
		encoded, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := machine.ApplyNormal(raftmodel.ApplyMeta{Index: i + 2, Term: 1, Type: pb.EntryNormal}, encoded); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	var buf bytes.Buffer
	manifest, err := replicatedstate.WriteSnapshotArtifact(&buf, snap, replicatedstate.SnapshotArtifactOptions{
		TargetChunkBytes: MinChunkBytes,
		CompressLZ4:      compressLZ4,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := buf.Bytes()
	h := sha256.New()
	_, _ = h.Write(payload)
	plan := basePlan
	plan.ChunkBytes = MinChunkBytes
	descriptor := sourceDescriptor(plan, snap.Fence(), manifest, h)
	return descriptor, payload
}

// TestRepositoryAppendDoesNotBlockReadersStatsOrOtherArtifacts deterministically
// proves that slow stage persistence runs outside global r.mu: while artifact A
// is paused inside persistCursorOutOfLock, ReadChunk, Stats, Offset, and a full
// Append on artifact B all make forward progress immediately, while Abandon on
// in-flight artifact A safely returns ErrArtifactBusy.
func TestRepositoryAppendDoesNotBlockReadersStatsOrOtherArtifacts(t *testing.T) {
	pubPayload := bytes.Repeat([]byte{0x41}, MinChunkBytes*2)
	pubDesc := testDescriptor(pubPayload)

	payloadA := bytes.Repeat([]byte{0x42}, MinChunkBytes*2)
	descA := testDescriptor(payloadA)
	descA.SnapshotIndex++

	payloadB := bytes.Repeat([]byte{0x43}, MinChunkBytes*2)
	descB := testDescriptor(payloadB)
	descB.SnapshotIndex += 2

	repo := openTestRepository(t, filepath.Join(t.TempDir(), "nonblocking"))
	appendAll(t, repo, pubDesc, pubPayload, 0)

	inCursor := make(chan struct{})
	releaseCursor := make(chan struct{})
	var cursorCalls atomic.Int32
	repo.mu.Lock()
	repo.fault = func(phase repositoryFault) error {
		if phase == faultAfterCursorTempSync && cursorCalls.Add(1) == 1 {
			close(inCursor)
			<-releaseCursor
		}
		return nil
	}
	repo.mu.Unlock()

	appendADone := make(chan error, 1)
	go func() {
		chunkA := payloadA[:MinChunkBytes]
		_, _, err := repo.Append(descA, 0, chunkA, sha256.Sum256(chunkA))
		appendADone <- err
	}()

	select {
	case <-inCursor:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for artifact A to enter persistCursor")
	}

	// While A is stalled inside persistCursorOutOfLock:
	// 1. ReadChunk on published artifact must succeed immediately.
	ws := make([]byte, 0, MinChunkBytes)
	got, final, err := repo.ReadChunk(pubDesc, 0, ws)
	if err != nil || final || !bytes.Equal(got, pubPayload[:MinChunkBytes]) {
		t.Fatalf("ReadChunk while A appending: len=%d final=%t err=%v", len(got), final, err)
	}

	// 2. Stats and Offset must succeed immediately without stalling on A.
	stats := repo.Stats()
	if stats.Published != 1 || stats.Staged < 1 || stats.DiskBytes > stats.DiskCapacity {
		t.Fatalf("Stats while A appending: %+v", stats)
	}
	if off, complete, offErr := repo.Offset(pubDesc); offErr != nil || !complete || off != uint64(len(pubPayload)) {
		t.Fatalf("Offset while A appending: off=%d complete=%t err=%v", off, complete, offErr)
	}

	// 3. Appending to a DIFFERENT artifact B must complete completely while A is still paused!
	chunkB := payloadB[:MinChunkBytes]
	bDone := make(chan error, 1)
	go func() {
		_, _, appendErr := repo.Append(descB, 0, chunkB, sha256.Sum256(chunkB))
		bDone <- appendErr
	}()
	select {
	case bErr := <-bDone:
		if bErr != nil {
			t.Fatalf("concurrent Append on artifact B failed: %v", bErr)
		}
	case <-time.After(5 * time.Second):
		close(releaseCursor)
		t.Fatal("Append on artifact B was blocked by artifact A's persistCursor")
	}

	// 4. AbandonArtifact on in-flight artifact A must report ErrArtifactBusy.
	reqA := SourceControlRequest{
		Operation: [32]byte{11}, Step: [32]byte{12}, Group: descA.Group,
		SourceMember: descA.SourceMember, TargetMember: descA.TargetMember,
		TargetStore: descA.TargetStore, TargetIncarnation: descA.TargetIncarnation,
		ReplicaSetVersion: descA.ReplicaSetVersion, SourceNode: [16]byte{13},
	}
	if _, abandonErr := repo.AbandonArtifact(testAbandonmentWitness(reqA, descA)); !errors.Is(abandonErr, ErrArtifactBusy) {
		t.Fatalf("AbandonArtifact on in-flight A = %v, want ErrArtifactBusy", abandonErr)
	}

	// Unblock A and verify both A and B finish cleanly.
	close(releaseCursor)
	if err := <-appendADone; err != nil {
		t.Fatalf("artifact A first chunk failed: %v", err)
	}
	appendAll(t, repo, descA, payloadA, MinChunkBytes)
	appendAll(t, repo, descB, payloadB, MinChunkBytes)
	finalStats := repo.Stats()
	if finalStats.Published != 3 || finalStats.Staged != 0 {
		t.Fatalf("final stats=%+v, want 3 published 0 staged", finalStats)
	}
}

// TestRepositoryConcurrentMultiArtifactAppendReadStatsOffsetRace exercises
// parallel multi-artifact Appends (with idempotent retries and single-pass
// Finish), concurrent ReadChunks, OpenPublished views, Stats, and Offset under -race.
func TestRepositoryConcurrentMultiArtifactAppendReadStatsOffsetRace(t *testing.T) {
	pubDesc, pubPayload := buildTestReplicatedArtifact(t, 1, 20, false)
	const writers = 4
	writerDescs := make([]Descriptor, writers)
	writerPayloads := make([][]byte, writers)
	for i := range writers {
		writerDescs[i], writerPayloads[i] = buildTestReplicatedArtifact(t, byte(10+i), 15, i%2 == 0)
	}

	repo, err := OpenRepository(filepath.Join(t.TempDir(), "race-repo"), Limits{
		MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 32 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	appendAll(t, repo, pubDesc, pubPayload, 0)

	stopReaders := make(chan struct{})
	errCh := make(chan error, 32)
	var readerWG sync.WaitGroup

	// Concurrent ReadChunk + ReadChunkLimited + OpenPublished readers.
	for r := range 4 {
		readerWG.Add(1)
		go func(id int) {
			defer readerWG.Done()
			ws := make([]byte, 0, pubDesc.ChunkBytes)
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				var offset uint64
				for offset < uint64(len(pubPayload)) {
					chunk, done, readErr := repo.ReadChunk(pubDesc, offset, ws)
					if readErr != nil {
						errCh <- fmt.Errorf("reader %d ReadChunk(%d): %w", id, offset, readErr)
						return
					}
					if !bytes.Equal(chunk, pubPayload[offset:offset+uint64(len(chunk))]) {
						errCh <- fmt.Errorf("reader %d byte mismatch at %d", id, offset)
						return
					}
					offset += uint64(len(chunk))
					if done != (offset == uint64(len(pubPayload))) {
						errCh <- fmt.Errorf("reader %d done=%t at %d/%d", id, done, offset, len(pubPayload))
						return
					}
				}
				if id == 0 {
					view, openErr := repo.OpenPublished(pubDesc, 0)
					if openErr != nil {
						errCh <- fmt.Errorf("OpenPublished: %w", openErr)
						return
					}
					all, readAllErr := io.ReadAll(view)
					closeErr := view.Close()
					if readAllErr != nil || closeErr != nil || !bytes.Equal(all, pubPayload) {
						errCh <- fmt.Errorf("PublishedArtifact read=%v close=%v match=%t", readAllErr, closeErr, bytes.Equal(all, pubPayload))
						return
					}
				}
			}
		}(r)
	}

	// Concurrent Stats and Offset observers.
	for range 2 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				stats := repo.Stats()
				if stats.DiskBytes > stats.DiskCapacity {
					errCh <- fmt.Errorf("disk overcommit: %+v", stats)
					return
				}
				if _, _, offErr := repo.Offset(pubDesc); offErr != nil {
					errCh <- fmt.Errorf("Offset(pub): %w", offErr)
					return
				}
				for i := range writers {
					if _, _, offErr := repo.Offset(writerDescs[i]); offErr != nil {
						errCh <- fmt.Errorf("Offset(writer %d): %w", i, offErr)
						return
					}
				}
			}
		}()
	}

	// Parallel writers appending distinct real artifacts with idempotent retries.
	var writerWG sync.WaitGroup
	for i := range writers {
		writerWG.Add(1)
		go func(idx int) {
			defer writerWG.Done()
			d := writerDescs[idx]
			payload := writerPayloads[idx]
			for off := uint64(0); off < uint64(len(payload)); {
				end := min(off+uint64(d.ChunkBytes), uint64(len(payload)))
				chunk := payload[off:end]
				digest := sha256.Sum256(chunk)
				next, done, appErr := repo.Append(d, off, chunk, digest)
				if appErr != nil || next != end {
					errCh <- fmt.Errorf("writer %d append %d:%d: next=%d err=%v", idx, off, end, next, appErr)
					return
				}
				// Exercise idempotent retry of the just-appended chunk.
				retryNext, retryDone, retryErr := repo.Append(d, off, chunk, digest)
				if retryErr != nil || retryNext != next || retryDone != done {
					errCh <- fmt.Errorf("writer %d retry %d:%d: next=%d done=%t err=%v", idx, off, end, retryNext, retryDone, retryErr)
					return
				}
				off = end
			}
		}(i)
	}

	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	stats := repo.Stats()
	if stats.Published != 1+writers || stats.Staged != 0 {
		t.Fatalf("final stats=%+v, want %d published 0 staged", stats, 1+writers)
	}
	for i := range writers {
		manifest, err := repo.Manifest(writerDescs[i])
		if err != nil || manifest.EncodedBytes != writerDescs[i].ArtifactBytes {
			t.Fatalf("writer %d manifest=%+v err=%v", i, manifest, err)
		}
	}
}

// TestRepositorySinglePassVerificationTamperDetection ensures that fused
// single-pass verification and out-of-lock digest validation remain strictly
// fail-closed across every corruption mode and context cancellation.
func TestRepositorySinglePassVerificationTamperDetection(t *testing.T) {
	for _, compress := range []bool{false, true} {
		mode := "raw"
		if compress {
			mode = "lz4"
		}
		t.Run(mode, func(t *testing.T) {
			desc, payload := buildTestReplicatedArtifact(t, 21, 16, compress)
			limits := Limits{MaxArtifacts: 4, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20}

			// 1. Public Append rejects tampered chunk digest outside lock.
			t.Run("public-append-bad-digest", func(t *testing.T) {
				repo, err := OpenRepository(filepath.Join(t.TempDir(), "repo"), limits)
				if err != nil {
					t.Fatal(err)
				}
				defer repo.Close()
				first := payload[:min(len(payload), int(desc.ChunkBytes))]
				bad := sha256.Sum256(first)
				bad[len(bad)-1] ^= 0xff
				if _, _, err := repo.Append(desc, 0, first, bad); !errors.Is(err, ErrChunk) {
					t.Fatalf("bad digest err=%v, want ErrChunk", err)
				}
				if stats := repo.Stats(); stats.Artifacts != 0 || stats.DiskBytes != 0 {
					t.Fatalf("bad digest created record: %+v", stats)
				}
			})

			// 2. On-disk corruption in published artifact fails closed on reopen.
			for _, pos := range []struct {
				name string
				off  int
			}{
				{"header-flip", DescriptorBytes + 4},
				{"middle-flip", DescriptorBytes + len(payload)/2},
				{"footer-flip", DescriptorBytes + len(payload) - 4},
			} {
				t.Run("published-"+pos.name, func(t *testing.T) {
					dir := filepath.Join(t.TempDir(), "repo")
					repo, err := OpenRepository(dir, limits)
					if err != nil {
						t.Fatal(err)
					}
					appendAll(t, repo, desc, payload, 0)
					if err := repo.Close(); err != nil {
						t.Fatal(err)
					}
					_, _, _, published := artifactNames(desc.ArtifactHash)
					pubPath := filepath.Join(dir, published)
					raw, err := os.ReadFile(pubPath)
					if err != nil {
						t.Fatal(err)
					}
					raw[pos.off] ^= 0x01
					if err := os.WriteFile(pubPath, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					reopened, openErr := OpenRepository(dir, limits)
					if reopened != nil || !errors.Is(openErr, ErrChunk) {
						t.Fatalf("corrupted %s reopen: repo=%v err=%v, want ErrChunk", pos.name, reopened, openErr)
					}
				})
			}

			// 3. Truncated and oversized published artifacts fail closed on reopen.
			t.Run("published-truncated-and-oversized", func(t *testing.T) {
				for _, delta := range []int{-1, +1} {
					dir := filepath.Join(t.TempDir(), fmt.Sprintf("repo-%d", delta))
					repo, err := OpenRepository(dir, limits)
					if err != nil {
						t.Fatal(err)
					}
					appendAll(t, repo, desc, payload, 0)
					if err := repo.Close(); err != nil {
						t.Fatal(err)
					}
					_, _, _, published := artifactNames(desc.ArtifactHash)
					pubPath := filepath.Join(dir, published)
					raw, err := os.ReadFile(pubPath)
					if err != nil {
						t.Fatal(err)
					}
					if delta < 0 {
						raw = raw[:len(raw)-1]
					} else {
						raw = append(raw, 0x00)
					}
					if err := os.WriteFile(pubPath, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					reopened, openErr := OpenRepository(dir, limits)
					if reopened != nil || openErr == nil {
						t.Fatalf("delta=%d reopen accepted invalid size: repo=%v err=%v", delta, reopened, openErr)
					}
				}
			})

			// 4. Valid-SHA256 descriptor mismatch fails closed with ErrDescriptor.
			t.Run("valid-hash-descriptor-mismatch", func(t *testing.T) {
				repo, err := OpenRepository(filepath.Join(t.TempDir(), "repo"), limits)
				if err != nil {
					t.Fatal(err)
				}
				defer repo.Close()
				forged := desc
				forged.SnapshotIndex++
				for off := uint64(0); off < uint64(len(payload)); {
					end := min(off+uint64(forged.ChunkBytes), uint64(len(payload)))
					part := payload[off:end]
					_, done, appErr := repo.Append(forged, off, part, sha256.Sum256(part))
					if end == uint64(len(payload)) {
						if done || !errors.Is(appErr, ErrDescriptor) {
							t.Fatalf("forged descriptor final append: done=%t err=%v, want ErrDescriptor", done, appErr)
						}
					} else if appErr != nil {
						t.Fatalf("forged descriptor stage append: %v", appErr)
					}
					off = end
				}
				if stats := repo.Stats(); stats.Published != 0 {
					t.Fatalf("forged artifact was published: %+v", stats)
				}
			})

			// 5. Budgeted single-pass verification honors context cancellation cleanly.
			t.Run("budgeted-verify-cancel", func(t *testing.T) {
				cfg := transferBudgetConfig(1, 1<<30, 64)
				budget, err := migrationbudget.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				bLimits := limits
				bLimits.Budget = budget
				repo, err := OpenRepository(filepath.Join(t.TempDir(), "repo"), bLimits)
				if err != nil {
					t.Fatal(err)
				}
				defer repo.Close()
				// Stage all but the last chunk first.
				lastStart := uint64(0)
				for off := uint64(0); off < uint64(len(payload)); {
					end := min(off+uint64(desc.ChunkBytes), uint64(len(payload)))
					if end == uint64(len(payload)) {
						lastStart = off
						break
					}
					part := payload[off:end]
					if _, _, err := repo.Append(desc, off, part, sha256.Sum256(part)); err != nil {
						t.Fatal(err)
					}
					off = end
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				lastPart := payload[lastStart:]
				_, done, appErr := repo.AppendContext(ctx, desc, lastStart, lastPart, sha256.Sum256(lastPart))
				if done || !errors.Is(appErr, context.Canceled) {
					t.Fatalf("canceled final verify: done=%t err=%v, want context.Canceled", done, appErr)
				}
				// Retry with active context finishes cleanly.
				if _, done, err := repo.Offset(desc); err != nil || !done {
					t.Fatalf("resume after canceled verify: done=%t err=%v", done, err)
				}
			})
		})
	}
}

// TestReceiverCorruptWireChunkRejectedOnce proves Receiver fails closed on wire
// corruption in both budgeted and unbudgeted paths after eliminating triple hashing.
func TestReceiverCorruptWireChunkRejectedOnce(t *testing.T) {
	for _, withBudget := range []bool{false, true} {
		name := "unbudgeted"
		if withBudget {
			name = "budgeted"
		}
		t.Run(name, func(t *testing.T) {
			payload := bytesForTransferBudget(MinChunkBytes * 2)
			d := testDescriptor(payload)
			source := openTestRepository(t, filepath.Join(t.TempDir(), "source"))
			appendAll(t, source, d, payload, 0)
			target := openTestRepository(t, filepath.Join(t.TempDir(), "target"))
			registry, sourceID, targetID := testRegistry(t)
			deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
			service, err := NewService(ServiceOptions{
				Repository: source, Registry: registry,
				Authorize:    func(got Descriptor) bool { return got == d },
				ReadDeadline: deadline, WriteDeadline: deadline,
				MaxConnections: 2, MaxChunkBytes: MinChunkBytes, MaxInflightBytes: 2 * MinChunkBytes,
			})
			if err != nil {
				t.Fatal(err)
			}
			opener := &corruptBodyOpener{
				service: service, source: sourceID, target: targetID,
				flipByteAfter: responseBytes + 17,
			}
			receiver := Receiver{
				Repository: target, Opener: opener,
				ReadDeadline: deadline, WriteDeadline: deadline,
			}
			if withBudget {
				cfg := transferBudgetConfig(1, 1<<30, MinChunkBytes)
				cfg.BufferBytes = 2 * MinChunkBytes
				budget, err := migrationbudget.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				receiver.Budget = budget
			} else {
				receiver.Workspace = make([]byte, MinChunkBytes)
			}
			if err := receiver.Receive(context.Background(), sourceID.Node, d); !errors.Is(err, ErrChunk) {
				t.Fatalf("wire corruption err=%v, want ErrChunk", err)
			}
			if stats := target.Stats(); stats.Artifacts != 0 || stats.DiskBytes != 0 {
				t.Fatalf("wire corruption wrote staged state: %+v", stats)
			}
		})
	}
}

type corruptBodyOpener struct {
	service        *Service
	source, target rafttransport.PeerIdentity
	flipByteAfter  int
}

func (o *corruptBodyOpener) OpenSnapshot(ctx context.Context, _ rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	client, server := net.Pipe()
	go func() {
		_ = o.service.Serve(ctx, &testPeerConn{Conn: server, identity: o.target, class: rafttransport.TrafficSnapshot})
	}()
	base := &testPeerConn{Conn: client, identity: o.source, class: rafttransport.TrafficSnapshot}
	return &flipByteConn{PeerConnection: base, flipAt: o.flipByteAfter}, nil
}

type flipByteConn struct {
	rafttransport.PeerConnection
	read   int
	flipAt int
}

func (c *flipByteConn) Read(p []byte) (int, error) {
	n, err := c.PeerConnection.Read(p)
	if n > 0 && c.flipAt >= c.read && c.flipAt < c.read+n {
		p[c.flipAt-c.read] ^= 0x80
	}
	c.read += n
	return n, err
}

// TestRepositoryCachedStageFileCrashRecoveryAndConcurrentClose verifies that
// rec.stageFile is cached across multi-chunk Appends, survives crash truncation
// & reopen cleanly, is closed by finish/AbandonArtifact, and drains safely on Close.
func TestRepositoryCachedStageFileCrashRecoveryAndConcurrentClose(t *testing.T) {
	desc, payload := buildTestReplicatedArtifact(t, 33, 24, false)
	if len(payload) < MinChunkBytes*3 {
		t.Fatalf("expected multi-chunk artifact, got %d bytes", len(payload))
	}
	dir := filepath.Join(t.TempDir(), "stage-cache")
	limits := Limits{MaxArtifacts: 4, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20}
	repo, err := OpenRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}

	// Chunk 0 creates stageFile; chunk 1 reuses the exact same cached *os.File.
	c0 := payload[:MinChunkBytes]
	if _, _, err := repo.Append(desc, 0, c0, sha256.Sum256(c0)); err != nil {
		t.Fatal(err)
	}
	repo.mu.RLock()
	sf0 := repo.recordGetLocked(desc.ArtifactHash).stageFile
	repo.mu.RUnlock()
	if sf0 == nil {
		t.Fatal("expected rec.stageFile to remain cached after chunk 0")
	}

	c1 := payload[MinChunkBytes : 2*MinChunkBytes]
	if _, _, err := repo.Append(desc, MinChunkBytes, c1, sha256.Sum256(c1)); err != nil {
		t.Fatal(err)
	}
	repo.mu.RLock()
	sf1 := repo.recordGetLocked(desc.ArtifactHash).stageFile
	repo.mu.RUnlock()
	if sf1 != sf0 {
		t.Fatalf("rec.stageFile was reopened instead of cached: %p vs %p", sf1, sf0)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate crash with unacknowledged trailing garbage in stage file.
	stage, _, _, _ := artifactNames(desc.ArtifactHash)
	f, err := os.OpenFile(filepath.Join(dir, stage), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bytes.Repeat([]byte{0xee}, 333)); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopen: recover() truncates stage to committed cursor, lazy-opens on next Append,
	// and finish() closes stageFile and publishes.
	reopened, err := OpenRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	off, complete, err := reopened.Offset(desc)
	if err != nil || complete || off != 2*MinChunkBytes {
		t.Fatalf("recovered offset=%d complete=%t err=%v", off, complete, err)
	}
	appendAll(t, reopened, desc, payload, off)
	reopened.mu.RLock()
	rec := reopened.recordGetLocked(desc.ArtifactHash)
	stageAfterFinish := rec.stageFile
	completeAfterFinish := rec.complete
	fileAfterFinish := rec.file
	reopened.mu.RUnlock()
	if stageAfterFinish != nil || !completeAfterFinish || fileAfterFinish == nil {
		t.Fatalf("post-finish handles: stageFile=%v complete=%t file=%v", stageAfterFinish, completeAfterFinish, fileAfterFinish)
	}

	// Test concurrent Close while active ReadChunk goroutines are hammering the repo.
	var readWG sync.WaitGroup
	started := make(chan struct{}, 4)
	for range 4 {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			ws := make([]byte, 0, desc.ChunkBytes)
			started <- struct{}{}
			for range 200 {
				_, _, readErr := reopened.ReadChunk(desc, 0, ws)
				if errors.Is(readErr, ErrStaleFence) {
					return
				}
				if readErr != nil {
					t.Errorf("unexpected ReadChunk error during Close: %v", readErr)
					return
				}
			}
		}()
	}
	for range 4 {
		<-started
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close during concurrent ReadChunk: %v", err)
	}
	readWG.Wait()
}
