package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func keyPoint(highByte byte) distribution.KeyspacePoint {
	var p distribution.KeyspacePoint
	p[0] = highByte
	return p
}

func partitionedTwoShardCuts(gen uint64, p0, p1 []byte) (CatalogCut, []GroupCut) {
	mid := keyPoint(0x80)
	c0 := backupCut(1)
	c0.OwnedRange = distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: mid}}
	c0.ArtifactBytes = uint64(len(p0))
	c0.ArtifactHash = sha256.Sum256(p0)

	c1 := backupCut(2)
	c1.OwnedRange = distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}
	c1.ArtifactBytes = uint64(len(p1))
	c1.ArtifactHash = sha256.Sum256(p1)

	authority := CatalogCut{
		Generation:       gen,
		Digest:           filled32(byte(gen + 10)),
		PolicyGeneration: 5,
		Groups:           []raftmember.GroupKey{c0.Group, c1.Group},
	}
	return authority, []GroupCut{c0, c1}
}

func assertNoGoroutineLeak(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		cur := runtime.NumGoroutine()
		// Allow tiny fluctuation from runtime/test timers; leaked worker pools
		// would exceed baseline persistently.
		if cur <= baseline+1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak detected: baseline=%d current=%d", baseline, cur)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestIncrementalChainFullIncIncDedupAndExactRestoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	limits := RepositoryLimits{
		MaxBackups:       8,
		MaxArtifacts:     32,
		MaxArtifactBytes: 4 << 20,
		MaxDiskBytes:     16 << 20,
	}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}

	const chunkSize = 8 << 10
	// Build compressible 4-chunk shard payloads (32 KiB each).
	s0v0 := bytes.Repeat([]byte("shard0-chunkA-data-"), 4*chunkSize/19+1)[:4*chunkSize]
	s1v0 := bytes.Repeat([]byte("shard1-chunkB-data-"), 4*chunkSize/19+1)[:4*chunkSize]

	// 1. Full chunked backup B0 (LZ4 enabled).
	auth0, cuts0 := partitionedTwoShardCuts(10, s0v0, s1v0)
	b0, err := repo.PublishBackup(t.Context(), filled32(1), auth0, cuts0, artifactInputs(s0v0, s1v0), BackupPublishOptions{
		ChunkBytes:  chunkSize,
		CompressLZ4: true,
	})
	if err != nil {
		t.Fatalf("PublishBackup full B0: %v", err)
	}
	if b0.ChainDepth != 0 || b0.BaseBackupID != ([32]byte{}) || b0.ParentBackupID != ([32]byte{}) {
		t.Fatalf("B0 unexpected provenance: %+v", b0.Provenance())
	}
	if b0.NewChunkCount == 0 {
		t.Fatalf("B0 expected new chunks > 0, got %+v", b0.Provenance())
	}
	statsAfterB0 := repo.Stats()

	// 2. Incremental backup B1 referencing B0: mutate ONLY 1 chunk in shard 0, keep shard 1 identical.
	s0v1 := bytes.Clone(s0v0)
	copy(s0v1[chunkSize:chunkSize+64], bytes.Repeat([]byte("MUTATED-V1!"), 6))
	s1v1 := bytes.Clone(s1v0)

	auth1, cuts1 := partitionedTwoShardCuts(11, s0v1, s1v1)
	b1, err := repo.PublishBackup(t.Context(), filled32(2), auth1, cuts1, artifactInputs(s0v1, s1v1), BackupPublishOptions{
		ParentBackupID: b0.Digest,
		ChunkBytes:     chunkSize,
		CompressLZ4:    true,
	})
	if err != nil {
		t.Fatalf("PublishBackup inc B1: %v", err)
	}
	if b1.ChainDepth != 1 || b1.ParentBackupID != b0.Digest || b1.BaseBackupID != b0.Digest {
		t.Fatalf("B1 provenance mismatch: %+v (want base=parent=%x depth=1)", b1.Provenance(), b0.Digest[:8])
	}
	if b1.NewChunkCount != 1 || b1.ReusedChunkCount != 7 || b1.SavedBytes != uint64(7*chunkSize) {
		t.Fatalf("B1 dedup accounting: reused=%d new=%d saved=%d, want reused=7 new=1 saved=%d",
			b1.ReusedChunkCount, b1.NewChunkCount, b1.SavedBytes, 7*chunkSize)
	}
	statsAfterB1 := repo.Stats()
	if statsAfterB1.UniqueChunks != statsAfterB0.UniqueChunks+1 {
		t.Fatalf("unique chunks after B1=%d, want %d", statsAfterB1.UniqueChunks, statsAfterB0.UniqueChunks+1)
	}

	// 3. Incremental backup B2 referencing B1: keep shard 0 unchanged (ReuseUnchanged=true!) and mutate 1 chunk in shard 1.
	s0v2 := bytes.Clone(s0v1)
	s1v2 := bytes.Clone(s1v1)
	copy(s1v2[2*chunkSize:2*chunkSize+64], bytes.Repeat([]byte("MUTATED-V2!"), 6))

	auth2, cuts2 := partitionedTwoShardCuts(12, s0v2, s1v2)
	b2Inputs := []ArtifactInput{
		{Reader: nil, ReuseUnchanged: true}, // Zero bytes read for unchanged shard 0!
		{Reader: bytes.NewReader(s1v2)},
	}
	b2, err := repo.PublishBackup(t.Context(), filled32(3), auth2, cuts2, b2Inputs, BackupPublishOptions{
		ParentBackupID: b1.Digest,
		ChunkBytes:     chunkSize,
		CompressLZ4:    true,
	})
	if err != nil {
		t.Fatalf("PublishBackup inc B2: %v", err)
	}
	if b2.ChainDepth != 2 || b2.ParentBackupID != b1.Digest || b2.BaseBackupID != b0.Digest {
		t.Fatalf("B2 provenance mismatch: %+v", b2.Provenance())
	}
	if b2.NewChunkCount != 1 || b2.ReusedChunkCount != 7 || b2.SavedBytes != uint64(7*chunkSize) {
		t.Fatalf("B2 dedup accounting: reused=%d new=%d saved=%d, want reused=7 new=1 saved=%d",
			b2.ReusedChunkCount, b2.NewChunkCount, b2.SavedBytes, 7*chunkSize)
	}

	// Verify certificate serialization round-trip preserves all provenance fields.
	rawB2, err := AppendCertificate(nil, b2)
	if err != nil {
		t.Fatal(err)
	}
	openedB2, err := OpenCertificate(rawB2)
	if err != nil || openedB2.Digest != b2.Digest || openedB2.Provenance() != b2.Provenance() {
		t.Fatalf("OpenCertificate(B2) mismatch: %+v err=%v", openedB2.Provenance(), err)
	}

	// Reopen repository from disk and verify every backup in the chain restores exact bytes.
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	repo, err = OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatalf("reopen repository with full->inc->inc chain: %v", err)
	}
	defer repo.Close()

	wantPayloads := []struct {
		name     string
		cert     Certificate
		payloads [][]byte
	}{
		{"B0", b0, [][]byte{s0v0, s1v0}},
		{"B1", b1, [][]byte{s0v1, s1v1}},
		{"B2", b2, [][]byte{s0v2, s1v2}},
	}
	for _, tc := range wantPayloads {
		for idx, want := range tc.payloads {
			art, err := repo.OpenArtifact(tc.cert.Digest, idx)
			if err != nil {
				t.Fatalf("OpenArtifact(%s, %d): %v", tc.name, idx, err)
			}
			got, readErr := io.ReadAll(art)
			closeErr := art.Close()
			if readErr != nil || closeErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("OpenArtifact(%s, %d): len=%d want=%d readErr=%v closeErr=%v",
					tc.name, idx, len(got), len(want), readErr, closeErr)
			}
		}
	}

	// Verify BuildRestoreStagingRoot restores the depth-2 incremental cleanly.
	stagingDir := filepath.Join(t.TempDir(), "restore-stage")
	staged, err := BuildRestoreStagingRoot(t.Context(), stagingDir, limits, b2, stagingPermit(b2), repo)
	if err != nil {
		t.Fatalf("BuildRestoreStagingRoot(B2): %v", err)
	}
	for idx, want := range [][]byte{s0v2, s1v2} {
		rc, err := staged.Repository.OpenBackupArtifact(t.Context(), b2.Operation, b2.Groups[idx].Group)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("staged restore group %d mismatch", idx)
		}
	}
	if err := staged.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify an already-opened chunked PublishedArtifact remains valid after repo.Close().
	openedBeforeClose, err := repo.OpenArtifact(b2.Digest, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	gotAfterClose, readErr := io.ReadAll(openedBeforeClose)
	closeErr := openedBeforeClose.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(gotAfterClose, s0v2) {
		t.Fatalf("read after repo.Close failed: len=%d read=%v close=%v", len(gotAfterClose), readErr, closeErr)
	}

	// Offline deep scrub must report 100% clean with LZ4 chunks verified.
	scrub, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true})
	if err != nil {
		t.Fatalf("ScrubRepository: %v", err)
	}
	if !scrub.OK || scrub.BackupCount != 3 || !scrub.ParentChainsClosed || !scrub.RangeCoverageOK || scrub.ChunkLZ4Verified == 0 {
		t.Fatalf("ScrubRepository unexpected report: %+v", scrub)
	}
}

func TestCollectConsistentLiveReopensCleanly(t *testing.T) {
	dir := t.TempDir()
	payloads := [][]byte{bytes.Repeat([]byte{0x11}, 8192), bytes.Repeat([]byte{0x22}, 8192)}
	auth, cuts := partitionedTwoShardCuts(20, payloads[0], payloads[1])
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_050_000_000, Logical: 2}
	sources := []ConsistentArtifactSource{
		{
			Group:        auth.Groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: cuts[0]},
			ProbeClock:   func(context.Context) (ClockProbeResult, error) { return ClockProbeResult{CommitClock: t1}, nil },
		},
		{
			Group:        auth.Groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: cuts[1]},
			ProbeClock:   func(context.Context) (ClockProbeResult, error) { return ClockProbeResult{CommitClock: t2}, nil },
		},
	}

	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	cc, err := repo.CollectConsistentIncrementalLive(t.Context(), filled32(77), auth, hlc.Timestamp{}, sources, acceptCuts, BackupPublishOptions{
		ChunkBytes:  4 << 10,
		CompressLZ4: true,
	})
	if err != nil {
		t.Fatalf("CollectConsistentIncrementalLive: %v", err)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening must succeed (previously consistent-*.cert caused ErrRepository!).
	reopened, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("reopen after CollectConsistentIncrementalLive: %v", err)
	}
	defer reopened.Close()
	gotCC, err := reopened.ReadConsistentCertificate(cc.Certificate)
	if err != nil || gotCC.Digest != cc.Digest || gotCC.SnapshotTimestamp != t2 {
		t.Fatalf("ReadConsistentCertificate after reopen: got=%+v err=%v", gotCC, err)
	}
}

func TestPruneRepositoryDependencySafetyAndOrphanSweep(t *testing.T) {
	dir := t.TempDir()
	limits := RepositoryLimits{
		MaxBackups:       16,
		MaxArtifacts:     64,
		MaxArtifactBytes: 4 << 20,
		MaxDiskBytes:     32 << 20,
	}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	const chunkSize = 4 << 10
	// Chain A: fullA -> incA1 -> incA2
	a0s0 := bytes.Repeat([]byte("chainA-s0-v0----"), chunkSize/4)
	a0s1 := bytes.Repeat([]byte("chainA-s1-v0----"), chunkSize/4)
	authA0, cutsA0 := partitionedTwoShardCuts(10, a0s0, a0s1)
	fullA, err := repo.PublishBackup(t.Context(), filled32(10), authA0, cutsA0, artifactInputs(a0s0, a0s1), BackupPublishOptions{ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}

	a1s0 := bytes.Clone(a0s0)
	copy(a1s0[:32], bytes.Repeat([]byte("A1"), 16))
	authA1, cutsA1 := partitionedTwoShardCuts(11, a1s0, a0s1)
	incA1, err := repo.PublishBackup(t.Context(), filled32(11), authA1, cutsA1, artifactInputs(a1s0, a0s1), BackupPublishOptions{ParentBackupID: fullA.Digest, ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}

	a2s1 := bytes.Clone(a0s1)
	copy(a2s1[:32], bytes.Repeat([]byte("A2"), 16))
	authA2, cutsA2 := partitionedTwoShardCuts(12, a1s0, a2s1)
	incA2, err := repo.PublishBackup(t.Context(), filled32(12), authA2, cutsA2, artifactInputs(a1s0, a2s1), BackupPublishOptions{ParentBackupID: incA1.Digest, ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}

	// Chain B (independent obsolete chain): fullB -> incB1
	b0s0 := bytes.Repeat([]byte("chainB-s0-v0----"), chunkSize/4)
	b0s1 := bytes.Repeat([]byte("chainB-s1-v0----"), chunkSize/4)
	authB0, cutsB0 := partitionedTwoShardCuts(20, b0s0, b0s1)
	fullB, err := repo.PublishBackup(t.Context(), filled32(20), authB0, cutsB0, artifactInputs(b0s0, b0s1), BackupPublishOptions{ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}
	b1s0 := bytes.Clone(b0s0)
	copy(b1s0[:32], bytes.Repeat([]byte("B1"), 16))
	authB1, cutsB1 := partitionedTwoShardCuts(21, b1s0, b0s1)
	incB1, err := repo.PublishBackup(t.Context(), filled32(21), authB1, cutsB1, artifactInputs(b1s0, b0s1), BackupPublishOptions{ParentBackupID: fullB.Digest, ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}

	// Inject orphaned partial upload artifacts + unreachable orphan chunk.
	orphanChunkHash := sha256.Sum256([]byte("unreachable-orphan-chunk-data"))
	orphanFiles := []string{
		certificateTempName(filled32(91)),
		artifactTempName(filled32(92), 0),
		recipeTempName(filled32(93), 0),
		chunkTempName(orphanChunkHash, 99),
		liveDraftName(filled32(94), 0),
		resumeName(filled32(95)),
		chunkName(orphanChunkHash),
	}
	for _, name := range orphanFiles {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("orphan-bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Direct Release(fullA) MUST refuse because incA1/incA2 depend on it.
	if err := repo.Release(fullA.Digest); !errors.Is(err, ErrBackupHasDependents) {
		t.Fatalf("Release(fullA) err=%v, want ErrBackupHasDependents", err)
	}
	// 2. Explicit PruneRepository DeleteDigests=[fullA] without cascade MUST refuse.
	if _, err := repo.PruneRepository(t.Context(), PrunePolicy{
		DeleteDigests: [][32]byte{fullA.Digest},
	}); !errors.Is(err, ErrBackupHasDependents) {
		t.Fatalf("PruneRepository(DeleteDigests=[fullA]) err=%v, want ErrBackupHasDependents", err)
	}

	// 3. DryRun preview must not delete anything.
	dryReport, err := repo.PruneRepository(t.Context(), PrunePolicy{
		RetainDigests: [][32]byte{incA2.Digest},
		SweepOrphans:  true,
		DryRun:        true,
	})
	if err != nil {
		t.Fatalf("DryRun prune: %v", err)
	}
	if len(dryReport.PinnedByDependency) != 2 || len(dryReport.DeletedBackups) != 2 || dryReport.DeletedOrphanFiles != len(orphanFiles) {
		t.Fatalf("DryRun report unexpected: %+v", dryReport)
	}
	if repo.Stats().Backups != 5 {
		t.Fatalf("DryRun mutated repo: backups=%d", repo.Stats().Backups)
	}

	// 4. Execute PruneRepository retaining incA2 + sweeping orphans:
	//    - fullA and incA1 MUST be pinned by dependency!
	//    - incB1 and fullB MUST be deleted leaf-to-root!
	//    - ALL orphan partial uploads + unreachable orphan chunk MUST be reclaimed!
	pruneReport, err := repo.PruneRepository(t.Context(), PrunePolicy{
		RetainDigests: [][32]byte{incA2.Digest},
		SweepOrphans:  true,
	})
	if err != nil {
		t.Fatalf("PruneRepository: %v", err)
	}
	if len(pruneReport.RetainedBackups) != 3 || len(pruneReport.PinnedByDependency) != 2 ||
		len(pruneReport.DeletedBackups) != 2 || pruneReport.DeletedOrphanFiles != len(orphanFiles) {
		t.Fatalf("PruneReport unexpected: %+v", pruneReport)
	}
	if dryReport.DeletedChunks != pruneReport.DeletedChunks ||
		dryReport.DeletedOrphanFiles != pruneReport.DeletedOrphanFiles ||
		dryReport.ReclaimedBytes != pruneReport.ReclaimedBytes {
		t.Fatalf("DryRun (%+v) did not match actual prune (%+v)", dryReport, pruneReport)
	}
	if pruneReport.DeletedBackups[0] != incB1.Digest || pruneReport.DeletedBackups[1] != fullB.Digest {
		t.Fatalf("expected leaf-to-root deletion [incB1, fullB], got %x", pruneReport.DeletedBackups)
	}
	for _, name := range orphanFiles {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphan file %q was not swept: %v", name, err)
		}
	}
	// Verify retained chain A is still 100% readable & scrub-clean.
	for _, cert := range []Certificate{fullA, incA1, incA2} {
		for idx := range cert.Groups {
			rc, err := repo.OpenArtifact(cert.Digest, idx)
			if err != nil {
				t.Fatalf("OpenArtifact retained %x[%d]: %v", cert.Digest[:8], idx, err)
			}
			_, readErr := io.ReadAll(rc)
			if closeErr := rc.Close(); readErr != nil || closeErr != nil {
				t.Fatalf("read retained %x[%d]: read=%v close=%v", cert.Digest[:8], idx, readErr, closeErr)
			}
		}
	}
	scrub, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true, FailOnOrphans: true})
	if err != nil || !scrub.OK || scrub.BackupCount != 3 {
		t.Fatalf("post-prune scrub failed: ok=%t err=%v findings=%+v", scrub.OK, err, scrub.Findings)
	}

	// 5. Cascade delete Chain A cleanly leaves 0 backups and 0 chunks.
	cascadeReport, err := repo.PruneRepository(t.Context(), PrunePolicy{
		DeleteDigests:           [][32]byte{fullA.Digest},
		AllowCascadeChainDelete: true,
		SweepOrphans:            true,
	})
	if err != nil {
		t.Fatalf("cascade prune: %v", err)
	}
	if len(cascadeReport.DeletedBackups) != 3 || repo.Stats().Backups != 0 || repo.Stats().UniqueChunks != 0 || repo.Stats().DiskBytes != 0 {
		t.Fatalf("post-cascade state unexpected: report=%+v stats=%+v", cascadeReport, repo.Stats())
	}
}

type flakyCountingExporter struct {
	payload   []byte
	cut       GroupCut
	failTimes int32
	calls     atomic.Int32
	failErr   error
	blockCh   <-chan struct{}
}

func (e *flakyCountingExporter) Export(ctx context.Context, req LiveRequest, dst io.Writer) (GroupCut, error) {
	n := e.calls.Add(1)
	if e.blockCh != nil {
		select {
		case <-e.blockCh:
		case <-ctx.Done():
			return GroupCut{}, context.Cause(ctx)
		}
	}
	if n <= e.failTimes {
		// Write a partial chunk before injecting transient failure.
		if len(e.payload) > 64 {
			_, _ = dst.Write(e.payload[:64])
		}
		return GroupCut{}, e.failErr
	}
	if _, err := dst.Write(e.payload); err != nil {
		return GroupCut{}, err
	}
	cut := e.cut
	cut.Group = req.Group
	cut.SourceMember = req.SourceMember
	cut.ArtifactBytes = uint64(len(e.payload))
	cut.ArtifactHash = sha256.Sum256(e.payload)
	return cut, nil
}

func TestResumableThrottledRetryAndCancellationNoGoroutineLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	// 1. Token-bucket RateLimiter accuracy + immediate cancel.
	limiter := NewRateLimiter(64<<10, 8<<10) // 64 KiB/s, 8 KiB burst
	start := time.Now()
	if err := limiter.WaitN(t.Context(), 16<<10); err != nil {
		t.Fatalf("WaitN: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("RateLimiter did not throttle: elapsed=%v for 16 KiB at 64 KiB/s (burst 8 KiB)", elapsed)
	}
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := limiter.WaitN(cancelCtx, 32<<10); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled WaitN err=%v, want context.Canceled", err)
	}

	// 2. Transient I/O fault injection with exponential backoff retry + bounded concurrency.
	dir := t.TempDir()
	limits := RepositoryLimits{MaxBackups: 4, MaxArtifacts: 16, MaxArtifactBytes: 2 << 20, MaxDiskBytes: 8 << 20}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}

	p0 := bytes.Repeat([]byte("shard0-retry-payload"), 1024)
	p1 := bytes.Repeat([]byte("shard1-retry-payload"), 1024)
	auth, cuts := partitionedTwoShardCuts(30, p0, p1)
	exp0 := &flakyCountingExporter{payload: p0, cut: cuts[0], failTimes: 2, failErr: ErrTransientIO}
	exp1 := &flakyCountingExporter{payload: p1, cut: cuts[1], failTimes: 1, failErr: io.ErrUnexpectedEOF}
	sources := []LiveArtifactSource{
		{Group: auth.Groups[0], SourceMember: 1, Exporter: exp0},
		{Group: auth.Groups[1], SourceMember: 2, Exporter: exp1},
	}

	cert, err := repo.CollectIncrementalLive(t.Context(), filled32(31), auth, sources, acceptCuts, BackupPublishOptions{
		ChunkBytes:  4 << 10,
		CompressLZ4: true,
		IO: TransferOptions{
			MaxConcurrency: 2,
			BytesPerSecond: 4 << 20,
			Retry: RetryPolicy{
				MaxAttempts:  4,
				InitialDelay: 2 * time.Millisecond,
				MaxDelay:     10 * time.Millisecond,
				Jitter:       0.2,
			},
		},
	})
	if err != nil {
		t.Fatalf("CollectIncrementalLive with retries: %v", err)
	}
	if exp0.calls.Load() != 3 || exp1.calls.Load() != 2 {
		t.Fatalf("unexpected retry call counts: exp0=%d exp1=%d", exp0.calls.Load(), exp1.calls.Load())
	}
	if _, err := repo.Certificate(cert.Digest); err != nil {
		t.Fatalf("Certificate missing after retry success: %v", err)
	}

	// 3. Resumable interrupted backup: group 0 completes, group 1 fails permanently ->
	//    zero visible backup, repo reopens cleanly, retry skips re-exporting group 0!
	permErr := errors.New("permanent shard 1 maintenance")
	rExp0 := &flakyCountingExporter{payload: p0, cut: cuts[0]}
	rExp1 := &flakyCountingExporter{payload: p1, cut: cuts[1], failTimes: 1, failErr: permErr}
	resumableOp := filled32(32)
	resumableSources := []LiveArtifactSource{
		{Group: auth.Groups[0], SourceMember: 1, Exporter: rExp0},
		{Group: auth.Groups[1], SourceMember: 2, Exporter: rExp1},
	}
	_, err = repo.CollectIncrementalLive(t.Context(), resumableOp, auth, resumableSources, acceptCuts, BackupPublishOptions{
		ParentBackupID: cert.Digest,
		ChunkBytes:     4 << 10,
		CompressLZ4:    true,
		IO: TransferOptions{
			MaxConcurrency: 1, // deterministic group 0 before group 1
			Resumable:      true,
		},
	})
	if !errors.Is(err, permErr) {
		t.Fatalf("interrupted resumable backup err=%v, want %v", err, permErr)
	}
	if repo.Stats().Backups != 1 {
		t.Fatalf("interrupted backup became visible: backups=%d", repo.Stats().Backups)
	}

	// Reopen repository across simulated process restart and resume!
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	repo, err = OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatalf("reopen with resumable checkpoint: %v", err)
	}
	if repo.Stats().Backups != 1 {
		t.Fatalf("reopened repo exposed uncommitted resumable backup: %+v", repo.Stats())
	}
	resumedCert, err := repo.CollectIncrementalLive(t.Context(), resumableOp, auth, resumableSources, acceptCuts, BackupPublishOptions{
		ParentBackupID: cert.Digest,
		ChunkBytes:     4 << 10,
		CompressLZ4:    true,
		IO: TransferOptions{
			MaxConcurrency: 1,
			Resumable:      true,
		},
	})
	if err != nil {
		t.Fatalf("resumed CollectIncrementalLive: %v", err)
	}
	if rExp0.calls.Load() != 1 {
		t.Fatalf("group 0 was re-exported on resume: calls=%d, want 1", rExp0.calls.Load())
	}
	if rExp1.calls.Load() != 2 {
		t.Fatalf("group 1 calls=%d, want 2", rExp1.calls.Load())
	}
	if resumedCert.ParentBackupID != cert.Digest || resumedCert.ChainDepth != 1 {
		t.Fatalf("resumedCert provenance=%+v", resumedCert.Provenance())
	}

	// 4. Context cancellation during concurrent export + LiveClient.Export must abort
	//    immediately, publish nothing, and leak zero goroutines.
	blockCh := make(chan struct{})
	cancelOpCtx, cancelOp := context.WithCancel(t.Context())
	cExp0 := &flakyCountingExporter{payload: p0, cut: cuts[0], blockCh: blockCh}
	cExp1 := &flakyCountingExporter{payload: p1, cut: cuts[1], blockCh: blockCh}
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancelOp()
	}()
	_, err = repo.CollectIncrementalLive(cancelOpCtx, filled32(33), auth, []LiveArtifactSource{
		{Group: auth.Groups[0], SourceMember: 1, Exporter: cExp0},
		{Group: auth.Groups[1], SourceMember: 2, Exporter: cExp1},
	}, acceptCuts, BackupPublishOptions{
		ChunkBytes: 4 << 10,
		IO:         TransferOptions{MaxConcurrency: 2},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled CollectIncrementalLive err=%v, want context.Canceled", err)
	}
	if repo.Stats().Backups != 2 {
		t.Fatalf("canceled backup became visible: %+v", repo.Stats())
	}

	// Also verify LiveClient.Export cancels immediately on ctx cancel despite long deadline.
	serverConn, clientConn := net.Pipe()
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		defer serverConn.Close()
		var reqBuf [LiveRequestBytes]byte
		_, _ = io.ReadFull(serverConn, reqBuf[:])
		// Hang forever without sending response.
		_, _ = io.ReadAll(serverConn)
	}()
	longDeadline := func() time.Time { return time.Now().Add(30 * time.Second) }
	liveClient := LiveClient{
		Open: func(context.Context) (rafttransport.PeerConnection, error) {
			return liveTestConnection{clientConn}, nil
		},
		ReadDeadline:  longDeadline,
		WriteDeadline: longDeadline,
	}
	liveCtx, cancelLive := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancelLive()
	liveStart := time.Now()
	_, liveErr := liveClient.Export(liveCtx, LiveRequest{Operation: filled32(44), Group: auth.Groups[0], SourceMember: 1}, io.Discard)
	if !errors.Is(liveErr, context.DeadlineExceeded) {
		t.Fatalf("canceled LiveClient.Export err=%v, want DeadlineExceeded", liveErr)
	}
	if time.Since(liveStart) > 2*time.Second {
		t.Fatalf("LiveClient.Export did not cancel promptly: elapsed=%v", time.Since(liveStart))
	}
	<-serverDone
	_ = repo.Close()

	assertNoGoroutineLeak(t, baseGoroutines)
}

func TestScrubRepositoryDetectsEveryCorruptionAndRangeHole(t *testing.T) {
	const chunkSize = 4 << 10
	buildCleanRepo := func(t *testing.T) (string, Certificate, Certificate) {
		t.Helper()
		dir := t.TempDir()
		limits := RepositoryLimits{MaxBackups: 8, MaxArtifacts: 32, MaxArtifactBytes: 2 << 20, MaxDiskBytes: 16 << 20}
		repo, err := OpenBackupRepository(dir, limits)
		if err != nil {
			t.Fatal(err)
		}
		p0 := bytes.Repeat([]byte("compressible-shard-zero-"), chunkSize/4)
		p1 := bytes.Repeat([]byte("compressible-shard-one--"), chunkSize/4)
		auth0, cuts0 := partitionedTwoShardCuts(1, p0, p1)
		b0, err := repo.PublishBackup(t.Context(), filled32(1), auth0, cuts0, artifactInputs(p0, p1), BackupPublishOptions{ChunkBytes: chunkSize, CompressLZ4: true})
		if err != nil {
			t.Fatal(err)
		}
		p0v1 := bytes.Clone(p0)
		copy(p0v1[:32], bytes.Repeat([]byte("INC1"), 8))
		auth1, cuts1 := partitionedTwoShardCuts(2, p0v1, p1)
		b1, err := repo.PublishBackup(t.Context(), filled32(2), auth1, cuts1, artifactInputs(p0v1, p1), BackupPublishOptions{ParentBackupID: b0.Digest, ChunkBytes: chunkSize, CompressLZ4: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Close(); err != nil {
			t.Fatal(err)
		}
		return dir, b0, b1
	}

	findChunkFile := func(t *testing.T, dir string) string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if _, ok := parseDigestName(e.Name(), "k-"); ok {
				return filepath.Join(dir, e.Name())
			}
		}
		t.Fatal("no chunk file found")
		return ""
	}

	t.Run("flipped-byte-in-lz4-chunk", func(t *testing.T) {
		dir, _, _ := buildCleanRepo(t)
		cPath := findChunkFile(t, dir)
		raw, err := os.ReadFile(cPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[chunkBlobHeaderBytes] ^= 0xFF
		if err := os.WriteFile(cPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !hasFindingKind(report.Findings, "chunk_checksum_mismatch") {
			t.Fatalf("expected chunk_checksum_mismatch, got %+v", report.Findings)
		}
	})

	t.Run("resigned-corrupt-lz4-payload", func(t *testing.T) {
		dir, _, _ := buildCleanRepo(t)
		cPath := findChunkFile(t, dir)
		raw, err := os.ReadFile(cPath)
		if err != nil {
			t.Fatal(err)
		}
		// Flip LZ4 stream byte AND re-sign trailing SHA-256 to prove LZ4
		// decompression itself catches invalid compressed data.
		raw[chunkBlobHeaderBytes] ^= 0xFF
		sum := sha256.Sum256(raw[:len(raw)-chunkBlobTrailerBytes])
		copy(raw[len(raw)-chunkBlobTrailerBytes:], sum[:])
		if err := os.WriteFile(cPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || (!hasFindingKind(report.Findings, "chunk_lz4_corrupt") && !hasFindingKind(report.Findings, "chunk_raw_hash_mismatch")) {
			t.Fatalf("expected chunk_lz4_corrupt or chunk_raw_hash_mismatch, got %+v", report.Findings)
		}
	})

	t.Run("truncated-chunk", func(t *testing.T) {
		dir, _, _ := buildCleanRepo(t)
		cPath := findChunkFile(t, dir)
		info, err := os.Stat(cPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(cPath, info.Size()/2); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !hasFindingKind(report.Findings, "chunk_truncated") {
			t.Fatalf("expected chunk_truncated, got %+v", report.Findings)
		}
	})

	t.Run("missing-parent-in-chain", func(t *testing.T) {
		dir, b0, _ := buildCleanRepo(t)
		if err := os.Remove(filepath.Join(dir, certificateName(b0.Digest))); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{StrictSingleKeyspace: true})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || report.ParentChainsClosed || !hasFindingKind(report.Findings, "missing_parent") {
			t.Fatalf("expected missing_parent, got chains_closed=%t findings=%+v", report.ParentChainsClosed, report.Findings)
		}
	})

	t.Run("range-coverage-hole-and-overlap", func(t *testing.T) {
		dir := t.TempDir()
		limits := RepositoryLimits{MaxBackups: 4, MaxArtifacts: 16, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 8 << 20}
		repo, err := OpenBackupRepository(dir, limits)
		if err != nil {
			t.Fatal(err)
		}
		p0 := bytes.Repeat([]byte("a"), 4096)
		p1 := bytes.Repeat([]byte("b"), 4096)
		c0 := backupCut(1)
		c0.OwnedRange = distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: keyPoint(0x40)}}
		c0.ArtifactBytes, c0.ArtifactHash = uint64(len(p0)), sha256.Sum256(p0)
		c1 := backupCut(2)
		c1.OwnedRange = distribution.KeyRange{Start: keyPoint(0x60), End: distribution.KeyspaceEnd{Max: true}} // Hole [0x40, 0x60)!
		c1.ArtifactBytes, c1.ArtifactHash = uint64(len(p1)), sha256.Sum256(p1)
		auth := CatalogCut{Generation: 1, Digest: filled32(5), PolicyGeneration: 2, Groups: []raftmember.GroupKey{c0.Group, c1.Group}}
		cert, err := Certify(filled32(6), auth, []GroupCut{c0, c1})
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Publish(cert, artifactInputs(p0, p1)...); err != nil {
			t.Fatal(err)
		}
		_ = repo.Close()

		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || report.RangeCoverageOK || !hasFindingKind(report.Findings, "range_coverage_gap") {
			t.Fatalf("expected range_coverage_gap, got %+v", report.Findings)
		}

		// Also verify overlap detection directly.
		c0Overlap := c0
		c0Overlap.OwnedRange = distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: keyPoint(0x90)}}
		c1Overlap := c1
		c1Overlap.OwnedRange = distribution.KeyRange{Start: keyPoint(0x80), End: distribution.KeyspaceEnd{Max: true}}
		issues := VerifyRangeCoverage([]GroupCut{c0Overlap, c1Overlap}, false)
		if len(issues) == 0 || issues[0].Kind != "range_coverage_overlap" {
			t.Fatalf("expected range_coverage_overlap, got %+v", issues)
		}
	})

	t.Run("foreign-build-identity", func(t *testing.T) {
		dir, b0, _ := buildCleanRepo(t)
		foreign := foreignBuildCertificate(t, b0, true)
		rawForeign, err := AppendCertificate(nil, foreign)
		if err != nil {
			t.Fatal(err)
		}
		// Write foreign cert alongside its recipes (just checking buildgate finding).
		if err := os.WriteFile(filepath.Join(dir, certificateName(foreign.Digest)), rawForeign, 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubRepository(t.Context(), dir, ScrubOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !hasFindingKind(report.Findings, "build_identity_mismatch") {
			t.Fatalf("expected build_identity_mismatch, got %+v", report.Findings)
		}
	})
}

func TestPruneRepositoryPinsActivePITRWindowAnchor(t *testing.T) {
	dir := t.TempDir()
	limits := RepositoryLimits{MaxBackups: 8, MaxArtifacts: 32, MaxArtifactBytes: 2 << 20, MaxDiskBytes: 16 << 20}
	repo, err := OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	p0 := bytes.Repeat([]byte("pitr-window-s0-"), 512)
	p1 := bytes.Repeat([]byte("pitr-window-s1-"), 512)
	t1 := hlc.Timestamp{WallTime: 1_700_000_001_000_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_002_000_000_000, Logical: 1}
	t3 := hlc.Timestamp{WallTime: 1_700_000_003_000_000_000, Logical: 1}

	collectAt := func(op byte, gen uint64, ts hlc.Timestamp, parent [32]byte) ConsistentCertificate {
		auth, cuts := partitionedTwoShardCuts(gen, p0, p1)
		sources := []ConsistentArtifactSource{
			{Group: auth.Groups[0], SourceMember: 1, Exporter: consistentTestExporter{payload: p0, cut: cuts[0], cutTS: ts}, ProbeClock: probeArmedAt(ts)},
			{Group: auth.Groups[1], SourceMember: 2, Exporter: consistentTestExporter{payload: p1, cut: cuts[1], cutTS: ts}, ProbeClock: probeArmedAt(ts)},
		}
		cc, err := repo.CollectConsistentIncrementalLive(t.Context(), filled32(op), auth, ts, sources, acceptCuts, BackupPublishOptions{
			ParentBackupID: parent,
			ChunkBytes:     4 << 10,
			CompressLZ4:    true,
		})
		if err != nil {
			t.Fatalf("collect op=%d: %v", op, err)
		}
		return cc
	}

	c1 := collectAt(51, 1, t1, [32]byte{})
	c2 := collectAt(52, 2, t2, [32]byte{})
	c3 := collectAt(53, 3, t3, c2.Certificate.Digest)

	// PITR window starts between t2 and t3 -> c2 (anchor) and c3 (in-window) must
	// be pinned, while c1 (earlier obsolete full backup) is safely pruned!
	windowStart := hlc.Timestamp{WallTime: 1_700_000_002_500_000_000, Logical: 0}
	rep, err := repo.PruneRepository(t.Context(), PrunePolicy{
		PITRWindowStartHLC: windowStart,
		SweepOrphans:       true,
	})
	if err != nil {
		t.Fatalf("PruneRepository PITR window: %v", err)
	}
	if len(rep.DeletedBackups) != 1 || rep.DeletedBackups[0] != c1.Certificate.Digest {
		t.Fatalf("expected only c1 deleted, got %x", rep.DeletedBackups)
	}
	if len(rep.RetainedBackups) != 2 || len(rep.PinnedByPITRWindow) != 2 {
		t.Fatalf("expected c2 & c3 pinned by PITR window, got %+v", rep)
	}
	_ = c3
}

func hasFindingKind(findings []ScrubFinding, kind string) bool {
	for _, f := range findings {
		if f.Kind == kind {
			return true
		}
	}
	return false
}
