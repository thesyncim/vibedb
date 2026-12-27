package pitr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/ratelimit"
)

func TestPITRIncrementalChainDedupAndDependencySafePrune(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	archiver := NewArchiverWithOptions(store, ArchiverOptions{MaxConcurrency: 4})

	baseTime := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	sharedA := bytes.Repeat([]byte("shared-table-a-"), 512)
	sharedB := bytes.Repeat([]byte("shared-table-b-"), 512)
	oldOnly := bytes.Repeat([]byte("old-standalone-"), 512)
	changedB1 := bytes.Repeat([]byte("mutated-b-inc1-"), 512)
	changedA2 := bytes.Repeat([]byte("mutated-a-inc2-"), 512)

	// Unrelated obsolete full backup at LSN 0.
	if _, err := archiver.ArchiveBaseBackup(ctx, "old-full", 0, baseTime.Add(-time.Hour).UnixNano(), []ArtifactInput{
		{Path: "old/data.bin", Data: oldOnly},
	}); err != nil {
		t.Fatal(err)
	}

	// Chain: full-0 -> inc-1 -> inc-2.
	full0, err := archiver.ArchiveBaseBackup(ctx, "full-0", 10, baseTime.UnixNano(), []ArtifactInput{
		{Path: "shard0/a.bin", Data: sharedA},
		{Path: "shard1/b.bin", Data: sharedB},
	})
	if err != nil {
		t.Fatalf("ArchiveBaseBackup full-0: %v", err)
	}
	if full0.ChainDepth != 0 || full0.NewChunkCount != 2 {
		t.Fatalf("full-0 unexpected metadata: %+v", full0)
	}

	inc1, err := archiver.ArchiveIncrementalBackup(ctx, "inc-1", "full-0", 20, baseTime.Add(time.Minute).UnixNano(), []ArtifactInput{
		{Path: "shard0/a.bin", Data: sharedA},   // reused!
		{Path: "shard1/b.bin", Data: changedB1}, // new!
	})
	if err != nil {
		t.Fatalf("ArchiveIncrementalBackup inc-1: %v", err)
	}
	if inc1.BaseBackupID != "full-0" || inc1.ParentBackupID != "full-0" || inc1.ChainDepth != 1 ||
		inc1.ReusedChunkCount != 1 || inc1.NewChunkCount != 1 || inc1.SavedBytes != uint64(len(sharedA)) {
		t.Fatalf("inc-1 provenance/dedup mismatch: %+v", inc1)
	}

	inc2, err := archiver.ArchiveIncrementalBackup(ctx, "inc-2", "inc-1", 30, baseTime.Add(2*time.Minute).UnixNano(), []ArtifactInput{
		{Path: "shard0/a.bin", Data: changedA2}, // new!
		{Path: "shard1/b.bin", Data: changedB1}, // reused from inc-1!
	})
	if err != nil {
		t.Fatalf("ArchiveIncrementalBackup inc-2: %v", err)
	}
	if inc2.BaseBackupID != "full-0" || inc2.ParentBackupID != "inc-1" || inc2.ChainDepth != 2 ||
		inc2.ReusedChunkCount != 1 || inc2.NewChunkCount != 1 || inc2.SavedBytes != uint64(len(changedB1)) {
		t.Fatalf("inc-2 provenance/dedup mismatch: %+v", inc2)
	}

	// Idempotent retry of inc-2 must succeed without ErrConflict.
	if retryInc2, err := archiver.ArchiveIncrementalBackup(ctx, "inc-2", "inc-1", 30, baseTime.Add(2*time.Minute).UnixNano(), []ArtifactInput{
		{Path: "shard0/a.bin", Data: changedA2},
		{Path: "shard1/b.bin", Data: changedB1},
	}); err != nil || retryInc2.BackupID != "inc-2" {
		t.Fatalf("idempotent retry inc-2: err=%v got=%+v", err, retryInc2)
	}

	// PruneBefore(cutoffLSN=30): inc-2 is retained at LSN 30, so full-0 and inc-1
	// MUST be pinned by dependency while old-full and its unreferenced blob ARE deleted!
	pruneRes, err := PruneBefore(ctx, store, 30)
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruneRes.DeletedBackups != 1 || pruneRes.DeletedBlobs != 1 ||
		pruneRes.RetainedBackups != 3 || pruneRes.PinnedByDependency != 2 {
		t.Fatalf("unexpected PruneResult: %+v", pruneRes)
	}

	// InspectArchive and ScrubArchive must both report closed parent chains & OK.
	status, err := InspectArchive(ctx, store)
	if err != nil || status.BackupCount != 3 {
		t.Fatalf("InspectArchive post-prune: count=%d err=%v", status.BackupCount, err)
	}
	scrub, err := ScrubArchive(ctx, store, ScrubOptions{})
	if err != nil || !scrub.OK || !scrub.ParentChainsClosed || scrub.BackupCount != 3 {
		t.Fatalf("ScrubArchive post-prune: ok=%t chains=%t err=%v findings=%+v",
			scrub.OK, scrub.ParentChainsClosed, err, scrub.Findings)
	}
}

func TestPITRScrubArchiveDetectsCorruptionChainAndHLCGaps(t *testing.T) {
	ctx := t.Context()
	buildFixture := func(t *testing.T, t2Delta time.Duration) (string, *FileStore, string, string) {
		t.Helper()
		dir := t.TempDir()
		store, err := NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		archiver := NewArchiver(store)
		t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		dataA := bytes.Repeat([]byte("pitr-blob-a-"), 512)
		dataB := bytes.Repeat([]byte("pitr-blob-b-"), 512)
		if _, err := archiver.ArchiveBaseBackup(ctx, "base-0", 0, t0.UnixNano(), []ArtifactInput{
			{Path: "db/a.bin", Data: dataA},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := archiver.ArchiveIncrementalBackup(ctx, "inc-1", "base-0", 0, t0.Add(time.Second).UnixNano(), []ArtifactInput{
			{Path: "db/a.bin", Data: dataA},
			{Path: "db/b.bin", Data: dataB},
		}); err != nil {
			t.Fatal(err)
		}
		enc := NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, CompressionLZ4)
		for i := uint64(1); i <= 4; i++ {
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: t0.Add(time.Duration(i+1) * time.Second).UnixNano(),
				Kind:              RecordPut,
				Key:               EntryKey("g1", i),
				Value:             bytes.Repeat([]byte("compressible-wal-payload-"), 16),
			}); err != nil {
				t.Fatal(err)
			}
		}
		seg1, sha1, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, bytes.Clone(seg1)); err != nil {
			t.Fatal(err)
		}

		enc.Reset(2, sha1, CompressionLZ4)
		t2Start := t0.Add(5*time.Second + t2Delta)
		for i := uint64(5); i <= 8; i++ {
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: t2Start.Add(time.Duration(i-5) * time.Second).UnixNano(),
				Kind:              RecordPut,
				Key:               EntryKey("g1", i),
				Value:             bytes.Repeat([]byte("compressible-wal-payload-"), 16),
			}); err != nil {
				t.Fatal(err)
			}
		}
		seg2, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, bytes.Clone(seg2)); err != nil {
			t.Fatal(err)
		}
		seg2Key := walSegmentObjectKey(5, 8, 2)
		blobBKey := blobObjectKey(sha256Hex(dataB))
		return dir, store, seg2Key, blobBKey
	}

	t.Run("clean-archive", func(t *testing.T) {
		_, store, _, _ := buildFixture(t, time.Second)
		report, err := ScrubArchive(ctx, store, ScrubOptions{MaxHLCGap: 10 * time.Second, RequireMonotonicTimestamps: true})
		if err != nil || !report.OK || !report.ChainVerified || !report.Continuous || !report.ParentChainsClosed {
			t.Fatalf("clean scrub failed: err=%v report=%+v", err, report)
		}
	})

	t.Run("wal-hlc-gap", func(t *testing.T) {
		_, store, _, _ := buildFixture(t, 5*time.Minute)
		report, err := ScrubArchive(ctx, store, ScrubOptions{MaxHLCGap: 30 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !pitrHasFinding(report.Findings, "wal_hlc_gap") {
			t.Fatalf("expected wal_hlc_gap, got %+v", report.Findings)
		}
	})

	t.Run("corrupted-lz4-wal-segment", func(t *testing.T) {
		dir, store, seg2Key, _ := buildFixture(t, time.Second)
		segPath := filepath.Join(dir, filepath.FromSlash(seg2Key))
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		// Re-sign corrupted LZ4 payload to prove LZ4 decompression detects corruption.
		raw[SegmentHeaderSize] ^= 0xFF
		sum := sha256.Sum256(raw[:len(raw)-SegmentChecksumSize])
		copy(raw[len(raw)-SegmentChecksumSize:], sum[:])
		if err := os.WriteFile(segPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubArchive(ctx, store, ScrubOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !pitrHasFinding(report.Findings, "segment_lz4_corrupt") {
			t.Fatalf("expected segment_lz4_corrupt, got %+v", report.Findings)
		}
	})

	t.Run("truncated-blob", func(t *testing.T) {
		dir, store, _, blobBKey := buildFixture(t, time.Second)
		blobPath := filepath.Join(dir, filepath.FromSlash(blobBKey))
		if err := os.Truncate(blobPath, 16); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubArchive(ctx, store, ScrubOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || !pitrHasFinding(report.Findings, "blob_size_mismatch") {
			t.Fatalf("expected blob_size_mismatch, got %+v", report.Findings)
		}
	})

	t.Run("missing-parent-manifest", func(t *testing.T) {
		_, store, _, _ := buildFixture(t, time.Second)
		if err := store.Delete(ctx, backupManifestObjectKey(0, "base-0")); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubArchive(ctx, store, ScrubOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || report.ParentChainsClosed || !pitrHasFinding(report.Findings, "missing_parent") {
			t.Fatalf("expected missing_parent, got %+v", report.Findings)
		}
	})

	t.Run("orphan-temp-file-detect-and-sweep", func(t *testing.T) {
		dir, store, _, _ := buildFixture(t, time.Second)
		tmpPath := filepath.Join(dir, "blobs", "sha256", fileStoreTempPrefix+"partial123")
		if err := os.WriteFile(tmpPath, []byte("incomplete"), 0o600); err != nil {
			t.Fatal(err)
		}
		report, err := ScrubArchive(ctx, store, ScrubOptions{FailOnOrphans: true})
		if err != nil {
			t.Fatal(err)
		}
		if report.OK || len(report.OrphanTempFiles) != 1 || !pitrHasFinding(report.Findings, "orphan_temp_file") {
			t.Fatalf("expected orphan_temp_file, got temps=%v findings=%+v", report.OrphanTempFiles, report.Findings)
		}
		swept, bytesReclaimed, err := store.SweepTempFiles(ctx)
		if err != nil || swept != 1 || bytesReclaimed != 10 {
			t.Fatalf("SweepTempFiles: swept=%d bytes=%d err=%v", swept, bytesReclaimed, err)
		}
		after, err := ScrubArchive(ctx, store, ScrubOptions{FailOnOrphans: true})
		if err != nil || !after.OK {
			t.Fatalf("post-sweep scrub failed: err=%v findings=%+v", err, after.Findings)
		}
	})
}

func TestPITRResilientStoreS3RetryThrottlingAndCancelNoLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	// 1. S3Store transient 503/429 retry + streaming Open.
	var mu sync.Mutex
	objects := make(map[string][]byte)
	var putAttempts, getAttempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path
		switch r.Method {
		case http.MethodPut:
			if putAttempts.Add(1) <= 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("slow down"))
				return
			}
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if getAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("rate limited"))
				return
			}
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	s3, err := NewS3Store(S3Config{
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		Bucket:          "test-bucket",
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		UsePathStyle:    true,
		MaxConcurrency:  2,
		BytesPerSecond:  256 << 10,
		BurstBytes:      16 << 10,
		Retry: RetryPolicy{
			MaxAttempts:  4,
			InitialDelay: 2 * time.Millisecond,
			MaxDelay:     10 * time.Millisecond,
			Jitter:       0.25,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("resilient-s3-streaming-data-"), 1024)
	if err := s3.Put(t.Context(), "blobs/sha256/obj1", payload); err != nil {
		t.Fatalf("S3Store Put with retries: %v", err)
	}
	if putAttempts.Load() != 3 {
		t.Fatalf("putAttempts=%d, want 3", putAttempts.Load())
	}
	rc, _, err := s3.Open(t.Context(), "blobs/sha256/obj1")
	if err != nil {
		t.Fatalf("S3Store Open with retries: %v", err)
	}
	got, readErr := io.ReadAll(rc)
	closeErr := rc.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, payload) {
		t.Fatalf("S3Store Open read mismatch: len=%d read=%v close=%v", len(got), readErr, closeErr)
	}
	if getAttempts.Load() != 2 {
		t.Fatalf("getAttempts=%d, want 2", getAttempts.Load())
	}

	// 2. ResilientStore concurrent throttling + immediate cancellation.
	mem := NewMemoryStore()
	rs := NewResilientStore(mem, ResilientStoreOptions{
		MaxConcurrency: 2,
		BytesPerSecond: 64 << 10,
		BurstBytes:     8 << 10,
		Retry:          ratelimit.DefaultRetryPolicy(),
	})
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := rs.Put(cancelCtx, "blobs/sha256/canceled", payload); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ResilientStore.Put err=%v, want context.Canceled", err)
	}

	// Verify no goroutines leaked.
	srv.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func pitrHasFinding(findings []ScrubFinding, kind string) bool {
	for _, f := range findings {
		if f.Kind == kind {
			return true
		}
	}
	return false
}
