package pitr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func buildSegment(t *testing.T, segID uint64, prevSHA [32]byte, comp CompressionKind, recs []WALRecord) ([]byte, [32]byte) {
	t.Helper()
	enc := NewSegmentEncoder()
	enc.Reset(segID, prevSHA, comp)
	for _, r := range recs {
		if err := enc.AppendRecord(r); err != nil {
			t.Fatalf("AppendRecord: %v", err)
		}
	}
	raw, sum, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	return append([]byte(nil), raw...), sum
}

func recoverKVState(t *testing.T, r *Replayer, target RecoveryTarget) (RecoveryResult, map[string]string, map[string][]byte, error) {
	t.Helper()
	artifacts := make(map[string][]byte)
	kv := make(map[string]string)

	res, err := r.Recover(context.Background(), target,
		func(art BackupArtifact, data []byte) error {
			artifacts[art.Path] = append([]byte(nil), data...)
			// Seed KV from simple "k=v\n" lines in base artifact "state.kv" if present.
			if art.Path == "state.kv" {
				for _, line := range bytes.Split(data, []byte("\n")) {
					if len(line) == 0 {
						continue
					}
					parts := bytes.SplitN(line, []byte("="), 2)
					if len(parts) == 2 {
						kv[string(parts[0])] = string(parts[1])
					}
				}
			}
			return nil
		},
		func(rec WALRecord) error {
			switch rec.Kind {
			case RecordPut:
				kv[string(rec.Key)] = string(rec.Value)
			case RecordDelete:
				delete(kv, string(rec.Key))
			}
			return nil
		},
	)
	return res, kv, artifacts, err
}

func TestPITREndToEndTargets(t *testing.T) {
	stores := []struct {
		name string
		new  func(t *testing.T) ObjectStore
	}{
		{"MemoryStore", func(t *testing.T) ObjectStore { return NewMemoryStore() }},
		{"FileStore", func(t *testing.T) ObjectStore {
			fs, err := NewFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return fs
		}},
		{"S3Store", func(t *testing.T) ObjectStore {
			tr := newMockS3Transport("pitr-e2e", true, 2)
			s3, err := NewS3Store(S3Config{
				Endpoint:        "http://127.0.0.1:9000",
				Region:          "us-east-1",
				Bucket:          "pitr-e2e",
				AccessKeyID:     "ak",
				SecretAccessKey: "sk",
				UsePathStyle:    true,
				Transport:       tr,
			})
			if err != nil {
				t.Fatal(err)
			}
			return s3
		}},
	}

	for _, sc := range stores {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			ctx := context.Background()
			store := sc.new(t)
			archiver := NewArchiver(store)
			replayer := NewReplayer(store)

			// Base backup 1 at LSN 2, ts=200.
			_, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
				{Path: "state.kv", Data: []byte("a=1\nb=2\n")},
			})
			if err != nil {
				t.Fatalf("ArchiveBaseBackup b1: %v", err)
			}

			// WAL segment 1: LSNs 1..4 (timestamps 100..400).
			seg1, sha1 := buildSegment(t, 1, [32]byte{}, CompressionLZ4, []WALRecord{
				{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")},
				{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
				{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
				{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("a"), Value: []byte("10")},
			})
			if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
				t.Fatalf("ArchiveWALSegment 1: %v", err)
			}

			// Base backup 2 at LSN 5, ts=500.
			_, err = archiver.ArchiveBaseBackup(ctx, "b2", 5, 500, []ArtifactInput{
				{Path: "state.kv", Data: []byte("a=10\nc=3\n")},
			})
			if err != nil {
				t.Fatalf("ArchiveBaseBackup b2: %v", err)
			}

			// WAL segment 2: LSNs 5..7 (timestamps 500..700).
			seg2, _ := buildSegment(t, 2, sha1, CompressionNone, []WALRecord{
				{LSN: 5, TimestampUnixNano: 500, Kind: RecordDelete, Key: []byte("b")},
				{LSN: 6, TimestampUnixNano: 600, Kind: RecordPut, Key: []byte("d"), Value: []byte("4")},
				{LSN: 7, TimestampUnixNano: 700, Kind: RecordPut, Key: []byte("c"), Value: []byte("30")},
			})
			if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
				t.Fatalf("ArchiveWALSegment 2: %v", err)
			}

			// 1. TargetLatest -> uses b2 (LSN 5) + LSN 6, 7.
			res, kv, _, err := recoverKVState(t, replayer, TargetLatest())
			if err != nil {
				t.Fatalf("TargetLatest: %v", err)
			}
			if res.BackupID != "b2" || res.BaseLSN != 5 || res.RecoveredLSN != 7 || res.RecordsReplayed != 2 {
				t.Fatalf("TargetLatest result: %+v", res)
			}
			if kv["a"] != "10" || kv["c"] != "30" || kv["d"] != "4" || kv["b"] != "" {
				t.Fatalf("TargetLatest kv: %+v", kv)
			}

			// 2. TargetLSN(3) -> uses b1 (LSN 2) + LSN 3.
			res, kv, _, err = recoverKVState(t, replayer, TargetLSN(3))
			if err != nil {
				t.Fatalf("TargetLSN(3): %v", err)
			}
			if res.BackupID != "b1" || res.RecoveredLSN != 3 || res.RecordsReplayed != 1 {
				t.Fatalf("TargetLSN(3) result: %+v", res)
			}
			if kv["a"] != "1" || kv["b"] != "2" || kv["c"] != "3" || len(kv) != 3 {
				t.Fatalf("TargetLSN(3) kv: %+v", kv)
			}

			// 3. TargetLSN(2) exact base backup boundary -> 0 WAL records replayed.
			res, kv, _, err = recoverKVState(t, replayer, TargetLSN(2))
			if err != nil {
				t.Fatalf("TargetLSN(2): %v", err)
			}
			if res.BackupID != "b1" || res.RecoveredLSN != 2 || res.RecordsReplayed != 0 {
				t.Fatalf("TargetLSN(2) result: %+v", res)
			}
			if kv["a"] != "1" || kv["b"] != "2" || len(kv) != 2 {
				t.Fatalf("TargetLSN(2) kv: %+v", kv)
			}

			// 4. TargetTime(350) between LSN 3 (ts=300) and LSN 4 (ts=400).
			res, kv, _, err = recoverKVState(t, replayer, TargetTime(350))
			if err != nil {
				t.Fatalf("TargetTime(350): %v", err)
			}
			if res.BackupID != "b1" || res.RecoveredLSN != 3 || res.RecordsReplayed != 1 {
				t.Fatalf("TargetTime(350) result: %+v", res)
			}
			if kv["a"] != "1" || kv["c"] != "3" {
				t.Fatalf("TargetTime(350) kv: %+v", kv)
			}

			// 5. TargetTime(600) exact boundary -> uses b2 (ts=500) + LSN 6 (ts=600).
			res, kv, _, err = recoverKVState(t, replayer, TargetTime(600))
			if err != nil {
				t.Fatalf("TargetTime(600): %v", err)
			}
			if res.BackupID != "b2" || res.RecoveredLSN != 6 || res.RecordsReplayed != 1 {
				t.Fatalf("TargetTime(600) result: %+v", res)
			}
			if kv["d"] != "4" || kv["c"] != "3" {
				t.Fatalf("TargetTime(600) kv: %+v", kv)
			}

			// 6. Target earlier than oldest base backup -> ErrTargetOutOfRange.
			if _, _, _, err := recoverKVState(t, replayer, TargetLSN(1)); !errors.Is(err, ErrTargetOutOfRange) {
				t.Fatalf("TargetLSN(1): got %v, want ErrTargetOutOfRange", err)
			}
			if _, _, _, err := recoverKVState(t, replayer, TargetTime(199)); !errors.Is(err, ErrTargetOutOfRange) {
				t.Fatalf("TargetTime(199): got %v, want ErrTargetOutOfRange", err)
			}
			// 7. Target LSN beyond archive -> ErrTargetOutOfRange.
			if _, _, _, err := recoverKVState(t, replayer, TargetLSN(99)); !errors.Is(err, ErrTargetOutOfRange) {
				t.Fatalf("TargetLSN(99): got %v, want ErrTargetOutOfRange", err)
			}
		})
	}
}

func TestArchiverChainingIdempotencyAndRestart(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)

	// Genesis segment with non-zero PrevSegmentSHA256 must fail.
	badGenesis, _ := buildSegment(t, 1, [32]byte{1}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 10, Kind: RecordPut, Key: []byte("k"), Value: []byte("v")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, badGenesis); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("bad genesis: got %v, want ErrChainBroken", err)
	}

	// Valid genesis segment 1.
	seg1, sha1 := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 10, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")},
		{LSN: 2, TimestampUnixNano: 20, Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatalf("archive seg1: %v", err)
	}

	// Idempotent retry of identical seg1 succeeds.
	if _, gotSHA, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil || gotSHA != sha1 {
		t.Fatalf("idempotent retry: err=%v sha=%x", err, gotSHA)
	}

	// Conflicting segment with same FirstLSN/LastLSN/SegmentID but different payload fails.
	conflictSeg1, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 10, Kind: RecordPut, Key: []byte("k1"), Value: []byte("DIFFERENT")},
		{LSN: 2, TimestampUnixNano: 20, Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, conflictSeg1); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflict seg1: got %v, want ErrConflict", err)
	}

	// Non-contiguous LSN fails with ErrLSNGap.
	gapSeg, _ := buildSegment(t, 2, sha1, CompressionNone, []WALRecord{
		{LSN: 4, TimestampUnixNano: 40, Kind: RecordPut, Key: []byte("k4"), Value: []byte("v4")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, gapSeg); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("gap seg: got %v, want ErrLSNGap", err)
	}

	// Broken PrevSegmentSHA256 fails with ErrChainBroken.
	brokenChainSeg, _ := buildSegment(t, 2, [32]byte{0xAA}, CompressionNone, []WALRecord{
		{LSN: 3, TimestampUnixNano: 30, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, brokenChainSeg); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("broken chain: got %v, want ErrChainBroken", err)
	}

	// Simulate process restart: new Archiver on same store resumes chain cleanly.
	restarted := NewArchiver(store)
	nextID, nextLSN, prevSHA, err := restarted.NextChainState(ctx)
	if err != nil {
		t.Fatalf("NextChainState: %v", err)
	}
	if nextID != 2 || nextLSN != 3 || prevSHA != sha1 {
		t.Fatalf("unexpected NextChainState: id=%d lsn=%d sha=%x", nextID, nextLSN, prevSHA)
	}
	seg2, _ := buildSegment(t, nextID, prevSHA, CompressionLZ4, []WALRecord{
		{LSN: nextLSN, TimestampUnixNano: 30, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3")},
	})
	if _, _, err := restarted.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatalf("archive seg2 after restart: %v", err)
	}
}

func TestPITRFailClosedCorruptionDetection(t *testing.T) {
	setupArchive := func(t *testing.T) (*MemoryStore, string, string, string, [32]byte) {
		t.Helper()
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)

		manifest, err := archiver.ArchiveBaseBackup(ctx, "b1", 1, 100, []ArtifactInput{
			{Path: "state.kv", Data: []byte("a=1\n")},
		})
		if err != nil {
			t.Fatal(err)
		}
		seg1, sha1 := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
		})
		if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
			t.Fatal(err)
		}
		seg2, sha2 := buildSegment(t, 2, sha1, CompressionNone, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
		})
		if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
			t.Fatal(err)
		}
		seg3, _ := buildSegment(t, 3, sha2, CompressionNone, []WALRecord{
			{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("d"), Value: []byte("4")},
		})
		if _, _, err := archiver.ArchiveWALSegment(ctx, seg3); err != nil {
			t.Fatal(err)
		}
		return store,
			blobObjectKey(manifest.Artifacts[0].SHA256),
			walSegmentObjectKey(3, 3, 2),
			walSegmentObjectKey(4, 4, 3),
			sha1
	}

	t.Run("BitFlipInWALSegment", func(t *testing.T) {
		store, _, seg2Key, _, _ := setupArchive(t)
		raw, err := store.Get(context.Background(), seg2Key)
		if err != nil {
			t.Fatal(err)
		}
		raw[SegmentHeaderSize] ^= 0x80
		if err := store.Put(context.Background(), seg2Key, raw); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("bit-flip in WAL: got %v, want ErrCorrupted", err)
		}
	})

	t.Run("TruncatedWALSegment", func(t *testing.T) {
		store, _, seg2Key, _, _ := setupArchive(t)
		raw, err := store.Get(context.Background(), seg2Key)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(context.Background(), seg2Key, raw[:len(raw)-10]); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("truncated WAL: got %v, want ErrCorrupted", err)
		}
	})

	t.Run("BrokenPrevSegmentSHA256Chain", func(t *testing.T) {
		store, _, seg2Key, _, _ := setupArchive(t)
		// Replace seg2 with a validly signed segment that has the WRONG PrevSegmentSHA256.
		forged, _ := buildSegment(t, 2, [32]byte{0xDE, 0xAD}, CompressionNone, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
		})
		if err := store.Put(context.Background(), seg2Key, forged); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrChainBroken) {
			t.Fatalf("broken SHA256 chain: got %v, want ErrChainBroken", err)
		}
	})

	t.Run("MissingLSNGap", func(t *testing.T) {
		store, _, seg2Key, _, _ := setupArchive(t)
		if err := store.Delete(context.Background(), seg2Key); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrLSNGap) {
			t.Fatalf("missing LSN gap: got %v, want ErrLSNGap", err)
		}
	})

	t.Run("TamperedBaseBackupArtifact", func(t *testing.T) {
		store, blobKey, _, _, _ := setupArchive(t)
		raw, err := store.Get(context.Background(), blobKey)
		if err != nil {
			t.Fatal(err)
		}
		raw[0] ^= 0x01
		if err := store.Put(context.Background(), blobKey, raw); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("tampered base backup artifact: got %v, want ErrCorrupted", err)
		}
	})

	t.Run("MissingBaseBackupArtifact", func(t *testing.T) {
		store, blobKey, _, _, _ := setupArchive(t)
		if err := store.Delete(context.Background(), blobKey); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := recoverKVState(t, NewReplayer(store), TargetLatest()); !errors.Is(err, ErrCorrupted) {
			t.Fatalf("missing base backup artifact: got %v, want ErrCorrupted", err)
		}
	})
}

func TestContentAddressedDedupAndPruneBeforeRefcountSafety(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	sharedChunk := []byte("shared-immutable-sst-chunk-data-0001")
	only1Chunk := []byte("backup-1-exclusive-chunk")
	only2Chunk := []byte("backup-2-exclusive-chunk")

	// Backup 1 at BaseLSN 2.
	m1, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
		{Path: "shared.sst", Data: sharedChunk},
		{Path: "only1.sst", Data: only1Chunk},
		{Path: "state.kv", Data: []byte("k1=v1\n")},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Backup 2 at BaseLSN 4 (reuses shared.sst!).
	m2, err := archiver.ArchiveBaseBackup(ctx, "b2", 4, 400, []ArtifactInput{
		{Path: "shared.sst", Data: sharedChunk},
		{Path: "only2.sst", Data: only2Chunk},
		{Path: "state.kv", Data: []byte("k1=v1\nk2=v2\n")},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify content-addressed deduplication: 5 unique blobs (shared, only1, state1, only2, state2), not 6.
	blobsBefore, err := store.List(ctx, prefixBlobs)
	if err != nil {
		t.Fatal(err)
	}
	if len(blobsBefore) != 5 {
		t.Fatalf("expected 5 deduplicated blobs before prune, got %d", len(blobsBefore))
	}

	// Archive 3 WAL segments: [1..2], [3..4], [5..6].
	var prevSHA [32]byte
	for seg := uint64(1); seg <= 3; seg++ {
		first := (seg-1)*2 + 1
		raw, sum := buildSegment(t, seg, prevSHA, CompressionLZ4, []WALRecord{
			{LSN: first, TimestampUnixNano: int64(first) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first)), Value: []byte(fmt.Sprintf("v%d", first))},
			{LSN: first + 1, TimestampUnixNano: int64(first+1) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first+1)), Value: []byte(fmt.Sprintf("v%d", first+1))},
		})
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}
		prevSHA = sum
	}

	// Prune before cutoffLSN = 4:
	// - b1 (BaseLSN=2) is deleted; b2 (BaseLSN=4) is retained.
	// - only1.sst and state1 blobs are deleted; shared.sst, only2.sst, state2 MUST survive!
	// - WAL segments [1..2] and [3..4] (LastLSN <= 4) are deleted; [5..6] MUST survive!
	pruned, err := archiver.PruneBefore(ctx, 4)
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruned.DeletedBackups != 1 || pruned.RetainedBackups != 1 || pruned.DeletedBlobs != 2 || pruned.DeletedSegments != 2 {
		t.Fatalf("unexpected PruneResult: %+v", pruned)
	}

	// Confirm shared.sst blob survived!
	sharedDigest := sha256Hex(sharedChunk)
	if _, err := store.Head(ctx, blobObjectKey(sharedDigest)); err != nil {
		t.Fatalf("shared blob was incorrectly deleted: %v", err)
	}
	// Confirm only1.sst blob was deleted!
	if _, err := store.Head(ctx, blobObjectKey(sha256Hex(only1Chunk))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("only1 blob should have been deleted, got %v", err)
	}
	// Confirm b1 manifest was deleted and b2 retained.
	if _, err := store.Head(ctx, backupManifestObjectKey(m1.BaseLSN, m1.BackupID)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("b1 manifest should be deleted, got %v", err)
	}
	if _, err := store.Head(ctx, backupManifestObjectKey(m2.BaseLSN, m2.BackupID)); err != nil {
		t.Fatalf("b2 manifest should survive, got %v", err)
	}

	// Recovery to TargetLatest() still works cleanly with b2 + WAL [5..6] and verified shared.sst!
	res, kv, arts, err := recoverKVState(t, replayer, TargetLatest())
	if err != nil {
		t.Fatalf("Recover after prune: %v", err)
	}
	if res.BackupID != "b2" || res.RecoveredLSN != 6 || res.RecordsReplayed != 2 {
		t.Fatalf("Recover after prune result: %+v", res)
	}
	if !bytes.Equal(arts["shared.sst"], sharedChunk) || !bytes.Equal(arts["only2.sst"], only2Chunk) {
		t.Fatalf("recovered artifacts mismatch")
	}
	if kv["k5"] != "v5" || kv["k6"] != "v6" {
		t.Fatalf("recovered kv mismatch: %+v", kv)
	}

	// Recovery before pruned backup fails closed.
	if _, _, _, err := recoverKVState(t, replayer, TargetLSN(3)); !errors.Is(err, ErrTargetOutOfRange) {
		t.Fatalf("TargetLSN(3) after prune: got %v, want ErrTargetOutOfRange", err)
	}
}

func TestArchiveBaseBackupIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)

	arts := []ArtifactInput{{Path: "state.kv", Data: []byte("a=1\n")}}
	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, arts); err != nil {
		t.Fatalf("first ArchiveBaseBackup: %v", err)
	}
	// Identical retry succeeds idempotently.
	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, arts); err != nil {
		t.Fatalf("idempotent ArchiveBaseBackup: %v", err)
	}
	// Conflicting content for same (baseLSN, backupID) returns ErrConflict.
	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=DIFFERENT\n")},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting ArchiveBaseBackup: got %v, want ErrConflict", err)
	}
}

func TestPruneAllWALSegmentsThenContinueArchiving(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\nb=2\n")},
	}); err != nil {
		t.Fatal(err)
	}
	seg1, sha1 := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")},
		{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatal(err)
	}

	// Prune up to BaseLSN 2: deletes seg1 (the only WAL segment).
	res, err := archiver.PruneBefore(ctx, 2)
	if err != nil {
		t.Fatalf("PruneBefore(2): %v", err)
	}
	if res.DeletedSegments != 1 {
		t.Fatalf("expected 1 deleted segment, got %+v", res)
	}

	// Same Archiver retains its chain tip and can continue archiving without wedging.
	nextID, nextLSN, prevSHA, err := archiver.NextChainState(ctx)
	if err != nil {
		t.Fatalf("NextChainState after full WAL prune: %v", err)
	}
	if nextID != 2 || nextLSN != 3 || prevSHA != sha1 {
		t.Fatalf("unexpected NextChainState: id=%d lsn=%d sha=%x", nextID, nextLSN, prevSHA)
	}
	seg2, sha2 := buildSegment(t, nextID, prevSHA, CompressionLZ4, []WALRecord{
		{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
		{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("d"), Value: []byte("4")},
	})

	// Also verify a restarted Archiver on the pruned store accepts the post-prune continuation segment.
	restarted := NewArchiver(store)
	if _, _, err := restarted.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatalf("restarted ArchiveWALSegment after full WAL prune: %v", err)
	}
	// Original archiver sees idempotent retry cleanly too.
	if _, gotSHA, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil || gotSHA != sha2 {
		t.Fatalf("idempotent seg2 after prune: err=%v sha=%x", err, gotSHA)
	}

	recRes, kv, _, err := recoverKVState(t, replayer, TargetLatest())
	if err != nil {
		t.Fatalf("Recover after prune+continue: %v", err)
	}
	if recRes.RecoveredLSN != 4 || kv["c"] != "3" || kv["d"] != "4" {
		t.Fatalf("unexpected recovered state: res=%+v kv=%+v", recRes, kv)
	}
}

func TestPruneBeforePreservesConcurrentInFlightBlobs(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)

	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
		{Path: "old.sst", Data: []byte("old-data")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := archiver.ArchiveBaseBackup(ctx, "b2", 4, 400, []ArtifactInput{
		{Path: "cur.sst", Data: []byte("cur-data")},
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate a concurrent ArchiveBaseBackup uploading a new blob before publishing its manifest.
	inFlightData := []byte("brand-new-inflight-backup-chunk")
	inFlightKey := blobObjectKey(sha256Hex(inFlightData))
	if err := store.Put(ctx, inFlightKey, inFlightData); err != nil {
		t.Fatal(err)
	}

	// PruneBefore(4) deletes b1 and old.sst, but MUST NOT touch the in-flight blob.
	pruned, err := PruneBefore(ctx, store, 4)
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruned.DeletedBackups != 1 || pruned.DeletedBlobs != 1 {
		t.Fatalf("unexpected prune result: %+v", pruned)
	}
	if _, err := store.Head(ctx, inFlightKey); err != nil {
		t.Fatalf("in-flight blob was wrongly deleted by PruneBefore: %v", err)
	}
}

func TestRecoverTargetLSNOutOfRangeFailsBeforeHandlers(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 2, 200, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\n")},
	}); err != nil {
		t.Fatal(err)
	}
	seg1, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("a"), Value: []byte("1")},
		{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
		{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("c"), Value: []byte("3")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatal(err)
	}

	var baseCalls, recCalls int
	_, err := replayer.Recover(ctx, TargetLSN(99),
		func(BackupArtifact, []byte) error {
			baseCalls++
			return nil
		},
		func(WALRecord) error {
			recCalls++
			return nil
		},
	)
	if !errors.Is(err, ErrTargetOutOfRange) {
		t.Fatalf("TargetLSN(99): got %v, want ErrTargetOutOfRange", err)
	}
	if baseCalls != 0 || recCalls != 0 {
		t.Fatalf("handlers called on out-of-range TargetLSN: baseCalls=%d recCalls=%d", baseCalls, recCalls)
	}
}

type countingObjectStore struct {
	inner            *MemoryStore
	mu               sync.Mutex
	getKeys          []string
	headKeys         []string
	putKeys          []string
	putPrehashedKeys []string
}

func newCountingObjectStore() *countingObjectStore {
	return &countingObjectStore{inner: NewMemoryStore()}
}

func (c *countingObjectStore) resetCounts() {
	c.mu.Lock()
	c.getKeys = nil
	c.headKeys = nil
	c.putKeys = nil
	c.putPrehashedKeys = nil
	c.mu.Unlock()
}

func (c *countingObjectStore) Put(ctx context.Context, key string, data []byte) error {
	c.mu.Lock()
	c.putKeys = append(c.putKeys, key)
	c.mu.Unlock()
	return c.inner.Put(ctx, key, data)
}

func (c *countingObjectStore) PutWithSHA256(ctx context.Context, key string, data []byte, digest string) error {
	c.mu.Lock()
	c.putPrehashedKeys = append(c.putPrehashedKeys, key)
	c.mu.Unlock()
	return c.inner.PutWithSHA256(ctx, key, data, digest)
}

func (c *countingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	c.getKeys = append(c.getKeys, key)
	c.mu.Unlock()
	return c.inner.Get(ctx, key)
}

func (c *countingObjectStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	c.mu.Lock()
	c.headKeys = append(c.headKeys, key)
	c.mu.Unlock()
	return c.inner.Head(ctx, key)
}

func (c *countingObjectStore) Delete(ctx context.Context, key string) error {
	return c.inner.Delete(ctx, key)
}

func (c *countingObjectStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return c.inner.List(ctx, prefix)
}

func TestParseWALSegmentObjectKey(t *testing.T) {
	key := walSegmentObjectKey(10, 25, 3)
	f, l, id, ok := parseWALSegmentObjectKey(key)
	if !ok || f != 10 || l != 25 || id != 3 {
		t.Fatalf("parseWALSegmentObjectKey(%q) = (%d, %d, %d, %v)", key, f, l, id, ok)
	}

	invalid := []string{
		"",
		"backups/00000000000000000001-b1.json",
		"wal/00000000000000000000-00000000000000000005-00000000000000000001.wal", // FirstLSN == 0
		"wal/00000000000000000010-00000000000000000005-00000000000000000001.wal", // LastLSN < FirstLSN
		"wal/1-2.wal",
		"wal/1-2-3.wal", // unpadded non-canonical key
		"wal/1-2-3-4.wal",
		"wal/1-2-3.tmp",
		"wal/abc-2-3.wal",
		"wal/999999999999999999999999-2-3.wal", // uint64 overflow
	}
	for _, bad := range invalid {
		if f, l, id, ok := parseWALSegmentObjectKey(bad); ok {
			t.Errorf("parseWALSegmentObjectKey(%q) unexpectedly succeeded: (%d,%d,%d)", bad, f, l, id)
		}
	}
}

func TestPITRZeroUnnecessaryDownloadsAndPrehashedPut(t *testing.T) {
	ctx := context.Background()
	store := newCountingObjectStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	// 1. ArchiveBaseBackup uses PutWithSHA256 for artifact blobs.
	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 4, 400, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\n")},
	}); err != nil {
		t.Fatal(err)
	}
	if len(store.putPrehashedKeys) != 1 || !strings.HasPrefix(store.putPrehashedKeys[0], prefixBlobs) {
		t.Fatalf("expected 1 prehashed blob PUT, got %v", store.putPrehashedKeys)
	}

	// 2. Archive 3 WAL segments: [1..2], [3..4], [5..6] — ZERO Get calls on wal/!
	store.resetCounts()
	var prevSHA [32]byte
	var seg3Raw []byte
	for seg := uint64(1); seg <= 3; seg++ {
		first := (seg-1)*2 + 1
		raw, sum := buildSegment(t, seg, prevSHA, CompressionLZ4, []WALRecord{
			{LSN: first, TimestampUnixNano: int64(first) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first)), Value: []byte(fmt.Sprintf("v%d-repeated-repeated", first))},
			{LSN: first + 1, TimestampUnixNano: int64(first+1) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first+1)), Value: []byte(fmt.Sprintf("v%d-repeated-repeated", first+1))},
		})
		if seg == 3 {
			seg3Raw = raw
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatalf("ArchiveWALSegment %d: %v", seg, err)
		}
		prevSHA = sum
	}
	if len(store.getKeys) != 0 {
		t.Fatalf("expected 0 Get calls during normal WAL archiving, got %v", store.getKeys)
	}
	if len(store.putPrehashedKeys) != 3 {
		t.Fatalf("expected 3 prehashed WAL segment PUTs, got %v", store.putPrehashedKeys)
	}

	// Idempotent retry of seg3 must ALSO do 0 Get calls!
	store.resetCounts()
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg3Raw); err != nil {
		t.Fatalf("idempotent retry seg3: %v", err)
	}
	if len(store.getKeys) != 0 {
		t.Fatalf("expected 0 Get calls on idempotent WAL retry, got %v", store.getKeys)
	}

	// 3. Replayer.Recover to TargetLatest() with BaseLSN=4 must skip seg1 [1..2] and seg2 [3..4]
	//    with ZERO Get calls for those segments, downloading ONLY seg3 [5..6]!
	store.resetCounts()
	res, kv, _, err := recoverKVState(t, replayer, TargetLatest())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if res.RecoveredLSN != 6 || res.SegmentsReplayed != 1 || res.RecordsReplayed != 2 || kv["k5"] != "v5-repeated-repeated" {
		t.Fatalf("unexpected recovery result: res=%+v kv=%+v", res, kv)
	}
	var walGets []string
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			walGets = append(walGets, k)
		}
	}
	wantWALKey := walSegmentObjectKey(5, 6, 3)
	if len(walGets) != 1 || walGets[0] != wantWALKey {
		t.Fatalf("expected Replayer.Recover to Get only %q, got %v", wantWALKey, walGets)
	}

	// 4. TargetLSN(99) out-of-range check must fail with ZERO wal/ Get calls (parsed from key!).
	store.resetCounts()
	if _, _, _, err := recoverKVState(t, replayer, TargetLSN(99)); !errors.Is(err, ErrTargetOutOfRange) {
		t.Fatalf("TargetLSN(99): got %v, want ErrTargetOutOfRange", err)
	}
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			t.Fatalf("unexpected wal Get during out-of-range TargetLSN check: %q", k)
		}
	}

	// 5. PruneBefore(4) must delete seg1 and seg2 with ZERO wal/ Get calls!
	store.resetCounts()
	pruned, err := PruneBefore(ctx, store, 4)
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruned.DeletedSegments != 2 {
		t.Fatalf("expected 2 deleted segments, got %+v", pruned)
	}
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			t.Fatalf("unexpected wal Get during PruneBefore: %q", k)
		}
	}
}

func TestRecoverKeyMetadataMismatchFailsClosed(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 1, 100, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\n")},
	}); err != nil {
		t.Fatal(err)
	}
	// Put a valid segment for LSN [2..2] under a misleading key claiming [2..3].
	seg, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
	})
	if err := store.Put(ctx, walSegmentObjectKey(2, 3, 1), seg); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := recoverKVState(t, replayer, TargetLatest()); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("key/header metadata mismatch: got %v, want ErrCorrupted", err)
	}
}

type blockingPutStore struct {
	*MemoryStore
	putEntered chan struct{}
	putRelease chan struct{}
	blockOnce  sync.Once
}

func (b *blockingPutStore) Put(ctx context.Context, key string, data []byte) error {
	return b.PutWithSHA256(ctx, key, data, "")
}

func (b *blockingPutStore) PutWithSHA256(ctx context.Context, key string, data []byte, digest string) error {
	if strings.HasPrefix(key, prefixWAL) {
		b.blockOnce.Do(func() {
			close(b.putEntered)
			<-b.putRelease
		})
	}
	return b.MemoryStore.PutWithSHA256(ctx, key, data, digest)
}

func TestArchiveWALSegmentConcurrentSameFirstLSNAndNonBlockingMu(t *testing.T) {
	ctx := context.Background()

	// Subtest 1: While Put is blocked in-flight, NextChainState must not block on a.mu,
	// and a concurrent conflicting segment with overlapping LSN range [3..5] must fail
	// with ErrLSNGap instead of corrupting wal/ with overlapping segments.
	t.Run("OverlappingRangeAndNonBlockingNextChainState", func(t *testing.T) {
		store := &blockingPutStore{
			MemoryStore: NewMemoryStore(),
			putEntered:  make(chan struct{}),
			putRelease:  make(chan struct{}),
		}
		archiver := NewArchiver(store)

		// Archive genesis segment [1..2] first (unblocked by releasing immediately after).
		seg1, sha1 := buildSegment(t, 1, [32]byte{}, DefaultCompression, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")},
		})
		// Reset blockOnce after seg1 so seg2a triggers the block.
		if err := store.MemoryStore.Put(ctx, walSegmentObjectKey(1, 2, 1), seg1); err != nil {
			t.Fatal(err)
		}

		seg2a, _ := buildSegment(t, 2, sha1, DefaultCompression, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3a")},
			{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("k4"), Value: []byte("v4a")},
		})
		seg2b, _ := buildSegment(t, 2, sha1, DefaultCompression, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3b")},
			{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("k4"), Value: []byte("v4b")},
			{LSN: 5, TimestampUnixNano: 500, Kind: RecordPut, Key: []byte("k5"), Value: []byte("v5b")},
		})

		errChA := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, seg2a)
			errChA <- err
		}()

		// Wait until seg2a is inside Put (network I/O).
		<-store.putEntered

		// NextChainState must NOT block while ArchiveWALSegment is doing Put I/O.
		nextID, nextLSN, _, err := archiver.NextChainState(ctx)
		if err != nil {
			t.Fatalf("NextChainState while Put blocked: %v", err)
		}
		if nextID != 2 || nextLSN != 3 {
			t.Fatalf("unexpected NextChainState: id=%d lsn=%d", nextID, nextLSN)
		}

		// Launch conflicting overlapping segment [3..5] concurrently.
		errChB := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, seg2b)
			errChB <- err
		}()

		// Release seg2a's Put.
		close(store.putRelease)

		if err := <-errChA; err != nil {
			t.Fatalf("seg2a failed: %v", err)
		}
		if err := <-errChB; !errors.Is(err, ErrLSNGap) {
			t.Fatalf("conflicting overlapping seg2b: got %v, want ErrLSNGap", err)
		}

		objs, err := store.List(ctx, prefixWAL)
		if err != nil {
			t.Fatal(err)
		}
		if len(objs) != 2 {
			t.Fatalf("expected exactly 2 WAL segments in store (no overlap), got %d: %+v", len(objs), objs)
		}
	})

	// Subtest 2: Concurrent conflicting segments with identical key [1..2] must yield
	// 1 success and 1 ErrConflict (never silently overwriting).
	t.Run("ConflictingSameKey", func(t *testing.T) {
		store := &blockingPutStore{
			MemoryStore: NewMemoryStore(),
			putEntered:  make(chan struct{}),
			putRelease:  make(chan struct{}),
		}
		archiver := NewArchiver(store)

		segA, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("aaaa")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("bbbb")},
		})
		segB, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("xxxx")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("yyyy")},
		})

		errChA := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, segA)
			errChA <- err
		}()
		<-store.putEntered

		errChB := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, segB)
			errChB <- err
		}()

		close(store.putRelease)

		if err := <-errChA; err != nil {
			t.Fatalf("segA failed: %v", err)
		}
		if err := <-errChB; !errors.Is(err, ErrConflict) {
			t.Fatalf("conflicting same-key segB: got %v, want ErrConflict", err)
		}
	})
}

func TestArchiveWALSegmentRetryDetectsCorruptedETag(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)

	seg1, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatal(err)
	}

	// Corrupt stored object with same length (produces a different valid SHA-256 ETag).
	corrupted := append([]byte(nil), seg1...)
	corrupted[len(corrupted)-1] ^= 0xFF
	if err := store.Put(ctx, walSegmentObjectKey(1, 1, 1), corrupted); err != nil {
		t.Fatal(err)
	}

	// Retrying seg1 on the same Archiver must fail closed with ErrConflict, not trust stale hasLast.
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); !errors.Is(err, ErrConflict) {
		t.Fatalf("retry against corrupted same-size ETag: got %v, want ErrConflict", err)
	}
}
