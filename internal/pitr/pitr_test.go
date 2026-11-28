package pitr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
			seg1, sha1 := buildSegment(t, 1, [32]byte{}, CompressionFlate, []WALRecord{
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
	seg2, _ := buildSegment(t, nextID, prevSHA, CompressionFlate, []WALRecord{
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
		raw, sum := buildSegment(t, seg, prevSHA, CompressionFlate, []WALRecord{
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
	seg2, sha2 := buildSegment(t, nextID, prevSHA, CompressionFlate, []WALRecord{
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
