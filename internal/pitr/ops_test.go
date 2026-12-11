package pitr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibejson"
)

func TestParseArchiveURIAndOpenStore(t *testing.T) {
	tmp := t.TempDir()

	cfg, err := ParseArchiveURI(tmp)
	if err != nil {
		t.Fatalf("ParseArchiveURI(local): %v", err)
	}
	if cfg.ArchiveDir != tmp || !cfg.Enabled() {
		t.Fatalf("unexpected local cfg: %+v", cfg)
	}
	store, err := OpenStore(cfg)
	if err != nil {
		t.Fatalf("OpenStore(local): %v", err)
	}
	if store == nil {
		t.Fatal("expected non-nil store")
	}

	fileCfg, err := ParseArchiveURI("file://" + tmp)
	if err != nil {
		t.Fatalf("ParseArchiveURI(file://): %v", err)
	}
	if fileCfg.ArchiveDir != tmp {
		t.Fatalf("expected ArchiveDir=%q, got %q", tmp, fileCfg.ArchiveDir)
	}

	t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")
	t.Setenv("PITR_S3_ENDPOINT", "http://127.0.0.1:9000")
	t.Setenv("PITR_S3_REGION", "us-west-2")
	t.Setenv("PITR_S3_PATH_STYLE", "true")

	s3Cfg, err := ParseArchiveURI("s3://my-bucket/cluster-a/pitr")
	if err != nil {
		t.Fatalf("ParseArchiveURI(s3://): %v", err)
	}
	if s3Cfg.S3Bucket != "my-bucket" || s3Cfg.S3Prefix != "cluster-a/pitr" || !s3Cfg.S3UsePathStyle {
		t.Fatalf("unexpected s3 cfg: %+v", s3Cfg)
	}
	if _, err := OpenStore(s3Cfg); err != nil {
		t.Fatalf("OpenStore(s3): %v", err)
	}

	// Mutually exclusive config must fail.
	if _, err := OpenStore(StoreConfig{ArchiveDir: tmp, S3Bucket: "b"}); err == nil {
		t.Fatal("expected error for mutually exclusive ArchiveDir and S3Bucket")
	}
	if _, err := OpenStore(StoreConfig{}); err == nil {
		t.Fatal("expected error for empty StoreConfig")
	}
}

func TestInspectPruneAndExportToDirEndToEnd(t *testing.T) {
	ctx := context.Background()
	archiveDir := t.TempDir()
	store, err := NewFileStore(archiveDir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	archiver := NewArchiver(store)

	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)

	// Base backup 1 at LSN 0.
	if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []ArtifactInput{
		{Path: "meta/cluster.txt", Data: []byte("cluster-genesis")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(0): %v", err)
	}

	enc := NewSegmentEncoder()
	var prevSHA [32]byte

	// Segment 1 (LSN 1..2 at T1): good writes.
	enc.Reset(1, prevSHA, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{
		LSN: 1, TimestampUnixNano: t1.UnixNano(), Kind: RecordPut,
		Key: []byte("account/alice"), Value: []byte("1000"),
	}); err != nil {
		t.Fatalf("AppendRecord(1): %v", err)
	}
	if err := enc.AppendRecord(WALRecord{
		LSN: 2, TimestampUnixNano: t1.Add(time.Second).UnixNano(), Kind: RecordPut,
		Key: []byte("account/bob"), Value: []byte("500"),
	}); err != nil {
		t.Fatalf("AppendRecord(2): %v", err)
	}
	seg1, sum1, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finish(1): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatalf("ArchiveWALSegment(1): %v", err)
	}
	prevSHA = sum1

	// Segment 2 (LSN 3..4 at T2): bad overwrite + accidental delete!
	enc.Reset(2, prevSHA, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{
		LSN: 3, TimestampUnixNano: t2.UnixNano(), Kind: RecordPut,
		Key: []byte("account/alice"), Value: []byte("0-CORRUPTED"),
	}); err != nil {
		t.Fatalf("AppendRecord(3): %v", err)
	}
	if err := enc.AppendRecord(WALRecord{
		LSN: 4, TimestampUnixNano: t2.Add(time.Second).UnixNano(), Kind: RecordDelete,
		Key: []byte("account/bob"),
	}); err != nil {
		t.Fatalf("AppendRecord(4): %v", err)
	}
	seg2, sum2, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finish(2): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatalf("ArchiveWALSegment(2): %v", err)
	}
	prevSHA = sum2

	// 1. InspectArchive must verify full chain.
	status, err := InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive: %v", err)
	}
	if !status.ChainVerified || status.BackupCount != 1 || status.SegmentCount != 2 {
		t.Fatalf("unexpected status: %+v", status)
	}
	if status.EarliestLSN != 1 || status.LatestLSN != 4 || status.TotalRecords != 4 {
		t.Fatalf("unexpected LSN/record range: %+v", status)
	}

	// 2. Export through T1+2s (strictly after good writes at T1, before bad writes at T2).
	outDir := filepath.Join(t.TempDir(), "export-t1")
	restoreRes, err := ExportToDir(ctx, store, TargetTime(t1.Add(2*time.Second).UnixNano()), outDir)
	if err != nil {
		t.Fatalf("ExportToDir(T1): %v", err)
	}
	if restoreRes.Recovery.RecoveredLSN != 2 || restoreRes.Recovery.RecordsReplayed != 2 ||
		restoreRes.Recovery.RecoveredTimestampUnixNano != t1.Add(time.Second).UnixNano() {
		t.Fatalf("unexpected export result: %+v", restoreRes.Recovery)
	}

	// The exported segment holds exactly LSN 1..2 and none of the T2 records.
	rawRecords, err := os.ReadFile(restoreRes.RecordsPath)
	if err != nil {
		t.Fatalf("read wal_export.vpit: %v", err)
	}
	got := make(map[string]string)
	if _, _, err := NewSegmentDecoder().Decode(rawRecords, func(rec WALRecord) error {
		got[string(rec.Key)] = string(rec.Value)
		return nil
	}); err != nil {
		t.Fatalf("decode wal_export.vpit: %v", err)
	}
	if got["account/alice"] != "1000" || got["account/bob"] != "500" || len(got) != 2 {
		t.Fatalf("unexpected exported records at T1: %+v", got)
	}
	rawManifest, err := os.ReadFile(restoreRes.ManifestPath)
	if err != nil {
		t.Fatalf("read export manifest: %v", err)
	}
	var manifest ExportManifest
	if err := vibejson.Unmarshal(rawManifest, &manifest); err != nil || manifest.ExportedThroughLSN != 2 || manifest.Records != 2 {
		t.Fatalf("unexpected export manifest %+v err=%v", manifest, err)
	}

	// Verify base artifact was restored.
	baseData, err := os.ReadFile(filepath.Join(restoreRes.BaseDir, "meta", "cluster.txt"))
	if err != nil || string(baseData) != "cluster-genesis" {
		t.Fatalf("unexpected base artifact: data=%q err=%v", string(baseData), err)
	}

	// 3. Add a newer base backup at LSN 2 and segment 3 (LSN 5), then prune before T1+5s.
	if _, err := archiver.ArchiveBaseBackup(ctx, "base-002", 2, t1.Add(5*time.Second).UnixNano(), []ArtifactInput{
		{Path: "meta/cluster.txt", Data: []byte("cluster-at-lsn-2")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(2): %v", err)
	}
	enc.Reset(3, prevSHA, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{
		LSN: 5, TimestampUnixNano: t2.Add(5 * time.Second).UnixNano(), Kind: RecordPut,
		Key: []byte("account/carol"), Value: []byte("750"),
	}); err != nil {
		t.Fatalf("AppendRecord(5): %v", err)
	}
	seg3, _, err := enc.Finalize()
	if err != nil {
		t.Fatalf("Finish(3): %v", err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg3); err != nil {
		t.Fatalf("ArchiveWALSegment(3): %v", err)
	}

	pruneRes, resolvedLSN, err := PruneBeforeTime(ctx, store, t1.Add(6*time.Second).UnixNano())
	if err != nil {
		t.Fatalf("PruneBeforeTime: %v", err)
	}
	if resolvedLSN != 2 || pruneRes.DeletedBackups != 1 || pruneRes.DeletedSegments != 1 {
		t.Fatalf("unexpected prune result: resolvedLSN=%d res=%+v", resolvedLSN, pruneRes)
	}

	// Remaining archive must still pass InspectArchive!
	statusAfterPrune, err := InspectArchive(ctx, store)
	if err != nil {
		t.Fatalf("InspectArchive after prune: %v", err)
	}
	if !statusAfterPrune.ChainVerified || statusAfterPrune.BackupCount != 1 || statusAfterPrune.SegmentCount != 2 {
		t.Fatalf("unexpected post-prune status: %+v", statusAfterPrune)
	}

	// 4. Tamper with a remaining WAL segment on disk -> InspectArchive and ExportToDir MUST fail closed!
	tamperKey := statusAfterPrune.Segments[0].Key
	tamperPath := filepath.Join(archiveDir, filepath.FromSlash(tamperKey))
	rawTamper, err := os.ReadFile(tamperPath)
	if err != nil {
		t.Fatalf("read segment for tamper: %v", err)
	}
	rawTamper[len(rawTamper)-1] ^= 0xFF
	if err := os.WriteFile(tamperPath, rawTamper, 0o600); err != nil {
		t.Fatalf("write tampered segment: %v", err)
	}

	if _, err := InspectArchive(ctx, store); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted from InspectArchive on tampered segment, got %v", err)
	}
	failOutDir := filepath.Join(t.TempDir(), "export-tampered")
	if _, err := ExportToDir(ctx, store, TargetLatest(), failOutDir); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("expected ErrCorrupted from ExportToDir on tampered segment, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(failOutDir, "export_manifest.vibejson")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no export_manifest.vibejson after failed export, statErr=%v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(failOutDir, "base")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no base/ artifacts leaked after failed export, statErr=%v", statErr)
	}
}

func TestParseArchiveURIRejectsUnsupportedSchemes(t *testing.T) {
	for _, uri := range []string{"gcs://bucket/prefix", "https://example.com/archive", "ftp://host/path"} {
		if _, err := ParseArchiveURI(uri); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("ParseArchiveURI(%q): expected ErrInvalidKey, got %v", uri, err)
		}
	}
}

func TestInspectArchiveRejectsDeletedEarlySegmentMaskedByNewerBackup(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)

	if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []ArtifactInput{
		{Path: "meta/node.txt", Data: []byte("v0")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(0): %v", err)
	}

	enc := NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{LSN: 1, TimestampUnixNano: t0.Add(time.Second).UnixNano(), Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")}); err != nil {
		t.Fatal(err)
	}
	seg1, sum1, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	hdr1, _, err := archiver.ArchiveWALSegment(ctx, seg1)
	if err != nil {
		t.Fatal(err)
	}
	seg1Key := walSegmentObjectKey(hdr1.FirstLSN, hdr1.LastLSN, hdr1.SegmentID)

	enc.Reset(2, sum1, CompressionLZ4)
	if err := enc.AppendRecord(WALRecord{LSN: 2, TimestampUnixNano: t0.Add(2 * time.Second).UnixNano(), Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	seg2, _, err := enc.Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg2); err != nil {
		t.Fatal(err)
	}

	// Add a newer base backup at LSN 2 while base-000 (LSN 0) is still retained.
	if _, err := archiver.ArchiveBaseBackup(ctx, "base-002", 2, t0.Add(3*time.Second).UnixNano(), []ArtifactInput{
		{Path: "meta/node.txt", Data: []byte("v2")},
	}); err != nil {
		t.Fatalf("ArchiveBaseBackup(2): %v", err)
	}

	// Manually delete segment 1 (simulating accidental deletion/corruption): base-000 can no
	// longer bridge to segment 2, so InspectArchive MUST fail closed with ErrLSNGap.
	if err := store.Delete(ctx, seg1Key); err != nil {
		t.Fatalf("delete seg1: %v", err)
	}
	if _, err := InspectArchive(ctx, store); !errors.Is(err, ErrLSNGap) {
		t.Fatalf("expected ErrLSNGap when early segment deleted while older base backup exists, got %v", err)
	}
}

func TestExportToDirChunkedSmallThresholdAndOver64MiB(t *testing.T) {
	t.Run("SmallChunkThreshold", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)

		if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []ArtifactInput{
			{Path: "meta/node.txt", Data: []byte("v0")},
		}); err != nil {
			t.Fatal(err)
		}

		enc := NewSegmentEncoder()
		var prevSHA [32]byte
		const totalRecs = 30
		for seg := uint64(1); seg <= 3; seg++ {
			enc.Reset(seg, prevSHA, CompressionLZ4)
			for j := uint64(0); j < 10; j++ {
				lsn := (seg-1)*10 + j + 1
				if err := enc.AppendRecord(WALRecord{
					LSN:               lsn,
					TimestampUnixNano: t0.Add(time.Duration(lsn) * time.Second).UnixNano(),
					Kind:              RecordPut,
					Key:               []byte(fmt.Sprintf("k/%04d", lsn)),
					Value:             bytes.Repeat([]byte(fmt.Sprintf("v%04d-", lsn)), 32),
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

		outDir := filepath.Join(t.TempDir(), "export-chunked")
		res, err := exportToDirWithChunkSize(ctx, store, TargetLatest(), outDir, 1024)
		if err != nil {
			t.Fatalf("exportToDirWithChunkSize: %v", err)
		}
		if res.RecordsSegments < 3 {
			t.Fatalf("RecordsSegments = %d, want >= 3", res.RecordsSegments)
		}

		rawManifest, err := os.ReadFile(res.ManifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var manifest ExportManifest
		if err := vibejson.Unmarshal(rawManifest, &manifest); err != nil {
			t.Fatal(err)
		}
		if manifest.RecordsSegments != res.RecordsSegments || manifest.Records != totalRecs {
			t.Fatalf("unexpected manifest: %+v", manifest)
		}
		fileBytes, err := os.ReadFile(res.RecordsPath)
		if err != nil {
			t.Fatal(err)
		}
		if gotSHA := ComputeSHA256Hex(fileBytes); gotSHA != manifest.RecordsSHA256 {
			t.Fatalf("RecordsSHA256 mismatch: manifest=%s actual=%s", manifest.RecordsSHA256, gotSHA)
		}

		var decoded uint64
		hdrs, _, err := NewSegmentDecoder().DecodeFile(res.RecordsPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("got LSN %d, want %d", rec.LSN, decoded)
			}
			wantKey := fmt.Sprintf("k/%04d", decoded)
			if string(rec.Key) != wantKey {
				return fmt.Errorf("got key %q, want %q", rec.Key, wantKey)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(wal_export.vpit): %v", err)
		}
		if len(hdrs) != res.RecordsSegments || decoded != totalRecs {
			t.Fatalf("DecodeFile: hdrs=%d decoded=%d, want %d/%d", len(hdrs), decoded, res.RecordsSegments, totalRecs)
		}
		for i, h := range hdrs {
			if h.UncompressedLen > 1024 {
				t.Fatalf("chunk %d UncompressedLen=%d exceeds chunk cap 1024", i, h.UncompressedLen)
			}
		}
	})

	t.Run("Over64MiBDefaultChunkCap", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		t0 := time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC)

		if _, err := archiver.ArchiveBaseBackup(ctx, "base-000", 0, t0.UnixNano(), []ArtifactInput{
			{Path: "meta/node.txt", Data: []byte("genesis")},
		}); err != nil {
			t.Fatal(err)
		}

		// Archive 70 records of 1 MiB each (~70 MiB total uncompressed > 64 MiB DefaultMaxDecompressedSize).
		const (
			segs        = 10
			recsPerSeg  = 7
			totalRecs   = segs * recsPerSeg
			payloadSize = 1 << 20
		)
		valBuf := bytes.Repeat([]byte("A"), payloadSize)
		enc := NewSegmentEncoder()
		var prevSHA [32]byte
		var lsn uint64
		for s := uint64(1); s <= segs; s++ {
			enc.Reset(s, prevSHA, CompressionLZ4)
			for j := 0; j < recsPerSeg; j++ {
				lsn++
				// Tag first and last byte uniquely per LSN while keeping payload highly compressible.
				tag := byte(lsn)
				valBuf[0] = tag
				valBuf[len(valBuf)-1] = ^tag
				if err := enc.AppendRecord(WALRecord{
					LSN:               lsn,
					TimestampUnixNano: t0.Add(time.Duration(lsn) * time.Millisecond).UnixNano(),
					Kind:              RecordPut,
					Key:               []byte(fmt.Sprintf("big/%04d", lsn)),
					Value:             valBuf,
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

		outDir := filepath.Join(t.TempDir(), "export-over-64mib")
		res, err := ExportToDir(ctx, store, TargetLatest(), outDir)
		if err != nil {
			t.Fatalf("ExportToDir(>64 MiB): %v", err)
		}
		if res.RecordsSegments < 3 {
			t.Fatalf("expected >= 3 chained segments for 70 MiB export, got %d", res.RecordsSegments)
		}

		// Default SegmentDecoder (64 MiB cap) MUST decode the entire >64 MiB output cleanly via DecodeFile!
		var (
			decoded           uint64
			totalUncompressed uint64
		)
		hdrs, _, err := NewSegmentDecoder().DecodeFile(res.RecordsPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("LSN=%d, want %d", rec.LSN, decoded)
			}
			if len(rec.Value) != payloadSize {
				return fmt.Errorf("LSN %d payload len=%d, want %d", rec.LSN, len(rec.Value), payloadSize)
			}
			tag := byte(decoded)
			if rec.Value[0] != tag || rec.Value[len(rec.Value)-1] != ^tag {
				return fmt.Errorf("LSN %d payload tag mismatch", rec.LSN)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(>64 MiB wal_export.vpit): %v", err)
		}
		if decoded != totalRecs || len(hdrs) != res.RecordsSegments {
			t.Fatalf("decoded=%d hdrs=%d, want %d/%d", decoded, len(hdrs), totalRecs, res.RecordsSegments)
		}
		for i, h := range hdrs {
			totalUncompressed += uint64(h.UncompressedLen)
			if int(h.UncompressedLen) > DefaultOutputSegmentBytes {
				t.Fatalf("segment %d UncompressedLen=%d exceeds DefaultOutputSegmentBytes=%d",
					i, h.UncompressedLen, DefaultOutputSegmentBytes)
			}
			if int(h.UncompressedLen) > DefaultMaxDecompressedSize {
				t.Fatalf("segment %d UncompressedLen=%d exceeds DefaultMaxDecompressedSize=%d",
					i, h.UncompressedLen, DefaultMaxDecompressedSize)
			}
		}
		if totalUncompressed <= DefaultMaxDecompressedSize {
			t.Fatalf("total uncompressed %d did not exceed DefaultMaxDecompressedSize %d",
				totalUncompressed, DefaultMaxDecompressedSize)
		}
	})
}
