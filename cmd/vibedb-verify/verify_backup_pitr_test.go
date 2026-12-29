//go:build !norepl

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/pitr"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibejson"
)

func filled16Verify(v byte) (out [16]byte) {
	for i := range out {
		out[i] = v
	}
	return out
}

func filled32Verify(v byte) (out [32]byte) {
	for i := range out {
		out[i] = v
	}
	return out
}

func keyPointVerify(hi byte) distribution.KeyspacePoint {
	var p distribution.KeyspacePoint
	p[0] = hi
	return p
}

func makeVerifyGroupCut(id byte, rng distribution.KeyRange, payload []byte) clusterbackup.GroupCut {
	return clusterbackup.GroupCut{
		Group: raftmember.GroupKey{
			ClusterID:             filled16Verify(1),
			ClusterIncarnation:    filled16Verify(2),
			TopologyRecoveryEpoch: 1,
			ShardIncarnation:      filled16Verify(id),
			GroupID:               filled16Verify(id),
		},
		SourceMember:           uint64(id),
		OwnershipEpoch:         1,
		OwnedRange:             rng,
		SchemaGeneration:       1,
		ReplicaSetVersion:      1,
		SnapshotIndex:          uint64(10 + id),
		SnapshotTerm:           2,
		Lineage:                filled32Verify(id),
		RelationManifestDigest: filled32Verify(id + 10),
		ArtifactHash:           sha256.Sum256(payload),
		ArtifactBytes:          uint64(len(payload)),
		ArtifactManifestDigest: filled32Verify(id + 20),
	}
}

func buildVerifyBackupFixture(t *testing.T) (string, clusterbackup.Certificate, clusterbackup.Certificate) {
	t.Helper()
	dir := t.TempDir()
	limits := clusterbackup.RepositoryLimits{
		MaxBackups:       8,
		MaxArtifacts:     32,
		MaxArtifactBytes: 2 << 20,
		MaxDiskBytes:     16 << 20,
	}
	repo, err := clusterbackup.OpenBackupRepository(dir, limits)
	if err != nil {
		t.Fatal(err)
	}
	const chunkSize = 4 << 10
	p0 := bytes.Repeat([]byte("verify-shard0-lz4-data--"), chunkSize/4)
	p1 := bytes.Repeat([]byte("verify-shard1-lz4-data--"), chunkSize/4)
	mid := keyPointVerify(0x80)
	c0 := makeVerifyGroupCut(1, distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}, p0)
	c1 := makeVerifyGroupCut(2, distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}, p1)
	auth0 := clusterbackup.CatalogCut{
		Generation:       1,
		Digest:           filled32Verify(10),
		PolicyGeneration: 1,
		Groups:           []raftmember.GroupKey{c0.Group, c1.Group},
	}
	b0, err := repo.PublishBackup(context.Background(), filled32Verify(1), auth0, []clusterbackup.GroupCut{c0, c1}, []clusterbackup.ArtifactInput{
		{Reader: bytes.NewReader(p0)},
		{Reader: bytes.NewReader(p1)},
	}, clusterbackup.BackupPublishOptions{ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}

	p0v1 := bytes.Clone(p0)
	copy(p0v1[:32], bytes.Repeat([]byte("CHGD"), 8))
	c0v1 := makeVerifyGroupCut(1, c0.OwnedRange, p0v1)
	auth1 := clusterbackup.CatalogCut{
		Generation:       2,
		Digest:           filled32Verify(11),
		PolicyGeneration: 1,
		Groups:           []raftmember.GroupKey{c0.Group, c1.Group},
	}
	b1, err := repo.PublishBackup(context.Background(), filled32Verify(2), auth1, []clusterbackup.GroupCut{c0v1, c1}, []clusterbackup.ArtifactInput{
		{Reader: bytes.NewReader(p0v1)},
		{Reader: bytes.NewReader(p1)},
	}, clusterbackup.BackupPublishOptions{ParentBackupID: b0.Digest, ChunkBytes: chunkSize, CompressLZ4: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, b0, b1
}

func TestVerifyBackupCLICleanAndCorruptionDetection(t *testing.T) {
	// Usage errors.
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"backup_missing_arg", []string{"vibedb-verify", "backup"}},
		{"backup_extra_arg", []string{"vibedb-verify", "backup", "a", "b"}},
		{"pitr_missing_arg", []string{"vibedb-verify", "pitr"}},
		{"pitr_extra_arg", []string{"vibedb-verify", "pitr", "a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := captureRun(t, tc.args...)
			if code != 2 || !strings.Contains(stderr, "usage:") || stdout != "" {
				t.Fatalf("args=%v code=%d stdout=%q stderr=%q", tc.args, code, stdout, stderr)
			}
		})
	}

	// 1. Clean repository human + --json (flags before or after path).
	dir, _, _ := buildVerifyBackupFixture(t)
	code, stdout, stderr := captureRun(t, "vibedb-verify", "backup", dir)
	if code != 0 || !strings.Contains(stdout, "result ok") || stderr != "" {
		t.Fatalf("backup human clean: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = captureRun(t, "vibedb-verify", "backup", dir, "--json", "--strict-single-keyspace")
	if code != 0 || stderr != "" {
		t.Fatalf("backup json clean: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var scorecard clusterbackup.ScrubReport
	if err := vibejson.Unmarshal([]byte(stdout), &scorecard); err != nil {
		t.Fatalf("unmarshal json scorecard: %v\nstdout=%s", err, stdout)
	}
	if !scorecard.OK || scorecard.BackupCount != 2 || scorecard.ChunkLZ4Verified == 0 || !scorecard.ParentChainsClosed || !scorecard.RangeCoverageOK {
		t.Fatalf("unexpected clean scorecard: %+v", scorecard)
	}

	// 2. Flipped byte in LZ4 chunk caught deterministically in --json scorecard.
	t.Run("flipped_lz4_chunk", func(t *testing.T) {
		corruptDir, _, _ := buildVerifyBackupFixture(t)
		entries, err := os.ReadDir(corruptDir)
		if err != nil {
			t.Fatal(err)
		}
		var chunkPath string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "k-") {
				chunkPath = filepath.Join(corruptDir, e.Name())
				break
			}
		}
		raw, err := os.ReadFile(chunkPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[60] ^= 0xFF
		if err := os.WriteFile(chunkPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		code, stdout, _ := captureRun(t, "vibedb-verify", "backup", "--json", corruptDir)
		if code != 1 {
			t.Fatalf("expected exit 1 on flipped LZ4 chunk, got %d stdout=%s", code, stdout)
		}
		var rep clusterbackup.ScrubReport
		if err := vibejson.Unmarshal([]byte(stdout), &rep); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if rep.OK || len(rep.Findings) == 0 || rep.Findings[0].Kind != "chunk_checksum_mismatch" || rep.Findings[0].ChunkHash == "" {
			t.Fatalf("expected chunk_checksum_mismatch with chunk_hash, got %+v", rep.Findings)
		}
	})

	// 3. Truncated chunk caught deterministically.
	t.Run("truncated_chunk", func(t *testing.T) {
		corruptDir, _, _ := buildVerifyBackupFixture(t)
		entries, err := os.ReadDir(corruptDir)
		if err != nil {
			t.Fatal(err)
		}
		var chunkPath string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "k-") {
				chunkPath = filepath.Join(corruptDir, e.Name())
				break
			}
		}
		if err := os.Truncate(chunkPath, 32); err != nil {
			t.Fatal(err)
		}
		code, stdout, _ := captureRun(t, "vibedb-verify", "backup", "--json", corruptDir)
		if code != 1 {
			t.Fatalf("expected exit 1 on truncated chunk, got %d", code)
		}
		var rep clusterbackup.ScrubReport
		if err := vibejson.Unmarshal([]byte(stdout), &rep); err != nil {
			t.Fatal(err)
		}
		if rep.OK || !strings.Contains(stdout, `"chunk_truncated"`) {
			t.Fatalf("expected chunk_truncated finding, got %s", stdout)
		}
	})

	// 4. Missing parent in chain caught deterministically.
	t.Run("missing_parent_in_chain", func(t *testing.T) {
		corruptDir, b0, _ := buildVerifyBackupFixture(t)
		if err := os.Remove(filepath.Join(corruptDir, "c-"+hex.EncodeToString(b0.Digest[:]))); err != nil {
			t.Fatal(err)
		}
		code, stdout, _ := captureRun(t, "vibedb-verify", "backup", "--json", corruptDir)
		if code != 1 {
			t.Fatalf("expected exit 1 on missing parent, got %d", code)
		}
		var rep clusterbackup.ScrubReport
		if err := vibejson.Unmarshal([]byte(stdout), &rep); err != nil {
			t.Fatal(err)
		}
		if rep.OK || rep.ParentChainsClosed || !strings.Contains(stdout, `"missing_parent"`) {
			t.Fatalf("expected missing_parent finding, got %s", stdout)
		}
	})

	// 5. Range-coverage hole caught deterministically.
	t.Run("range_coverage_hole", func(t *testing.T) {
		holeDir := t.TempDir()
		limits := clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 16, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 8 << 20}
		repo, err := clusterbackup.OpenBackupRepository(holeDir, limits)
		if err != nil {
			t.Fatal(err)
		}
		p0 := bytes.Repeat([]byte("x"), 4096)
		p1 := bytes.Repeat([]byte("y"), 4096)
		c0 := makeVerifyGroupCut(1, distribution.KeyRange{End: distribution.KeyspaceEnd{Point: keyPointVerify(0x30)}}, p0)
		c1 := makeVerifyGroupCut(2, distribution.KeyRange{Start: keyPointVerify(0x70), End: distribution.KeyspaceEnd{Max: true}}, p1)
		auth := clusterbackup.CatalogCut{Generation: 1, Digest: filled32Verify(9), PolicyGeneration: 1, Groups: []raftmember.GroupKey{c0.Group, c1.Group}}
		cert, err := clusterbackup.Certify(filled32Verify(8), auth, []clusterbackup.GroupCut{c0, c1})
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Publish(cert, clusterbackup.ArtifactInput{Reader: bytes.NewReader(p0)}, clusterbackup.ArtifactInput{Reader: bytes.NewReader(p1)}); err != nil {
			t.Fatal(err)
		}
		_ = repo.Close()

		code, stdout, _ := captureRun(t, "vibedb-verify", "backup", "--json", holeDir)
		if code != 1 {
			t.Fatalf("expected exit 1 on range hole, got %d", code)
		}
		var rep clusterbackup.ScrubReport
		if err := vibejson.Unmarshal([]byte(stdout), &rep); err != nil {
			t.Fatal(err)
		}
		if rep.OK || rep.RangeCoverageOK || !strings.Contains(stdout, `"range_coverage_gap"`) {
			t.Fatalf("expected range_coverage_gap, got %s", stdout)
		}
	})
}

func TestVerifyPITRCLICleanAndCorruptionDetection(t *testing.T) {
	buildPITR := func(t *testing.T, gap time.Duration) string {
		t.Helper()
		dir := t.TempDir()
		store, err := pitr.NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		archiver := pitr.NewArchiver(store)
		t0 := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC)
		blobA := bytes.Repeat([]byte("base-blob-a-"), 256)
		blobB := bytes.Repeat([]byte("inc-blob-b--"), 256)
		if _, err := archiver.ArchiveBaseBackup(context.Background(), "base-0", 0, t0.UnixNano(), []pitr.ArtifactInput{
			{Path: "a.bin", Data: blobA},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := archiver.ArchiveIncrementalBackup(context.Background(), "inc-1", "base-0", 0, t0.Add(time.Second).UnixNano(), []pitr.ArtifactInput{
			{Path: "a.bin", Data: blobA},
			{Path: "b.bin", Data: blobB},
		}); err != nil {
			t.Fatal(err)
		}
		enc := pitr.NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, pitr.CompressionLZ4)
		for lsn := uint64(1); lsn <= 3; lsn++ {
			if err := enc.AppendRecord(pitr.WALRecord{
				LSN:               lsn,
				TimestampUnixNano: t0.Add(time.Duration(lsn+1) * time.Second).UnixNano(),
				Kind:              pitr.RecordPut,
				Key:               pitr.EntryKey("g1", lsn),
				Value:             bytes.Repeat([]byte("wal-rec-"), 16),
			}); err != nil {
				t.Fatal(err)
			}
		}
		seg1, sha1, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(context.Background(), bytes.Clone(seg1)); err != nil {
			t.Fatal(err)
		}
		enc.Reset(2, sha1, pitr.CompressionLZ4)
		t2 := t0.Add(4*time.Second + gap)
		for lsn := uint64(4); lsn <= 6; lsn++ {
			if err := enc.AppendRecord(pitr.WALRecord{
				LSN:               lsn,
				TimestampUnixNano: t2.Add(time.Duration(lsn-4) * time.Second).UnixNano(),
				Kind:              pitr.RecordPut,
				Key:               pitr.EntryKey("g1", lsn),
				Value:             bytes.Repeat([]byte("wal-rec-"), 16),
			}); err != nil {
				t.Fatal(err)
			}
		}
		seg2, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(context.Background(), bytes.Clone(seg2)); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	// 1. Clean PITR archive (human + --json).
	cleanDir := buildPITR(t, time.Second)
	code, stdout, stderr := captureRun(t, "vibedb-verify", "pitr", "--max-hlc-gap", "10s", cleanDir)
	if code != 0 || !strings.Contains(stdout, "result ok") || stderr != "" {
		t.Fatalf("pitr human clean: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	code, stdout, stderr = captureRun(t, "vibedb-verify", "pitr", "--json", "--max-hlc-gap", "10s", cleanDir)
	if code != 0 || stderr != "" {
		t.Fatalf("pitr json clean: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	var cleanReport pitr.ScrubReport
	if err := vibejson.Unmarshal([]byte(stdout), &cleanReport); err != nil {
		t.Fatalf("unmarshal pitr json: %v", err)
	}
	if !cleanReport.OK || cleanReport.BackupCount != 2 || cleanReport.SegmentCount != 2 || !cleanReport.ParentChainsClosed {
		t.Fatalf("unexpected clean pitr report: %+v", cleanReport)
	}

	// 2. WAL HLC gap caught deterministically by vibedb-verify pitr --json.
	gapDir := buildPITR(t, 2*time.Minute)
	code, stdout, _ = captureRun(t, "vibedb-verify", "pitr", "--json", "--max-hlc-gap", "10s", gapDir)
	if code != 1 {
		t.Fatalf("expected exit 1 on WAL HLC gap, got %d stdout=%s", code, stdout)
	}
	var gapReport pitr.ScrubReport
	if err := vibejson.Unmarshal([]byte(stdout), &gapReport); err != nil {
		t.Fatal(err)
	}
	if gapReport.OK || !strings.Contains(stdout, `"wal_hlc_gap"`) {
		t.Fatalf("expected wal_hlc_gap finding, got %s", stdout)
	}

	// 3. Missing directory must exit 1 without creating the directory.
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	code, _, stderr = captureRun(t, "vibedb-verify", "pitr", missingDir)
	if code != 1 || !strings.Contains(stderr, "error open") {
		t.Fatalf("missing pitr dir: code=%d stderr=%q", code, stderr)
	}
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Fatalf("vibedb-verify pitr mutated filesystem by creating missing dir")
	}
}
