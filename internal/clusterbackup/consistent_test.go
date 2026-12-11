package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type consistentTestExporter struct {
	payload []byte
	cut     GroupCut
	cutTS   hlc.Timestamp
	err     error
}

func (e consistentTestExporter) ExportAt(_ context.Context, req ConsistentLiveRequest, w io.Writer) (ConsistentGroupCut, error) {
	if _, err := w.Write(e.payload); err != nil {
		return ConsistentGroupCut{}, err
	}
	cut := e.cut
	cut.Group = req.Group
	cut.SourceMember = req.SourceMember
	cut.ArtifactBytes = uint64(len(e.payload))
	cut.ArtifactHash = sha256.Sum256(e.payload)
	ts := e.cutTS
	if ts == (hlc.Timestamp{}) {
		ts = req.SnapshotTimestamp
	}
	return ConsistentGroupCut{
		Cut:               cut,
		SnapshotTimestamp: req.SnapshotTimestamp,
		CutTimestamp:      ts,
	}, e.err
}

func TestCollectConsistentLiveCoordinatesSharedHLCSnapshot(t *testing.T) {
	payloads := [][]byte{bytes.Repeat([]byte{0x11}, 4096), bytes.Repeat([]byte{0x22}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9, Groups: groups}

	t1 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_050_000_000, Logical: 3}

	sources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1)},
			CurrentHLC:   func(context.Context) (hlc.Timestamp, error) { return t1, nil },
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2)},
			CurrentHLC:   func(context.Context) (hlc.Timestamp, error) { return t2, nil },
		},
	}

	repo, err := OpenBackupRepository(t.TempDir(), repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	cc, err := repo.CollectConsistentLive(t.Context(), filled32(42), authority, hlc.Timestamp{}, sources, acceptCuts)
	if err != nil {
		t.Fatalf("CollectConsistentLive: %v", err)
	}
	if cc.SnapshotTimestamp != t2 {
		t.Fatalf("SnapshotTimestamp = %v, want max HLC %v", cc.SnapshotTimestamp, t2)
	}
	if err := VerifyConsistentCertificate(cc); err != nil {
		t.Fatalf("VerifyConsistentCertificate: %v", err)
	}
	reopened, err := repo.ReadConsistentCertificate(cc.Certificate)
	if err != nil {
		t.Fatalf("ReadConsistentCertificate: %v", err)
	}
	if reopened.Digest != cc.Digest || reopened.SnapshotTimestamp != t2 {
		t.Fatalf("reopened consistent cert mismatch: %+v vs %+v", reopened, cc)
	}

	// Tampering with a group timestamp must fail verification.
	tampered := reopened
	tampered.GroupTimestamps = append([]hlc.Timestamp(nil), reopened.GroupTimestamps...)
	tampered.GroupTimestamps[0] = t1 // precedes t2
	if err := VerifyConsistentCertificate(tampered); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("tampered cert err = %v, want ErrConsistentTimestamp", err)
	}

	// Reject an exporter whose cut precedes the requested snapshot timestamp.
	laggingSources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1), cutTS: t1},
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2), cutTS: t2},
		},
	}
	if _, err := repo.CollectConsistentLive(t.Context(), filled32(43), authority, t2, laggingSources, acceptCuts); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("lagging cut err = %v, want ErrConsistentTimestamp", err)
	}
}

func TestCollectConsistentLiveReopenReleaseAndOrphanCleanup(t *testing.T) {
	dir := t.TempDir()
	payloads := [][]byte{bytes.Repeat([]byte{0x33}, 4096), bytes.Repeat([]byte{0x44}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 11, Digest: filled32(12), PolicyGeneration: 13, Groups: groups}

	snapTS := hlc.Timestamp{WallTime: 1_700_000_100_000_000_000, Logical: 2}
	sources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1)},
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2)},
		},
	}

	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(1): %v", err)
	}
	cc, err := repo.CollectConsistentLive(t.Context(), filled32(77), authority, snapTS, sources, acceptCuts)
	if err != nil {
		t.Fatalf("CollectConsistentLive: %v", err)
	}
	statsBefore := repo.Stats()
	if statsBefore.Backups != 1 || statsBefore.DiskBytes == 0 {
		t.Fatalf("unexpected stats before close: %+v", statsBefore)
	}
	if err := repo.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Plant an orphan consistent sidecar and a leftover .tmp sidecar before reopen.
	orphanSidecar := filepath.Join(dir, consistentSidecarName(filled32(0xfe)))
	if err := os.WriteFile(orphanSidecar, []byte("orphan"), 0o600); err != nil {
		t.Fatalf("write orphan sidecar: %v", err)
	}
	tmpSidecar := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest)+".tmp")
	if err := os.WriteFile(tmpSidecar, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write tmp sidecar: %v", err)
	}

	// Reopen MUST succeed, clean up orphan/tmp sidecars, and preserve exact DiskBytes and consistent cert.
	reopened, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(2): %v", err)
	}
	if _, err := os.Stat(orphanSidecar); !os.IsNotExist(err) {
		t.Fatalf("orphan sidecar not cleaned up on reopen: stat err=%v", err)
	}
	if _, err := os.Stat(tmpSidecar); !os.IsNotExist(err) {
		t.Fatalf("tmp sidecar not cleaned up on reopen: stat err=%v", err)
	}
	statsAfter := reopened.Stats()
	if statsAfter.Backups != 1 || statsAfter.DiskBytes != statsBefore.DiskBytes {
		t.Fatalf("reopened stats = %+v, want Backups=1 DiskBytes=%d", statsAfter, statsBefore.DiskBytes)
	}

	gotCC, err := reopened.ReadConsistentCertificate(cc.Certificate)
	if err != nil {
		t.Fatalf("ReadConsistentCertificate after reopen: %v", err)
	}
	if gotCC.Digest != cc.Digest || gotCC.SnapshotTimestamp != snapTS {
		t.Fatalf("ReadConsistentCertificate mismatch: got %+v, want %+v", gotCC, cc)
	}

	// Release MUST remove the consistent sidecar and reclaim all accounted DiskBytes.
	liveSidecar := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest))
	if err := reopened.Release(cc.Certificate.Digest); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := os.Stat(liveSidecar); !os.IsNotExist(err) {
		t.Fatalf("consistent sidecar leaked after Release: stat err=%v", err)
	}
	if st := reopened.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("stats after Release = %+v, want all zero", st)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// Reopen after Release MUST succeed cleanly with an empty repository.
	finalRepo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(3): %v", err)
	}
	defer finalRepo.Close()
	if st := finalRepo.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("final reopened stats = %+v, want all zero", st)
	}
}
