package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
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
