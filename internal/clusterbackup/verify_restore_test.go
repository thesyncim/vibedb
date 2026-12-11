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

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

type restoreArtifactSource struct {
	operation [32]byte
	group     raftmember.GroupKey
	raw       []byte
}

func (source restoreArtifactSource) OpenBackupArtifact(_ context.Context, operation [32]byte, group raftmember.GroupKey) (io.ReadCloser, error) {
	if operation != source.operation || group != source.group {
		return nil, ErrRestoreVerify
	}
	return io.NopCloser(bytes.NewReader(source.raw)), nil
}

func TestVerifyRestoreArtifactsStreamsExactCompleteVector(t *testing.T) {
	raw := []byte("certified-artifact")
	artifactHash := sha256.Sum256(raw)
	cut := backupCut(1)
	cut.ArtifactBytes = uint64(len(raw))
	cut.ArtifactHash = artifactHash
	manifest := replicatedstate.SnapshotArtifactManifest{EncodedBytes: uint64(len(raw)),
		RelationManifestDigest: cut.RelationManifestDigest, Digest: cut.ArtifactManifestDigest,
		State: replicatedstate.State{Binding: replicatedstate.Binding{
			ClusterID: replication.ID128(cut.Group.ClusterID), ClusterIncarnation: replication.ID128(cut.Group.ClusterIncarnation),
			TopologyRecoveryEpoch: cut.Group.TopologyRecoveryEpoch, ShardIncarnation: replication.ID128(cut.Group.ShardIncarnation),
			GroupID: replication.ID128(cut.Group.GroupID), SchemaGeneration: cut.SchemaGeneration,
			OwnershipEpoch: cut.OwnershipEpoch, OwnedRange: cut.OwnedRange},
			Applied: cut.SnapshotIndex, LastTerm: cut.SnapshotTerm, LastEntryDigest: cut.Lineage,
			ReplicaSetVersion: cut.ReplicaSetVersion}}
	certificate, err := Certify(filled32(8), CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if err != nil {
		t.Fatal(err)
	}
	previous := verifySnapshotArtifact
	verifySnapshotArtifact = func(reader io.Reader, _ replicatedstate.SnapshotArtifactCallbacks) (replicatedstate.SnapshotArtifactManifest, error) {
		if _, err := io.Copy(io.Discard, reader); err != nil {
			return replicatedstate.SnapshotArtifactManifest{}, err
		}
		return manifest, nil
	}
	t.Cleanup(func() { verifySnapshotArtifact = previous })
	permit, err := VerifyRestoreArtifacts(t.Context(), certificate, filled32(20), filled16(21), filled16(22),
		RestoreVerifyOptions{Source: restoreArtifactSource{certificate.Operation, cut.Group, raw},
			MaxArtifactBytes: 1024, MaxTotalBytes: 1024, PayloadBuffer: make([]byte, 4096)})
	if err != nil || permit.CertificateDigest != certificate.Digest || permit.Groups != 1 {
		t.Fatalf("permit=%+v err=%v", permit, err)
	}
}

func TestVerifyRestoreArtifactsRejectsBoundsCorruptionAndPartialSource(t *testing.T) {
	cut := backupCut(1)
	certificate, err := Certify(filled32(8), CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if err != nil {
		t.Fatal(err)
	}
	for _, options := range []RestoreVerifyOptions{
		{},
		{Source: restoreArtifactSource{}, MaxArtifactBytes: AbsoluteMaxRestoreArtifactBytes + 1, MaxTotalBytes: AbsoluteMaxRestoreArtifactBytes + 1},
		{Source: restoreArtifactSource{}, MaxArtifactBytes: 1, MaxTotalBytes: 1},
	} {
		if _, err = VerifyRestoreArtifacts(t.Context(), certificate, filled32(20), filled16(21), filled16(22), options); !errors.Is(err, ErrRestoreVerify) {
			t.Fatalf("options=%+v err=%v", options, err)
		}
	}
	// The real verifier refuses arbitrary/truncated bytes before a permit exists.
	cut.ArtifactBytes = 3
	cut.ArtifactHash = sha256.Sum256([]byte("bad"))
	certificate, _ = Certify(filled32(8), CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if _, err = VerifyRestoreArtifacts(t.Context(), certificate, filled32(20), filled16(21), filled16(22),
		RestoreVerifyOptions{Source: restoreArtifactSource{certificate.Operation, cut.Group, []byte("bad")},
			MaxArtifactBytes: 1024, MaxTotalBytes: 1024}); !errors.Is(err, ErrRestoreVerify) {
		t.Fatalf("invalid artifact err=%v", err)
	}
}

func TestVerifyRestoreArtifactsSinglePassStreamingWithBackupRepositoryAndTamperRefusal(t *testing.T) {
	raw := bytes.Repeat([]byte("single-pass-verified-artifact-"), 2048)
	artifactHash := sha256.Sum256(raw)
	cut := backupCut(1)
	cut.ArtifactBytes = uint64(len(raw))
	cut.ArtifactHash = artifactHash
	manifest := replicatedstate.SnapshotArtifactManifest{
		EncodedBytes:           uint64(len(raw)),
		RelationManifestDigest: cut.RelationManifestDigest,
		Digest:                 cut.ArtifactManifestDigest,
		State: replicatedstate.State{
			Binding: replicatedstate.Binding{
				ClusterID:             replication.ID128(cut.Group.ClusterID),
				ClusterIncarnation:    replication.ID128(cut.Group.ClusterIncarnation),
				TopologyRecoveryEpoch: cut.Group.TopologyRecoveryEpoch,
				ShardIncarnation:      replication.ID128(cut.Group.ShardIncarnation),
				GroupID:               replication.ID128(cut.Group.GroupID),
				SchemaGeneration:      cut.SchemaGeneration,
				OwnershipEpoch:        cut.OwnershipEpoch,
				OwnedRange:            cut.OwnedRange,
			},
			Applied:           cut.SnapshotIndex,
			LastTerm:          cut.SnapshotTerm,
			LastEntryDigest:   cut.Lineage,
			ReplicaSetVersion: cut.ReplicaSetVersion,
		},
	}
	certificate, err := Certify(filled32(8), CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	if err := repo.Publish(certificate, artifactInputs(raw)...); err != nil {
		t.Fatal(err)
	}

	// Stub verifySnapshotArtifact to assert countedHashReader skips a second
	// SHA-256 hasher when streaming a *PublishedArtifact, and still verifies
	// every byte in one pass.
	previous := verifySnapshotArtifact
	var observedHashNil bool
	verifySnapshotArtifact = func(reader io.Reader, _ replicatedstate.SnapshotArtifactCallbacks) (replicatedstate.SnapshotArtifactManifest, error) {
		if chr, ok := reader.(*countedHashReader); ok {
			observedHashNil = chr.hash == nil
		}
		if _, copyErr := io.Copy(io.Discard, reader); copyErr != nil {
			return replicatedstate.SnapshotArtifactManifest{}, copyErr
		}
		return manifest, nil
	}
	t.Cleanup(func() { verifySnapshotArtifact = previous })

	permit, err := VerifyRestoreArtifacts(t.Context(), certificate, filled32(20), filled16(21), filled16(22),
		RestoreVerifyOptions{Source: repo, MaxArtifactBytes: 1 << 20, MaxTotalBytes: 1 << 20})
	if err != nil || permit.CertificateDigest != certificate.Digest {
		t.Fatalf("VerifyRestoreArtifacts valid: permit=%+v err=%v", permit, err)
	}
	if !observedHashNil {
		t.Fatal("VerifyRestoreArtifacts allocated a duplicate SHA-256 hasher for *PublishedArtifact")
	}

	// Flip 1 byte in-place on disk (preserving exact file size). Even with
	// verifySnapshotArtifact stubbed to io.Discard, PublishedArtifact's streaming
	// SHA-256 MUST fail closed!
	tampered := bytes.Clone(raw)
	tampered[len(tampered)/2] ^= 0x01
	if err := os.WriteFile(filepath.Join(dir, artifactName(certificate.Digest, 0)), tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyRestoreArtifacts(t.Context(), certificate, filled32(20), filled16(21), filled16(22),
		RestoreVerifyOptions{Source: repo, MaxArtifactBytes: 1 << 20, MaxTotalBytes: 1 << 20}); !errors.Is(err, ErrRestoreVerify) || !errors.Is(err, ErrArtifactEvidence) {
		t.Fatalf("tampered VerifyRestoreArtifacts err=%v, want ErrRestoreVerify+ErrArtifactEvidence", err)
	}
}
