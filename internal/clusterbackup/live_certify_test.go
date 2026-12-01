package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func acceptCuts(context.Context, []GroupCut) error { return nil }

// TestCollectLiveCertifyRefusalPublishesNothing proves the certification hook
// sees the complete exported vector and that its refusal leaves no backup,
// draft, or disk accounting behind.
func TestCollectLiveCertifyRefusalPublishesNothing(t *testing.T) {
	repository, err := OpenBackupRepository(t.TempDir(), RepositoryLimits{MaxBackups: 1, MaxArtifacts: 1, MaxArtifactBytes: 1 << 20, MaxDiskBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	payload := bytes.Repeat([]byte{7}, 4096)
	cut := backupCut(1)
	cut.ArtifactBytes, cut.ArtifactHash = uint64(len(payload)), sha256.Sum256(payload)
	authority := CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8, Groups: []raftmember.GroupKey{cut.Group}}
	source := LiveArtifactSource{Group: cut.Group, SourceMember: 1, Exporter: liveCollectExporter{payload: payload, cut: cut}}
	refusal := errors.New("catalog moved")
	var seen []GroupCut
	_, err = repository.CollectLive(t.Context(), filled32(10), authority, []LiveArtifactSource{source},
		func(_ context.Context, cuts []GroupCut) error {
			seen = append(seen, cuts...)
			return refusal
		})
	if !errors.Is(err, refusal) || len(seen) != 1 || seen[0] != cut {
		t.Fatalf("certify hook err=%v seen=%+v", err, seen)
	}
	if stats := repository.Stats(); stats.Backups != 0 || stats.DiskBytes != 0 {
		t.Fatalf("refused collection published: %+v", stats)
	}
	if _, err = repository.CollectLive(t.Context(), filled32(10), authority, []LiveArtifactSource{source}, acceptCuts); err != nil {
		t.Fatalf("collection after refusal left residue: %v", err)
	}
}
