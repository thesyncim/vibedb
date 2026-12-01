package clusterbackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type refusingArtifactSource struct{ opened *bool }

func (source refusingArtifactSource) OpenBackupArtifact(context.Context, [32]byte, raftmember.GroupKey) (io.ReadCloser, error) {
	*source.opened = true
	return nil, errors.New("artifact opened")
}

// foreignBuildCertificate re-signs certificate as if another build with a
// different grammar identity had written it.
func foreignBuildCertificate(t *testing.T, certificate Certificate, disk bool) Certificate {
	t.Helper()
	if disk {
		certificate.DiskGrammar[0] ^= 0xff
	} else {
		certificate.WireGrammar[0] ^= 0xff
	}
	raw, err := AppendCertificate(nil, certificate)
	if err != nil {
		t.Fatal(err)
	}
	certificate.Digest = sha256.Sum256(raw[:len(raw)-TrailerBytes])
	if opened, err := OpenCertificate(raw); err != nil || opened.Digest != certificate.Digest {
		t.Fatalf("foreign certificate is not canonical: %v", err)
	}
	return certificate
}

func TestRestoreRefusesBackupFromAnotherBuildBeforeReadingArtifacts(t *testing.T) {
	cut := backupCut(1)
	certificate, err := Certify(filled32(8), CatalogCut{Generation: 7, Digest: filled32(9), PolicyGeneration: 8,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if err != nil {
		t.Fatal(err)
	}
	profile := buildgate.CurrentProfile()
	if certificate.WireGrammar != profile.WireGrammar || certificate.DiskGrammar != profile.DiskGrammar {
		t.Fatal("certificate does not carry the writing build's grammar identity")
	}
	if err = CheckBuildIdentity(certificate); err != nil {
		t.Fatalf("same-build certificate refused: %v", err)
	}
	running := fmt.Sprintf("running wire grammar %x disk grammar %x", profile.WireGrammar[:], profile.DiskGrammar[:])
	for _, disk := range []bool{false, true} {
		foreign := foreignBuildCertificate(t, certificate, disk)
		backup := fmt.Sprintf("backup wire grammar %x disk grammar %x", foreign.WireGrammar[:], foreign.DiskGrammar[:])
		named := func(err error) bool {
			return errors.Is(err, ErrBuildIdentity) && strings.Contains(err.Error(), backup) &&
				strings.Contains(err.Error(), running)
		}
		opened := false
		_, err = VerifyRestoreArtifacts(t.Context(), foreign, filled32(20), filled16(21), filled16(22),
			RestoreVerifyOptions{Source: refusingArtifactSource{&opened}, MaxArtifactBytes: 1024, MaxTotalBytes: 1024})
		if !named(err) || opened {
			t.Fatalf("disk=%t verify opened=%t err=%v", disk, opened, err)
		}
		evidence := []ArtifactEvidence{{Group: cut.Group, SnapshotIndex: cut.SnapshotIndex, SnapshotTerm: cut.SnapshotTerm,
			Lineage: cut.Lineage, RelationManifestDigest: cut.RelationManifestDigest, ArtifactHash: cut.ArtifactHash,
			ArtifactBytes: cut.ArtifactBytes, ArtifactManifestDigest: cut.ArtifactManifestDigest}}
		if _, err = AdmitRestore(foreign, evidence, filled32(20), filled16(21), filled16(22)); !named(err) {
			t.Fatalf("disk=%t admit err=%v", disk, err)
		}
		permit := RestoreStagingPermit{Restore: filled32(20), CertificateDigest: foreign.Digest,
			CatalogGeneration: foreign.CatalogGeneration, CatalogDigest: foreign.CatalogDigest,
			TargetClusterID: filled16(21), TargetClusterIncarnation: filled16(22), Groups: 1}
		if _, err = BuildRestoreStagingRoot(t.Context(), t.TempDir()+"/staging", RepositoryLimits{MaxBackups: 1, MaxArtifacts: 1,
			MaxArtifactBytes: 1024, MaxDiskBytes: 1 << 20}, foreign, permit, refusingArtifactSource{&opened}); !named(err) || opened {
			t.Fatalf("disk=%t staging opened=%t err=%v", disk, opened, err)
		}
	}
}
