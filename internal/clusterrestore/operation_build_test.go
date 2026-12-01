package clusterrestore

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
)

// TestOperationRefusesCertificateFromAnotherBuild proves a restore operation
// cannot be sealed or opened over a backup another build wrote, so neither the
// installer nor activation ever reads such an artifact.
func TestOperationRefusesCertificateFromAnotherBuild(t *testing.T) {
	operation := restoreOperationFixture(t, 2)
	raw, err := AppendOperation(nil, operation)
	if err != nil {
		t.Fatal(err)
	}
	foreign := operation.Certificate
	foreign.DiskGrammar[3] ^= 0x40
	certificateRaw, err := clusterbackup.AppendCertificate(nil, foreign)
	if err != nil {
		t.Fatal(err)
	}
	foreign.Digest = sha256.Sum256(certificateRaw[:len(certificateRaw)-clusterbackup.TrailerBytes])
	permit := operation.Permit
	permit.CertificateDigest = foreign.Digest
	if _, err = NewOperation(permit, foreign, operation.CatalogOrdinal, operation.PolicyGeneration,
		operation.TargetPolicyDigest, operation.TargetCatalogDigest, operation.Targets); !errors.Is(err, clusterbackup.ErrBuildIdentity) {
		t.Fatalf("sealed an operation over another build's backup: %v", err)
	}
	// Splice the foreign certificate into otherwise canonical operation bytes.
	start := operationHeaderBytes
	original, err := clusterbackup.AppendCertificate(nil, operation.Certificate)
	if err != nil || len(original) != len(certificateRaw) {
		t.Fatalf("certificate width changed: %v", err)
	}
	copy(raw[start:start+len(certificateRaw)], certificateRaw)
	digest := sha256.Sum256(raw[:len(raw)-operationTrailerBytes])
	copy(raw[len(raw)-operationTrailerBytes:], digest[:])
	if _, err = OpenOperation(raw); !errors.Is(err, clusterbackup.ErrBuildIdentity) || !errors.Is(err, ErrOperation) {
		t.Fatalf("opened an operation over another build's backup: %v", err)
	}
}
