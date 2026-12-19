package gatewayruntime

import (
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// TestGatewayPartialRetryOfConsistentBackupIsRefused pins the gateway side of
// backup-mode symmetry: retrying a published consistent backup ID with
// partial transactions allowed is refused, as the reverse already was.
func TestGatewayPartialRetryOfConsistentBackupIsRefused(t *testing.T) {
	mid := distribution.KeyspacePoint{0x80}
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_010_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_090_000_000, Logical: 4}
	s1 := newConsistentShardFixture(t, "left", 20, 1, 11, distribution.KeyRange{End: distribution.KeyspaceEnd{Point: mid}}, t1)
	s2 := newConsistentShardFixture(t, "right", 40, 1, 12, distribution.KeyRange{Start: mid, End: distribution.KeyspaceEnd{Max: true}}, t2)
	opID := sha256.Sum256([]byte("backup-mode-symmetry"))
	catalog := newTwoGroupConsistentCatalog(t, s1, s2, opID)
	repo, err := clusterbackup.OpenBackupRepository(filepath.Join(t.TempDir(), "repository"),
		clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	runtime := testBackupRuntime(t, repo, serviceauthz.CapabilityBackup)
	lifecycle, err := gateway.NewBackupOperationController(catalog, runtime.gate, runtime.principal)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, repo)
	if err != nil {
		t.Fatal(err)
	}
	consistent := func([]gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error) { return catalog, nil }
	if _, _, err := runGatewayConsistentBackupAttempts(t.Context(), opID, hlc.Timestamp{}, catalog, repo, lifecycle, coordinator, consistent); err != nil {
		t.Fatalf("consistent backup: %v", err)
	}
	// Reproduce a gateway crash after the certificate was synced but
	// before PublishCertified reached the catalog. Only the original
	// collecting record and the repository survive. Ownership changed.
	original := *catalog.record
	cut, _, err := gateway.BackupCatalogCut(catalog.snapshot)
	if err != nil {
		t.Fatal(err)
	}
	collecting, err := gateway.NewBackupOperation(opID, cut)
	if err != nil {
		t.Fatal(err)
	}
	catalog.record = &collecting
	catalog.snapshot = driftTestCatalog(t, 10, 14)
	consistent = func([]gateway.ReplicatedRoute) (gateway.ConsistentBackupLeaderResolver, error) {
		t.Fatal("contacted a shard after publication")
		return nil, nil
	}
	if _, _, err := runGatewayConsistentBackupAttempts(t.Context(), opID, t1, catalog, repo, lifecycle, coordinator, consistent); !errors.Is(err, clusterbackup.ErrConsistentTimestamp) || !catalog.record.Equal(collecting) {
		t.Fatalf("timestamp mismatch advanced the catalog: %v", err)
	}
	if _, _, err := runGatewayBackupAttempts(t.Context(), opID, catalog, lifecycle, coordinator, nil); !errors.Is(err, clusterbackup.ErrBackupMode) || !catalog.record.Equal(collecting) {
		t.Fatalf("mode mismatch advanced the catalog: %v", err)
	}
	if result, cc, err := runGatewayConsistentBackupAttempts(t.Context(), opID, t2, catalog, repo, lifecycle, coordinator, consistent); err != nil || !result.Equal(original) || cc.SnapshotTimestamp != t2 {
		t.Fatalf("recover published cut after inventory drift: %v", err)
	}
	// Same mode stays idempotent.
	if _, _, err := runGatewayConsistentBackupAttempts(t.Context(), opID, hlc.Timestamp{}, catalog, repo, lifecycle, coordinator, consistent); err != nil {
		t.Fatalf("consistent retry: %v", err)
	}
	_, _, err = runGatewayBackupAttempts(t.Context(), opID, catalog, lifecycle, coordinator,
		func([]gateway.ReplicatedRoute) (gateway.BackupLeaderResolver, error) {
			return nil, errors.New("a published backup must not be collected again")
		})
	if !errors.Is(err, clusterbackup.ErrBackupMode) {
		t.Fatalf("partial-transaction retry of a consistent backup = %v, want ErrBackupMode", err)
	}
}
