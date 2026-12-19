package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var driftTestGroup = raftmember.GroupKey{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
	TopologyRecoveryEpoch: 3, ShardIncarnation: [16]byte{4}, GroupID: [16]byte{5}}

// driftTestCatalog builds a one-group replicated catalog whose route carries
// ownershipEpoch; a later generation with a higher epoch models an ownership
// transition (split, merge, or move) committed by the catalog.
func driftTestCatalog(t *testing.T, generation, ownershipEpoch uint64) *gateway.Snapshot {
	t.Helper()
	manifest, err := distribution.NewManifest("data", distribution.RoutingVersion(generation), []distribution.Shard{{
		ID: "all", AllocationGeneration: 11, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders: []distribution.EndpointID{"one", "two", "three"}, Epoch: distribution.OwnershipEpoch(ownershipEpoch),
	}})
	if err != nil {
		t.Fatal(err)
	}
	endpoints := map[distribution.EndpointID]string{}
	replicas := make([]gateway.ReplicatedReplicaDescriptor, gateway.ServingReplicaCount)
	for index, name := range []string{"one", "two", "three"} {
		member := uint64(index + 1)
		for offset, suffix := range []string{"", "-native", "-control"} {
			endpoints[distribution.EndpointID(name+suffix)] = fmt.Sprintf("127.0.0.1:%d", 1+index+10*offset)
		}
		replicas[index] = gateway.ReplicatedReplicaDescriptor{Member: member, Node: [16]byte{byte(member)},
			StoreID: [16]byte{byte(member + 10)}, NodeIncarnation: member + 20,
			Endpoint: distribution.EndpointID(name), NativeEndpoint: distribution.EndpointID(name + "-native"),
			ControlEndpoint: distribution.EndpointID(name + "-control")}
	}
	snapshot, err := gateway.NewSnapshotWithReplicatedMetadata(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "data", Arity: 1, MapperVersion: 1}},
		Manifests:     []*distribution.Manifest{manifest},
	}, endpoints, generation, nil, nil, []gateway.ReplicatedShardDescriptor{{
		Distribution: "data", Shard: "all", Group: driftTestGroup, AllocationGeneration: 11,
		Command: raftservice.CommandFence{ReplicaSetVersion: 7, OwnershipEpoch: ownershipEpoch,
			RoutingVersion: generation, RouteGeneration: generation, ActivePolicyGeneration: 1,
			ProtectionEpoch: 1, SchemaGeneration: 1, RelationManifestDigest: [32]byte{1}},
		LogicalSchemaDigest: [32]byte{5}, RangeIdentity: [32]byte{2}, LineageDigest: [32]byte{3},
		ForwardingRuleDigest: [32]byte{4}, Replicas: replicas,
		RequestLedgerRanges: []gateway.DurableRequestLedgerRangeDescriptor{{Identity: [32]byte{6}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

// driftTestCluster is the catalog authority and the single shard leader. Its
// shard reports the ownership epoch it currently holds, and an export can
// commit an ownership transition first, exactly as a split racing a backup.
type driftTestCluster struct {
	t              *testing.T
	catalog        *gateway.Snapshot
	ownershipEpoch uint64
	moveOnExport   int
	exports        int
	reads          int
	record         *gateway.ReplicatedOperationRecord
}

func (cluster *driftTestCluster) Read(context.Context) (*gateway.Snapshot, error) {
	cluster.reads++
	return cluster.catalog, nil
}

func (cluster *driftTestCluster) ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error) {
	if cluster.record == nil {
		return gateway.ReplicatedOperationRecord{}, gateway.ErrReplicatedOperationMissing
	}
	return *cluster.record, nil
}

func (cluster *driftTestCluster) SubmitOperation(_ context.Context, record gateway.ReplicatedOperationRecord) error {
	if cluster.record != nil {
		return gateway.ErrReplicatedCatalogConflict
	}
	cluster.record = &record
	return nil
}

func (cluster *driftTestCluster) AdvanceOperation(_ context.Context, expected uint64, record gateway.ReplicatedOperationRecord) error {
	if cluster.record == nil || cluster.record.Revision != expected {
		return gateway.ErrReplicatedCatalogConflict
	}
	cluster.record = &record
	return nil
}

func (cluster *driftTestCluster) ResolveBackupLeader(context.Context, raftmember.GroupKey) (uint64, clusterbackup.LiveArtifactExporter, error) {
	return 1, cluster, nil
}

func (cluster *driftTestCluster) Export(_ context.Context, request clusterbackup.LiveRequest, writer io.Writer) (clusterbackup.GroupCut, error) {
	cluster.exports++
	if cluster.moveOnExport > 0 {
		cluster.moveOnExport--
		cluster.ownershipEpoch++
		cluster.catalog = driftTestCatalog(cluster.t, cluster.catalog.Generation()+1, cluster.ownershipEpoch)
	}
	payload := bytes.Repeat([]byte{byte(cluster.ownershipEpoch)}, 2048)
	if _, err := writer.Write(payload); err != nil {
		return clusterbackup.GroupCut{}, err
	}
	return clusterbackup.GroupCut{Group: request.Group, SourceMember: request.SourceMember,
		OwnershipEpoch: cluster.ownershipEpoch, OwnedRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		SchemaGeneration: 1, ReplicaSetVersion: 7, SnapshotIndex: 40, SnapshotTerm: 2,
		Lineage: sha256.Sum256(payload), RelationManifestDigest: [32]byte{1},
		ArtifactHash: sha256.Sum256(payload), ArtifactBytes: uint64(len(payload)),
		ArtifactManifestDigest: sha256.Sum256(append([]byte("manifest"), payload...))}, nil
}

func runDriftBackup(t *testing.T, cluster *driftTestCluster, repository *clusterbackup.BackupRepository) (clusterbackup.Certificate, error) {
	t.Helper()
	principal := serviceauthz.Authority{Node: [16]byte{9}, Generation: 1}
	policy, err := serviceauthz.NewPolicy(1, []serviceauthz.Entry{{Node: principal.Node, Capabilities: serviceauthz.CapabilityBackup}})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := serviceauthz.NewGate(policy)
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := gateway.NewBackupOperationController(cluster, gate, principal)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := gateway.NewBackupRepositoryCoordinator(lifecycle, repository)
	if err != nil {
		t.Fatal(err)
	}
	_, certificate, err := runGatewayBackupAttempts(t.Context(), sha256.Sum256([]byte("drift backup")), cluster,
		lifecycle, coordinator, func([]gateway.ReplicatedRoute) (gateway.BackupLeaderResolver, error) { return cluster, nil })
	return certificate, err
}

func assertNoBackupResidue(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "l-") {
			t.Fatalf("collection left a draft: %s", entry.Name())
		}
	}
}

// TestBackupCatalogDriftRetriesFromFreshInventoryBeforeCertifying commits an
// ownership transition while a group is being exported. The first attempt's
// cut no longer matches the route it would certify; the backup discards it,
// submits nothing, and certifies a second, drift-free collection.
func TestBackupCatalogDriftRetriesFromFreshInventoryBeforeCertifying(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repository")
	repository, err := clusterbackup.OpenBackupRepository(path, testBackupLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	cluster := &driftTestCluster{t: t, catalog: driftTestCatalog(t, 9, 13), ownershipEpoch: 13, moveOnExport: 1}
	certificate, err := runDriftBackup(t, cluster, repository)
	if err != nil {
		t.Fatal(err)
	}
	if cluster.exports != 2 || certificate.CatalogGeneration != 10 || certificate.Groups[0].OwnershipEpoch != 14 ||
		cluster.record == nil || cluster.record.CatalogGeneration != 10 {
		t.Fatalf("exports=%d certificate=%+v record=%+v", cluster.exports, certificate, cluster.record)
	}
	if summaries, err := repository.List(); err != nil || len(summaries) != 1 || summaries[0].Certificate != certificate.Digest {
		t.Fatalf("repository=%+v err=%v", summaries, err)
	}
	assertNoBackupResidue(t, path)
}

// TestBackupCatalogDriftExhaustsBudgetWithNamedError keeps committing
// ownership transitions under every attempt. The backup gives up after its
// bound with ErrBackupCatalogDrift naming the mismatch, and publishes nothing.
func TestBackupCatalogDriftExhaustsBudgetWithNamedError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "repository")
	repository, err := clusterbackup.OpenBackupRepository(path, testBackupLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	cluster := &driftTestCluster{t: t, catalog: driftTestCatalog(t, 9, 13), ownershipEpoch: 13, moveOnExport: 1 << 10}
	_, err = runDriftBackup(t, cluster, repository)
	if !errors.Is(err, gateway.ErrBackupCatalogDrift) || cluster.exports != gatewayBackupCatalogAttempts ||
		!strings.Contains(err.Error(), "cut ownership epoch 16 schema generation 1") ||
		!strings.Contains(err.Error(), "catalog route ownership epoch 15") ||
		!strings.HasSuffix(err.Error(), "(3 attempts exhausted)") || strings.Contains(err.Error(), "\n") {
		t.Fatalf("exports=%d err=%v", cluster.exports, err)
	}
	if cluster.record != nil || repository.Stats().Backups != 0 {
		t.Fatalf("drifted backup published record=%+v stats=%+v", cluster.record, repository.Stats())
	}
	assertNoBackupResidue(t, path)

	// A record a crashed run submitted against a replaced inventory is refused
	// by name without another collection.
	stale, err := gateway.NewBackupOperation(sha256.Sum256([]byte("drift backup")), clusterbackup.CatalogCut{
		Generation: 2, Digest: [32]byte{7}, PolicyGeneration: 1, Groups: []raftmember.GroupKey{driftTestGroup}})
	if err != nil {
		t.Fatal(err)
	}
	cluster.record, cluster.moveOnExport, cluster.exports = &stale, 0, 0
	if _, err = runDriftBackup(t, cluster, repository); !errors.Is(err, gateway.ErrBackupCatalogDrift) ||
		cluster.exports != 0 || !strings.Contains(err.Error(), "use a new backup_id") {
		t.Fatalf("stale submitted collection exports=%d err=%v", cluster.exports, err)
	}
}
