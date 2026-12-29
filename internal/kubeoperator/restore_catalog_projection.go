package kubeoperator

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// RestoreTargetCatalog returns the exact operation-bound generation-one head.
// The command must use it rather than an independently supplied route file.
func RestoreTargetCatalog(raw []byte, operation clusterrestore.Operation) (*gateway.Snapshot, error) {
	_, snapshot, _, err := openValidatedRestoreSchemaSet(raw, operation, operation.CatalogOrdinal)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

func resolvePlannedSchemaDigests(snapshot *gateway.Snapshot, template restoreSchemaTemplate) ([32]byte, [32]byte, error) {
	var replicas [3]gateway.ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(distribution.DistributionName(template.Distribution), distribution.ShardID(template.Shard), replicas[:0])
	if !ok || route.LogicalSchemaDigest == ([32]byte{}) {
		return [32]byte{}, [32]byte{}, ErrBootstrap
	}
	return [32]byte(route.Command.RelationManifestDigest), [32]byte(route.LogicalSchemaDigest), nil
}

func unmarshalCanonicalRestoreSchemaSet(raw []byte, operation clusterrestore.Operation, ordinal uint32) (restoreSchemaSet, error) {
	var set restoreSchemaSet
	if len(raw) == 0 || len(raw) > RestoreTemplateMaxBytes ||
		sha256.Sum256(raw) != operation.TargetCatalogDigest || int(ordinal) >= len(operation.Targets) {
		return set, ErrBootstrap
	}
	if err := unmarshalCanonicalVibe(raw, &set); err != nil {
		return set, err
	}
	if set.Format != 1 || len(set.Groups) != len(operation.Targets) || int(operation.CatalogOrdinal) >= len(set.Groups) {
		return set, ErrBootstrap
	}
	for index, slot := range set.Groups {
		if slot.Ordinal != uint32(index) || !validRestoreTemplate(slot.Schema) {
			return set, ErrBootstrap
		}
	}
	return set, nil
}

func openValidatedRestoreSchemaSet(
	raw []byte, operation clusterrestore.Operation, ordinal uint32,
) (restoreSchemaSet, *gateway.Snapshot, []replicatedstate.ProjectionRow, error) {
	set, err := unmarshalCanonicalRestoreSchemaSet(raw, operation, ordinal)
	if err != nil {
		return set, nil, nil, err
	}
	t := set.Groups[operation.CatalogOrdinal].Schema
	if t.Distribution != string(gateway.ReplicatedCatalogDistribution) || t.Shard != string(gateway.ReplicatedCatalogShard) ||
		t.BaseTable != gateway.ReplicatedCatalogTable || len(t.GlobalIndexes) != 0 {
		return set, nil, nil, ErrBootstrap
	}
	snapshot, err := gateway.OpenSnapshotDocument(set.Catalog)
	if err != nil {
		return set, nil, nil, err
	}
	for i, slot := range set.Groups {
		placement, placed := snapshot.Placement(slot.Schema.BaseTable)
		if !placed || placement.Distribution != distribution.DistributionName(slot.Schema.Distribution) {
			return set, nil, nil, ErrBootstrap
		}
		var scratch [3]gateway.ReplicatedEndpoint
		route, found := snapshot.ResolveReplicatedRoute(distribution.DistributionName(slot.Schema.Distribution), distribution.ShardID(slot.Schema.Shard), scratch[:0])
		if !found || i >= len(operation.Targets) || route.Group != operation.Targets[i].Group || uint64(route.AllocationGeneration) != slot.Schema.AllocationGeneration {
			return set, nil, nil, ErrBootstrap
		}
	}
	projection, err := gateway.RestoreCatalogProjection(operation, snapshot, set.Policy)
	if err != nil {
		return set, nil, nil, err
	}
	return set, snapshot, projection, nil
}
