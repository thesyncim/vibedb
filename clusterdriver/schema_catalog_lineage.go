package clusterdriver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	replicatedSchemaOriginName      = schemacat.OriginName
	replicatedSchemaLineageName     = schemacat.LineageName
	replicatedSchemaLineageMaxBytes = driver.MaxCatalogBytes + (1 << 20)
)

// The bounded lineage slot replaces only a fully selected, drained rollout.
// Its origin remains immutable. It is a local durable authority, like the
// activation record, not a signature or permission to bypass the catalog gate.
type replicatedSchemaLineage struct {
	origin     [32]byte
	catalog    []byte
	marker     replicatedSchemaStageMarker
	activation replicatedSchemaActivation
}

func readSchemaLineageFile(directory, name string, maximum int64) ([]byte, bool, error) {
	return schemacat.ReadLineageFile(directory, name, maximum, ErrReplicatedSchemaCatalogImage)
}

func writeSchemaLineageFile(directory, name string, raw []byte) error {
	return schemacat.WriteLineageFile(directory, name, raw, driver.SyncDirectory, replicatedSchemaDirectorySyncHook)
}

func encodeReplicatedSchemaLineage(record replicatedSchemaLineage) ([]byte, error) {
	return schemacat.EncodeLineage(lineageToSchemacat(record), schemaCatLineageDeps())
}

func readReplicatedSchemaLineage(directory string) (replicatedSchemaLineage, bool, error) {
	l, found, err := schemacat.ReadLineage(directory, schemaCatLineageDeps())
	if err != nil || !found {
		return replicatedSchemaLineage{}, found, err
	}
	return lineageFromSchemacat(l), true, nil
}

func ensureReplicatedSchemaOrigin(path string) error {
	return schemacat.EnsureOrigin(path, schemaCatLineageDeps())
}

func schemaProofRetired(directory string, digest [32]byte, generation uint64) (bool, error) {
	return schemacat.ProofRetired(directory, digest, generation, schemaCatLineageDeps())
}

// RetainedReplicatedSchemaLineageIdentity advances an external immutable
// startup anchor only through the locally selected, drained lineage slot.
// Generic successor validation stays limited to exactly one generation.
func RetainedReplicatedSchemaLineageIdentity(path string, retained ReplicatedShardStoreIdentity, retainedApply ReplicatedApplyIdentity) (ReplicatedShardStoreIdentity, ReplicatedApplyIdentity, bool, error) {
	absolute, err := driver.CanonicalCatalogPath(path)
	if err != nil {
		return retained, retainedApply, false, err
	}
	directory := absolute + ".tables"
	lineage, found, err := readReplicatedSchemaLineage(directory)
	if err != nil || !found {
		return retained, retainedApply, false, err
	}
	origin, _, err := readSchemaLineageFile(directory, replicatedSchemaOriginName, driver.MaxCatalogBytes)
	if err != nil {
		return retained, retainedApply, false, err
	}
	first, _, err := openReplicatedSchemaCatalogImage(origin)
	// TODO(seam): export CatalogFile.GetReplicatedShardStore() / GetReplicatedApply() in sql/driver/cluster_seam_schema.go
	if err != nil || !first.getReplicatedShardStore().Equal(retained) || !first.getReplicatedApply().identity().Equal(retainedApply) {
		return retained, retainedApply, false, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	selected, _, err := openReplicatedSchemaCatalogImage(lineage.catalog)
	if err != nil {
		return retained, retainedApply, false, err
	}
	if err := fenceReplicatedSchemaFiles(directory, replicatedSchemaOriginName, replicatedSchemaLineageName); err != nil {
		return retained, retainedApply, false, err
	}
	return selected.getReplicatedShardStore().Clone(), selected.getReplicatedApply().identity(), true, nil
}

func selectedSchemaLineage(path string) (replicatedSchemaLineage, bool, error) {
	l, found, err := schemacat.SelectedLineage(path, schemaCatLineageDeps())
	if err != nil || !found {
		return replicatedSchemaLineage{}, found, err
	}
	return lineageFromSchemacat(l), true, nil
}
