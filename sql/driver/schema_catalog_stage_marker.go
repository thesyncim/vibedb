//go:build !norepl

package driver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	replicatedSchemaStageMarkerName   = schemacat.StageMarkerName
	replicatedSchemaTargetCatalogName = schemacat.TargetCatalogName
)

type replicatedSchemaStageMarker struct {
	schemaGeneration uint64
	sourceApplied    uint64
	membership       durable.CheckpointMembershipWitness
	catalogDigest    [sha256.Size]byte
	relationWitness  [sha256.Size]byte
	placementDigest  [sha256.Size]byte
	applyContract    [sha256.Size]byte
	authorization    [sha256.Size]byte
	targetWitness    [sha256.Size]byte
	storages         [][32]byte
	sourceStorages   [][32]byte
}

func encodeReplicatedSchemaStageMarker(marker replicatedSchemaStageMarker) ([]byte, error) {
	return schemacat.EncodeStageMarker(stageMarkerToSchemacat(marker), ErrReplicatedSchemaCatalogImage)
}

func decodeReplicatedSchemaStageMarker(raw []byte) (replicatedSchemaStageMarker, error) {
	m, err := schemacat.DecodeStageMarker(raw, ErrReplicatedSchemaCatalogImage)
	if err != nil {
		return replicatedSchemaStageMarker{}, err
	}
	return stageMarkerFromSchemacat(m), nil
}

func readReplicatedSchemaStageMarker(dataDir string) (replicatedSchemaStageMarker, bool, error) {
	m, found, err := schemacat.ReadStageMarker(dataDir, syncDirectory, ErrReplicatedSchemaCatalogImage)
	if err != nil || !found {
		return replicatedSchemaStageMarker{}, found, err
	}
	return stageMarkerFromSchemacat(m), true, nil
}

func addReplicatedSchemaStageProtection(dataDir string, protected *protectedStoragePaths) error {
	return schemacat.AddStageProtection(dataDir, syncDirectory, ErrReplicatedSchemaCatalogImage, protected.set)
}

func writeReplicatedSchemaStageMarker(dataDir string, marker replicatedSchemaStageMarker) error {
	return schemacat.WriteStageMarker(dataDir, stageMarkerToSchemacat(marker), syncDirectory, replicatedSchemaDirectorySyncHook, schemaProofRetired, ErrReplicatedSchemaCatalogImage)
}

func readReplicatedSchemaTargetCatalog(dataDir string, expected ReplicatedSchemaCatalogImage) ([]byte, error) {
	return schemacat.ReadTargetCatalog(dataDir, expected, maxCatalogBytes, ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaCatalogImage)
}

func writeReplicatedSchemaTargetCatalog(dataDir string, raw []byte, expected ReplicatedSchemaCatalogImage) error {
	return schemacat.WriteTargetCatalog(dataDir, raw, expected, maxCatalogBytes, ValidateReplicatedSchemaCatalogImage, syncDirectory, replicatedSchemaDirectorySyncHook, schemaProofRetired, ErrReplicatedSchemaCatalogImage)
}

func schemaStageStorageIDs(identity ReplicatedShardStoreIdentity) ([][32]byte, error) {
	names := make([]string, len(identity.Relations))
	for i := range identity.Relations {
		names[i] = identity.Relations[i].Storage
	}
	return schemacat.ParseStorageIDs(names, ErrReplicatedSchemaCatalogImage)
}
