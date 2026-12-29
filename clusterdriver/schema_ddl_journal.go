package clusterdriver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

var ErrReplicatedSchemaDDLConflict = errors.New("vibedb: another schema DDL build is retained or its identity differs")

const (
	schemaDDLJournalName     = schemacat.JournalName
	schemaDDLJournalMaxBytes = schemacat.JournalMaxBytes
)

type schemaDDLBuildRecord = schemacat.DDLBuildRecord

// ReplicatedSchemaDDLBuildRecord is the detached, authenticated recovery view
// of the one retained build slot.
type ReplicatedSchemaDDLBuildRecord = schemacat.RetainedBuildRecord

// ReplicatedSchemaDDLSourceApplied returns the exact source cut of a retained
// build, if this catalog was produced by it.
func (a *ReplicatedApply) ReplicatedSchemaDDLSourceApplied(raw []byte) (uint64, bool, error) {
	directory, err := a.checkAndReadDataDir()
	if err != nil {
		return 0, false, err
	}
	return schemacat.BuildSourceApplied(directory, raw, ReplicatedChildSchemaMaxBytes,
		ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaDDLConflict, ErrReplicatedSchemaCatalogImage)
}

func (a *ReplicatedApply) checkAndReadDataDir() (string, error) {
	if a == nil || a.database == nil {
		return "", ErrReplicatedApplyClosed
	}
	a.database.RLock()
	err := a.checkLocked()
	directory := a.database.DataDir()
	a.database.RUnlock()
	return directory, err
}

func (a *ReplicatedApply) ObserveRetainedReplicatedSchemaDDLBuild(
	operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	if operation == ([32]byte{}) {
		return ReplicatedSchemaDDLBuildRecord{}, false, ErrReplicatedApplyClosed
	}
	directory, err := a.checkAndReadDataDir()
	if err != nil {
		return ReplicatedSchemaDDLBuildRecord{}, false, err
	}
	return schemacat.ObserveRetainedBuild(directory, operation, ReplicatedChildSchemaMaxBytes,
		ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaDDLConflict, ErrReplicatedSchemaCatalogImage)
}

// ObserveStoppedReplicatedSchemaDDLBuild is
// ObserveRetainedReplicatedSchemaDDLBuild for a store at path whose source
// generation has stopped for its published successor.
func ObserveStoppedReplicatedSchemaDDLBuild(
	path string, operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	absolute, err := driver.CanonicalCatalogPath(path)
	if err != nil || operation == ([32]byte{}) {
		return ReplicatedSchemaDDLBuildRecord{}, false, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	return schemacat.ObserveRetainedBuild(absolute+".tables", operation, ReplicatedChildSchemaMaxBytes,
		ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaDDLConflict, ErrReplicatedSchemaCatalogImage)
}

// ObserveJournaledReplicatedSchemaDDLBuild returns an exact ready build for an
// operation. It is read-only and bounded by the existing one-slot journal.
func (a *ReplicatedApply) ObserveJournaledReplicatedSchemaDDLBuild(
	operation [32]byte,
) (ReplicatedSchemaDDLBuildRecord, bool, error) {
	var result ReplicatedSchemaDDLBuildRecord
	if a == nil || a.database == nil || operation == ([32]byte{}) {
		return result, false, ErrReplicatedApplyClosed
	}
	a.database.RLock()
	err := a.checkLocked()
	directory := a.database.DataDir()
	var current []byte
	if err == nil {
		current, err = driver.AppendCatalogHostJSON(nil, a.database.Catalog())
	}
	a.database.RUnlock()
	if err != nil {
		return result, false, err
	}
	return schemacat.ObserveJournaledBuild(directory, operation, current, ReplicatedChildSchemaMaxBytes, schemaCatActivationDeps())
}

// BuildJournaledReplicatedSchemaDDLTarget reserves image identities before
// materialization and persists the exact certified result before returning.
func (a *ReplicatedApply) BuildJournaledReplicatedSchemaDDLTarget(
	ctx context.Context, operation [32]byte, expectedApplied uint64, text string,
) (ReplicatedSchemaDDLTarget, error) {
	return schemacat.BuildJournaledTarget(ctx, operation, expectedApplied, text,
		ReplicatedChildSchemaMaxBytes, schemaCatJournalBuildHost{a: a}, schemaCatActivationDeps())
}

func removeReservedSchemaDDLImages(directory string, catalog catalogFile) error {
	rels := catalog.getReplicatedShardStore().Relations
	storages := make([]string, len(rels))
	for i := range rels {
		storages[i] = rels[i].Storage
	}
	return schemacat.RemoveReservedImages(directory, storages, driver.ValidateStorageIdentity, ErrReplicatedSchemaDDLConflict)
}

func openSchemaDDLRegular(root *os.Root, name string, flags int) (*os.File, error) {
	return schemacat.OpenRegular(root, name, flags, ErrReplicatedSchemaDDLConflict)
}

func reuseReservedSchemaDDLTarget(directory string, target *catalogFile, previousCatalog []byte) error {
	retained, image, err := openReplicatedSchemaCatalogImage(previousCatalog)
	// TODO(seam): export CatalogFile.GetReplicatedShardStore() / Tables lookup in sql/driver/cluster_seam_schema.go
	retainedRS := retained.getReplicatedShardStore()
	targetRS := target.getReplicatedShardStore()
	if err != nil || len(retainedRS.Relations) != len(targetRS.Relations) {
		return fmt.Errorf("%w: retained target shape differs: %v", ErrReplicatedSchemaDDLConflict, err)
	}
	for i := range targetRS.Relations {
		relation := &targetRS.Relations[i]
		old := retainedRS.Relations[i]
		if old.Table != relation.Table || driver.ValidateStorageIdentity(old.Storage) != nil {
			return fmt.Errorf("%w: retained relation %d identity differs", ErrReplicatedSchemaDDLConflict, i)
		}
		relation.Storage, target.Tables.get(relation.Table).Storage = old.Storage, old.Storage
	}
	refreshSchemaDDLTargetIdentity(target, targetRS)
	raw, err := driver.AppendCatalogJSON(nil, *target)
	if err != nil || !bytes.Equal(raw, previousCatalog) {
		return fmt.Errorf("%w: rebuilt target catalog identity differs: %v", ErrReplicatedSchemaDDLConflict, err)
	}
	marker, staged, err := readReplicatedSchemaStageMarker(directory)
	if err != nil || staged && marker.schemaGeneration >= image.SchemaGeneration {
		return fmt.Errorf("%w: installer certification exists=%t: %v",
			ErrReplicatedSchemaDDLConflict, staged && marker.schemaGeneration >= image.SchemaGeneration, err)
	}
	return removeReservedSchemaDDLImages(directory, retained)
}

func readSchemaDDLRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	validate func(T) error,
) (T, bool, error) {
	return schemacat.ReadRecord(root, name, domain, ErrReplicatedSchemaDDLConflict, validate)
}

func writeSchemaDDLRecord[T any](
	root *os.Root,
	name string,
	domain []byte,
	record T,
	validate func(T) error,
) error {
	return schemacat.WriteRecord(root, name, domain, record, ErrReplicatedSchemaDDLConflict, validate)
}

func readSchemaDDLBuildRecord(root *os.Root) (schemaDDLBuildRecord, bool, error) {
	return schemacat.ReadBuildRecord(root, ReplicatedChildSchemaMaxBytes,
		ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaDDLConflict, ErrReplicatedSchemaCatalogImage)
}

func writeSchemaDDLBuildRecord(root *os.Root, record schemaDDLBuildRecord) error {
	return schemacat.WriteBuildRecord(root, record, ReplicatedChildSchemaMaxBytes,
		ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaDDLConflict, ErrReplicatedSchemaCatalogImage)
}
