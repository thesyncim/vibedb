//go:build !norepl

package driver

import (
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
)

const (
	replicatedSchemaTargetsDirectory = schemacat.TargetsDirectory
	replicatedSchemaSourcesDirectory = schemacat.SourcesDirectory
)

// replicatedSchemaNamespaceFaultHook is a test-only crash seam. Every failure
// after a namespace change is outcome-unknown and prevents opening an engine.
var replicatedSchemaNamespaceFaultHook func(stage string) error

// ReplicatedSchemaTargetDirectory returns the private, non-serving directory
// in which a backfill producer must build fresh relation images. The serving
// checkpoint namespace remains unchanged until the target catalog is durable.
// CertifyReplicatedSchemaTarget authenticates every image before preparation.
func (a *ReplicatedApply) ReplicatedSchemaTargetDirectory() (string, error) {
	if a == nil || a.database == nil {
		return "", ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return "", err
	}
	return schemacat.EnsureTargetDirectory(a.database.dataDir, ErrReplicatedSchemaCatalogImage)
}

func syncSchemaNamespaceDirectory(root *os.Root, name string) error {
	return schemacat.SyncNamespaceDirectory(root, name)
}

func activateReplicatedSchemaNamespace(
	dataDir string, marker replicatedSchemaStageMarker, target ReplicatedShardStoreIdentity,
	opening ...ReplicatedOpenOptions,
) error {
	openOptions, err := replicatedOpeningOptions(opening)
	if err != nil {
		return err
	}
	targets, err := schemaStageStorageIDs(target)
	if err != nil {
		return err
	}
	return schemacat.ActivateNamespace(
		dataDir,
		stageMarkerToSchemacat(marker),
		targets,
		func(file *os.File) error { return lockReplicatedWriter(openOptions, file) },
		replicatedSchemaNamespaceFaultHook,
		ErrReplicatedSchemaCatalogImage,
	)
}
