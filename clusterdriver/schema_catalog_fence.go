package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// This seam is confined to schema publication boundaries, never row traffic.
var replicatedSchemaDirectorySyncHook func(string) error

func syncReplicatedSchemaDirectory(path string) error {
	return schemacat.SyncDirectory(path, driver.SyncDirectory, replicatedSchemaDirectorySyncHook)
}

func fenceReplicatedSchemaFiles(directory string, names ...string) error {
	return schemacat.FenceFiles(directory, ErrReplicatedSchemaCatalogImage, driver.SyncDirectory, replicatedSchemaDirectorySyncHook, names...)
}

func fencePublishedReplicatedSchemaCatalog(path string) error {
	return schemacat.FencePublishedCatalog(path, ErrReplicatedSchemaCatalogImage, func(p string) (bool, error) {
		_, selected, err := selectedSchemaLineage(p)
		return selected, err
	}, driver.SyncDirectory, replicatedSchemaDirectorySyncHook)
}
