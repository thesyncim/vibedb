//go:build !norepl

package driver

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

var catalogFormatMigrations = func() *clusterversion.FormatMigrationRegistry[*catalogFile] {
	var reg clusterversion.FormatMigrationRegistry[*catalogFile]
	// V1_0 -> V1_1: normalize optional top-level metadata maps introduced in
	// v1.1 and preserve backward-compatible schema metadata without rewriting
	// replicated canonical images.
	if err := reg.Register(clusterversion.FormatV1_0, clusterversion.FormatV1_1, func(c *catalogFile) error {
		if c.Tables == nil {
			c.Tables = make(map[string]*tableMeta)
		}
		if c.Views == nil {
			c.Views = make(map[string]*viewMeta)
		}
		if c.PropertyGraphs == nil {
			c.PropertyGraphs = make(map[string]*propertyGraphMeta)
		}
		if c.Sequences == nil {
			c.Sequences = make(map[string]*sequenceMeta)
		}
		// Standalone catalogs record the upgraded format_version explicitly;
		// replicated shard catalogs keep empty format_version if originally
		// unversioned so canonical shard image digests stay byte-identical.
		if c.ReplicatedShardStore == nil && c.ShardStore == nil {
			c.FormatVersion = clusterversion.FormatV1_1.String()
		}
		return nil
	}); err != nil {
		panic("driver: register catalog format migration: " + err.Error())
	}
	return &reg
}()

// migrateCatalogFormatOnOpen validates c.FormatVersion against
// [clusterversion.MinReadableFormatVersion, clusterversion.CurrentFormatVersion]
// and applies registered monotonic forward migrations in memory.
// Legacy catalogs without format_version are treated as FormatV1_0.
func migrateCatalogFormatOnOpen(c *catalogFile) (int, error) {
	if c == nil {
		return 0, fmt.Errorf("vibedb: nil catalog")
	}
	ver := clusterversion.FormatV1_0
	if c.FormatVersion != "" {
		parsed, err := clusterversion.ParseVersion(c.FormatVersion)
		if err != nil {
			return 0, fmt.Errorf("invalid catalog format_version %q: %w", c.FormatVersion, err)
		}
		ver = parsed
	}
	if err := clusterversion.CheckFormatReadable(ver); err != nil {
		return 0, err
	}
	_, steps, err := catalogFormatMigrations.Migrate(c, ver, clusterversion.CurrentFormatVersion)
	return steps, err
}
