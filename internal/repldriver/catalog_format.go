package repldriver

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

var catalogFormatMigrations = func() *clusterversion.FormatMigrationRegistry[CatalogHost] {
	var reg clusterversion.FormatMigrationRegistry[CatalogHost]
	// V1_0 -> V1_1: normalize optional top-level metadata maps introduced in
	// v1.1 and preserve backward-compatible schema metadata without rewriting
	// replicated canonical images.
	if err := reg.Register(clusterversion.FormatV1_0, clusterversion.FormatV1_1, func(c CatalogHost) error {
		c.EnsureObjectMaps()
		// Standalone catalogs record the upgraded format_version explicitly;
		// replicated shard catalogs keep empty format_version if originally
		// unversioned so canonical shard image digests stay byte-identical.
		if !c.HasReplicatedShardStore() && !c.HasShardStore() {
			c.SetFormatVersion(clusterversion.FormatV1_1.String())
		}
		return nil
	}); err != nil {
		panic("repldriver: register catalog format migration: " + err.Error())
	}
	return &reg
}()

// MigrateCatalogFormatOnOpen validates c.FormatVersion against
// [clusterversion.MinReadableFormatVersion, clusterversion.CurrentFormatVersion]
// and applies registered monotonic forward migrations in memory.
// Legacy catalogs without format_version are treated as FormatV1_0.
func MigrateCatalogFormatOnOpen(c CatalogHost) (int, error) {
	if c == nil {
		return 0, fmt.Errorf("vibedb: nil catalog")
	}
	ver := clusterversion.FormatV1_0
	if fv := c.FormatVersion(); fv != "" {
		parsed, err := clusterversion.ParseVersion(fv)
		if err != nil {
			return 0, fmt.Errorf("invalid catalog format_version %q: %w", fv, err)
		}
		ver = parsed
	}
	if err := clusterversion.CheckFormatReadable(ver); err != nil {
		return 0, err
	}
	_, steps, err := catalogFormatMigrations.Migrate(c, ver, clusterversion.CurrentFormatVersion)
	return steps, err
}
