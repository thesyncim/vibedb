//go:build !norepl

package driver

import "github.com/thesyncim/vibedb/internal/repldriver"

// migrateFormatOnOpen delegates catalog format validation and forward
// migrations to internal/repldriver via the CatalogHost interface.
func (c *catalogFile) migrateFormatOnOpen() (int, error) {
	return repldriver.MigrateCatalogFormatOnOpen(c.replCatalogHost())
}
