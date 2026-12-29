package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// MigrateCatalogFormatOnOpen validates and forward-migrates catalog format
// metadata using internal/repldriver via sql/driver.CatalogHost.
func MigrateCatalogFormatOnOpen(catalog sqldriver.CatalogHost) (int, error) {
	return repldriver.MigrateCatalogFormatOnOpen(catalogHostAdapter{c: catalog})
}
