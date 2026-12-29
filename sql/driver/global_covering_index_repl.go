//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver"
	vibesql "github.com/thesyncim/vibedb/sql"
)

const clusterKeyspaceWidth = repldriver.ClusterKeyspaceWidth

// ClusterCoveringIndex reports whether index is a global covering index on
// the cluster endpoint.
func ClusterCoveringIndex(index *vibesql.CreateIndexStmt) bool {
	return repldriver.ClusterCoveringIndex(index)
}

// CoveringIndexLocator returns the primary key followed by each INCLUDE
// pointer it does not already hold. It reports false when the locator would
// exceed the keyspace width.
func CoveringIndexLocator(primaryKeys, include []string) ([]string, bool) {
	return repldriver.CoveringIndexLocator(primaryKeys, include)
}
