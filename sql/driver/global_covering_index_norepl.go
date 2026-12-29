//go:build norepl

package driver

import (
	"slices"

	vibesql "github.com/thesyncim/vibedb/sql"
)

// clusterKeyspaceWidth matches distribution.KeyspaceWidth without importing
// distribution in norepl builds.
const clusterKeyspaceWidth = 8

// ClusterCoveringIndex reports whether index is a global covering index on
// the cluster endpoint.
func ClusterCoveringIndex(index *vibesql.CreateIndexStmt) bool {
	return index != nil && !index.Unique && len(index.Include) != 0
}

// CoveringIndexLocator returns the primary key followed by each INCLUDE
// pointer it does not already hold. It reports false when the locator would
// exceed the keyspace width.
func CoveringIndexLocator(primaryKeys, include []string) ([]string, bool) {
	out := slices.Clone(primaryKeys)
	for _, path := range include {
		if !slices.Contains(out, path) {
			out = append(out, path)
		}
	}
	return out, len(out) >= 1 && len(out) <= clusterKeyspaceWidth
}
