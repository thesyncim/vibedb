package driver

import (
	"slices"

	vibesql "github.com/thesyncim/vibedb/sql"
)

// clusterKeyspaceWidth matches distribution.KeyspaceWidth (verified at compile
// time in !norepl builds) without importing distribution in untagged core.
const clusterKeyspaceWidth = 8

// A non-unique CREATE INDEX with INCLUDE on the cluster endpoint is a global
// covering index. Its hidden relation is placed by the index key, and each
// entry key holds tuple(key...) || tuple(locator...). The locator is the
// row's primary key followed by the INCLUDE columns, so one key range lists
// every matching row together with those columns. A property graph walk uses
// such an index on the edge source as a source-partitioned adjacency.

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
