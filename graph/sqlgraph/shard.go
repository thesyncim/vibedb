// Package sqlgraph exports indexed SQL graph ranges for distributed traversal.
package sqlgraph

import (
	"context"

	"github.com/thesyncim/vibegraph/graph"
	"github.com/thesyncim/vibedb/sql/driver"
)

// NewFileShard streams both directions of the owned range to a temporary
// immutable mapping. Vertex keys must be dense in [0, node count). Use one
// repeatable-read transaction for all ranges of a generation. The caller
// assigns the generation and publishes routes only after every range succeeds.
// Changes made after the cut are visible on the next explicit export.
func NewFileShard(ctx context.Context, dir string, session *driver.Session, name string, owned graph.TraversalRange) (*graph.FileTraversalShard, error) {
	var shard *graph.FileTraversalShard
	err := session.WithGraphRows(ctx, name, func(rows *driver.GraphRows) error {

		var err error
		shard, err = graph.NewFileShardFromNeighbors(ctx, dir, rows, owned)
		return err
	})
	return shard, err
}
