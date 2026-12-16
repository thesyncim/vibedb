// Package sqlgraph exports indexed SQL graph ranges for distributed traversal.
package sqlgraph

import (
	"context"

	"github.com/thesyncim/vibedb/graph"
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
		src := rowSource{rows: rows, generation: owned.Generation}
		var err error
		shard, err = graph.NewFileTraversalShard(ctx, dir, &src, owned.Start, owned.End)
		return err
	})
	return shard, err
}

type rowSource struct {
	rows       *driver.GraphRows
	generation uint64
	ids        []uint32
	err        error
}

func (s *rowSource) Generation() uint64 { return s.generation }
func (s *rowSource) NodeCount() uint32  { return s.rows.NodeCount() }
func (s *rowSource) Err() error         { return s.err }
func (s *rowSource) OutEdgesInto(u graph.NodeID, _ graph.EdgeFilter, dst []graph.Edge) []graph.Edge {
	return s.row(u, false, dst)
}
func (s *rowSource) InEdgesInto(u graph.NodeID, _ graph.EdgeFilter, dst []graph.Edge) []graph.Edge {
	return s.row(u, true, dst)
}
func (s *rowSource) row(u graph.NodeID, incoming bool, dst []graph.Edge) []graph.Edge {
	s.ids, s.err = s.rows.AppendNeighbors(s.ids[:0], uint32(u), incoming)
	if s.err != nil {
		return dst
	}
	for _, v := range s.ids {
		dst = append(dst, graph.Edge{Target: graph.NodeID(v), Span: graph.InvalidSpanID})
	}
	return dst
}
