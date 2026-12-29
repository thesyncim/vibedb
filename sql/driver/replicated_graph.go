//go:build !norepl

package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibegraph/graphprobe"
)

// ReplicatedGraphProbe is single-owner workspace for one leased data cut.
// Only bounded scratch survives a call, never a snapshot or schema.
type ReplicatedGraphProbe struct {
	core   replread.GraphProbe
	filter graphPredicate
	host   replReadGraphHost
}

// ReadGraphPageInto reads only the pinned publication. Vertex membership is a
// primary-key lookup. Adjacency has no table-scan fallback.
func (a *ReplicatedApply) ReadGraphPageInto(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	g graphprobe.Probe,
	p *ReplicatedGraphProbe,
	dst []byte,
	limit int,
	work int64,
) (graphprobe.Page, error) {
	if p == nil {
		return graphprobe.Page{}, ErrReplicatedApplyMismatch
	}
	p.host.a = a
	p.host.filter = &p.filter
	defer func() { p.host.a = nil; p.host.filter = nil }()
	return p.core.ReadGraphPageInto(&p.host, ctx, cut, g, dst, limit, work)
}
