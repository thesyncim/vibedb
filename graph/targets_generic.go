//go:build !go1.27 || go1.28 || !goexperiment.simd || !arm64

package graph

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

func appendTargets(dst []NodeID, edges []vgraph.CSREdge) []NodeID {
	start := len(dst)
	dst = slices.Grow(dst, len(edges))[:start+len(edges)]
	for i, e := range edges {
		dst[start+i] = NodeID(e.Target)
	}
	return dst
}
