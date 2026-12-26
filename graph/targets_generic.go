//go:build !go1.27 || go1.28 || !goexperiment.simd || !arm64

package graph

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

func appendTargets(dst []NodeID, edges []vgraph.CSREdge) []NodeID {
	n := len(edges)
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		dst = slices.Grow(dst, n)
	}
	dst = dst[:start+n]
	out := dst[start:]
	for i, e := range edges {
		out[i] = NodeID(e.Target)
	}
	return dst
}
