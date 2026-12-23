package vgraph

import "context"

// AccumulatePageRank distributes one iteration into a cleared vector. The
// caller pins the reader or overlay across all iterations. Both vectors
// have one element per live graph node.
func AccumulatePageRank(ctx context.Context, base *Reader, delta *DeltaOverlay, f EdgeFilter, rank, next []float64) (float64, error) {
	var dangling float64
	filtered := !f.IsZero()
	if delta == nil && base != nil && len(base.outOffsets) > 0 {
		outOffsets := base.outOffsets
		outEdges := base.outEdges
		nodeCount := base.header.NodeCount
		for i, mass := range rank {
			if i%1024 == 0 && ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if mass == 0 {
				continue
			}
			u := uint32(i)
			if u >= nodeCount {
				dangling += mass
				continue
			}
			edges := outEdges[outOffsets[u]:outOffsets[u+1]]
			if !filtered {
				degree := len(edges)
				if degree == 0 {
					dangling += mass
					continue
				}
				share := mass / float64(degree)
				for j := range edges {
					if j%4096 == 4095 && ctx.Err() != nil {
						return 0, ctx.Err()
					}
					next[edges[j].Target] += share
				}
				continue
			}
			degree := 0
			for j := range edges {
				if j%4096 == 4095 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				if f.Matches(edges[j]) {
					degree++
				}
			}
			if degree == 0 {
				dangling += mass
				continue
			}
			share := mass / float64(degree)
			for j := range edges {
				if j%4096 == 4095 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				if f.Matches(edges[j]) {
					next[edges[j].Target] += share
				}
			}
		}
		return dangling, nil
	}
	for i, mass := range rank {
		if i%1024 == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if mass == 0 {
			continue
		}
		u := uint32(i)
		row := newOutCursor(base, delta, u)
		var degree uint64
		if filtered {
			for j := range row.len() {
				if j%4096 == 4095 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				if e := row.at(j); e != nil && f.Matches(*e) {
					degree++
				}
			}
		} else {
			degree = liveOutDegreeUnpinned(base, delta, u)
		}
		if degree == 0 {
			dangling += mass
			continue
		}
		share := mass / float64(degree)
		for j := range row.len() {
			if j%4096 == 4095 && ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if e := row.at(j); e != nil && (!filtered || f.Matches(*e)) {
				next[e.Target] += share
			}
		}
	}
	return dangling, nil
}
