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
		if !filtered {
			for i, mass := range rank {
				if i&1023 == 0 && ctx.Err() != nil {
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
				off := outOffsets[u : u+2]
				edges := outEdges[off[0]:off[1]]
				degree := len(edges)
				if degree == 0 {
					dangling += mass
					continue
				}
				if degree == 1 {
					next[edges[0].Target] += mass
					continue
				}
				share := mass / float64(degree)
				if degree <= 4096 {
					for j := range edges {
						next[edges[j].Target] += share
					}
					continue
				}
				for start := 0; start < degree; start += 4096 {
					end := start + 4096
					if end > degree {
						end = degree
					}
					for j := start; j < end; j++ {
						next[edges[j].Target] += share
					}
					if end < degree && ctx.Err() != nil {
						return 0, ctx.Err()
					}
				}
			}
			return dangling, nil
		}

		typeOnly := f.HasType && !f.HasMaxFromDay && f.MinConfidence == 0
		var targetBuf [256]uint32
		if typeOnly {
			ft := f.Type
			for i, mass := range rank {
				if i&1023 == 0 && ctx.Err() != nil {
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
				off := outOffsets[u : u+2]
				edges := outEdges[off[0]:off[1]]
				if len(edges) <= len(targetBuf) {
					degree := 0
					for j := range edges {
						if edges[j].Type == ft {
							targetBuf[degree] = edges[j].Target
							degree++
						}
					}
					if degree == 0 {
						dangling += mass
						continue
					}
					if degree == 1 {
						next[targetBuf[0]] += mass
						continue
					}
					share := mass / float64(degree)
					for _, t := range targetBuf[:degree] {
						next[t] += share
					}
					continue
				}
				degree := 0
				for start := 0; start < len(edges); start += 4096 {
					end := start + 4096
					if end > len(edges) {
						end = len(edges)
					}
					for j := start; j < end; j++ {
						if edges[j].Type == ft {
							degree++
						}
					}
					if end < len(edges) && ctx.Err() != nil {
						return 0, ctx.Err()
					}
				}
				if degree == 0 {
					dangling += mass
					continue
				}
				share := mass / float64(degree)
				for start := 0; start < len(edges); start += 4096 {
					end := start + 4096
					if end > len(edges) {
						end = len(edges)
					}
					for j := start; j < end; j++ {
						if edges[j].Type == ft {
							next[edges[j].Target] += share
						}
					}
					if end < len(edges) && ctx.Err() != nil {
						return 0, ctx.Err()
					}
				}
			}
			return dangling, nil
		}

		for i, mass := range rank {
			if i&1023 == 0 && ctx.Err() != nil {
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
			off := outOffsets[u : u+2]
			edges := outEdges[off[0]:off[1]]
			if len(edges) <= len(targetBuf) {
				degree := 0
				for j := range edges {
					if f.Matches(edges[j]) {
						targetBuf[degree] = edges[j].Target
						degree++
					}
				}
				if degree == 0 {
					dangling += mass
					continue
				}
				if degree == 1 {
					next[targetBuf[0]] += mass
					continue
				}
				share := mass / float64(degree)
				for _, t := range targetBuf[:degree] {
					next[t] += share
				}
				continue
			}
			degree := 0
			for start := 0; start < len(edges); start += 4096 {
				end := start + 4096
				if end > len(edges) {
					end = len(edges)
				}
				for j := start; j < end; j++ {
					if f.Matches(edges[j]) {
						degree++
					}
				}
				if end < len(edges) && ctx.Err() != nil {
					return 0, ctx.Err()
				}
			}
			if degree == 0 {
				dangling += mass
				continue
			}
			share := mass / float64(degree)
			for start := 0; start < len(edges); start += 4096 {
				end := start + 4096
				if end > len(edges) {
					end = len(edges)
				}
				for j := start; j < end; j++ {
					if f.Matches(edges[j]) {
						next[edges[j].Target] += share
					}
				}
				if end < len(edges) && ctx.Err() != nil {
					return 0, ctx.Err()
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
