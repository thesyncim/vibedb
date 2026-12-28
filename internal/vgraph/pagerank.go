package vgraph

import "context"

// AccumulatePageRank distributes one iteration into a cleared vector. The
// caller pins the reader or overlay across all iterations. Both vectors
// have one element per live graph node.
func (base *Reader) AccumulatePageRank(ctx context.Context, delta *DeltaOverlay, f EdgeFilter, rank, next []float64) (float64, error) {
	var dangling float64
	filtered := !f.IsZero()
	if delta == nil && base != nil && len(base.outOffsets) > 0 {
		outOffsets := base.outOffsets
		outEdges := base.outEdges
		nodeCount := int(base.header.NodeCount)
		limit := min(len(rank), nodeCount)
		if !filtered {
			for block := 0; block < limit; block += 1024 {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				blockEnd := min(block+1024, limit)
				start := outOffsets[block]
				for i := block; i < blockEnd; i++ {
					end := outOffsets[i+1]
					mass := rank[i]
					if mass == 0 {
						start = end
						continue
					}
					edges := outEdges[start:end]
					start = end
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
					for chunk := 0; chunk < degree; chunk += 4096 {
						cEnd := min(chunk+4096, degree)
						for j := chunk; j < cEnd; j++ {
							next[edges[j].Target] += share
						}
						if cEnd < degree && ctx.Err() != nil {
							return 0, ctx.Err()
						}
					}
				}
			}
			for i := limit; i < len(rank); i++ {
				if i&1023 == 0 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				dangling += rank[i]
			}
			return dangling, nil
		}

		typeOnly := f.HasType && !f.HasMaxFromDay && f.MinConfidence == 0
		var targetBuf [256]uint32
		if typeOnly {
			ft := f.Type
			for block := 0; block < limit; block += 1024 {
				if ctx.Err() != nil {
					return 0, ctx.Err()
				}
				blockEnd := min(block+1024, limit)
				start := outOffsets[block]
				for i := block; i < blockEnd; i++ {
					end := outOffsets[i+1]
					mass := rank[i]
					if mass == 0 {
						start = end
						continue
					}
					edges := outEdges[start:end]
					start = end
					if len(edges) <= len(targetBuf) {
						// Branchless compaction avoids mispredicting random edge types.
						// At iteration j, degree <= j <= 255, so degree&255 == degree.
						degree := 0
						for j := range edges {
							e := edges[j]
							targetBuf[degree&255] = e.Target
							if e.Type == ft {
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
					for chunk := 0; chunk < len(edges); chunk += 4096 {
						cEnd := min(chunk+4096, len(edges))
						for j := chunk; j < cEnd; j++ {
							if edges[j].Type == ft {
								degree++
							}
						}
						if cEnd < len(edges) && ctx.Err() != nil {
							return 0, ctx.Err()
						}
					}
					if degree == 0 {
						dangling += mass
						continue
					}
					share := mass / float64(degree)
					for chunk := 0; chunk < len(edges); chunk += 4096 {
						cEnd := min(chunk+4096, len(edges))
						for j := chunk; j < cEnd; j++ {
							if edges[j].Type == ft {
								next[edges[j].Target] += share
							}
						}
						if cEnd < len(edges) && ctx.Err() != nil {
							return 0, ctx.Err()
						}
					}
				}
			}
			for i := limit; i < len(rank); i++ {
				if i&1023 == 0 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				dangling += rank[i]
			}
			return dangling, nil
		}

		for block := 0; block < limit; block += 1024 {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			blockEnd := min(block+1024, limit)
			start := outOffsets[block]
			for i := block; i < blockEnd; i++ {
				end := outOffsets[i+1]
				mass := rank[i]
				if mass == 0 {
					start = end
					continue
				}
				edges := outEdges[start:end]
				start = end
				if len(edges) <= len(targetBuf) {
					degree := 0
					for j := range edges {
						e := edges[j]
						targetBuf[degree&255] = e.Target
						if f.Matches(e) {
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
				for chunk := 0; chunk < len(edges); chunk += 4096 {
					cEnd := min(chunk+4096, len(edges))
					for j := chunk; j < cEnd; j++ {
						if f.Matches(edges[j]) {
							degree++
						}
					}
					if cEnd < len(edges) && ctx.Err() != nil {
						return 0, ctx.Err()
					}
				}
				if degree == 0 {
					dangling += mass
					continue
				}
				share := mass / float64(degree)
				for chunk := 0; chunk < len(edges); chunk += 4096 {
					cEnd := min(chunk+4096, len(edges))
					for j := chunk; j < cEnd; j++ {
						if f.Matches(edges[j]) {
							next[edges[j].Target] += share
						}
					}
					if cEnd < len(edges) && ctx.Err() != nil {
						return 0, ctx.Err()
					}
				}
			}
		}
		for i := limit; i < len(rank); i++ {
			if i&1023 == 0 && ctx.Err() != nil {
				return 0, ctx.Err()
			}
			dangling += rank[i]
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
		row := base.outCursor(delta, u)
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
			degree = base.liveOutDegreeUnpinned(delta, u)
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
