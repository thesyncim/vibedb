package vgraph

import "context"

// AccumulatePageRank distributes one iteration into a cleared vector. The
// caller pins the reader or overlay across all iterations. Both vectors
// have one element per live graph node.
func AccumulatePageRank(ctx context.Context, base *Reader, delta *DeltaOverlay, f EdgeFilter, rank, next []float64) (float64, error) {
	var dangling float64
	filtered := !f.IsZero()
	for i, mass := range rank {
		if i%1024 == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		u := uint32(i)
		row := newOutCursor(base, delta, u)
		degree := liveOutDegreeUnpinned(base, delta, u)
		if filtered {
			degree = 0
			for j := range row.len() {
				if j%4096 == 4095 && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				if e := row.at(j); e != nil && f.Matches(*e) {
					degree++
				}
			}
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
