package graph

import (
	"context"
	"math"
	"slices"
)

// ShortestPathInto uses an indexed Dijkstra heap with at most one entry per
// node. A nil weight uses a FIFO and requests only target IDs. Equal cost
// paths prefer fewer hops, then the smallest predecessor at every step.
func (d *DistributedTraversal) ShortestPathInto(ctx context.Context, src, dst NodeID, dir Direction, f EdgeFilter, weight func(Edge) uint64, s *AnalysisScratch, path []NodeID) ([]NodeID, uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return path, 0, false, err
	}
	if s != nil && s.fixed && s.limit < d.count {
		return path, 0, false, ErrAnalysisCapacity
	}
	if src >= d.count || dst >= d.count {
		return path, 0, false, nil
	}
	if src == dst {
		return append(path, src), 0, true, nil
	}
	width := 12
	if weight != nil {
		width = 24
	}
	r, err := d.begin(ctx, s, dir, f, weight != nil, width)
	if err != nil {
		return path, 0, false, err
	}
	var cost []uint64
	var at []uint32
	if weight != nil {
		cost = takeArray[uint64](&r)
		at = takeArray[uint32](&r)
	}
	parent, hops, queue := takeArray[NodeID](&r), takeArray[uint32](&r), takeArray[NodeID](&r)
	seen := r.lazy(hops) // distance in hops plus one, zero means unseen
	seen.ensure(src)
	hops[src] = 1
	parent[src] = src
	queue[0] = src
	if weight != nil {
		cost[src] = 0
		at[src] = 0
	}
	less := func(a, b NodeID) bool { return cost[a] < cost[b] || cost[a] == cost[b] && hops[a] < hops[b] }
	put := func(i int, v NodeID) { queue[i] = v; at[v] = uint32(i) }
	head, tail := 0, 1
	for head < tail {
		u := queue[head]
		if u == dst {
			start := len(path)
			for v := dst; ; v = parent[v] {
				path = append(path, v)
				if v == src {
					break
				}
			}
			slices.Reverse(path[start:])
			length := uint64(hops[u] - 1)
			if weight != nil {
				length = cost[u]
			}
			return path, length, true, nil
		}
		if weight == nil {
			head++
		} else {
			tail--
			if tail > 0 {
				last := queue[tail]
				i := 0
				for i < tail/2 {
					j := i*2 + 1
					if j+1 < tail && less(queue[j+1], queue[j]) {
						j++
					}
					if !less(queue[j], last) {
						break
					}
					put(i, queue[j])
					i = j
				}
				put(i, last)
			}
		}
		var skip uint64
		for {
			ids, next, err := r.row(u, skip)
			if err != nil {
				return path, 0, false, err
			}
			for i := 0; i < len(ids); i += r.stride {
				v := ids[i]
				seen.ensure(v)
				h := hops[u] + 1
				if weight == nil {
					if hops[v] == 0 {
						parent[v], hops[v], queue[tail] = u, h, v
						tail++
					} else if hops[v] == h {
						parent[v] = min(parent[v], u)
					}
					continue
				}
				meta := ids[i+3]
				w := weight(Edge{Target: v, Span: SpanID(ids[i+1]), FromDay: Day(ids[i+2]), Type: EdgeType(meta), Confidence: uint8(meta >> 8), Condition: uint16(meta >> 16)})
				if w >= math.MaxUint64-cost[u] {
					continue
				}
				c := cost[u] + w
				slot := tail
				if hops[v] != 0 {
					if c > cost[v] || c == cost[v] && h >= hops[v] {
						if c == cost[v] && h == hops[v] {
							parent[v] = min(parent[v], u)
						}
						continue
					}
					slot = int(at[v])
				} else {
					tail++
				}
				parent[v], hops[v], cost[v] = u, h, c
				for slot > 0 {
					j := (slot - 1) / 2
					if !less(v, queue[j]) {
						break
					}
					put(slot, queue[j])
					slot = j
				}
				put(slot, v)
			}
			if next == 0 {
				break
			}
			skip = next
		}
	}
	return path, 0, false, nil
}
