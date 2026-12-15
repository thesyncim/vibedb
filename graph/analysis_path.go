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
	if weight == nil {
		return d.shortestHops(ctx, src, dst, dir, f, s, path)
	}
	r, err := d.begin(ctx, s, dir, f, true, 24)
	if err != nil {
		return path, 0, false, err
	}
	r.access = weightedPages
	cost := takeArray[uint64](&r)
	at := takeArray[uint32](&r)
	parent, hops, queue := takeArray[NodeID](&r), takeArray[uint32](&r), takeArray[NodeID](&r)
	seen := r.lazy(hops) // distance in hops plus one, zero means unseen
	seen.ensure(src)
	hops[src] = 1
	parent[src] = src
	queue[0] = src
	cost[src], at[src] = 0, 0
	// Group equal-distance, equal-hop visits by ID on wide scans. This
	// keeps neighboring rows on the same page while the heap drains.
	scan := r.s.ScanPages
	less := func(a, b NodeID) bool {
		if cost[a] != cost[b] {
			return cost[a] < cost[b]
		}
		if hops[a] != hops[b] {
			return hops[a] < hops[b]
		}
		return scan && a < b
	}
	put := func(i int, v NodeID) { queue[i] = v; at[v] = uint32(i) }
	tail := 1
	for tail > 0 {
		u := queue[0]
		if u == dst {
			start := len(path)
			for v := dst; ; v = parent[v] {
				path = append(path, v)
				if v == src {
					break
				}
			}
			slices.Reverse(path[start:])
			return path, cost[u], true, nil
		}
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
		h, base := hops[u]+1, cost[u]
		var skip uint64
		for {
			ids, next, err := r.row(u, skip)
			if err != nil {
				return path, 0, false, err
			}
			for i := 0; i < len(ids); i += r.stride {
				v := ids[i]
				seen.ensure(v)
				// Even a zero-weight edge cannot improve a lower distance or
				// an equal distance reached in fewer hops.
				if hops[v] != 0 && (cost[v] < base || cost[v] == base && hops[v] < h) {
					continue
				}
				meta := ids[i+3]
				w := weight(Edge{Target: v, Span: SpanID(ids[i+1]), FromDay: Day(ids[i+2]), Type: EdgeType(meta), Confidence: uint8(meta >> 8), Condition: uint16(meta >> 16)})
				if w >= math.MaxUint64-base {
					continue
				}
				c := base + w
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

// shortestHops stores a one-based predecessor queue position. It doubles
// as the visited mark and tells us which layer discovered a vertex, so we
// need neither a hop array nor a second pass over edges to break ties.
func (d *DistributedTraversal) shortestHops(ctx context.Context, src, dst NodeID, dir Direction, f EdgeFilter, s *AnalysisScratch, path []NodeID) ([]NodeID, uint64, bool, error) {
	r, err := d.begin(ctx, s, dir, f, false, 8)
	if err != nil {
		return path, 0, false, err
	}
	parent, queue := takeArray[uint32](&r), takeArray[NodeID](&r)
	seen := r.lazy(parent)
	seen.ensure(src)
	seen.ensure(dst)
	parent[src], queue[0] = 1, src
	tail := 1
	for start := 0; start < tail; {
		end := tail
		for head := start; head < end; head++ {
			u := queue[head]
			var skip uint64
			for {
				ids, next, err := r.row(u, skip)
				if err != nil {
					return path, 0, false, err
				}
				for _, v := range ids {
					seen.ensure(v)
					if pos := parent[v]; pos == 0 {
						parent[v], queue[tail] = uint32(head+1), v
						tail++
					} else if pos > uint32(start) && u < queue[pos-1] {
						parent[v] = uint32(head + 1)
					}
				}
				if next == 0 {
					break
				}
				skip = next
			}
		}
		// All possible equal-length predecessors have now been seen.
		if parent[dst] != 0 {
			base := len(path)
			for v := dst; v != src; v = queue[parent[v]-1] {
				path = append(path, v)
			}
			path = append(path, src)
			slices.Reverse(path[base:])
			return path, uint64(len(path) - base - 1), true, nil
		}
		start = end
	}
	return path, 0, false, nil
}
