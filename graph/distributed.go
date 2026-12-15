package graph

import (
	"context"
	"slices"
)

// TraversalRoute binds an ordinal interval to a local shard or RPC client.
// Clients must support concurrent calls if the traversal is shared.
type TraversalRoute struct {
	Range  TraversalRange
	Client Expander
}

// DistributedTraversal routes graph queries to a gap-free set of shards.
type DistributedTraversal struct {
	routes     []TraversalRoute
	count      NodeID
	generation uint64
}

// NewDistributedTraversal requires ranges in ascending order covering
// [0, nodeCount) at the same generation. It copies the routing table.
func NewDistributedTraversal(generation uint64, nodeCount uint32, routes []TraversalRoute) (*DistributedTraversal, error) {
	var next NodeID
	for _, r := range routes {
		if r.Client == nil || r.Range.Generation != generation || r.Range.Start != next || r.Range.End <= next {
			return nil, ErrTraversalRange
		}
		next = r.Range.End
	}
	if uint32(next) != nodeCount {
		return nil, ErrTraversalRange
	}
	return &DistributedTraversal{slices.Clone(routes), next, generation}, nil
}

func (d *DistributedTraversal) owner(id NodeID) int {
	lo, hi := 0, len(d.routes)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if id < d.routes[mid].Range.End {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// DistributedScratch is private to one concurrent walk. It reuses one
// visited bit per node and a bounded request and page per contacted shard.
type DistributedScratch struct {
	fixed   bool
	limit   NodeID
	visited []uint64
	batches []adjacencyBatch
	chain   *AnalysisScratch
	owners  [expansionBatch]int
	seeds   []NodeID
}

type adjacencyBatch struct {
	request  Expansion
	page     ExpansionPage
	row, pos int
}

func (s *DistributedScratch) visit(id NodeID) bool {
	word := &s.visited[id>>6]
	bit := uint64(1) << (id & 63)
	if *word&bit != 0 {
		return false
	}
	*word |= bit
	return true
}

// TraverseTypedInto matches Analyzer.TraverseTypedInto for DirOut (also
// zero), DirIn and DirBoth. Each frontier window groups requests by owner,
// then consumes rows in discovery order. On error it returns the original
// output prefix. Cancellation is checked between pages. Set RPC deadlines
// on the transport to bound an individual call.
func (d *DistributedTraversal) TraverseTypedInto(ctx context.Context, seeds []NodeID, maxHops int, dir Direction, filter EdgeFilter, s *DistributedScratch, dst []NodeID) ([]NodeID, error) {
	if err := ctx.Err(); err != nil {
		return dst, err
	}
	if len(seeds) == 0 || maxHops < 0 || d.count == 0 {
		return dst, nil
	}
	if dir & ^DirBoth != 0 {
		return dst, ErrExpansion
	}
	if s == nil {
		s = &DistributedScratch{}
	}
	if s.fixed && s.limit < d.count {
		return dst, ErrAnalysisCapacity
	}
	n := int((uint64(d.count) + 63) / 64)
	if len(s.visited) < n {
		if s.fixed {
			return dst, ErrAnalysisCapacity
		}
		s.visited = make([]uint64, n)
	}
	if len(s.batches) < len(d.routes) {
		s.batches = make([]adjacencyBatch, len(d.routes))
	}
	prefix := dst
	head := len(dst)
	// Only reset touched words, even on cancellation or a failed shard.
	defer func() {
		for _, id := range dst[len(prefix):] {
			s.visited[id>>6] = 0
		}
	}()
	s.seeds = append(s.seeds[:0], seeds...)
	for _, id := range s.seeds {
		if id < d.count && s.visit(id) {
			dst = append(dst, id)
		}
	}
	var chain analysisRun
	previous := InvalidNodeID
	for hop := 0; hop < maxHops && head < len(dst); hop++ {
		end := len(dst)
		// A single-source frontier cannot batch across peers. If it is
		// walking consecutive ordinals, prefetch adjacent rows on this owner.
		// Consume only the requested row and preserve hop limits and BFS order.
		if end-head == 1 {
			u := dst[head]
			sequential := previous != InvalidNodeID && u == previous+1
			previous = u
			if sequential {
				if chain.s == nil {
					if s.chain == nil {
						s.chain = &AnalysisScratch{}
					}
					var err error
					chain, err = d.begin(ctx, s.chain, dir, filter, false, 0)
					if err != nil {
						return prefix, err
					}
				}
				var skip uint64
				for {
					ids, next, err := chain.row(u, skip)
					if err != nil {
						return prefix, err
					}
					for _, v := range ids {
						if s.visit(v) {
							dst = append(dst, v)
						}
					}
					if next == 0 {
						break
					}
					skip = next
				}
				head++
				continue
			}
		} else {
			previous = InvalidNodeID
		}
		for head < end {
			limit := head + min(expansionBatch, end-head)
			for i, id := range dst[head:limit] {
				owner := d.owner(id)
				s.owners[i] = owner
				b := &s.batches[owner]
				b.request.Sources = append(b.request.Sources, id)
			}
			for _, owner := range s.owners[:limit-head] {
				b := &s.batches[owner]
				for {
					if b.pos == len(b.page.IDs) {
						if err := ctx.Err(); err != nil {
							s.reset()
							return prefix, err
						}
						if err := b.fetch(d.routes[owner], dir, filter); err != nil {
							s.reset()
							return prefix, err
						}
						if err := ctx.Err(); err != nil {
							s.reset()
							return prefix, err
						}
						if len(b.page.IDs) == 0 {
							continue
						}
					}
					id := b.page.IDs[b.pos]
					b.pos++
					if id == InvalidNodeID {
						b.row++
						if b.row == len(b.request.Sources) {
							b.reset()
						}
						break
					}
					if id >= d.count {
						s.reset()
						return prefix, ErrExpansion
					}
					if s.visit(id) {
						dst = append(dst, id)
					}
				}
			}
			head = limit
		}
	}
	return dst, nil
}

func (s *DistributedScratch) reset() {
	for i := range s.batches {
		s.batches[i].reset()
	}
}

func (b *adjacencyBatch) reset() {
	b.request.Sources = b.request.Sources[:0]
	b.page.IDs = b.page.IDs[:0]
	b.page.Next = 0
	b.pos, b.row = 0, 0
}

func (b *adjacencyBatch) fetch(route TraversalRoute, dir Direction, filter EdgeFilter) error {
	q, p := &b.request, &b.page
	all := q.Sources
	q.Sources = all[b.row:]
	q.Range, q.Direction, q.Filter, q.Skip = route.Range, dir, filter, p.Next
	p.IDs, p.Next = p.IDs[:0], 0
	b.pos = 0
	err := route.Client.Expand(q, p)
	rows := len(q.Sources)
	q.Sources = all
	if err != nil {
		return err
	}
	if len(p.IDs) > expansionPage+rows {
		return ErrExpansion
	}
	// A complete row must end in a delimiter. A split row must advance.
	completed := 0
	for _, id := range p.IDs {
		if id == InvalidNodeID {
			completed++
		}
	}
	if completed > rows || len(p.IDs)-completed > expansionPage {
		return ErrExpansion
	}
	if p.Next == 0 {
		if completed == 0 || p.IDs[len(p.IDs)-1] != InvalidNodeID {
			return ErrExpansion
		}
	} else {
		start := uint64(0)
		if completed == 0 {
			start = q.Skip
		}
		if completed == rows || p.Next <= start || p.Next-start > expansionPage {
			return ErrExpansion
		}
	}
	return nil
}
