package vgraph

import (
	"math"
	"slices"
)

// pathEpochStride is the number of epoch values one ShortestPathInto call
// consumes: base+0 labels a node, base+1 settles it, base+2 marks a settled
// backward node as lying on a minimum-cost path.
const pathEpochStride = 3

// ShortestPathScratch holds reusable epoch-stamped working memory for
// ShortestPathInto. Prepare(nodeCount) sizes the per-node label arrays and BFS
// queues; the Dijkstra heaps (lazy deletion, so up to one entry per improving
// relaxation) and the overlay edge buffer start small and grow to the largest
// query's high-water mark, after which queries allocate 0 B/op. Reset cost per
// query is O(1): labels are epoch-stamped, so no per-node array is cleared
// between calls (except a full clear once per ~1.4 billion queries, on epoch
// wraparound).
//
// A scratch is not safe for concurrent use; give each goroutine its own.
type ShortestPathScratch struct {
	epoch   uint32
	fSH     []uint64 // low 32 = state, high 32 = hops
	bSH     []uint64 // low 32 = state, high 32 = hops
	fCost   []uint64
	bCost   []uint64
	fQueue  []uint32
	bQueue  []uint32
	fHeap   []pathHeapEntry
	bHeap   []pathHeapEntry
	edgeBuf []CSREdge

	// scanned counts adjacency entries fetched by the last query (all phases),
	// a load-independent work measure for tests and benchmarks.
	scanned uint64
}

func packSH(state, hops uint32) uint64 {
	return uint64(state) | (uint64(hops) << 32)
}

type pathHeapEntry struct {
	cost uint64
	tie  uint64 // (uint64(hops) << 32) | uint64(node)
}

func makePathHeapEntry(cost uint64, hops, node uint32) pathHeapEntry {
	return pathHeapEntry{cost: cost, tie: (uint64(hops) << 32) | uint64(node)}
}

func (e pathHeapEntry) hops() uint32 { return uint32(e.tie >> 32) }
func (e pathHeapEntry) node() uint32 { return uint32(e.tie) }

// Prepare sizes the per-node arrays for graphs of up to nodeCount nodes and
// gives the heaps and edge buffer an initial capacity, so unweighted queries
// on such a graph run without allocating and weighted queries allocate only
// while a heap grows past its previous high-water mark.
func (s *ShortestPathScratch) Prepare(nodeCount uint32) {
	s.grow(int(nodeCount))
	if cap(s.fHeap) < 256 {
		s.fHeap = make([]pathHeapEntry, 0, 256)
	}
	if cap(s.bHeap) < 256 {
		s.bHeap = make([]pathHeapEntry, 0, 256)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
}

func (s *ShortestPathScratch) grow(n int) {
	if len(s.fSH) >= n && len(s.bSH) >= n && len(s.fQueue) >= n && len(s.bQueue) >= n {
		return
	}
	s.fSH = make([]uint64, n)
	s.bSH = make([]uint64, n)
	s.fQueue = make([]uint32, n)
	s.bQueue = make([]uint32, n)
	// Fresh zeroed state arrays: every node is unlabeled for any epoch >= 1.
	s.epoch = 0
}

func (s *ShortestPathScratch) growCosts(n int) {
	if len(s.fCost) >= n && len(s.bCost) >= n {
		return
	}
	s.fCost = make([]uint64, n)
	s.bCost = make([]uint64, n)
}

func (s *ShortestPathScratch) nextEpoch(n uint32) uint32 {
	s.grow(int(n))
	if s.epoch == 0 {
		s.epoch = 1
		return 1
	}
	if s.epoch > math.MaxUint32-2*pathEpochStride {
		// Clear the full slices (not just [:n]) so reuse across smaller then
		// larger graphs cannot observe stale high epochs after wraparound.
		clear(s.fSH)
		clear(s.bSH)
		s.epoch = 1
		return 1
	}
	s.epoch += pathEpochStride
	return s.epoch
}

// ShortestPathInto appends to path a deterministic minimum-cost path from src
// to dst that follows edges along dir (zero means DirOut) matching filter, and
// returns the extended slice, the path cost, and whether dst is reachable.
// src == dst (both in range) yields the single-node path with cost 0.
//
// Cost model. With weightFn == nil every step costs 1 and the returned cost is
// the hop count. Otherwise a step costs weightFn(e), where e is the matching
// edge record with Target set to the node the step arrives at (for DirIn and
// DirBoth steps against the stored edge direction this is the incoming
// record); the returned cost is the weight sum, and paths whose weight sum
// would reach math.MaxUint64 are treated as absent. weightFn must be a pure
// function of its argument: it is invoked from both search directions and may
// be called more than once per edge.
//
// Tie-break rule. Among all paths of minimum weight, the path with the fewest
// hops is chosen; among those, the one whose node sequence read from dst back
// to src is lexicographically smallest. Equivalently, every node on the path
// is entered from the smallest-NodeID predecessor through which a minimum
// (weight, hops) path from src exists. The rule depends only on the logical
// edge set, never on adjacency storage order, so sealed graphs and overlays
// with equal live edges return equal paths.
//
// Algorithm. Bidirectional search from both endpoints (level-synchronous BFS
// expanding the smaller frontier when weightFn is nil; binary-heap Dijkstra
// over (weight, hops) keys with the classic top(F)+top(B) >= best stopping
// rule otherwise), followed by an O(explored) pass that marks backward-settled
// nodes lying on minimum-cost paths and a greedy walk from dst that applies the
// tie-break rule. Work is O(V_s + E_s log V_s) over the explored region, which
// for small-world graphs is typically far smaller than the region a one-sided
// search explores.
//
// Allocation contract: once the scratch has reached the high-water mark of the
// queries it serves (see ShortestPathScratch) and path has spare capacity for
// the result, ShortestPathInto allocates 0 B/op.
func (r *Reader) ShortestPathInto(
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
	scratch *ShortestPathScratch,
	path []uint32,
) ([]uint32, uint64, bool) {
	if !r.Pin() {
		return path, 0, false
	}
	defer r.Unpin()
	return r.shortestPathInto(nil, src, dst, dir, filter, weightFn, scratch, path)
}

// pathSearch carries one ShortestPathInto query's immutable context.
type pathSearch struct {
	base       *Reader
	delta      *DeltaOverlay
	n          uint32
	filter     EdgeFilter
	filterZero bool
	useOut     bool
	useIn      bool
	weight     func(CSREdge) uint64
	s          *ShortestPathScratch
	e          uint32
}

// adj returns u's adjacency in one stored orientation (outgoing when out is
// true). When the slice aliases sealed CSR storage and the filter is non-zero,
// needFilter is true and the caller applies filter.Matches; overlay adjacency
// is gathered into the scratch edge buffer already filtered, so callers must
// finish iterating one adj result before requesting the next.
func (p *pathSearch) adj(u uint32, out bool) (edges []CSREdge, needFilter bool) {
	edges, needFilter = p.rawAdj(u, out)
	p.s.scanned += uint64(len(edges))
	return edges, needFilter
}

func (p *pathSearch) rawAdj(u uint32, out bool) ([]CSREdge, bool) {
	if p.delta != nil && p.delta.nodeHasDelta(u) {
		if out {
			p.s.edgeBuf = p.delta.outEdgesIntoUnpinned(u, p.filter, p.s.edgeBuf[:0])
		} else {
			p.s.edgeBuf = p.delta.inEdgesIntoUnpinned(u, p.filter, p.s.edgeBuf[:0])
		}
		return p.s.edgeBuf, false
	}
	r := p.base
	if r == nil || u >= r.header.NodeCount {
		return nil, false
	}
	if out {
		if len(r.outOffsets) == 0 {
			return nil, false
		}
		return r.outEdges[r.outOffsets[u]:r.outOffsets[u+1]], !p.filterZero
	}
	if len(r.inOffsets) == 0 {
		return nil, false
	}
	return r.inEdges[r.inOffsets[u]:r.inOffsets[u+1]], !p.filterZero
}

// fwdOrient reports the stored orientation used by forward step k (0 or 1);
// bwdOrient is its reverse. ok is false when the step is unused.
func (p *pathSearch) fwdOrient(k int) (out, ok bool) {
	if k == 0 {
		return true, p.useOut
	}
	return false, p.useIn
}

func (p *pathSearch) bwdOrient(k int) (out, ok bool) {
	if k == 0 {
		return false, p.useOut
	}
	return true, p.useIn
}

// stepWeight returns the forward-view weight of a step arriving at head. In
// backward expansion the stored record's Target is the tail, so it is
// re-targeted to head before the callback sees it.
func (p *pathSearch) stepWeight(e CSREdge, head uint32) uint64 {
	if p.weight == nil {
		return 0
	}
	e.Target = head
	return p.weight(e)
}

// sum3Eq reports a+b+c == target without overflow.
func sum3Eq(a, b, c, target uint64) bool {
	if a > target {
		return false
	}
	t := target - a
	if b > t {
		return false
	}
	return t-b == c
}

func pathKeyLess(ac uint64, ah uint64, bc uint64, bh uint64) bool {
	if ac != bc {
		return ac < bc
	}
	return ah < bh
}

func pathHeapLess(a, b pathHeapEntry) bool {
	return a.cost < b.cost || (a.cost == b.cost && a.tie < b.tie)
}

// 4-ary min-heap with sift-hole (one move per level instead of 3-copy swap).
// Four 16-byte entries fill a single 64-byte cache line and halve tree height.
func pathHeapPush(h []pathHeapEntry, x pathHeapEntry) []pathHeapEntry {
	h = append(h, x)
	i := len(h) - 1
	for i > 0 {
		parent := (i - 1) >> 2
		p := h[parent]
		if !pathHeapLess(x, p) {
			break
		}
		h[i] = p
		i = parent
	}
	h[i] = x
	return h
}

func pathHeapPop(h []pathHeapEntry) ([]pathHeapEntry, pathHeapEntry) {
	top := h[0]
	last := len(h) - 1
	x := h[last]
	h = h[:last]
	n := len(h)
	if n == 0 {
		return h, top
	}
	i := 0
	for {
		c0 := (i << 2) + 1
		if c0 >= n {
			break
		}
		best := c0
		bestVal := h[c0]
		if c1 := c0 + 1; c1 < n {
			if v := h[c1]; pathHeapLess(v, bestVal) {
				best, bestVal = c1, v
			}
			if c2 := c0 + 2; c2 < n {
				if v := h[c2]; pathHeapLess(v, bestVal) {
					best, bestVal = c2, v
				}
				if c3 := c0 + 3; c3 < n {
					if v := h[c3]; pathHeapLess(v, bestVal) {
						best, bestVal = c3, v
					}
				}
			}
		}
		if !pathHeapLess(bestVal, x) {
			break
		}
		h[i] = bestVal
		i = best
	}
	h[i] = x
	return h, top
}

// pathHeapClean pops stale entries (settled nodes or superseded keys) so the
// heap top is a live lower bound on every unsettled node's distance.
func pathHeapClean(h []pathHeapEntry, sh, cost []uint64, settled uint32) []pathHeapEntry {
	for len(h) > 0 {
		t := h[0]
		node := t.node()
		v := sh[node]
		if uint32(v) != settled && cost[node] == t.cost && uint32(v>>32) == t.hops() {
			return h
		}
		h, _ = pathHeapPop(h)
	}
	return h
}

func (base *Reader) shortestPathInto(
	delta *DeltaOverlay,
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
	scratch *ShortestPathScratch,
	path []uint32,
) ([]uint32, uint64, bool) {
	n := base.nodeCount(delta)
	if n == 0 || src >= n || dst >= n {
		return path, 0, false
	}
	if src == dst {
		return append(path, src), 0, true
	}
	if dir == 0 {
		dir = DirOut
	}
	if scratch == nil {
		scratch = &ShortestPathScratch{}
	}
	scratch.scanned = 0
	p := pathSearch{
		base:       base,
		delta:      delta,
		n:          n,
		filter:     filter,
		filterZero: filter.IsZero(),
		useOut:     dir&DirOut != 0,
		useIn:      dir&DirIn != 0,
		weight:     weightFn,
		s:          scratch,
		e:          scratch.nextEpoch(n),
	}
	if weightFn == nil {
		return p.bfs(src, dst, path)
	}
	return p.dijkstra(src, dst, path)
}

// bfs runs level-synchronous bidirectional BFS. Labels (hop distances) are
// exact on first visit; bQueue[:bHead] lists backward-expanded nodes in
// non-decreasing distance order for the marking pass.
func (p *pathSearch) bfs(src, dst uint32, path []uint32) ([]uint32, uint64, bool) {
	s := p.s
	e := p.e
	n := p.n
	fSH, bSH := s.fSH, s.bSH
	fq, bq := s.fQueue, s.bQueue

	fSH[src] = uint64(e)
	fq[0] = src
	fHead, fTail := 0, 1
	bSH[dst] = uint64(e)
	bq[0] = dst
	bHead, bTail := 0, 1

	var fDepth, bDepth uint64
	found := false
	mu := uint64(math.MaxUint64)
	for {
		if found && fDepth+bDepth >= mu {
			break
		}
		fSize, bSize := fTail-fHead, bTail-bHead
		if fSize == 0 || bSize == 0 {
			break
		}
		if fSize <= bSize {
			levelEnd := fTail
			for fHead < levelEnd {
				u := fq[fHead]
				fHead++
				nh := uint32(fSH[u]>>32) + 1
				nsh := packSH(e, nh)
				for k := range 2 {
					out, ok := p.fwdOrient(k)
					if !ok {
						continue
					}
					edges, nf := p.adj(u, out)
					for i := range edges {
						if nf && !p.filter.Matches(edges[i]) {
							continue
						}
						v := edges[i].Target
						if v >= n || uint32(fSH[v]) >= e {
							continue
						}
						fSH[v] = nsh
						fq[fTail] = v
						fTail++
						if bv := bSH[v]; uint32(bv) >= e {
							if c := uint64(nh) + (bv >> 32); c < mu {
								mu = c
								found = true
							}
						}
					}
				}
			}
			fDepth++
		} else {
			levelEnd := bTail
			for bHead < levelEnd {
				u := bq[bHead]
				bHead++
				nh := uint32(bSH[u]>>32) + 1
				nsh := packSH(e, nh)
				for k := range 2 {
					out, ok := p.bwdOrient(k)
					if !ok {
						continue
					}
					edges, nf := p.adj(u, out)
					for i := range edges {
						if nf && !p.filter.Matches(edges[i]) {
							continue
						}
						v := edges[i].Target
						if v >= n || uint32(bSH[v]) >= e {
							continue
						}
						bSH[v] = nsh
						bq[bTail] = v
						bTail++
						if fv := fSH[v]; uint32(fv) >= e {
							if c := uint64(nh) + (fv >> 32); c < mu {
								mu = c
								found = true
							}
						}
					}
				}
			}
			bDepth++
		}
	}
	if !found {
		return path, 0, false
	}

	// Mark backward-expanded nodes on minimum-hop paths, deepest first, so the
	// path-order predecessors of a node (one backward level deeper) are decided
	// before the node itself.
	marked := e + 2
	for i := bHead - 1; i >= 0; i-- {
		y := bq[i]
		hy := bSH[y] >> 32
		if fv := fSH[y]; uint32(fv) >= e && (fv>>32)+hy == mu {
			bSH[y] = packSH(marked, uint32(hy))
			continue
		}
	scan:
		for k := range 2 {
			out, ok := p.bwdOrient(k)
			if !ok {
				continue
			}
			edges, nf := p.adj(y, out)
			for j := range edges {
				if nf && !p.filter.Matches(edges[j]) {
					continue
				}
				u := edges[j].Target
				if u >= n {
					continue
				}
				bu := bSH[u]
				fu := fSH[u]
				if (uint32(bu) == marked && (bu>>32) == hy+1) ||
					(uint32(fu) >= e && (fu>>32)+1+hy == mu) {
					bSH[y] = packSH(marked, uint32(hy))
					break scan
				}
			}
		}
	}

	// Greedy walk from dst: enter each node from its smallest valid predecessor.
	start := len(path)
	path = append(path, dst)
	v := dst
	var g uint64
	for v != src {
		best := InvalidNodeID
		for k := range 2 {
			out, ok := p.bwdOrient(k)
			if !ok {
				continue
			}
			edges, nf := p.adj(v, out)
			for j := range edges {
				if nf && !p.filter.Matches(edges[j]) {
					continue
				}
				u := edges[j].Target
				if u >= n || u >= best {
					continue
				}
				fu := fSH[u]
				bu := bSH[u]
				if (uint32(fu) >= e && (fu>>32)+1+g == mu) ||
					(uint32(bu) == marked && (bu>>32) == g+1) {
					best = u
				}
			}
		}
		if best == InvalidNodeID {
			// Unreachable by construction; fail closed rather than loop.
			return path[:start], 0, false
		}
		path = append(path, best)
		g++
		v = best
	}
	slices.Reverse(path[start:])
	return path, mu, true
}

// dijkstra runs bidirectional Dijkstra over (weight, hops) keys. Every step
// adds one hop, so keys strictly increase along any path even with zero
// weights, which keeps the tight-edge relation acyclic.
func (p *pathSearch) dijkstra(src, dst uint32, path []uint32) ([]uint32, uint64, bool) {
	s := p.s
	e := p.e
	n := p.n
	s.growCosts(int(n))
	settled := e + 1
	marked := e + 2
	fSH, bSH := s.fSH, s.bSH
	fCost, bCost := s.fCost, s.bCost
	bSettled := s.bQueue
	nb := 0

	fSH[src] = uint64(e)
	fCost[src] = 0
	fHeap := pathHeapPush(s.fHeap[:0], makePathHeapEntry(0, 0, src))
	bSH[dst] = uint64(e)
	bCost[dst] = 0
	bHeap := pathHeapPush(s.bHeap[:0], makePathHeapEntry(0, 0, dst))

	found := false
	var muC, muH uint64
	for {
		fHeap = pathHeapClean(fHeap, fSH, fCost, settled)
		bHeap = pathHeapClean(bHeap, bSH, bCost, settled)
		if len(fHeap) == 0 || len(bHeap) == 0 {
			break
		}
		if found {
			tf, tb := fHeap[0], bHeap[0]
			if tf.cost >= math.MaxUint64-tb.cost {
				break
			}
			if !pathKeyLess(tf.cost+tb.cost, uint64(tf.hops())+uint64(tb.hops()), muC, muH) {
				break
			}
		}
		if len(fHeap) <= len(bHeap) {
			var top pathHeapEntry
			fHeap, top = pathHeapPop(fHeap)
			u := top.node()
			kh := uint32(fSH[u] >> 32)
			fSH[u] = packSH(settled, kh)
			kc := fCost[u]
			for k := range 2 {
				out, ok := p.fwdOrient(k)
				if !ok {
					continue
				}
				edges, nf := p.adj(u, out)
				for i := range edges {
					if nf && !p.filter.Matches(edges[i]) {
						continue
					}
					v := edges[i].Target
					if v >= n {
						continue
					}
					w := p.weight(edges[i])
					if w >= math.MaxUint64-kc {
						continue
					}
					nc, nh := kc+w, kh+1
					if bv := bSH[v]; uint32(bv) >= e && bCost[v] < math.MaxUint64-nc {
						cc, ch := nc+bCost[v], uint64(nh)+(bv>>32)
						if !found || pathKeyLess(cc, ch, muC, muH) {
							muC, muH, found = cc, ch, true
						}
					}
					fv := fSH[v]
					if uint32(fv) == settled {
						continue
					}
					if uint32(fv) < e || pathKeyLess(nc, uint64(nh), fCost[v], fv>>32) {
						fSH[v] = packSH(e, nh)
						fCost[v] = nc
						fHeap = pathHeapPush(fHeap, makePathHeapEntry(nc, nh, v))
					}
				}
			}
		} else {
			var top pathHeapEntry
			bHeap, top = pathHeapPop(bHeap)
			u := top.node()
			kh := uint32(bSH[u] >> 32)
			bSH[u] = packSH(settled, kh)
			bSettled[nb] = u
			nb++
			kc := bCost[u]
			for k := range 2 {
				out, ok := p.bwdOrient(k)
				if !ok {
					continue
				}
				edges, nf := p.adj(u, out)
				for i := range edges {
					if nf && !p.filter.Matches(edges[i]) {
						continue
					}
					v := edges[i].Target
					if v >= n {
						continue
					}
					w := p.stepWeight(edges[i], u)
					if w >= math.MaxUint64-kc {
						continue
					}
					nc, nh := kc+w, kh+1
					if fv := fSH[v]; uint32(fv) >= e && fCost[v] < math.MaxUint64-nc {
						cc, ch := nc+fCost[v], uint64(nh)+(fv>>32)
						if !found || pathKeyLess(cc, ch, muC, muH) {
							muC, muH, found = cc, ch, true
						}
					}
					bv := bSH[v]
					if uint32(bv) == settled {
						continue
					}
					if uint32(bv) < e || pathKeyLess(nc, uint64(nh), bCost[v], bv>>32) {
						bSH[v] = packSH(e, nh)
						bCost[v] = nc
						bHeap = pathHeapPush(bHeap, makePathHeapEntry(nc, nh, v))
					}
				}
			}
		}
	}
	s.fHeap = fHeap[:0]
	s.bHeap = bHeap[:0]
	if !found {
		return path, 0, false
	}

	// Mark backward-settled nodes on minimum-key paths in reverse settle order
	// (decreasing key to dst), so each node's path-order predecessors, which
	// have strictly larger backward keys, are decided first. Forward labels are
	// used even when tentative: a label never underestimates, so an equality
	// test against muC/muH cannot yield a false positive, and the stopping rule
	// guarantees that the forward part of every minimum-key path carries exact
	// labels.
	for i := nb - 1; i >= 0; i-- {
		y := bSettled[i]
		yc, yh := bCost[y], bSH[y]>>32
		if fy := fSH[y]; uint32(fy) >= e && sum3Eq(fCost[y], yc, 0, muC) && (fy>>32)+yh == muH {
			bSH[y] = packSH(marked, uint32(yh))
			continue
		}
	scan:
		for k := range 2 {
			out, ok := p.bwdOrient(k)
			if !ok {
				continue
			}
			edges, nf := p.adj(y, out)
			for j := range edges {
				if nf && !p.filter.Matches(edges[j]) {
					continue
				}
				u := edges[j].Target
				if u >= n {
					continue
				}
				w := p.stepWeight(edges[j], y)
				if bu := bSH[u]; uint32(bu) == marked && (bu>>32) == yh+1 && sum3Eq(w, yc, 0, bCost[u]) {
					bSH[y] = packSH(marked, uint32(yh))
					break scan
				}
				if fu := fSH[u]; uint32(fu) >= e && (fu>>32)+1+yh == muH && sum3Eq(fCost[u], w, yc, muC) {
					bSH[y] = packSH(marked, uint32(yh))
					break scan
				}
			}
		}
	}

	start := len(path)
	path = append(path, dst)
	v := dst
	var gC, gH uint64
	for v != src {
		best := InvalidNodeID
		var bestW uint64
		for k := range 2 {
			out, ok := p.bwdOrient(k)
			if !ok {
				continue
			}
			edges, nf := p.adj(v, out)
			for j := range edges {
				if nf && !p.filter.Matches(edges[j]) {
					continue
				}
				u := edges[j].Target
				if u >= n || u >= best {
					continue
				}
				w := p.stepWeight(edges[j], v)
				fu := fSH[u]
				bu := bSH[u]
				if (uint32(fu) >= e && (fu>>32)+1+gH == muH && sum3Eq(fCost[u], w, gC, muC)) ||
					(uint32(bu) == marked && (bu>>32) == gH+1 && sum3Eq(w, gC, 0, bCost[u])) {
					best = u
					bestW = w
				}
			}
		}
		if best == InvalidNodeID {
			return path[:start], 0, false
		}
		path = append(path, best)
		gC += bestW
		gH++
		v = best
	}
	slices.Reverse(path[start:])
	return path, muC, true
}
