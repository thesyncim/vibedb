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
	fState  []uint32
	bState  []uint32
	fCost   []uint64
	bCost   []uint64
	fHops   []uint32
	bHops   []uint32
	fQueue  []uint32
	bQueue  []uint32
	fHeap   []pathHeapEntry
	bHeap   []pathHeapEntry
	edgeBuf []CSREdge

	// scanned counts adjacency entries fetched by the last query (all phases),
	// a load-independent work measure for tests and benchmarks.
	scanned uint64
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
	if len(s.fState) >= n && len(s.bState) >= n && len(s.fCost) >= n && len(s.bCost) >= n &&
		len(s.fHops) >= n && len(s.bHops) >= n && len(s.fQueue) >= n && len(s.bQueue) >= n {
		return
	}
	s.fState = make([]uint32, n)
	s.bState = make([]uint32, n)
	s.fCost = make([]uint64, n)
	s.bCost = make([]uint64, n)
	s.fHops = make([]uint32, n)
	s.bHops = make([]uint32, n)
	s.fQueue = make([]uint32, n)
	s.bQueue = make([]uint32, n)
	// Fresh zeroed state arrays: every node is unlabeled for any epoch >= 1.
	s.epoch = 0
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
		clear(s.fState)
		clear(s.bState)
		s.epoch = 1
		return 1
	}
	s.epoch += pathEpochStride
	return s.epoch
}

// ComponentScratch holds reusable working memory for
// StronglyConnectedComponentsInto and WeaklyConnectedComponentsInto. Both run
// in O(N + E) time over all N nodes, so per-call O(N) re-initialisation of the
// scratch arrays is within the algorithms' own bound. After Prepare(nodeCount)
// (or one warm-up call) repeated calls allocate 0 B/op apart from growth of the
// caller's output slices.
//
// A scratch is not safe for concurrent use; give each goroutine its own.
type ComponentScratch struct {
	a      []uint32
	b      []uint32
	c      []uint32
	frames []componentFrame
}

type componentFrame struct {
	node   uint32
	cursor uint64
}

// Prepare sizes every buffer for graphs of up to nodeCount nodes.
func (s *ComponentScratch) Prepare(nodeCount uint32) {
	s.grow(int(nodeCount))
	if cap(s.frames) < int(nodeCount) {
		s.frames = make([]componentFrame, 0, int(nodeCount))
	}
}

func (s *ComponentScratch) grow(n int) {
	if len(s.a) < n {
		s.a = make([]uint32, n)
	}
	if len(s.b) < n {
		s.b = make([]uint32, n)
	}
	if len(s.c) < n {
		s.c = make([]uint32, n)
	}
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
	return shortestPathInto(r, nil, src, dst, dir, filter, weightFn, scratch, path)
}

// StronglyConnectedComponentsInto partitions every node into strongly connected
// components of the directed graph formed by outgoing edges matching filter,
// using an iterative Tarjan search (stack-safe on arbitrarily deep graphs)
// that filters edges inline.
//
// Output shape (CSR of components): the members of each component are appended
// to members, sorted ascending, and k+1 offsets are appended to offsets for k
// components, relative to m0 = len(members) on entry: 0 first, then the end of
// each component, so component i is members[m0+off[i] : m0+off[i+1]] where off
// is the appended block. Components are emitted in Tarjan order, which is a
// reverse topological order of the condensation DAG. For a fixed adjacency
// order the result is deterministic.
//
// Complexity O(N + E). Allocation contract: with a prepared or reused scratch,
// members with spare capacity for N entries and offsets with spare capacity
// for N+1 entries, the call allocates 0 B/op.
func (r *Reader) StronglyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	if !r.Pin() {
		return members, append(offsets, 0)
	}
	defer r.Unpin()
	return stronglyConnectedComponentsInto(r, nil, filter, scratch, members, offsets)
}

// WeaklyConnectedComponentsInto partitions every node into weakly connected
// components, treating each live edge matching filter as undirected, using
// union-find (union by size, path halving).
//
// Output shape matches StronglyConnectedComponentsInto (members appended per
// component, k+1 relative offsets appended). The result is canonical and
// independent of adjacency order: members are sorted ascending within each
// component and components are ordered by their smallest member. Isolated
// nodes form singleton components.
//
// Complexity O((N + E) * alpha(N)). Allocation contract: with a prepared or
// reused scratch, members with spare capacity for N entries and offsets with
// spare capacity for N+1 entries, the call allocates 0 B/op.
func (r *Reader) WeaklyConnectedComponentsInto(
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	if !r.Pin() {
		return members, append(offsets, 0)
	}
	defer r.Unpin()
	return weaklyConnectedComponentsInto(r, nil, filter, scratch, members, offsets)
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
func pathHeapClean(h []pathHeapEntry, state []uint32, cost []uint64, hops []uint32, settled uint32) []pathHeapEntry {
	for len(h) > 0 {
		t := h[0]
		node := t.node()
		if state[node] != settled && cost[node] == t.cost && hops[node] == t.hops() {
			return h
		}
		h, _ = pathHeapPop(h)
	}
	return h
}

func shortestPathInto(
	base *Reader,
	delta *DeltaOverlay,
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
	scratch *ShortestPathScratch,
	path []uint32,
) ([]uint32, uint64, bool) {
	n := graphNodeCount(base, delta)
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
	fState, bState := s.fState, s.bState
	fHops, bHops := s.fHops, s.bHops
	fq, bq := s.fQueue, s.bQueue

	fState[src] = e
	fHops[src] = 0
	fq[0] = src
	fHead, fTail := 0, 1
	bState[dst] = e
	bHops[dst] = 0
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
				nh := fHops[u] + 1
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
						if v >= n || fState[v] >= e {
							continue
						}
						fState[v] = e
						fHops[v] = nh
						fq[fTail] = v
						fTail++
						if bState[v] >= e {
							if c := uint64(nh) + uint64(bHops[v]); c < mu {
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
				nh := bHops[u] + 1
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
						if v >= n || bState[v] >= e {
							continue
						}
						bState[v] = e
						bHops[v] = nh
						bq[bTail] = v
						bTail++
						if fState[v] >= e {
							if c := uint64(nh) + uint64(fHops[v]); c < mu {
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
		hy := uint64(bHops[y])
		if fState[y] >= e && uint64(fHops[y])+hy == mu {
			bState[y] = marked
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
				if (bState[u] == marked && uint64(bHops[u]) == hy+1) ||
					(fState[u] >= e && uint64(fHops[u])+1+hy == mu) {
					bState[y] = marked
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
				if (fState[u] >= e && uint64(fHops[u])+1+g == mu) ||
					(bState[u] == marked && uint64(bHops[u]) == g+1) {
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
	settled := e + 1
	marked := e + 2
	fState, bState := s.fState, s.bState
	fCost, bCost := s.fCost, s.bCost
	fHops, bHops := s.fHops, s.bHops
	bSettled := s.bQueue
	nb := 0

	fState[src] = e
	fCost[src] = 0
	fHops[src] = 0
	fHeap := pathHeapPush(s.fHeap[:0], makePathHeapEntry(0, 0, src))
	bState[dst] = e
	bCost[dst] = 0
	bHops[dst] = 0
	bHeap := pathHeapPush(s.bHeap[:0], makePathHeapEntry(0, 0, dst))

	found := false
	var muC, muH uint64
	for {
		fHeap = pathHeapClean(fHeap, fState, fCost, fHops, settled)
		bHeap = pathHeapClean(bHeap, bState, bCost, bHops, settled)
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
			fState[u] = settled
			kc, kh := fCost[u], fHops[u]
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
					if bState[v] >= e && bCost[v] < math.MaxUint64-nc {
						cc, ch := nc+bCost[v], uint64(nh)+uint64(bHops[v])
						if !found || pathKeyLess(cc, ch, muC, muH) {
							muC, muH, found = cc, ch, true
						}
					}
					if fState[v] == settled {
						continue
					}
					if fState[v] < e || pathKeyLess(nc, uint64(nh), fCost[v], uint64(fHops[v])) {
						fState[v] = e
						fCost[v] = nc
						fHops[v] = nh
						fHeap = pathHeapPush(fHeap, makePathHeapEntry(nc, nh, v))
					}
				}
			}
		} else {
			var top pathHeapEntry
			bHeap, top = pathHeapPop(bHeap)
			u := top.node()
			bState[u] = settled
			bSettled[nb] = u
			nb++
			kc, kh := bCost[u], bHops[u]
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
					if fState[v] >= e && fCost[v] < math.MaxUint64-nc {
						cc, ch := nc+fCost[v], uint64(nh)+uint64(fHops[v])
						if !found || pathKeyLess(cc, ch, muC, muH) {
							muC, muH, found = cc, ch, true
						}
					}
					if bState[v] == settled {
						continue
					}
					if bState[v] < e || pathKeyLess(nc, uint64(nh), bCost[v], uint64(bHops[v])) {
						bState[v] = e
						bCost[v] = nc
						bHops[v] = nh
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
		yc, yh := bCost[y], uint64(bHops[y])
		if fState[y] >= e && sum3Eq(fCost[y], yc, 0, muC) && uint64(fHops[y])+yh == muH {
			bState[y] = marked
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
				if bState[u] == marked && uint64(bHops[u]) == yh+1 && sum3Eq(w, yc, 0, bCost[u]) {
					bState[y] = marked
					break scan
				}
				if fState[u] >= e && uint64(fHops[u])+1+yh == muH && sum3Eq(fCost[u], w, yc, muC) {
					bState[y] = marked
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
				if (fState[u] >= e && uint64(fHops[u])+1+gH == muH && sum3Eq(fCost[u], w, gC, muC)) ||
					(bState[u] == marked && uint64(bHops[u]) == gH+1 && sum3Eq(w, gC, 0, bCost[u])) {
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

// outCursor walks one node's live outgoing edges in logical order: sealed
// base edges in CSR order (skipping overlay tombstones), then overlay-added
// edges in insertion order. It never copies or filters into a buffer.
type outCursor struct {
	base      []CSREdge
	baseStart uint64
	tomb      *Tombstones
	added     []CSREdge
}

func newOutCursor(base *Reader, delta *DeltaOverlay, u uint32) outCursor {
	if delta != nil && delta.nodeHasDelta(u) {
		var c outCursor
		b := delta.base
		if u < delta.baseNodeCount && len(b.outOffsets) > 0 {
			bs, be := b.outOffsets[u], b.outOffsets[u+1]
			c.base = b.outEdges[bs:be:be]
			c.baseStart = bs
			c.tomb = delta.outTombstones
		}
		c.added = delta.addedOut[u]
		return c
	}
	if base == nil || u >= base.header.NodeCount || len(base.outOffsets) == 0 {
		return outCursor{}
	}
	bs, be := base.outOffsets[u], base.outOffsets[u+1]
	return outCursor{base: base.outEdges[bs:be:be]}
}

func (c *outCursor) len() uint64 {
	return uint64(len(c.base)) + uint64(len(c.added))
}

// at returns the edge at logical position i, or nil when it is tombstoned.
func (c *outCursor) at(i uint64) *CSREdge {
	nb := uint64(len(c.base))
	if i >= nb {
		return &c.added[i-nb]
	}
	if c.tomb != nil && c.tomb.Has(c.baseStart+i) {
		return nil
	}
	return &c.base[i]
}

func stronglyConnectedComponentsInto(
	base *Reader,
	delta *DeltaOverlay,
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	m0 := len(members)
	offsets = append(offsets, 0)
	n := graphNodeCount(base, delta)
	if n == 0 {
		return members, offsets
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.grow(int(n))
	// index[v]: 0 = unvisited, MaxUint32 = assigned to a finished component,
	// otherwise the DFS discovery index (1-based) of a node still on the stack.
	index := scratch.a[:n]
	low := scratch.b[:n]
	stack := scratch.c[:n]
	clear(index)
	sp := 0
	frames := scratch.frames[:0]
	filterZero := filter.IsZero()
	next := uint32(1)

	sealed := delta == nil && base != nil && len(base.outOffsets) > 0
	if sealed {
		outOffsets := base.outOffsets
		outEdges := base.outEdges
		limit := min(n, base.header.NodeCount)
		typeOnly := !filterZero && filter.HasType && !filter.HasMaxFromDay && filter.MinConfidence == 0
		ft := filter.Type
		for root := range n {
			if index[root] != 0 {
				continue
			}
			index[root] = next
			low[root] = next
			next++
			stack[sp] = root
			sp++
			var rootCur uint64
			if root < limit {
				rootCur = outOffsets[root]
			}
			frames = append(frames, componentFrame{node: root, cursor: rootCur})
			for len(frames) > 0 {
				top := len(frames) - 1
				u := frames[top].node
				cur := frames[top].cursor
				lowU := low[u]
				pushed := false
				if u < limit {
					end := outOffsets[u+1]
					if filterZero {
						for cur < end {
							v := outEdges[cur].Target
							cur++
							if v >= n {
								continue
							}
							iv := index[v]
							if iv == 0 {
								low[u] = lowU
								frames[top].cursor = cur
								index[v] = next
								low[v] = next
								next++
								stack[sp] = v
								sp++
								var vCur uint64
								if v < limit {
									vCur = outOffsets[v]
								}
								frames = append(frames, componentFrame{node: v, cursor: vCur})
								pushed = true
								break
							}
							if iv < lowU {
								lowU = iv
							}
						}
					} else if typeOnly {
						for cur < end {
							ed := outEdges[cur]
							cur++
							if ed.Type != ft {
								continue
							}
							v := ed.Target
							if v >= n {
								continue
							}
							iv := index[v]
							if iv == 0 {
								low[u] = lowU
								frames[top].cursor = cur
								index[v] = next
								low[v] = next
								next++
								stack[sp] = v
								sp++
								var vCur uint64
								if v < limit {
									vCur = outOffsets[v]
								}
								frames = append(frames, componentFrame{node: v, cursor: vCur})
								pushed = true
								break
							}
							if iv < lowU {
								lowU = iv
							}
						}
					} else {
						for cur < end {
							ed := outEdges[cur]
							cur++
							if !filter.Matches(ed) {
								continue
							}
							v := ed.Target
							if v >= n {
								continue
							}
							iv := index[v]
							if iv == 0 {
								low[u] = lowU
								frames[top].cursor = cur
								index[v] = next
								low[v] = next
								next++
								stack[sp] = v
								sp++
								var vCur uint64
								if v < limit {
									vCur = outOffsets[v]
								}
								frames = append(frames, componentFrame{node: v, cursor: vCur})
								pushed = true
								break
							}
							if iv < lowU {
								lowU = iv
							}
						}
					}
					if !pushed {
						low[u] = lowU
					}
				}
				if pushed {
					continue
				}
				frames = frames[:top]
				if top > 0 {
					if parent := frames[top-1].node; low[u] < low[parent] {
						low[parent] = low[u]
					}
				}
				if low[u] == index[u] {
					start := len(members)
					for {
						sp--
						w := stack[sp]
						index[w] = math.MaxUint32
						members = append(members, w)
						if w == u {
							break
						}
					}
					if len(members)-start > 1 {
						slices.Sort(members[start:])
					}
					offsets = append(offsets, uint32(len(members)-m0))
				}
			}
		}
		scratch.frames = frames[:0]
		return members, offsets
	}

	for root := range n {
		if index[root] != 0 {
			continue
		}
		index[root] = next
		low[root] = next
		next++
		stack[sp] = root
		sp++
		frames = append(frames, componentFrame{node: root})
		for len(frames) > 0 {
			top := len(frames) - 1
			u := frames[top].node
			cur := frames[top].cursor
			lowU := low[u]
			pushed := false
			oc := newOutCursor(base, delta, u)
			total := oc.len()
			for cur < total {
				ed := oc.at(cur)
				cur++
				if ed == nil || (!filterZero && !filter.Matches(*ed)) {
					continue
				}
				v := ed.Target
				if v >= n {
					continue
				}
				iv := index[v]
				if iv == 0 {
					low[u] = lowU
					frames[top].cursor = cur
					index[v] = next
					low[v] = next
					next++
					stack[sp] = v
					sp++
					frames = append(frames, componentFrame{node: v})
					pushed = true
					break
				}
				if iv < lowU {
					lowU = iv
				}
			}
			if !pushed {
				low[u] = lowU
			}
			if pushed {
				continue
			}
			frames = frames[:top]
			if top > 0 {
				if parent := frames[top-1].node; low[u] < low[parent] {
					low[parent] = low[u]
				}
			}
			if low[u] == index[u] {
				start := len(members)
				for {
					sp--
					w := stack[sp]
					index[w] = math.MaxUint32
					members = append(members, w)
					if w == u {
						break
					}
				}
				if len(members)-start > 1 {
					slices.Sort(members[start:])
				}
				offsets = append(offsets, uint32(len(members)-m0))
			}
		}
	}
	scratch.frames = frames[:0]
	return members, offsets
}

func weaklyConnectedComponentsInto(
	base *Reader,
	delta *DeltaOverlay,
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	m0 := len(members)
	offsets = append(offsets, 0)
	n := graphNodeCount(base, delta)
	if n == 0 {
		return members, offsets
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.grow(int(n))
	parent := scratch.a[:n]
	size := scratch.b[:n]
	minMember := scratch.c[:n]
	for i := range n {
		parent[i] = i
		size[i] = 1
		minMember[i] = i
	}
	find := func(x uint32) uint32 {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	filterZero := filter.IsZero()
	if delta == nil && base != nil && len(base.outOffsets) > 0 {
		outOffsets := base.outOffsets
		outEdges := base.outEdges
		limit := min(n, base.header.NodeCount)
		if filterZero {
			start := outOffsets[0]
			for u := range limit {
				end := outOffsets[u+1]
				if start == end {
					continue
				}
				edges := outEdges[start:end]
				start = end
				ru := find(u)
				for i := range edges {
					v := edges[i].Target
					if v >= n || v == u || parent[v] == ru {
						continue
					}
					rv := find(v)
					if ru == rv {
						continue
					}
					if size[ru] < size[rv] {
						ru, rv = rv, ru
					}
					parent[rv] = ru
					size[ru] += size[rv]
					if minMember[rv] < minMember[ru] {
						minMember[ru] = minMember[rv]
					}
				}
			}
		} else if filter.HasType && !filter.HasMaxFromDay && filter.MinConfidence == 0 {
			ft := filter.Type
			start := outOffsets[0]
			for u := range limit {
				end := outOffsets[u+1]
				if start == end {
					continue
				}
				edges := outEdges[start:end]
				start = end
				ru := find(u)
				for i := range edges {
					if edges[i].Type != ft {
						continue
					}
					v := edges[i].Target
					if v >= n || v == u || parent[v] == ru {
						continue
					}
					rv := find(v)
					if ru == rv {
						continue
					}
					if size[ru] < size[rv] {
						ru, rv = rv, ru
					}
					parent[rv] = ru
					size[ru] += size[rv]
					if minMember[rv] < minMember[ru] {
						minMember[ru] = minMember[rv]
					}
				}
			}
		} else {
			start := outOffsets[0]
			for u := range limit {
				end := outOffsets[u+1]
				if start == end {
					continue
				}
				edges := outEdges[start:end]
				start = end
				ru := find(u)
				for i := range edges {
					if !filter.Matches(edges[i]) {
						continue
					}
					v := edges[i].Target
					if v >= n || v == u || parent[v] == ru {
						continue
					}
					rv := find(v)
					if ru == rv {
						continue
					}
					if size[ru] < size[rv] {
						ru, rv = rv, ru
					}
					parent[rv] = ru
					size[ru] += size[rv]
					if minMember[rv] < minMember[ru] {
						minMember[ru] = minMember[rv]
					}
				}
			}
		}
	} else {
		for u := range n {
			ru := find(u)
			oc := newOutCursor(base, delta, u)
			total := oc.len()
			for i := uint64(0); i < total; i++ {
				ed := oc.at(i)
				if ed == nil || (!filterZero && !filter.Matches(*ed)) {
					continue
				}
				v := ed.Target
				if v >= n || v == u {
					continue
				}
				rv := find(v)
				if ru == rv {
					continue
				}
				if size[ru] < size[rv] {
					ru, rv = rv, ru
				}
				parent[rv] = ru
				size[ru] += size[rv]
				if minMember[rv] < minMember[ru] {
					minMember[ru] = minMember[rv]
				}
			}
		}
	}

	// Scan nodes ascending: a component is first met at its smallest member,
	// which reserves its slot range; later members fill it in ascending order.
	members = slices.Grow(members, int(n))[:m0+int(n)]
	out := members[m0:]
	var cursor uint32
	for i := range n {
		r := find(i)
		if minMember[r] == i {
			sz := size[r]
			size[r] = cursor // size slot now holds the component's write cursor
			cursor += sz
			offsets = append(offsets, cursor)
		}
		out[size[r]] = i
		size[r]++
	}
	return members, offsets
}
