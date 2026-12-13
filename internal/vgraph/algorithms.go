package vgraph

import (
	"math"
	"slices"
)

// ShortestPath computes a deterministic minimum-cost path from src to dst
// following edges along dir matching filter. Allocates bounded O(N) traversal
// scratch (outside the hot-path 0 B/op contract).
//
// When weightFn is nil, every matching edge has unit cost 1 and unweighted BFS
// is used. When weightFn is non-nil, binary-heap Dijkstra is used with
// deterministic tie-breaking (cost ascending, NodeID ascending) and settled-set
// tracking so zero-weight cycles terminate cleanly without parent cycles.
func (r *Reader) ShortestPath(
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
) ([]uint32, uint64, bool) {
	if !r.Pin() {
		return nil, 0, false
	}
	defer r.Unpin()
	return shortestPath(r, nil, src, dst, dir, filter, weightFn)
}

// StronglyConnectedComponents computes all strongly connected components of
// the directed graph (following outgoing edges matching filter) using an
// iterative Tarjan algorithm (stack-safe on deep graphs). Allocates bounded
// O(N) traversal scratch (outside the hot-path 0 B/op contract).
//
// Node ordinals inside each component are sorted ascending, and components are
// returned in Tarjan's deterministic reverse topological order.
func (r *Reader) StronglyConnectedComponents(filter EdgeFilter) [][]uint32 {
	if !r.Pin() {
		return nil
	}
	defer r.Unpin()
	return stronglyConnectedComponents(r, nil, filter)
}

type dijkstraEntry struct {
	node uint32
	dist uint64
}

func dijkstraLess(a, b dijkstraEntry) bool {
	if a.dist != b.dist {
		return a.dist < b.dist
	}
	return a.node < b.node
}

func dijkstraHeapPush(h []dijkstraEntry, x dijkstraEntry) []dijkstraEntry {
	h = append(h, x)
	i := len(h) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if !dijkstraLess(h[i], h[p]) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
	return h
}

func dijkstraHeapPop(h []dijkstraEntry) ([]dijkstraEntry, dijkstraEntry) {
	top := h[0]
	last := len(h) - 1
	h[0] = h[last]
	h = h[:last]
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		best := l
		r := l + 1
		if r < n && dijkstraLess(h[r], h[l]) {
			best = r
		}
		if !dijkstraLess(h[best], h[i]) {
			break
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
	return h, top
}

func shortestPath(
	base *Reader,
	delta *DeltaOverlay,
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weightFn func(CSREdge) uint64,
) ([]uint32, uint64, bool) {
	n := graphNodeCount(base, delta)
	if n == 0 || src >= n || dst >= n {
		return nil, 0, false
	}
	if src == dst {
		return []uint32{src}, 0, true
	}
	if dir == 0 {
		dir = DirOut
	}

	parent := make([]uint32, n)
	for i := range parent {
		parent[i] = InvalidNodeID
	}

	var edgeBuf []CSREdge
	collectIncident := func(u uint32) []CSREdge {
		edgeBuf = edgeBuf[:0]
		if dir&DirOut != 0 {
			if delta != nil {
				edgeBuf = delta.outEdgesIntoUnpinned(u, filter, edgeBuf)
			} else if base != nil && u < base.header.NodeCount && len(base.outOffsets) > 0 {
				raw := base.outEdges[base.outOffsets[u]:base.outOffsets[u+1]]
				if filter.IsZero() {
					edgeBuf = append(edgeBuf, raw...)
				} else {
					for i := range raw {
						if filter.Matches(raw[i]) {
							edgeBuf = append(edgeBuf, raw[i])
						}
					}
				}
			}
		}
		if dir&DirIn != 0 {
			if delta != nil {
				edgeBuf = delta.inEdgesIntoUnpinned(u, filter, edgeBuf)
			} else if base != nil && u < base.header.NodeCount && len(base.inOffsets) > 0 {
				raw := base.inEdges[base.inOffsets[u]:base.inOffsets[u+1]]
				if filter.IsZero() {
					edgeBuf = append(edgeBuf, raw...)
				} else {
					for i := range raw {
						if filter.Matches(raw[i]) {
							edgeBuf = append(edgeBuf, raw[i])
						}
					}
				}
			}
		}
		return edgeBuf
	}

	if weightFn == nil {
		visited := make([]bool, n)
		queue := make([]uint32, 0, min(int(n), 256))
		visited[src] = true
		queue = append(queue, src)

		found := false
		for head := 0; head < len(queue) && !found; head++ {
			u := queue[head]
			edges := collectIncident(u)
			for i := range edges {
				v := edges[i].Target
				if v >= n || visited[v] {
					continue
				}
				visited[v] = true
				parent[v] = u
				if v == dst {
					found = true
					break
				}
				queue = append(queue, v)
			}
		}
		if !found {
			return nil, 0, false
		}
		path, ok := reconstructPath(parent, src, dst)
		if !ok {
			return nil, 0, false
		}
		return path, uint64(len(path) - 1), true
	}

	// Weighted binary-heap Dijkstra with settled-set tracking so zero-weight
	// cycles never mutate settled parents or trigger re-push loops.
	dist := make([]uint64, n)
	settled := make([]bool, n)
	for i := range dist {
		dist[i] = math.MaxUint64
	}
	dist[src] = 0
	var heap []dijkstraEntry
	heap = dijkstraHeapPush(heap, dijkstraEntry{node: src, dist: 0})

	for len(heap) > 0 {
		var cur dijkstraEntry
		heap, cur = dijkstraHeapPop(heap)
		u := cur.node
		if settled[u] {
			continue
		}
		settled[u] = true
		if u == dst {
			path, ok := reconstructPath(parent, src, dst)
			if !ok {
				return nil, 0, false
			}
			return path, cur.dist, true
		}
		edges := collectIncident(u)
		for i := range edges {
			e := edges[i]
			v := e.Target
			if v >= n || settled[v] {
				continue
			}
			w := weightFn(e)
			// Keep finite path costs strictly below math.MaxUint64 (the infinity
			// sentinel) so an exact-MaxUint64 edge cannot enter the tie-break path.
			if w >= math.MaxUint64-cur.dist {
				continue
			}
			nd := cur.dist + w
			if nd < dist[v] {
				dist[v] = nd
				parent[v] = u
				heap = dijkstraHeapPush(heap, dijkstraEntry{node: v, dist: nd})
			} else if nd == dist[v] && u < parent[v] {
				// Deterministic tie-break ONLY while v is unsettled; never re-push.
				parent[v] = u
			}
		}
	}
	return nil, 0, false
}

func reconstructPath(parent []uint32, src, dst uint32) ([]uint32, bool) {
	maxSteps := len(parent)
	var rev []uint32
	cur := dst
	for steps := 0; steps < maxSteps; steps++ {
		rev = append(rev, cur)
		if cur == src {
			slices.Reverse(rev)
			return rev, true
		}
		if uint64(cur) >= uint64(len(parent)) {
			return nil, false
		}
		cur = parent[cur]
		if cur == InvalidNodeID {
			return nil, false
		}
	}
	return nil, false
}

type tarjanFrame struct {
	node    uint32
	edgeIdx int
	edges   []CSREdge
}

func stronglyConnectedComponents(base *Reader, delta *DeltaOverlay, filter EdgeFilter) [][]uint32 {
	n := graphNodeCount(base, delta)
	if n == 0 {
		return nil
	}

	index := make([]uint32, n)
	lowlink := make([]uint32, n)
	onStack := make([]bool, n)
	var tarjanStack []uint32
	var callStack []tarjanFrame
	var sccs [][]uint32
	var nextIdx uint32 = 1

	getOut := func(u uint32) []CSREdge {
		if delta == nil || !delta.nodeHasDelta(u) {
			if base != nil && u < base.header.NodeCount && len(base.outOffsets) > 0 {
				raw := base.outEdges[base.outOffsets[u]:base.outOffsets[u+1]]
				if filter.IsZero() {
					return raw
				}
				var filtered []CSREdge
				for i := range raw {
					if filter.Matches(raw[i]) {
						filtered = append(filtered, raw[i])
					}
				}
				return filtered
			}
			return nil
		}
		return delta.outEdgesIntoUnpinned(u, filter, nil)
	}

	for start := uint32(0); start < n; start++ {
		if index[start] != 0 {
			continue
		}
		index[start] = nextIdx
		lowlink[start] = nextIdx
		nextIdx++
		tarjanStack = append(tarjanStack, start)
		onStack[start] = true
		callStack = append(callStack, tarjanFrame{node: start, edges: getOut(start)})

		for len(callStack) > 0 {
			top := &callStack[len(callStack)-1]
			u := top.node
			if top.edgeIdx < len(top.edges) {
				v := top.edges[top.edgeIdx].Target
				top.edgeIdx++
				if v >= n {
					continue
				}
				if index[v] == 0 {
					index[v] = nextIdx
					lowlink[v] = nextIdx
					nextIdx++
					tarjanStack = append(tarjanStack, v)
					onStack[v] = true
					callStack = append(callStack, tarjanFrame{node: v, edges: getOut(v)})
				} else if onStack[v] && index[v] < lowlink[u] {
					lowlink[u] = index[v]
				}
				continue
			}

			callStack = callStack[:len(callStack)-1]
			if len(callStack) > 0 {
				parent := callStack[len(callStack)-1].node
				if lowlink[u] < lowlink[parent] {
					lowlink[parent] = lowlink[u]
				}
			}
			if lowlink[u] == index[u] {
				var comp []uint32
				for {
					w := tarjanStack[len(tarjanStack)-1]
					tarjanStack = tarjanStack[:len(tarjanStack)-1]
					onStack[w] = false
					comp = append(comp, w)
					if w == u {
						break
					}
				}
				if len(comp) > 1 {
					slices.Sort(comp)
				}
				sccs = append(sccs, comp)
			}
		}
	}
	return sccs
}
