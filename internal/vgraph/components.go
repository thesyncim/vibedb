package vgraph

import (
	"math"
	"slices"
)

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
	for i := range n {
		parent[i] = i
		size[i] = 1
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
			}
		}
	}

	// Scan nodes ascending: a component is first met at its smallest member.
	// Mark its root with InvalidNodeID and reuse size[r] as the write cursor.
	members = slices.Grow(members, int(n))[:m0+int(n)]
	out := members[m0:]
	var cursor uint32
	for i := range n {
		r := i
		for parent[r] != r && parent[r] != InvalidNodeID {
			r = parent[r]
		}
		if r != i {
			parent[i] = r
		}
		if parent[r] == r {
			parent[r] = InvalidNodeID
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
