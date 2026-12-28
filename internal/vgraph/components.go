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
	// ab packs two 32-bit per-node fields into one 64-bit word (same 8 B/node):
	//   - SCC: low 32 = index, high 32 = lowlink
	//   - WCC: low 32 = parent, high 32 = size (or output write cursor)
	ab     []uint64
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
	if len(s.ab) < n {
		s.ab = make([]uint64, n)
	}
	if len(s.c) < n {
		s.c = make([]uint32, n)
	}
}

func packCompPair(lo, hi uint32) uint64 {
	return uint64(lo) | (uint64(hi) << 32)
}

func emitComponentMembers(ab []uint64, stack []uint32, sp int, root, n uint32, members []uint32) ([]uint32, int) {
	start := len(members)
	for {
		sp--
		w := stack[sp]
		ab[w] = math.MaxUint32
		members = append(members, w)
		if w == root {
			break
		}
	}
	k := len(members) - start
	if k == int(n) {
		out := members[start:]
		for i := range out {
			out[i] = uint32(i)
		}
		return members, sp
	}
	const compMark = math.MaxUint32 - 1
	if k >= 256 && uint64(k)*16 >= uint64(n) && n < compMark {
		out := members[start:]
		for _, w := range out {
			ab[w] = compMark
		}
		pos := 0
		for v := range n {
			if uint32(ab[v]) == compMark {
				ab[v] = math.MaxUint32
				out[pos] = v
				pos++
			}
		}
		return members, sp
	}
	if k > 1 {
		slices.Sort(members[start:])
	}
	return members, sp
}

func wccFind(ab []uint64, x uint32) uint32 {
	for {
		px := uint32(ab[x])
		if px == x {
			return x
		}
		ppx := uint32(ab[px])
		ab[x] = (ab[x] &^ 0xffffffff) | uint64(ppx)
		x = ppx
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
	return r.stronglyConnectedComponentsInto(nil, filter, scratch, members, offsets)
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
	return r.weaklyConnectedComponentsInto(nil, filter, scratch, members, offsets)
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

func (base *Reader) outCursor(delta *DeltaOverlay, u uint32) outCursor {
	if delta != nil && delta.nodeHasDelta(u) {
		var c outCursor
		b := delta.base
		if u < delta.baseNodeCount && len(b.outOffsets) > 0 {
			bs, be := b.outOffsets[u], b.outOffsets[u+1]
			c.base = b.outEdges[bs:be:be]
			c.baseStart = bs
			c.tomb = delta.outTombstones
		}
		c.added = delta.addedOutSlice(u)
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

func (base *Reader) stronglyConnectedComponentsInto(
	delta *DeltaOverlay,
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	m0 := len(members)
	offsets = append(offsets, 0)
	n := base.nodeCount(delta)
	if n == 0 {
		return members, offsets
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.grow(int(n))
	// ab[v]: low 32 = index (0 unvisited, MaxUint32 finished, 1..n on stack),
	// high 32 = lowlink.
	ab := scratch.ab[:n]
	stack := scratch.c[:n]
	clear(ab)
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
			if uint32(ab[root]) != 0 {
				continue
			}
			ab[root] = packCompPair(next, next)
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
				uInfo := ab[u]
				indexU := uint32(uInfo)
				lowU := uint32(uInfo >> 32)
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
							iv := uint32(ab[v])
							if iv == 0 {
								ab[u] = packCompPair(indexU, lowU)
								frames[top].cursor = cur
								ab[v] = packCompPair(next, next)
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
							iv := uint32(ab[v])
							if iv == 0 {
								ab[u] = packCompPair(indexU, lowU)
								frames[top].cursor = cur
								ab[v] = packCompPair(next, next)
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
							iv := uint32(ab[v])
							if iv == 0 {
								ab[u] = packCompPair(indexU, lowU)
								frames[top].cursor = cur
								ab[v] = packCompPair(next, next)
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
						ab[u] = packCompPair(indexU, lowU)
					}
				}
				if pushed {
					continue
				}
				frames = frames[:top]
				if top > 0 {
					parent := frames[top-1].node
					pInfo := ab[parent]
					if pLow := uint32(pInfo >> 32); lowU < pLow {
						ab[parent] = packCompPair(uint32(pInfo), lowU)
					}
				}
				if lowU == indexU {
					members, sp = emitComponentMembers(ab, stack, sp, u, n, members)
					offsets = append(offsets, uint32(len(members)-m0))
				}
			}
		}
		scratch.frames = frames[:0]
		return members, offsets
	}

	for root := range n {
		if uint32(ab[root]) != 0 {
			continue
		}
		ab[root] = packCompPair(next, next)
		next++
		stack[sp] = root
		sp++
		frames = append(frames, componentFrame{node: root})
		for len(frames) > 0 {
			top := len(frames) - 1
			u := frames[top].node
			cur := frames[top].cursor
			uInfo := ab[u]
			indexU := uint32(uInfo)
			lowU := uint32(uInfo >> 32)
			pushed := false
			oc := base.outCursor(delta, u)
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
				iv := uint32(ab[v])
				if iv == 0 {
					ab[u] = packCompPair(indexU, lowU)
					frames[top].cursor = cur
					ab[v] = packCompPair(next, next)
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
				ab[u] = packCompPair(indexU, lowU)
			}
			if pushed {
				continue
			}
			frames = frames[:top]
			if top > 0 {
				parent := frames[top-1].node
				pInfo := ab[parent]
				if pLow := uint32(pInfo >> 32); lowU < pLow {
					ab[parent] = packCompPair(uint32(pInfo), lowU)
				}
			}
			if lowU == indexU {
				members, sp = emitComponentMembers(ab, stack, sp, u, n, members)
				offsets = append(offsets, uint32(len(members)-m0))
			}
		}
	}
	scratch.frames = frames[:0]
	return members, offsets
}

func (base *Reader) weaklyConnectedComponentsInto(
	delta *DeltaOverlay,
	filter EdgeFilter,
	scratch *ComponentScratch,
	members, offsets []uint32,
) ([]uint32, []uint32) {
	m0 := len(members)
	offsets = append(offsets, 0)
	n := base.nodeCount(delta)
	if n == 0 {
		return members, offsets
	}
	if scratch == nil {
		scratch = &ComponentScratch{}
	}
	scratch.grow(int(n))
	// ab[x]: low 32 = parent, high 32 = size (or output write cursor in final pass).
	ab := scratch.ab[:n]
	for i := range n {
		ab[i] = packCompPair(i, 1)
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
				ru := wccFind(ab, u)
				ruSize := ab[ru] >> 32
				for i := range edges {
					v := edges[i].Target
					if v >= n || v == u || uint32(ab[v]) == ru {
						continue
					}
					rv := wccFind(ab, v)
					if ru == rv {
						continue
					}
					rvSize := ab[rv] >> 32
					if ruSize < rvSize {
						ru, rv = rv, ru
						ruSize, rvSize = rvSize, ruSize
					}
					ruSize += rvSize
					ab[rv] = uint64(ru)
					ab[ru] = packCompPair(ru, uint32(ruSize))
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
				var ru uint32
				var ruSize uint64
				haveRU := false
				for i := range edges {
					if edges[i].Type != ft {
						continue
					}
					v := edges[i].Target
					if v >= n || v == u {
						continue
					}
					if !haveRU {
						ru = wccFind(ab, u)
						ruSize = ab[ru] >> 32
						haveRU = true
					}
					if uint32(ab[v]) == ru {
						continue
					}
					rv := wccFind(ab, v)
					if ru == rv {
						continue
					}
					rvSize := ab[rv] >> 32
					if ruSize < rvSize {
						ru, rv = rv, ru
						ruSize, rvSize = rvSize, ruSize
					}
					ruSize += rvSize
					ab[rv] = uint64(ru)
					ab[ru] = packCompPair(ru, uint32(ruSize))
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
				var ru uint32
				var ruSize uint64
				haveRU := false
				for i := range edges {
					if !filter.Matches(edges[i]) {
						continue
					}
					v := edges[i].Target
					if v >= n || v == u {
						continue
					}
					if !haveRU {
						ru = wccFind(ab, u)
						ruSize = ab[ru] >> 32
						haveRU = true
					}
					if uint32(ab[v]) == ru {
						continue
					}
					rv := wccFind(ab, v)
					if ru == rv {
						continue
					}
					rvSize := ab[rv] >> 32
					if ruSize < rvSize {
						ru, rv = rv, ru
						ruSize, rvSize = rvSize, ruSize
					}
					ruSize += rvSize
					ab[rv] = uint64(ru)
					ab[ru] = packCompPair(ru, uint32(ruSize))
				}
			}
		}
	} else {
		for u := range n {
			ru := wccFind(ab, u)
			ruSize := ab[ru] >> 32
			oc := base.outCursor(delta, u)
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
				rv := wccFind(ab, v)
				if ru == rv {
					continue
				}
				rvSize := ab[rv] >> 32
				if ruSize < rvSize {
					ru, rv = rv, ru
					ruSize, rvSize = rvSize, ruSize
				}
				ruSize += rvSize
				ab[rv] = uint64(ru)
				ab[ru] = packCompPair(ru, uint32(ruSize))
			}
		}
	}

	// Scan nodes ascending: a component is first met at its smallest member.
	// Mark its root with InvalidNodeID and reuse the high 32 bits as write cursor.
	members = slices.Grow(members, int(n))[:m0+int(n)]
	out := members[m0:]
	var cursor uint32
	for i := range n {
		r := i
		for {
			pr := uint32(ab[r])
			if pr == r || pr == InvalidNodeID {
				break
			}
			r = pr
		}
		if r != i {
			ab[i] = (ab[i] &^ 0xffffffff) | uint64(r)
		}
		rInfo := ab[r]
		pos := uint32(rInfo >> 32)
		if uint32(rInfo) == r {
			sz := pos
			pos = cursor
			cursor += sz
			offsets = append(offsets, cursor)
		}
		out[pos] = i
		ab[r] = packCompPair(InvalidNodeID, pos+1)
	}
	return members, offsets
}
