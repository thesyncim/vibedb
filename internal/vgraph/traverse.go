package vgraph

import (
	"math"
	"slices"
)

// IntersectScratch holds reusable epoch-stamped working memory for
// SubtreeUnionIntersectInto so repeated queries run with 0 B/op.
//
// Configure Dir (default DirBoth when zero) and DirectOnly before calling
// SubtreeUnionIntersectInto. Call Prepare(nodeCount) once up front if strict
// zero-allocation behavior is required starting from the very first call.
type IntersectScratch struct {
	// Dir selects which edges incident to anchor are followed.
	// Zero defaults to DirBoth.
	Dir Direction

	// DirectOnly, when true, skips the 1-hop reference check and returns only
	// anchor neighbors lying directly inside [subtreeRoot, SubtreeEnd].
	DirectOnly bool

	epoch      uint32
	seen       []uint32
	emitted    []uint32
	candidates []uint32
	edgeBuf    []CSREdge
}

// Prepare ensures internal buffers are sized for graphs up to nodeCount nodes.
func (s *IntersectScratch) Prepare(nodeCount uint32) {
	n := int(nodeCount)
	if len(s.seen) < n {
		s.seen = make([]uint32, n)
	}
	if len(s.emitted) < n {
		s.emitted = make([]uint32, n)
	}
	if cap(s.candidates) < 256 {
		s.candidates = make([]uint32, 0, 256)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
}

func (s *IntersectScratch) nextEpoch(nodeCount uint32) uint32 {
	n := int(nodeCount)
	if len(s.seen) < n {
		s.seen = make([]uint32, n)
		s.emitted = make([]uint32, n)
		s.epoch = 1
		return 1
	}
	if len(s.emitted) < n {
		s.emitted = make([]uint32, n)
		clear(s.seen)
		s.epoch = 1
		return 1
	}
	if s.epoch == math.MaxUint32 {
		// Clear the full slices (not just [:n]) so reuse across smaller then
		// larger graphs cannot observe stale MaxUint32 epochs.
		clear(s.seen)
		clear(s.emitted)
		s.epoch = 1
		return 1
	}
	s.epoch++
	return s.epoch
}

// TraverseScratch holds reusable epoch-stamped working memory for
// TraverseTypedInto so repeated multi-hop traversals run with 0 B/op.
type TraverseScratch struct {
	epoch   uint16
	visited []uint16
	edgeBuf []CSREdge
}

// Prepare ensures internal buffers are sized for graphs up to nodeCount nodes.
func (s *TraverseScratch) Prepare(nodeCount uint32) {
	n := int(nodeCount)
	if len(s.visited) < n {
		s.visited = make([]uint16, n)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
}

func (s *TraverseScratch) nextEpoch(nodeCount uint32) uint16 {
	n := int(nodeCount)
	if len(s.visited) < n {
		s.visited = make([]uint16, n)
		s.epoch = 1
		return 1
	}
	if s.epoch == math.MaxUint16 {
		// Clear the full visited slice (not just [:n]) across wraparound.
		clear(s.visited)
		s.epoch = 1
		return 1
	}
	s.epoch++
	return s.epoch
}

// SubtreeUnionIntersectInto finds all unique nodes connected to anchor
// (via scratch.Dir, defaulting to DirBoth) matching filter that either lie
// inside subtreeRoot's pre-order subtree [subtreeRoot, SubtreeEnd] or have a
// matching outgoing edge referencing any node inside that subtree.
//
// Matching NodeIDs are appended to dst in deterministic ascending order.
// With a prepared or reused IntersectScratch and pre-sized dst, this allocates 0 B/op.
func (r *Reader) SubtreeUnionIntersectInto(
	anchor, subtreeRoot uint32,
	filter EdgeFilter,
	scratch *IntersectScratch,
	dst []uint32,
) []uint32 {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	return r.subtreeUnionIntersectInto(nil, anchor, subtreeRoot, filter, scratch, dst)
}

// TraverseTypedInto performs a deterministic bounded-hop BFS starting from
// seeds along dir, following edges matching filter. Visited nodes are appended
// to dst in deterministic BFS order (seeds first, then hop 1..maxHops),
// deduplicated. With a prepared/reused TraverseScratch and pre-sized dst, this
// allocates 0 B/op.
func (r *Reader) TraverseTypedInto(
	seeds []uint32,
	maxHops int,
	dir Direction,
	filter EdgeFilter,
	scratch *TraverseScratch,
	dst []uint32,
) []uint32 {
	if !r.Pin() {
		return dst
	}
	defer r.Unpin()
	return TraversePinnedInto(r, nil, seeds, maxHops, dir, filter, scratch, dst)
}

func (base *Reader) nodeCount(delta *DeltaOverlay) uint32 {
	if delta != nil {
		return delta.totalNodeCount
	}
	if base != nil {
		return base.header.NodeCount
	}
	return 0
}

func (base *Reader) treeLinkUnpinned(delta *DeltaOverlay, id uint32) (TreeLink, bool) {
	if delta != nil {
		return delta.nodeTreeLinkUnpinned(id)
	}
	if base == nil || id >= base.header.NodeCount {
		return TreeLink{}, false
	}
	return base.treeLinks[id], true
}

func (delta *DeltaOverlay) nodeInSubtree(lo, hi, u uint32) bool {
	if u >= lo && u <= hi {
		return true
	}
	if delta == nil || u < delta.baseNodeCount || u >= delta.totalNodeCount {
		return false
	}
	idx := u - delta.baseNodeCount
	if lo < delta.baseNodeCount {
		if idx >= uint32(len(delta.addedNodeBaseAnc)) {
			return false
		}
		anc := delta.addedNodeBaseAnc[idx]
		return anc != InvalidNodeID && anc >= lo && anc <= hi
	}
	if len(delta.addedNodeParent) == 0 {
		return false
	}
	cur := u
	for cur >= delta.baseNodeCount {
		cIdx := cur - delta.baseNodeCount
		if cIdx >= uint32(len(delta.addedNodeParent)) {
			return false
		}
		p := delta.addedNodeParent[cIdx]
		if p == InvalidNodeID || p < delta.baseNodeCount {
			return false
		}
		if p >= lo && p <= hi {
			return true
		}
		cur = p
	}
	return false
}

func (base *Reader) subtreeUnionIntersectInto(
	delta *DeltaOverlay,
	anchor, subtreeRoot uint32,
	filter EdgeFilter,
	scratch *IntersectScratch,
	dst []uint32,
) []uint32 {
	n := base.nodeCount(delta)
	if n == 0 || anchor >= n || subtreeRoot >= n {
		return dst
	}
	tr, ok := base.treeLinkUnpinned(delta, subtreeRoot)
	if !ok {
		return dst
	}
	lo := subtreeRoot
	hi := tr.SubtreeEnd
	if hi < lo || hi >= n {
		return dst
	}

	if scratch == nil {
		scratch = &IntersectScratch{}
	}
	dir := scratch.Dir
	if dir == 0 {
		dir = DirBoth
	}
	epoch := scratch.nextEpoch(n)
	seen := scratch.seen
	emitted := scratch.emitted
	candidates := scratch.candidates[:0]
	startLen := len(dst)
	filterZero := filter.IsZero()
	directOnly := scratch.DirectOnly

	visitNeighbor := func(u uint32) {
		if u >= n || seen[u] == epoch {
			return
		}
		seen[u] = epoch
		if delta.nodeInSubtree(lo, hi, u) {
			emitted[u] = epoch
			dst = append(dst, u)
		} else if !directOnly {
			candidates = append(candidates, u)
		}
	}

	// Step 1: Collect anchor's matching neighbors along configured direction(s).
	if dir&DirOut != 0 {
		if delta == nil || !delta.nodeHasDelta(anchor) {
			if base != nil && anchor < base.header.NodeCount && len(base.outOffsets) > 0 {
				edges := base.outEdges[base.outOffsets[anchor]:base.outOffsets[anchor+1]]
				if filterZero {
					for i := range edges {
						visitNeighbor(edges[i].Target)
					}
				} else {
					for i := range edges {
						if filter.Matches(edges[i]) {
							visitNeighbor(edges[i].Target)
						}
					}
				}
			}
		} else {
			scratch.edgeBuf = delta.outEdgesIntoUnpinned(anchor, filter, scratch.edgeBuf[:0])
			for i := range scratch.edgeBuf {
				visitNeighbor(scratch.edgeBuf[i].Target)
			}
		}
	}
	if dir&DirIn != 0 {
		if delta == nil || !delta.nodeHasDelta(anchor) {
			if base != nil && anchor < base.header.NodeCount && len(base.inOffsets) > 0 {
				edges := base.inEdges[base.inOffsets[anchor]:base.inOffsets[anchor+1]]
				if filterZero {
					for i := range edges {
						visitNeighbor(edges[i].Target)
					}
				} else {
					for i := range edges {
						if filter.Matches(edges[i]) {
							visitNeighbor(edges[i].Target)
						}
					}
				}
			}
		} else {
			scratch.edgeBuf = delta.inEdgesIntoUnpinned(anchor, filter, scratch.edgeBuf[:0])
			for i := range scratch.edgeBuf {
				visitNeighbor(scratch.edgeBuf[i].Target)
			}
		}
	}

	// Step 2: Check which non-subtree anchor neighbors reference any node in [lo, hi].
	// Adaptively choose the smaller of:
	//   (A) contiguous InEdges scan across [lo, hi] (O(subtree in-degree)), when
	//       the subtree is pure sealed CSR without overlay deltas; vs.
	//   (B) probing OutEdges of each candidate u (O(sum out-degree(u))).
	if !directOnly && len(candidates) > 0 {
		var attached []addedAncestorEntry
		if delta != nil && lo < delta.baseNodeCount && len(delta.addedByBaseAnc) > 0 {
			attached = delta.attachedAddedInRange(lo, hi)
		}
		useSubtreeScan := false
		if base != nil && hi < base.header.NodeCount && len(base.inOffsets) > 0 &&
			(delta == nil || !delta.hasDeltaInRange(lo, hi)) {
			subtreeInWork := base.inOffsets[hi+1] - base.inOffsets[lo]
			for i := range attached {
				subtreeInWork += delta.inDegreeEstimate(attached[i].nodeID)
			}
			var anchorOutWork uint64
			for _, u := range candidates {
				if delta == nil || !delta.nodeHasDelta(u) {
					if u < base.header.NodeCount && len(base.outOffsets) > 0 {
						anchorOutWork += base.outOffsets[u+1] - base.outOffsets[u]
					}
				} else {
					anchorOutWork += delta.outDegreeEstimate(u)
				}
				if anchorOutWork > subtreeInWork {
					useSubtreeScan = true
					break
				}
			}
		}

		if useSubtreeScan {
			inSlice := base.inEdges[base.inOffsets[lo]:base.inOffsets[hi+1]]
			if filterZero {
				for i := range inSlice {
					u := inSlice[i].Target
					if seen[u] == epoch && emitted[u] != epoch {
						emitted[u] = epoch
						dst = append(dst, u)
					}
				}
			} else {
				for i := range inSlice {
					e := inSlice[i]
					u := e.Target
					if seen[u] == epoch && emitted[u] != epoch && filter.Matches(e) {
						emitted[u] = epoch
						dst = append(dst, u)
					}
				}
			}
			// Always read overlay-attached incoming edges via inEdgesIntoUnpinned
			// so liveness, tombstones, and edge filters match path B identically.
			for i := range attached {
				scratch.edgeBuf = delta.inEdgesIntoUnpinned(attached[i].nodeID, filter, scratch.edgeBuf[:0])
				for j := range scratch.edgeBuf {
					u := scratch.edgeBuf[j].Target
					if u < n && seen[u] == epoch && emitted[u] != epoch {
						emitted[u] = epoch
						dst = append(dst, u)
					}
				}
			}
		} else {
			for _, u := range candidates {
				if emitted[u] == epoch {
					continue
				}
				if delta == nil || !delta.nodeHasDelta(u) {
					if base != nil && u < base.header.NodeCount && len(base.outOffsets) > 0 {
						edges := base.outEdges[base.outOffsets[u]:base.outOffsets[u+1]]
						if filterZero {
							for i := range edges {
								t := edges[i].Target
								if t >= lo && t <= hi {
									emitted[u] = epoch
									dst = append(dst, u)
									break
								}
							}
						} else {
							for i := range edges {
								e := edges[i]
								if e.Target >= lo && e.Target <= hi && filter.Matches(e) {
									emitted[u] = epoch
									dst = append(dst, u)
									break
								}
							}
						}
					}
				} else {
					scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
					for i := range scratch.edgeBuf {
						t := scratch.edgeBuf[i].Target
						if delta.nodeInSubtree(lo, hi, t) {
							emitted[u] = epoch
							dst = append(dst, u)
							break
						}
					}
				}
			}
		}
	}

	scratch.candidates = candidates[:0]
	if len(dst) > startLen+1 {
		slices.Sort(dst[startLen:])
	}
	return dst
}

// TraversePinnedInto writes directly to the caller's ordinal slice. The caller
// pins the reader or overlay for the entire walk.
func TraversePinnedInto[T ~uint32](
	base *Reader,
	delta *DeltaOverlay,
	seeds []uint32,
	maxHops int,
	dir Direction,
	filter EdgeFilter,
	scratch *TraverseScratch,
	dst []T,
) []T {
	if delta != nil {
		base = delta.base
	}
	n := base.nodeCount(delta)
	if n == 0 || maxHops < 0 || len(seeds) == 0 {
		return dst
	}
	if dir == 0 {
		dir = DirOut
	}
	if scratch == nil {
		scratch = &TraverseScratch{}
	}
	epoch := scratch.nextEpoch(n)
	visited := scratch.visited
	startLen := len(dst)
	head := startLen
	filterZero := filter.IsZero()

	for _, s := range seeds {
		if s >= n || visited[s] == epoch {
			continue
		}
		visited[s] = epoch
		dst = append(dst, T(s))
	}

	// Fast path: sealed CSR, single direction, unfiltered.
	if delta == nil && base != nil && filterZero && (dir == DirOut || dir == DirIn) {
		var offsets []uint64
		var edgesAll []CSREdge
		if dir == DirOut {
			offsets = base.outOffsets
			edgesAll = base.outEdges
		} else {
			offsets = base.inOffsets
			edgesAll = base.inEdges
		}
		if len(offsets) == 0 {
			return dst
		}
		baseNodeCount := base.header.NodeCount
		vis := visited[:n]
		// Every valid seed added above is distinct and already marked visited,
		// so at most n - addedSeeds more nodes can ever be appended.
		addedSeeds := len(dst) - startLen
		if cap(dst)-len(dst) >= int(n)-addedSeeds {
			w := len(dst)
			buf := dst[:cap(dst)]
			for hop := 0; hop < maxHops && head < w; hop++ {
				levelEnd := w
				for head < levelEnd {
					u := uint32(buf[head])
					head++
					if u >= baseNodeCount {
						continue
					}
					off := offsets[u : u+2]
					edges := edgesAll[off[0]:off[1]]
					for i := range edges {
						v := edges[i].Target
						if vis[v] != epoch {
							vis[v] = epoch
							buf[w] = T(v)
							w++
						}
					}
				}
			}
			return buf[:w]
		}
		for hop := 0; hop < maxHops && head < len(dst); hop++ {
			levelEnd := len(dst)
			for head < levelEnd {
				u := uint32(dst[head])
				head++
				if u >= baseNodeCount {
					continue
				}
				off := offsets[u : u+2]
				edges := edgesAll[off[0]:off[1]]
				for i := range edges {
					v := edges[i].Target
					if vis[v] != epoch {
						vis[v] = epoch
						dst = append(dst, T(v))
					}
				}
			}
		}
		return dst
	}

	for hop := 0; hop < maxHops && head < len(dst); hop++ {
		levelEnd := len(dst)
		for head < levelEnd {
			u := uint32(dst[head])
			head++
			if dir&DirOut != 0 {
				if delta == nil || !delta.nodeHasDelta(u) {
					if base != nil && u < base.header.NodeCount && len(base.outOffsets) > 0 {
						edges := base.outEdges[base.outOffsets[u]:base.outOffsets[u+1]]
						if filterZero {
							for i := range edges {
								v := edges[i].Target
								if visited[v] != epoch {
									visited[v] = epoch
									dst = append(dst, T(v))
								}
							}
						} else {
							for i := range edges {
								e := edges[i]
								if filter.Matches(e) && visited[e.Target] != epoch {
									v := e.Target
									visited[v] = epoch
									dst = append(dst, T(v))
								}
							}
						}
					}
				} else {
					scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
					for i := range scratch.edgeBuf {
						v := scratch.edgeBuf[i].Target
						if v < n && visited[v] != epoch {
							visited[v] = epoch
							dst = append(dst, T(v))
						}
					}
				}
			}
			if dir&DirIn != 0 {
				if delta == nil || !delta.nodeHasDelta(u) {
					if base != nil && u < base.header.NodeCount && len(base.inOffsets) > 0 {
						edges := base.inEdges[base.inOffsets[u]:base.inOffsets[u+1]]
						if filterZero {
							for i := range edges {
								v := edges[i].Target
								if visited[v] != epoch {
									visited[v] = epoch
									dst = append(dst, T(v))
								}
							}
						} else {
							for i := range edges {
								e := edges[i]
								if filter.Matches(e) && visited[e.Target] != epoch {
									v := e.Target
									visited[v] = epoch
									dst = append(dst, T(v))
								}
							}
						}
					}
				} else {
					scratch.edgeBuf = delta.inEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
					for i := range scratch.edgeBuf {
						v := scratch.edgeBuf[i].Target
						if v < n && visited[v] != epoch {
							visited[v] = epoch
							dst = append(dst, T(v))
						}
					}
				}
			}
		}
	}
	return dst
}
