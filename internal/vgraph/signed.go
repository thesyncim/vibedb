package vgraph

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

// SignedNode records the deterministic positive-cluster assignment of one node
// under Davis clusterability decomposition.
type SignedNode struct {
	Node             uint32
	CompID           uint32
	HasContradiction bool
	_                [3]byte
}

// SignedComponent summarizes one maximal positive-connected (+)-cluster in
// Davis clusterability decomposition. RootNode is the smallest NodeID in the
// cluster.
type SignedComponent struct {
	ID                 uint32
	RootNode           uint32
	Size               uint32
	ContradictionCount uint32
	HasContradiction   bool
	_                  [3]byte
}

// SignedNegativeEdge records one negative (-) edge in the induced subgraph,
// classified as either an inter-cluster conflict (CompSrc != CompDst) or an
// intra-cluster internal contradiction (CompSrc == CompDst).
type SignedNegativeEdge struct {
	Src      uint32
	Dst      uint32
	Span     uint32
	FromDay  int32
	CompSrc  uint32
	CompDst  uint32
	EdgeType uint8
	_        [3]byte
}

// SignedResult holds the zero-allocation Davis clusterability decomposition
// returned by SignedComponentsInto.
//
// All slices are backed by the caller's SignedScratch (capped with 3-index
// bounds) and remain valid until the next SignedComponentsInto call reusing
// that scratch.
type SignedResult struct {
	// Nodes lists every unique input node in ascending NodeID order with its
	// assigned (+)-cluster CompID.
	Nodes []SignedNode

	// Components lists all maximal (+)-clusters in ascending RootNode order
	// (CompID = 0..len(Components)-1).
	Components []SignedComponent

	// Conflicts lists every inter-cluster negative edge (CompSrc != CompDst),
	// representing clean multi-camp opposition (2-way, 3-way, or k-way splits).
	Conflicts []SignedNegativeEdge

	// InternalContradictions lists every intra-cluster negative edge
	// (CompSrc == CompDst), witnessing a cycle with exactly one negative edge
	// (violation of Davis clusterability).
	InternalContradictions []SignedNegativeEdge

	// ContradictoryCount is the number of (+)-clusters containing at least one
	// intra-cluster negative edge.
	ContradictoryCount uint32
}

// Clusterable reports whether the induced signed subgraph is Davis-clusterable
// (zero intra-cluster internal contradictions).
func (r SignedResult) Clusterable() bool {
	return len(r.InternalContradictions) == 0
}

type pendingNegEdge struct {
	ui       uint32
	vi       uint32
	src      uint32
	dst      uint32
	span     uint32
	fromDay  int32
	edgeType uint8
	_        [3]byte
}

// SignedScratch holds reusable sparse working memory for SignedComponentsInto.
// Reset clears only the touched hash buckets (O(|nodes|), never O(N)),
// guaranteeing 0 B/op and 0 allocs/op after Grow/PrepareWithEdgeCap independent
// of N.
//
// By default (FixedCapacity == false), SignedComponentsInto automatically grows
// scratch to fit any number of input nodes and negative edges with zero silent
// truncation. When FixedCapacity is true, ANY node, negative-edge, conflict,
// contradiction, or delta edge-buffer overflow returns ErrScratchTooSmall
// without dynamically growing any slice.
type SignedScratch struct {
	// FixedCapacity, when true, forbids dynamic buffer growth of all internal
	// slices (node tables, pendingNeg, outConflicts, outContradictions, and
	// delta edgeBuf) during SignedComponentsInto and returns ErrScratchTooSmall
	// if any buffer would exceed its pre-sized capacity.
	FixedCapacity bool

	// TypeClass optionally maps every uint8 edge type (0..255) to a class bit
	// index in [0, 63] tested against posEdgeMask and negEdgeMask. Values >= 64
	// exclude that edge type. When nil, posEdgeMask and negEdgeMask are tested
	// directly against CSREdge.Type (0..63).
	TypeClass *[256]uint8

	buckets        []uint32
	touchedBuckets []uint32
	nodes          []uint32
	parent         []uint32
	rank           []uint8
	rootCompID     []uint32
	localCompID    []uint32
	pathBuf        []uint32
	edgeBuf        []CSREdge
	pendingNeg     []pendingNegEdge

	outNodes          []SignedNode
	outComps          []SignedComponent
	outConflicts      []SignedNegativeEdge
	outContradictions []SignedNegativeEdge
}

// Capacity returns the number of nodes s can currently process without growing
// its per-node working arrays.
func (s *SignedScratch) Capacity() int {
	if s == nil {
		return 0
	}
	return cap(s.parent)
}

// EdgeCapacity returns the number of negative edges s can currently buffer and
// classify without dynamically growing pendingNeg, outConflicts, or
// outContradictions.
func (s *SignedScratch) EdgeCapacity() int {
	if s == nil {
		return 0
	}
	return min(cap(s.pendingNeg), min(cap(s.outConflicts), cap(s.outContradictions)))
}

// PrepareWithEdgeCap pre-sizes all node buffers for at least nodesCap distinct
// nodes and all negative-edge / delta-edge buffers for at least negEdgesCap
// negative edges (and edgeBuf >= max(256, negEdgesCap)) so SignedComponentsInto
// performs zero heap allocations and never returns ErrScratchTooSmall within
// those bounds when FixedCapacity is true. Never truncates.
func (s *SignedScratch) PrepareWithEdgeCap(nodesCap, negEdgesCap int) {
	if nodesCap < 64 {
		nodesCap = 64
	}
	if negEdgesCap < 64 {
		negEdgesCap = 64
	}
	edgeCap := max(256, negEdgesCap)
	bCap := nextPow2Int(nodesCap * 3)
	if len(s.buckets) < bCap {
		s.buckets = make([]uint32, bCap)
	}
	if cap(s.touchedBuckets) < nodesCap {
		s.touchedBuckets = make([]uint32, 0, nodesCap)
	}
	if cap(s.nodes) < nodesCap {
		s.nodes = make([]uint32, 0, nodesCap)
	}
	if cap(s.parent) < nodesCap {
		s.parent = make([]uint32, nodesCap)
		s.rank = make([]uint8, nodesCap)
		s.rootCompID = make([]uint32, nodesCap)
		s.localCompID = make([]uint32, nodesCap)
	}
	if cap(s.pathBuf) < 64 {
		s.pathBuf = make([]uint32, 0, 64)
	}
	if cap(s.edgeBuf) < edgeCap {
		s.edgeBuf = make([]CSREdge, 0, edgeCap)
	}
	if cap(s.pendingNeg) < negEdgesCap {
		s.pendingNeg = make([]pendingNegEdge, 0, negEdgesCap)
	}
	if cap(s.outNodes) < nodesCap {
		s.outNodes = make([]SignedNode, 0, nodesCap)
	}
	if cap(s.outComps) < nodesCap {
		s.outComps = make([]SignedComponent, 0, nodesCap)
	}
	if cap(s.outConflicts) < negEdgesCap {
		s.outConflicts = make([]SignedNegativeEdge, 0, negEdgesCap)
	}
	if cap(s.outContradictions) < negEdgesCap {
		s.outContradictions = make([]SignedNegativeEdge, 0, negEdgesCap)
	}
}

// Grow ensures all internal working buffers can hold at least n distinct nodes
// and at least max(64, n) negative edges (and edgeBuf >= max(256, n)) without
// dynamic resizing during SignedComponentsInto. Never truncates. For workloads
// with more negative edges than nodes, call PrepareWithEdgeCap.
func (s *SignedScratch) Grow(n int) {
	s.PrepareWithEdgeCap(n, n)
}

// Prepare pre-sizes sparse scratch buffers for induced subgraphs of up to
// expectedNodes distinct nodes with zero heap allocations. Equivalent to Grow.
func (s *SignedScratch) Prepare(expectedNodes int) {
	s.Grow(expectedNodes)
}

func (s *SignedScratch) clearBuckets() {
	buckets := s.buckets
	for _, bi := range s.touchedBuckets {
		buckets[bi] = 0
	}
	s.touchedBuckets = s.touchedBuckets[:0]
}

func (s *SignedScratch) lookupNode(node uint32) (uint32, bool) {
	buckets := s.buckets
	mask := uint32(len(buckets) - 1)
	h := idxutil.Mix32(node) & mask
	for {
		bi := buckets[h]
		if bi == 0 {
			return 0, false
		}
		idx := bi - 1
		if s.nodes[idx] == node {
			return idx, true
		}
		h = (h + 1) & mask
	}
}

func (s *SignedScratch) find(x uint32) uint32 {
	parent := s.parent
	path := s.pathBuf[:0]
	cur := x
	for parent[cur] != cur {
		path = append(path, cur)
		cur = parent[cur]
	}
	root := cur
	for i := range path {
		parent[path[i]] = root
	}
	s.pathBuf = path[:0]
	return root
}

// SignedComponentsInto computes the Davis clusterability decomposition over the
// induced subgraph on nodes as of calendar day asOf.
//
// Edges whose Type (0..63, or mapped class via scratch.TypeClass for all 256
// uint8 types) has its bit set in posEdgeMask union endpoints into positive
// (+)-clusters. Edges whose Type (or mapped class) has its bit set in
// negEdgeMask are classified against the resulting (+)-clusters into:
//   - Conflicts: inter-cluster negative edges (CompSrc != CompDst), supporting
//     arbitrary k-way splits (2-camp, 3-camp, ...), and
//   - InternalContradictions: intra-cluster negative edges (CompSrc == CompDst),
//     identifying direct contradictions inside a single (+)-cluster.
//
// Component IDs are assigned deterministically in ascending order of each
// cluster's minimum NodeID. When scratch.FixedCapacity is false (default),
// scratch grows automatically to hold all input nodes and negative edges with
// zero truncation. When scratch.FixedCapacity is true, exceeding any pre-sized
// node, negative-edge, conflict, contradiction, or delta edge-buffer capacity
// returns ErrScratchTooSmall without dynamic allocation.
//
// With a prepared/grown SignedScratch, this allocates 0 B/op and 0 heap mallocs.
func (r *Reader) SignedComponentsInto(
	nodes []uint32,
	posEdgeMask, negEdgeMask uint64,
	asOf int32,
	scratch *SignedScratch,
) (SignedResult, error) {
	if !r.Pin() {
		return SignedResult{}, ErrClosed
	}
	defer r.Unpin()
	return signedComponentsInto(r, nil, nodes, posEdgeMask, negEdgeMask, asOf, scratch, nil)
}

func signedComponentsInto(
	base *Reader,
	delta *DeltaOverlay,
	nodes []uint32,
	posEdgeMask, negEdgeMask uint64,
	asOf int32,
	scratch *SignedScratch,
	src PageSource,
) (SignedResult, error) {
	if (posEdgeMask & negEdgeMask) != 0 {
		return SignedResult{}, fmt.Errorf("%w: overlap mask=0x%x", ErrInvalidSignedMasks, posEdgeMask&negEdgeMask)
	}
	if len(nodes) == 0 {
		return SignedResult{}, nil
	}
	n := graphNodeCount(base, delta)
	if src != nil {
		n = src.NodeCount()
	}
	for _, id := range nodes {
		if id >= n {
			return SignedResult{}, fmt.Errorf("%w: node %d out of range [0, %d)", ErrInvalidNodeID, id, n)
		}
	}

	if scratch == nil {
		scratch = &SignedScratch{}
	}
	if len(scratch.touchedBuckets) > 0 {
		scratch.clearBuckets()
	}

	if scratch.FixedCapacity {
		if len(nodes) > scratch.Capacity() ||
			len(scratch.buckets) < nextPow2Int(max(64, len(nodes)*3)) ||
			cap(scratch.nodes) < len(nodes) ||
			cap(scratch.touchedBuckets) < len(nodes) ||
			cap(scratch.outNodes) < len(nodes) ||
			cap(scratch.outComps) < len(nodes) ||
			cap(scratch.pathBuf) < 64 {
			return SignedResult{}, fmt.Errorf("%w: need %d nodes, scratch capacity=%d",
				ErrScratchTooSmall, len(nodes), scratch.Capacity())
		}
	} else if len(nodes) > scratch.Capacity() || len(scratch.buckets) < nextPow2Int(max(64, len(nodes)*3)) {
		scratch.Grow(len(nodes))
	}

	// Copy, sort ascending, and deduplicate induced node set in-place.
	uniq := scratch.nodes[:0]
	uniq = append(uniq, nodes...)
	if len(uniq) > 1 {
		slices.Sort(uniq)
		w := 1
		for i := 1; i < len(uniq); i++ {
			if uniq[i] != uniq[w-1] {
				uniq[w] = uniq[i]
				w++
			}
		}
		uniq = uniq[:w]
	}
	scratch.nodes = uniq
	m := len(uniq)

	scratch.parent = scratch.parent[:m]
	scratch.rank = scratch.rank[:m]
	scratch.rootCompID = scratch.rootCompID[:m]
	scratch.localCompID = scratch.localCompID[:m]

	// Populate sparse open-addressing map NodeID -> localIdx+1 and init DSU.
	buckets := scratch.buckets
	mask := uint32(len(buckets) - 1)
	touched := scratch.touchedBuckets[:0]
	parent := scratch.parent
	rank := scratch.rank
	rootCompID := scratch.rootCompID

	for i := range m {
		id := uniq[i]
		h := idxutil.Mix32(id) & mask
		for buckets[h] != 0 {
			h = (h + 1) & mask
		}
		buckets[h] = uint32(i) + 1
		touched = append(touched, h)

		parent[i] = uint32(i)
		rank[i] = 0
		rootCompID[i] = InvalidNodeID
	}
	scratch.touchedBuckets = touched

	// Single CSR pass over induced subgraph:
	//   - Positive edges (posEdgeMask) union endpoints immediately.
	//   - Negative edges (negEdgeMask) are buffered for O(1) cluster classification.
	pendingNeg := scratch.pendingNeg[:0]
	combinedMask := posEdgeMask | negEdgeMask
	typeClass := scratch.TypeClass
	fixedCap := scratch.FixedCapacity

	if combinedMask != 0 {
		var outOffsets []uint64
		var outEdges []CSREdge
		var baseNodeCount uint32
		if base != nil {
			outOffsets = base.outOffsets
			outEdges = base.outEdges
			baseNodeCount = base.header.NodeCount
		}

		for ui := uint32(0); ui < uint32(m); ui++ {
			u := uniq[ui]
			var edges []CSREdge
			var skip uint64
			for {
				if src != nil {
					var err error
					edges, skip, err = src.Page(u, DirOut, skip)
					if err != nil {
						scratch.clearBuckets()
						scratch.pendingNeg = pendingNeg[:0]
						return SignedResult{}, err
					}
				} else if delta == nil || !delta.nodeHasDelta(u) {
					if u < baseNodeCount && len(outOffsets) > 0 {
						edges = outEdges[outOffsets[u]:outOffsets[u+1]]
					}
				} else {
					if fixedCap {
						if deg := delta.liveOutDeg.get(u); deg > uint64(cap(scratch.edgeBuf)) {
							scratch.clearBuckets()
							scratch.pendingNeg = pendingNeg[:0]
							return SignedResult{}, fmt.Errorf("%w: node %d out-degree %d exceeds edge buffer capacity %d",
								ErrScratchTooSmall, u, deg, cap(scratch.edgeBuf))
						}
					}
					scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, EdgeFilter{}, scratch.edgeBuf[:0])
					edges = scratch.edgeBuf
				}
				for i := range edges {
					e := edges[i]
					cls := e.Type
					if typeClass != nil {
						cls = typeClass[e.Type]
					}
					if cls >= 64 {
						continue
					}
					bit := uint64(1) << cls
					if (combinedMask & bit) == 0 {
						continue
					}
					if asOf != UnknownDay && e.FromDay != UnknownDay && e.FromDay > asOf {
						continue
					}
					vi, ok := scratch.lookupNode(e.Target)
					if !ok {
						continue
					}
					if (posEdgeMask & bit) != 0 {
						ru := scratch.find(ui)
						rv := scratch.find(vi)
						if ru != rv {
							if rank[ru] < rank[rv] {
								parent[ru] = rv
							} else {
								parent[rv] = ru
								if rank[ru] == rank[rv] {
									rank[ru]++
								}
							}
						}
					} else {
						if fixedCap && len(pendingNeg) == cap(pendingNeg) {
							scratch.clearBuckets()
							scratch.pendingNeg = pendingNeg[:0]
							return SignedResult{}, fmt.Errorf("%w: negative edges exceed capacity %d",
								ErrScratchTooSmall, cap(pendingNeg))
						}
						pendingNeg = append(pendingNeg, pendingNegEdge{
							ui:       ui,
							vi:       vi,
							src:      u,
							dst:      e.Target,
							span:     e.Span,
							fromDay:  e.FromDay,
							edgeType: e.Type,
						})
					}
				}
				if skip == 0 {
					break
				}
			}
		}
	}

	// Assign deterministic (+)-cluster IDs in ascending RootNode order.
	outComps := scratch.outComps[:0]
	localCompID := scratch.localCompID
	for i := uint32(0); i < uint32(m); i++ {
		root := scratch.find(i)
		cid := rootCompID[root]
		if cid == InvalidNodeID {
			cid = uint32(len(outComps))
			rootCompID[root] = cid
			outComps = append(outComps, SignedComponent{
				ID:       cid,
				RootNode: uniq[i],
			})
		}
		localCompID[i] = cid
		outComps[cid].Size++
	}

	// Classify negative edges into inter-cluster Conflicts vs intra-cluster InternalContradictions.
	outConflicts := scratch.outConflicts[:0]
	outContradictions := scratch.outContradictions[:0]
	var contradictoryCount uint32

	for i := range pendingNeg {
		pe := pendingNeg[i]
		cU := localCompID[pe.ui]
		cV := localCompID[pe.vi]
		ne := SignedNegativeEdge{
			Src:      pe.src,
			Dst:      pe.dst,
			Span:     pe.span,
			FromDay:  pe.fromDay,
			CompSrc:  cU,
			CompDst:  cV,
			EdgeType: pe.edgeType,
		}
		if cU != cV {
			if fixedCap && len(outConflicts) == cap(outConflicts) {
				scratch.clearBuckets()
				scratch.pendingNeg = pendingNeg[:0]
				return SignedResult{}, fmt.Errorf("%w: conflict edges exceed capacity %d",
					ErrScratchTooSmall, cap(outConflicts))
			}
			outConflicts = append(outConflicts, ne)
		} else {
			if fixedCap && len(outContradictions) == cap(outContradictions) {
				scratch.clearBuckets()
				scratch.pendingNeg = pendingNeg[:0]
				return SignedResult{}, fmt.Errorf("%w: contradiction edges exceed capacity %d",
					ErrScratchTooSmall, cap(outContradictions))
			}
			outContradictions = append(outContradictions, ne)
			comp := &outComps[cU]
			if !comp.HasContradiction {
				comp.HasContradiction = true
				contradictoryCount++
			}
			comp.ContradictionCount++
		}
	}

	outNodes := scratch.outNodes[:0]
	for i := range m {
		cid := localCompID[i]
		outNodes = append(outNodes, SignedNode{
			Node:             uniq[i],
			CompID:           cid,
			HasContradiction: outComps[cid].HasContradiction,
		})
	}

	// O(|nodes|) sparse hash bucket reset.
	scratch.clearBuckets()
	scratch.pendingNeg = pendingNeg[:0]
	scratch.outNodes = outNodes
	scratch.outComps = outComps
	scratch.outConflicts = outConflicts
	scratch.outContradictions = outContradictions

	return SignedResult{
		Nodes:                  outNodes[:len(outNodes):len(outNodes)],
		Components:             outComps[:len(outComps):len(outComps)],
		Conflicts:              outConflicts[:len(outConflicts):len(outConflicts)],
		InternalContradictions: outContradictions[:len(outContradictions):len(outContradictions)],
		ContradictoryCount:     contradictoryCount,
	}, nil
}
