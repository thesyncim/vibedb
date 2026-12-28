package graph

import "github.com/thesyncim/vibedb/internal/vgraph"

// SignedNode records the deterministic positive-cluster assignment of one node
// under Davis clusterability decomposition.
type SignedNode struct {
	Node             NodeID
	CompID           uint32
	HasContradiction bool
}

// SignedComponent summarizes one maximal positive-connected (+)-cluster under
// Davis clusterability decomposition.
type SignedComponent struct {
	ID                 uint32
	RootNode           NodeID
	Size               uint32
	ContradictionCount uint32
	HasContradiction   bool
}

// SignedNegativeEdge records one negative (-) edge within the induced subgraph,
// classified as either an inter-cluster conflict (CompSrc != CompDst) or an
// intra-cluster internal contradiction (CompSrc == CompDst).
type SignedNegativeEdge struct {
	Src      NodeID
	Dst      NodeID
	Span     SpanID
	FromDay  Day
	CompSrc  uint32
	CompDst  uint32
	EdgeType EdgeType
}

// SignedResult holds the zero-allocation Davis clusterability decomposition
// returned by SignedComponentsInto. All slices are backed by the caller's
// SignedScratch and remain valid until the next SignedComponentsInto call
// reusing that scratch.
type SignedResult struct {
	Nodes                  []SignedNode
	Components             []SignedComponent
	Conflicts              []SignedNegativeEdge
	InternalContradictions []SignedNegativeEdge
	ContradictoryCount     uint32
}

// Clusterable reports whether the induced signed subgraph is Davis-clusterable
// (zero intra-cluster internal contradictions).
func (r SignedResult) Clusterable() bool {
	return len(r.InternalContradictions) == 0
}

// SignedScratch holds reusable sparse working memory for SignedComponentsInto.
// When FixedCapacity is true, exceeding any pre-sized node or negative-edge
// buffer capacity returns ErrScratchTooSmall instead of growing dynamically.
type SignedScratch struct {
	remote        *graphPages
	FixedCapacity bool

	// TypeClass optionally maps every uint8 EdgeType (0..255) to a class bit
	// index in [0, 63] tested against posEdgeMask and negEdgeMask. Values >= 64
	// exclude that edge type. When nil, masks test raw EdgeType values (0..63).
	TypeClass *[256]uint8

	inner             vgraph.SignedScratch
	nodeBuf           []uint32
	outNodes          []SignedNode
	outComps          []SignedComponent
	outConflicts      []SignedNegativeEdge
	outContradictions []SignedNegativeEdge
}

// Capacity returns the number of nodes s can currently process without growing.
func (s *SignedScratch) Capacity() int {
	if s == nil {
		return 0
	}
	return s.inner.Capacity()
}

// EdgeCapacity returns the number of negative edges s can currently buffer and
// classify without dynamically growing.
func (s *SignedScratch) EdgeCapacity() int {
	if s == nil {
		return 0
	}
	return min(s.inner.EdgeCapacity(), min(cap(s.outConflicts), cap(s.outContradictions)))
}

// PrepareWithEdgeCap pre-sizes all node buffers for at least nodesCap distinct
// nodes and all negative-edge / delta-edge buffers for at least negEdgesCap
// negative edges so SignedComponentsInto allocates 0 B/op and never hits
// ErrScratchTooSmall within those bounds when FixedCapacity is true.
func (s *SignedScratch) PrepareWithEdgeCap(nodesCap, negEdgesCap int) {
	s.inner.PrepareWithEdgeCap(nodesCap, negEdgesCap)
	if nodesCap < 64 {
		nodesCap = 64
	}
	if negEdgesCap < 64 {
		negEdgesCap = 64
	}
	if cap(s.nodeBuf) < nodesCap {
		s.nodeBuf = make([]uint32, 0, nodesCap)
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

// Grow pre-sizes all internal working buffers to hold at least n distinct nodes
// and at least max(64, n) negative edges without dynamic resizing during
// SignedComponentsInto.
func (s *SignedScratch) Grow(n int) {
	s.PrepareWithEdgeCap(n, n)
}

// Prepare pre-sizes sparse scratch buffers for expectedNodes distinct nodes.
// Equivalent to Grow.
func (s *SignedScratch) Prepare(expectedNodes int) {
	s.Grow(expectedNodes)
}

func (s *SignedScratch) configure(nodes int) bool {
	s.inner.FixedCapacity = s.FixedCapacity
	s.inner.TypeClass = s.TypeClass
	return !s.FixedCapacity || (nodes <= s.Capacity() && nodes <= cap(s.nodeBuf))
}

func runSignedComponents[R interface {
	SignedComponentsInto([]uint32, uint64, uint64, int32, *vgraph.SignedScratch) (vgraph.SignedResult, error)
}](inner R, nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	if scratch == nil {
		scratch = &SignedScratch{}
	}
	if !scratch.configure(len(nodes)) {
		return SignedResult{}, ErrScratchTooSmall
	}
	scratch.nodeBuf = copyNodeIDsToUint32(scratch.nodeBuf, nodes)
	raw, err := inner.SignedComponentsInto(
		scratch.nodeBuf, posEdgeMask, negEdgeMask, int32(asOf), &scratch.inner,
	)
	if err != nil {
		return SignedResult{}, err
	}
	return scratch.copyResult(raw)
}

// SignedComponentsInto runs Davis clusterability decomposition over the induced
// subgraph on nodes in r with zero allocations when scratch is pre-sized or reused.
func (r *VGraphReader) SignedComponentsInto(nodes []NodeID, posEdgeMask, negEdgeMask uint64, asOf Day, scratch *SignedScratch) (SignedResult, error) {
	if r == nil || r.inner == nil {
		return SignedResult{}, vgraph.ErrClosed
	}
	return runSignedComponents(r.inner, nodes, posEdgeMask, negEdgeMask, asOf, scratch)
}

func (scratch *SignedScratch) copyResult(raw vgraph.SignedResult) (SignedResult, error) {
	if scratch.FixedCapacity {
		if len(raw.Nodes) > cap(scratch.outNodes) ||
			len(raw.Components) > cap(scratch.outComps) ||
			len(raw.Conflicts) > cap(scratch.outConflicts) ||
			len(raw.InternalContradictions) > cap(scratch.outContradictions) {
			return SignedResult{}, ErrScratchTooSmall
		}
	}
	outNodes := scratch.outNodes[:0]
	for i := range raw.Nodes {
		rn := raw.Nodes[i]
		outNodes = append(outNodes, SignedNode{
			Node:             NodeID(rn.Node),
			CompID:           rn.CompID,
			HasContradiction: rn.HasContradiction,
		})
	}
	scratch.outNodes = outNodes

	outComps := scratch.outComps[:0]
	for i := range raw.Components {
		rc := raw.Components[i]
		outComps = append(outComps, SignedComponent{
			ID:                 rc.ID,
			RootNode:           NodeID(rc.RootNode),
			Size:               rc.Size,
			ContradictionCount: rc.ContradictionCount,
			HasContradiction:   rc.HasContradiction,
		})
	}
	scratch.outComps = outComps

	outConflicts := appendSignedEdges(scratch.outConflicts[:0], raw.Conflicts)
	scratch.outConflicts = outConflicts
	outContradictions := appendSignedEdges(scratch.outContradictions[:0], raw.InternalContradictions)
	scratch.outContradictions = outContradictions

	return SignedResult{
		Nodes:                  outNodes[:len(outNodes):len(outNodes)],
		Components:             outComps[:len(outComps):len(outComps)],
		Conflicts:              outConflicts[:len(outConflicts):len(outConflicts)],
		InternalContradictions: outContradictions[:len(outContradictions):len(outContradictions)],
		ContradictoryCount:     raw.ContradictoryCount,
	}, nil
}

func appendSignedEdges(dst []SignedNegativeEdge, src []vgraph.SignedNegativeEdge) []SignedNegativeEdge {
	for _, e := range src {
		dst = append(dst, SignedNegativeEdge{
			Src:      NodeID(e.Src),
			Dst:      NodeID(e.Dst),
			Span:     SpanID(e.Span),
			FromDay:  Day(e.FromDay),
			CompSrc:  e.CompSrc,
			CompDst:  e.CompDst,
			EdgeType: EdgeType(e.EdgeType),
		})
	}
	return dst
}
