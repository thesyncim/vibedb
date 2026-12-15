package graph

import "errors"

// A TraversalRange owns [Start, End) in one dense graph generation.
// Both directions retain global target IDs, including cross-shard edges.
type TraversalRange struct {
	Generation uint64
	Start, End NodeID
}

// Expansion requests one ordered batch of adjacency rows. Skip counts raw
// edges already scanned in the first row, before filtering.
type Expansion struct {
	Range     TraversalRange
	Sources   []NodeID
	Direction Direction
	Filter    EdgeFilter
	Skip      uint64
}

// ExpansionPage carries matching target IDs in adjacency order. InvalidNodeID
// terminates each completed row, including empty rows. Next is the raw edge
// offset for an unfinished final row, or zero at a row boundary.
type ExpansionPage struct {
	IDs  []NodeID
	Next uint64
}

// Expander serves one immutable range. Expand must not retain either argument.
// TraversalClient sends these requests over a dedicated stream.
type Expander interface {
	Expand(*Expansion, *ExpansionPage) error
}

const (
	expansionBatch = 512
	expansionPage  = 1024
)

var (
	ErrTraversalRange = errors.New("graph: invalid or stale traversal range")
	ErrExpansion      = errors.New("graph: invalid adjacency batch or page")
)

// TraversalShard holds the two adjacency indexes needed for typed BFS.
// It does not retain the source view, node metadata, spans or payloads.
type TraversalShard struct {
	owned   TraversalRange
	offsets []uint64 // outgoing start, incoming start, next outgoing start
	edges   []traversalEdge
}

type traversalEdge struct {
	target     NodeID
	day        Day
	kind       EdgeType
	confidence uint8
}

// TraversalSource provides adjacency rows in global ID order within a
// generation. A View satisfies it. A partitioned store only needs to supply
// rows in the requested interval, with the same per-row order as the graph.
// NodeCount reports the global size. Incoming targets are predecessor IDs.
type TraversalSource interface {
	Generation() uint64
	NodeCount() uint32
	OutEdgesInto(NodeID, EdgeFilter, []Edge) []Edge
	InEdgesInto(NodeID, EdgeFilter, []Edge) []Edge
}

// NewTraversalShard copies the specified rows from a pinned, immutable view.
// Keep the view open for the duration of construction only.
func NewTraversalShard(v TraversalSource, start, end NodeID) (*TraversalShard, error) {
	if v == nil || start >= end || uint32(end) > v.NodeCount() || uint64(end-start)*2+1 > uint64(^uint(0)>>1) {
		return nil, ErrTraversalRange
	}
	s := &TraversalShard{owned: TraversalRange{v.Generation(), start, end}, offsets: make([]uint64, 1, 2*int(end-start)+1)}
	count := v.NodeCount()
	var buf []Edge
	for id := start; id < end; id++ {
		buf = v.OutEdgesInto(id, EdgeFilter{}, buf[:0])
		if err := s.appendRow(buf, count); err != nil {
			return nil, err
		}
		buf = v.InEdgesInto(id, EdgeFilter{}, buf[:0])
		if err := s.appendRow(buf, count); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *TraversalShard) appendRow(row []Edge, count uint32) error {
	for _, e := range row {
		if uint32(e.Target) >= count {
			return ErrInvalidNodeID
		}
		s.edges = append(s.edges, traversalEdge{e.Target, e.FromDay, e.Type, e.Confidence})
	}
	s.offsets = append(s.offsets, uint64(len(s.edges)))
	return nil
}

// Range returns the immutable generation and ordinal interval served by s.
func (s *TraversalShard) Range() TraversalRange { return s.owned }

// Expand scans at most one page of raw edges. A selective filter can
// therefore return an empty page with a nonzero continuation offset.
func (s *TraversalShard) Expand(q *Expansion, p *ExpansionPage) error {
	if q.Range != s.owned {
		return ErrTraversalRange
	}
	if len(q.Sources) == 0 || len(q.Sources) > expansionBatch || q.Direction & ^DirBoth != 0 {
		return ErrExpansion
	}
	p.IDs = p.IDs[:0]
	p.Next = 0
	budget := expansionPage
	skip := q.Skip
	for _, id := range q.Sources {
		if id < s.owned.Start || id >= s.owned.End {
			return ErrTraversalRange
		}
		i := 2 * int(id-s.owned.Start)
		lo, hi := s.offsets[i], s.offsets[i+2]
		switch q.Direction {
		case 0, DirOut:
			hi = s.offsets[i+1]
		case DirIn:
			lo = s.offsets[i+1]
		}
		if skip > hi-lo {
			return ErrExpansion
		}
		row := s.edges[lo+skip : hi]
		take := min(len(row), budget)
		if q.Filter == (EdgeFilter{}) {
			for _, e := range row[:take] {
				p.IDs = append(p.IDs, e.target)
			}
		} else {
			for _, e := range row[:take] {
				if q.Filter.Matches(Edge{Type: e.kind, Confidence: e.confidence, FromDay: e.day}) {
					p.IDs = append(p.IDs, e.target)
				}
			}
		}
		if take < len(row) {
			p.Next = skip + uint64(take)
			return nil
		}
		p.IDs = append(p.IDs, InvalidNodeID)
		skip = 0
		budget -= take
		if budget == 0 {
			break
		}
	}
	return nil
}
