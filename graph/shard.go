package graph

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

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
	// Details encodes each target as four words: target, span, day and
	// packed type (low byte), confidence and condition (upper 16 bits).
	Details bool
	// Operation defaults to adjacency expansion.
	Operation ReadOperation
}

// ExpansionPage carries matching target IDs in adjacency order. InvalidNodeID
// terminates each completed row, including empty rows. Next is the raw edge
// offset for an unfinished final row, or zero at a row boundary.
type ExpansionPage struct {
	IDs  []NodeID
	Next uint64
	aux  *pageAux
}

// validRows checks the shared adjacency framing after a consumer has
// counted delimiters. end is the word after the last complete row.
// A continuation counts scanned edges, including any removed by filtering.
func (p *ExpansionPage) validRows(rows, completed, end, words, stride int, skip uint64) bool {
	if completed > rows || len(p.IDs)-completed > words {
		return false
	}
	if p.Next == 0 {
		return completed != 0 && end == len(p.IDs)
	}
	if completed != 0 {
		skip = 0 // Skip belongs only to the first requested row.
	}
	if completed == rows || p.Next <= skip {
		return false
	}
	scanned := p.Next - skip
	return scanned >= uint64((len(p.IDs)-end)/stride) &&
		scanned <= uint64((words-(end-completed))/stride)
}

// Expander serves one immutable range. Expand must not retain either argument.
// TraversalClient sends these requests over a dedicated stream.
type Expander interface {
	Expand(*Expansion, *ExpansionPage) error
}

const (
	expansionBatch = 512
	expansionPage  = 1024
	bulkPage       = 16 * expansionPage
	scanPage       = 4 * bulkPage
)

var (
	ErrTraversalRange = errors.New("graph: invalid or stale traversal range")
	ErrExpansion      = errors.New("graph: invalid adjacency batch or page")
)

// TraversalShard serves incoming and outgoing rows from either a private
// adjacency copy or a borrowed immutable VGraphReader.
type TraversalShard struct {
	owned   TraversalRange
	offsets []uint64 // outgoing start, incoming start, next outgoing start
	edges   []vgraph.CSREdge
	reader  *VGraphReader
	view    Analyzer
}

// NewReaderTraversalShard serves a range directly from a sealed reader.
// OpenVGraph uses a file mapping on supported systems. Keep the reader open
// until serving stops. Every expansion pins it independently.
func NewReaderTraversalShard(v *VGraphReader, start, end NodeID) (*TraversalShard, error) {
	if v == nil || v.inner == nil || v.Closed() || start >= end || uint32(end) > v.NodeCount() {
		return nil, ErrTraversalRange
	}
	return &TraversalShard{owned: TraversalRange{v.Generation(), start, end}, reader: v, view: v}, nil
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
	closed, _ := v.(interface{ Closed() bool })
	if closed != nil && closed.Closed() {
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
	if closed != nil && closed.Closed() || v.Generation() != s.owned.Generation || v.NodeCount() != count {
		return nil, ErrTraversalRange
	}
	return s, nil
}

func (s *TraversalShard) appendRow(row []Edge, count uint32) error {
	for _, e := range row {
		if uint32(e.Target) >= count {
			return ErrInvalidNodeID
		}
		s.edges = append(s.edges, toVGraphEdge(e))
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
	if q.Operation != readEdges && q.Operation != ReadBulkEdges && q.Operation != ReadScanEdges {
		return s.read(q, p)
	}
	if s.reader != nil {
		if !s.reader.inner.Pin() {
			return ErrTraversalRange
		}
		defer s.reader.inner.Unpin()
	}
	budget := q.pageWords()
	if q.Details {
		budget /= 4
	}
	skip := q.Skip
	for _, id := range q.Sources {
		if id < s.owned.Start || id >= s.owned.End {
			return ErrTraversalRange
		}
		var out, in []vgraph.CSREdge
		if s.reader != nil {
			if q.Direction != DirIn {
				out = s.reader.inner.RawOutEdges(uint32(id))
			}
			if q.Direction&DirIn != 0 {
				in = s.reader.inner.RawInEdges(uint32(id))
			}
		} else {
			i := 2 * int(id-s.owned.Start)
			out = s.edges[s.offsets[i]:s.offsets[i+1]]
			in = s.edges[s.offsets[i+1]:s.offsets[i+2]]
			if q.Direction == DirIn {
				out = nil
			}
			if q.Direction&DirIn == 0 {
				in = nil
			}
		}
		if skip > uint64(len(out))+uint64(len(in)) {
			return ErrExpansion
		}
		scanned := skip
		row := out
		for side := 0; side < 2; side++ {
			if side == 1 {
				row = in
			}
			if skip >= uint64(len(row)) {
				skip -= uint64(len(row))
				continue
			}
			row = row[skip:]
			skip = 0
			take := min(len(row), budget)
			if !q.Details && q.Filter == (EdgeFilter{}) {
				if take >= 32 {
					p.IDs = appendTargets(p.IDs, row[:take])
				} else {
					for _, e := range row[:take] {
						p.IDs = append(p.IDs, NodeID(e.Target))
					}
				}
			} else {
				for _, e := range row[:take] {
					if !q.Filter.Matches(fromVGraphEdge(e)) {
						continue
					}
					p.IDs = append(p.IDs, NodeID(e.Target))
					if q.Details {
						p.IDs = append(p.IDs, NodeID(e.Span), NodeID(e.FromDay), NodeID(e.Type)|NodeID(e.Conf)<<8|NodeID(e.Cond)<<16)
					}
				}
			}
			scanned += uint64(take)
			budget -= take
			if take < len(row) {
				p.Next = scanned
				return nil
			}
		}
		p.IDs = append(p.IDs, InvalidNodeID)
		skip = 0
		if budget == 0 {
			break
		}
	}
	return nil
}

func (q *Expansion) pageWords() int {
	if q.Operation == ReadScanEdges {
		return scanPage
	}
	if q.Operation == ReadBulkEdges {
		return bulkPage
	}
	return expansionPage
}
