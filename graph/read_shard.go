package graph

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// ReadOperation identifies an optional graph read on the expansion stream.
// Custom transports must preserve the operation when forwarding a request.
type ReadOperation uint8

const (
	readEdges ReadOperation = iota
	readCount
	readHash
	readMeta
	readSpan
	readContains
	readWidth
	readCold
	readHyper
	readPayload
	// ReadBulkEdges requests up to 16,384 adjacency words on upgraded peers.
	ReadBulkEdges
	// ReadScanEdges permits a larger, optionally compressed response.
	ReadScanEdges
)

// ErrMissingView means that an adjacency-only shard cannot answer a
// metadata request. Its adjacency stream remains usable.
var ErrMissingView = errors.New("graph: shard requires a complete graph view")

// NewViewTraversalShard adds metadata and payload reads to an owned range.
// The caller keeps a complete immutable view open throughout serving.
// Sealed readers serve rows directly. Other views copy the owned adjacency.
func NewViewTraversalShard(v Analyzer, start, end NodeID) (*TraversalShard, error) {
	if vr, ok := v.(*VGraphReader); ok {
		return NewReaderTraversalShard(vr, start, end)
	}
	s, err := NewTraversalShard(v, start, end)
	if err != nil {
		return nil, err
	}
	s.view = v
	return s, nil
}

func (s *TraversalShard) read(q *Expansion, p *ExpansionPage) error {
	if s.view == nil {
		return ErrMissingView
	}
	closed, _ := s.view.(interface{ Closed() bool })
	if closed != nil && closed.Closed() {
		return ErrTraversalRange
	}
	if err := s.readView(q, p); err != nil {
		return err
	}
	if closed != nil && closed.Closed() {
		return ErrTraversalRange
	}
	return nil
}

// Global requests use the full generation. Node requests must address a
// row in the owning interval. A missing value is an empty successful page.
func (s *TraversalShard) readView(q *Expansion, p *ExpansionPage) error {
	id := q.Sources[0]
	if q.Operation != readContains && len(q.Sources) != 1 {
		return ErrExpansion
	}
	switch q.Operation {
	case readHash:
		if v, ok := s.view.LookupByHash(q.Skip); ok {
			p.IDs = append(p.IDs, v)
		}
		return nil
	case readCount:
		n := s.view.EdgeCount()
		p.IDs = append(p.IDs, NodeID(n), NodeID(n>>32))
		return nil
	case readSpan:
		if sp, ok := s.view.Span(SpanID(id)); ok {
			p.IDs = append(p.IDs, NodeID(sp.DocOrd), NodeID(sp.StartByte), NodeID(sp.EndByte), NodeID(sp.Flags))
		}
		return nil
	case readWidth:
		if id > 255 {
			return ErrExpansion
		}
		p.IDs = append(p.IDs, NodeID(s.view.PayloadWidth(EdgeType(id))))
		return nil
	}
	if id < s.owned.Start || id >= s.owned.End {
		return ErrTraversalRange
	}
	switch q.Operation {
	case readMeta:
		if m, ok := s.view.NodeMeta(id); ok {
			tr := m.Tree
			p.IDs = append(p.IDs, NodeID(m.KeyHash), NodeID(m.KeyHash>>32), NodeID(m.ScopeMask), NodeID(m.FromDay), NodeID(m.ToDay), NodeID(m.Flags), NodeID(m.Kind), tr.Parent, tr.SubtreeEnd, NodeID(tr.DocSpanStart), NodeID(tr.DocSpanCount))
		}
	case readContains:
		for _, v := range q.Sources[1:] {
			var bit NodeID
			if s.view.SubtreeContains(id, v) {
				bit = 1
			}
			p.IDs = append(p.IDs, bit)
		}
	case readCold, readHyper, readPayload:
		if s.reader != nil {
			if !s.reader.inner.Pin() {
				return ErrTraversalRange
			}
			defer s.reader.inner.Unpin()
		} else if p.aux == nil {
			p.aux = &pageAux{}
		}
		switch q.Operation {
		case readCold:
			var data []byte
			var ok bool
			if s.reader != nil {
				data, ok = s.reader.inner.RawColdRecord(uint32(id))
			} else {
				p.aux.cold, ok = s.view.ColdRecordInto(id, p.aux.cold[:0])
				data = p.aux.cold
			}
			if !ok {
				return nil
			}
			if q.Skip > uint64(len(data)) {
				return ErrExpansion
			}
			data = data[q.Skip:]
			n := min(len(data), 4*(expansionPage-1))
			p.IDs = appendBytes(p.IDs, data[:n])
			if n < len(data) {
				p.Next = q.Skip + uint64(n)
			}
		case readHyper:
			if s.reader != nil {
				row := s.reader.inner.RawHypers(uint32(id))
				if q.Skip > uint64(len(row)) {
					return ErrExpansion
				}
				for _, h := range row[q.Skip:] {
					if !p.appendHyper(fromVGraphHyper(h), q.Skip) {
						break
					}
				}
			} else {
				row := s.view.HyperByContextInto(id, HyperFilter{}, p.aux.hyper[:0])
				p.aux.hyper = row
				if q.Skip > uint64(len(row)) {
					return ErrExpansion
				}
				for _, h := range row[q.Skip:] {
					if !p.appendHyper(h, q.Skip) {
						break
					}
				}
			}
		case readPayload:
			return s.payload(q, p, id)
		}
	default:
		return ErrExpansion
	}
	return nil
}

func (p *ExpansionPage) appendHyper(h HyperTuple, skip uint64) bool {
	if len(p.IDs)+5 > expansionPage {
		p.Next = skip + uint64(len(p.IDs)/5)
		return false
	}
	p.IDs = append(p.IDs, h.Subject, h.Object, NodeID(h.Span), NodeID(h.FromDay), NodeID(h.Type)|NodeID(h.Role)<<8|NodeID(h.Flags)<<16)
	return true
}

func appendBytes(words []NodeID, data []byte) []NodeID {
	words = append(words, NodeID(len(data)))
	for len(data) > 0 {
		var w NodeID
		n := min(len(data), 4)
		for i, b := range data[:n] {
			w |= NodeID(b) << (8 * i)
		}
		words = append(words, w)
		data = data[n:]
	}
	return words
}

func (p *ExpansionPage) appendPayload(e Edge, b []byte) bool {
	if len(p.IDs)+5+(len(b)+3)/4 > expansionPage {
		return false
	}
	p.IDs = append(p.IDs, e.Target, NodeID(e.Span), NodeID(e.FromDay), NodeID(e.Type)|NodeID(e.Confidence)<<8|NodeID(e.Condition)<<16)
	p.IDs = appendBytes(p.IDs, b)
	return true
}

// Generic views expose payloads through a visitor. Reuse its bound callback
// across frames. Mapped readers below can seek directly to the next edge.
type pageAux struct {
	cold        []byte
	hyper       []HyperTuple
	page        *ExpansionPage
	skip, index uint64
	visit       func(Edge, []byte) bool
}

func (a *pageAux) collect(e Edge, b []byte) bool {
	if a.index >= a.skip && !a.page.appendPayload(e, b) {
		a.page.Next = a.index
		return false
	}
	a.index++
	return true
}

func (s *TraversalShard) payload(q *Expansion, p *ExpansionPage, id NodeID) error {
	if q.Direction != DirOut && q.Direction != DirIn {
		return ErrExpansion
	}
	if s.reader == nil {
		a := p.aux
		if a.visit == nil {
			a.visit = a.collect
		}
		a.page, a.skip, a.index = p, q.Skip, 0
		if q.Direction == DirOut {
			s.view.ForEachOutWithPayload(id, AllEdgeTypesMask(), UnknownDay, a.visit)
		} else {
			s.view.ForEachInWithPayload(id, AllEdgeTypesMask(), UnknownDay, a.visit)
		}
		a.page = nil
		if q.Skip > a.index {
			return ErrExpansion
		}
		return nil
	}
	r := s.reader.inner
	var row []vgraph.CSREdge
	var start uint64
	if q.Direction == DirIn {
		row = r.RawInEdges(uint32(id))
		start, _, _ = r.InEdgeRangeUnpinned(uint32(id))
	} else {
		row = r.RawOutEdges(uint32(id))
		start, _, _ = r.OutEdgeRangeUnpinned(uint32(id))
	}
	if q.Skip > uint64(len(row)) {
		return ErrExpansion
	}
	for i, e := range row[q.Skip:] {
		pos := q.Skip + uint64(i)
		var b []byte
		if q.Direction == DirOut {
			b, _ = r.RawOutEdgePayload(start + pos)
		} else {
			b, _ = r.RawInEdgePayload(start + pos)
		}
		if !p.appendPayload(fromVGraphEdge(e), b) {
			p.Next = pos
			break
		}
	}
	return nil
}
