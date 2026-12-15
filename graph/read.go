package graph

import "context"

// ReadScratch holds one worker's request and response. Use a separate
// scratch for nested calls, including from a payload callback.
type ReadScratch struct {
	q       Expansion
	p       ExpansionPage
	args    [expansionBatch]NodeID
	payload [MaxEdgePayloadWidth]byte
}

func (d *DistributedTraversal) Generation() uint64 { return d.generation }

func (d *DistributedTraversal) NodeCount() uint32 { return uint32(d.count) }

func (s *ReadScratch) read(ctx context.Context, d *DistributedTraversal, op ReadOperation, id NodeID, skip uint64, dir Direction, extra []NodeID) ([]NodeID, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.p.Next = 0
	if d.count == 0 {
		return nil, nil
	}
	owner := 0
	switch op {
	case readHash, readSpan, readWidth, readCount:
	default:
		if id >= d.count {
			return nil, nil
		}
		owner = d.owner(id)
	}
	rt := d.routes[owner]
	s.args[0] = id
	copy(s.args[1:], extra)
	s.q = Expansion{Range: rt.Range, Sources: s.args[:1+len(extra)], Skip: skip, Direction: dir, Operation: op}
	s.p.IDs, s.p.Next = s.p.IDs[:0], 0
	if err := rt.Client.Expand(&s.q, &s.p); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.p.IDs) > expansionPage {
		return nil, ErrExpansion
	}
	if s.p.Next != 0 && (op < readCold || s.p.Next <= skip || len(s.p.IDs) == 0) {
		return nil, ErrExpansion
	}
	return s.p.IDs, nil
}

func readScratch(s *ReadScratch) *ReadScratch {
	if s == nil {
		return &ReadScratch{}
	}
	return s
}

// EdgeCount reads the generation-wide count from its first complete view.
func (d *DistributedTraversal) EdgeCount(ctx context.Context, s *ReadScratch) (uint64, error) {
	words, err := readScratch(s).read(ctx, d, readCount, 0, 0, 0, nil)
	if err != nil || d.count == 0 {
		return 0, err
	}
	if len(words) != 2 {
		return 0, ErrExpansion
	}
	return uint64(words[0]) | uint64(words[1])<<32, nil
}

func (d *DistributedTraversal) LookupByHash(ctx context.Context, key uint64, s *ReadScratch) (NodeID, bool, error) {
	words, err := readScratch(s).read(ctx, d, readHash, 0, key, 0, nil)
	if err != nil || len(words) == 0 {
		return InvalidNodeID, false, err
	}
	if len(words) != 1 || words[0] >= d.count {
		return InvalidNodeID, false, ErrExpansion
	}
	return words[0], true, nil
}

func (d *DistributedTraversal) NodeMeta(ctx context.Context, id NodeID, s *ReadScratch) (NodeMeta, bool, error) {
	w, err := readScratch(s).read(ctx, d, readMeta, id, 0, 0, nil)
	if err != nil || len(w) == 0 {
		return NodeMeta{}, false, err
	}
	if len(w) != 11 || w[6] > 65535 || w[8] >= d.count {
		return NodeMeta{}, false, ErrExpansion
	}
	return NodeMeta{KeyHash: uint64(w[0]) | uint64(w[1])<<32, ID: id, ScopeMask: uint32(w[2]), FromDay: Day(w[3]), ToDay: Day(w[4]), Flags: uint32(w[5]), Kind: NodeKind(w[6]), Tree: TreeLink{Parent: w[7], SubtreeEnd: w[8], DocSpanStart: uint32(w[9]), DocSpanCount: uint32(w[10])}}, true, nil
}

func (d *DistributedTraversal) Span(ctx context.Context, id SpanID, s *ReadScratch) (Span, bool, error) {
	w, err := readScratch(s).read(ctx, d, readSpan, NodeID(id), 0, 0, nil)
	if err != nil || len(w) == 0 {
		return Span{}, false, err
	}
	if len(w) != 4 {
		return Span{}, false, ErrExpansion
	}
	return Span{DocOrd: uint32(w[0]), StartByte: uint32(w[1]), EndByte: uint32(w[2]), Flags: uint32(w[3])}, true, nil
}

func (d *DistributedTraversal) PayloadWidth(ctx context.Context, kind EdgeType, s *ReadScratch) (uint8, error) {
	w, err := readScratch(s).read(ctx, d, readWidth, NodeID(kind), 0, 0, nil)
	if err != nil || d.count == 0 {
		return 0, err
	}
	if len(w) != 1 || w[0] > NodeID(MaxEdgePayloadWidth) {
		return 0, ErrExpansion
	}
	return uint8(w[0]), nil
}

func unpackBytes(dst []byte, w []NodeID, n int) []byte {
	for i := range n {
		dst = append(dst, byte(w[i/4]>>(8*(i%4))))
	}
	return dst
}

func (d *DistributedTraversal) ColdRecordInto(ctx context.Context, id NodeID, s *ReadScratch, dst []byte) ([]byte, bool, error) {
	s = readScratch(s)
	prefix := dst
	var skip uint64
	for {
		w, err := s.read(ctx, d, readCold, id, skip, 0, nil)
		if err != nil {
			return prefix, false, err
		}
		if len(w) == 0 && skip == 0 {
			return dst, false, nil
		}
		if len(w) == 0 || w[0] > 4*(expansionPage-1) || len(w) != 1+(int(w[0])+3)/4 {
			return prefix, false, ErrExpansion
		}
		dst = unpackBytes(dst, w[1:], int(w[0]))
		if s.p.Next == 0 {
			return dst, true, nil
		}
		if s.p.Next != skip+uint64(w[0]) {
			return prefix, false, ErrExpansion
		}
		skip = s.p.Next
	}
}

func (d *DistributedTraversal) HyperByContextInto(ctx context.Context, id NodeID, f HyperFilter, s *ReadScratch, dst []HyperTuple) ([]HyperTuple, error) {
	s = readScratch(s)
	prefix := dst
	var skip uint64
	for {
		w, err := s.read(ctx, d, readHyper, id, skip, 0, nil)
		if err != nil {
			return prefix, err
		}
		if len(w)%5 != 0 {
			return prefix, ErrExpansion
		}
		for i := 0; i < len(w); i += 5 {
			if w[i] >= d.count || w[i+1] >= d.count {
				return prefix, ErrExpansion
			}
			h := HyperTuple{Context: id, Subject: w[i], Object: w[i+1], Span: SpanID(w[i+2]), FromDay: Day(w[i+3]), Type: EdgeType(w[i+4]), Role: uint8(w[i+4] >> 8), Flags: uint16(w[i+4] >> 16)}
			if f.Matches(h) {
				dst = append(dst, h)
			}
		}
		if s.p.Next == 0 {
			return dst, nil
		}
		if s.p.Next != skip+uint64(len(w)/5) {
			return prefix, ErrExpansion
		}
		skip = s.p.Next
	}
}

func decodeEdge(w []NodeID) Edge {
	return Edge{Target: w[0], Span: SpanID(w[1]), FromDay: Day(w[2]), Type: EdgeType(w[3]), Confidence: uint8(w[3] >> 8), Condition: uint16(w[3] >> 16)}
}

// ForEachOutWithPayload calls fn in row order. The payload is borrowed
// until fn returns. A transport failure may follow earlier callbacks.
func (d *DistributedTraversal) ForEachOutWithPayload(ctx context.Context, id NodeID, mask EdgeTypeMask, asOf Day, s *ReadScratch, fn func(Edge, []byte) bool) error {
	return d.visitPayload(ctx, id, DirOut, mask, asOf, readScratch(s), fn)
}

func (d *DistributedTraversal) ForEachInWithPayload(ctx context.Context, id NodeID, mask EdgeTypeMask, asOf Day, s *ReadScratch, fn func(Edge, []byte) bool) error {
	return d.visitPayload(ctx, id, DirIn, mask, asOf, readScratch(s), fn)
}

func (d *DistributedTraversal) visitPayload(ctx context.Context, id NodeID, dir Direction, mask EdgeTypeMask, day Day, s *ReadScratch, fn func(Edge, []byte) bool) error {
	if fn == nil || mask.IsZero() || id >= d.count {
		return ctx.Err()
	}
	var skip uint64
	for {
		w, err := s.read(ctx, d, readPayload, id, skip, dir, nil)
		if err != nil {
			return err
		}
		for len(w) > 0 {
			if len(w) < 5 || w[0] >= d.count || w[4] > NodeID(MaxEdgePayloadWidth) {
				return ErrExpansion
			}
			n := int(w[4])
			length := 5 + (n+3)/4
			if len(w) < length {
				return ErrExpansion
			}
			e := decodeEdge(w)
			if mask.Has(e.Type) && (day == UnknownDay || e.FromDay == UnknownDay || e.FromDay <= day) {
				var payload []byte
				if n > 0 {
					payload = unpackBytes(s.payload[:0:n], w[5:], n)
				}
				if !fn(e, payload) {
					return nil
				}
			}
			w = w[length:]
			skip++
		}
		if s.p.Next == 0 {
			return nil
		}
		if s.p.Next != skip {
			return ErrExpansion
		}
	}
}

func (d *DistributedTraversal) OutEdgesInto(ctx context.Context, id NodeID, f EdgeFilter, s *ReadScratch, dst []Edge) ([]Edge, error) {
	return d.edges(ctx, id, DirOut, f, readScratch(s), dst)
}

func (d *DistributedTraversal) InEdgesInto(ctx context.Context, id NodeID, f EdgeFilter, s *ReadScratch, dst []Edge) ([]Edge, error) {
	return d.edges(ctx, id, DirIn, f, readScratch(s), dst)
}

func (d *DistributedTraversal) edges(ctx context.Context, id NodeID, dir Direction, f EdgeFilter, s *ReadScratch, dst []Edge) ([]Edge, error) {
	if id >= d.count {
		return dst, ctx.Err()
	}
	route := d.routes[d.owner(id)]
	s.args[0] = id
	s.q = Expansion{Range: route.Range, Sources: s.args[:1], Direction: dir, Filter: f, Details: true}
	prefix := dst
	for {
		if err := ctx.Err(); err != nil {
			return prefix, err
		}
		s.p.IDs, s.p.Next = s.p.IDs[:0], 0
		if err := route.Client.Expand(&s.q, &s.p); err != nil {
			return prefix, err
		}
		if err := ctx.Err(); err != nil {
			return prefix, err
		}
		words := s.p.IDs
		if s.p.Next == 0 {
			if len(words) == 0 || words[len(words)-1] != InvalidNodeID {
				return prefix, ErrExpansion
			}
			words = words[:len(words)-1]
		} else if s.p.Next <= s.q.Skip || s.p.Next-s.q.Skip > expansionPage/4 {
			return prefix, ErrExpansion
		}
		if len(words)%4 != 0 || len(words) > expansionPage {
			return prefix, ErrExpansion
		}
		for i := 0; i < len(words); i += 4 {
			if words[i] >= d.count {
				return prefix, ErrExpansion
			}
			dst = append(dst, decodeEdge(words[i:]))
		}
		if s.p.Next == 0 {
			return dst, nil
		}
		s.q.Skip = s.p.Next
	}
}
