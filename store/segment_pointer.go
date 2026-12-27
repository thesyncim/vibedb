package store

import (
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// emptyArraySrc and emptyArrayEntry represent a validated empty JSON array for
// flat narrow shape-tape pointer descents: a flat shape value has no children,
// so descending additional pointer tokens can only report absence or, for an
// empty array, an invalid array-index token error. Reusing this immutable
// descriptor avoids heap-escaping a local IndexEntry per row.
var (
	emptyArraySrc   = [2]byte{'[', ']'}
	emptyArrayEntry = vibejson.IndexEntry{
		Start: 0,
		End:   2,
		Next:  1,
		Info:  document.PackInfo(0, document.Array, 0),
	}
)

// AppendPointer resolves one compiled pointer against every document in the
// segment, in ordinal order, appending one RawValue per document to dst: the
// target's exact source bytes when present, the zero RawValue when absent. It
// returns the extended slice. The zero RawValue is the library's standing
// invalid value — no bytes, Kind Invalid — and a present target always has at
// least one byte, so absence needs no side channel and dst[i] stays aligned
// with document i. Appended values borrow the segment's arenas under the usual
// RawValue lifetime rules.
//
// Each pointer token carries its content hash, precomputed once by
// CompilePointer, so per-document resolution rehashes nothing on
// key-hash-enriched objects (see document.IndexOptions.HashKeys).
// Resolution semantics per document are exactly Index.PointerCompiled's: an
// invalid array-index token for an array target stops the batch, returning
// dst truncated to its original length and the token's error.
//
// A shape-taped document resolves the first token against its stored shape —
// one memoized ordinal per shape, no key bytes touched — and descends any
// remaining tokens from the value through the ordinary compiled-pointer
// loop, so both storage forms share one resolution semantics.
func (s *Segment) AppendPointer(dst []vibejson.RawValue, pointer vibejson.CompiledPointer) ([]vibejson.RawValue, error) {
	mark := len(dst)
	if s.mappedDocs == nil && len(s.tapeRefs) == 0 && !s.ValueDict {
		docs := s.docs
		for i := range docs {
			node, ok, err := docs[i].PointerCompiled(pointer)
			if err != nil {
				return dst[:mark], err
			}
			if !ok {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			dst = append(dst, node.Raw())
		}
		return dst, nil
	}
	return s.appendCompactPointers(dst, nil, s.Len(), pointer)
}

// AppendPointerRows is the sparse-gather form of [Segment.AppendPointer]. It
// resolves pointer only for the document ordinals in rows, in the order
// supplied, and appends one RawValue per ordinal to dst. Duplicate ordinals
// produce duplicate values; an out-of-range ordinal panics like [Segment.Doc].
// Absence, error rollback, borrowing, compiled-token, duplicate-key, and value
// dictionary semantics are exactly AppendPointer's.
//
// A shape-taped document resolves the first token against its proven shape and
// reads its narrow or wide value entry directly, so gathering selected rows
// never widens their compact tapes. This makes the method suitable for query
// engines applying an inverted posting list before materializing projected or
// aggregate columns: its work is O(len(rows)), not O(s.Len()).
func (s *Segment) AppendPointerRows(dst []vibejson.RawValue, rows []int, pointer vibejson.CompiledPointer) ([]vibejson.RawValue, error) {
	mark := len(dst)
	if s.mappedDocs == nil && len(s.tapeRefs) == 0 && !s.ValueDict {
		docs := s.docs
		for _, i := range rows {
			node, ok, err := docs[i].PointerCompiled(pointer)
			if err != nil {
				return dst[:mark], err
			}
			if !ok {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			dst = append(dst, node.Raw())
		}
		return dst, nil
	}
	return s.appendCompactPointers(dst, rows, len(rows), pointer)
}

// Dense and sparse scans keep their direct classic-tape loops above.
// For compact storage both share the same hints, descent and rollback.
// A nil row list selects the first n documents. A nil gather has n == 0.
func (s *Segment) appendCompactPointers(dst []vibejson.RawValue, rows []int, n int, pointer vibejson.CompiledPointer) ([]vibejson.RawValue, error) {
	mark := len(dst)
	var hint shapeTapeHint
	var templateHint storeTemplatePointerHint
	var key0 vibejson.CompiledKey
	if len(pointer.Tokens) > 0 {
		key0 = vibejson.CompiledKey{Key: pointer.Tokens[0].Text, Hash: pointer.Tokens[0].Hash}
	}
	for pos := range n {
		i := pos
		if rows != nil {
			i = rows[pos]
		}
		if template, templateOK := s.TemplateAt(i); templateOK {
			ordinal, ok, err := templateHint.resolve(template, pointer)
			if err != nil {
				return dst[:mark], err
			}
			if !ok {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			src, span := s.templateRowSpanRaw(i, template, ordinal)
			raw := vibejson.RawValue{Src: src[span&0xffff : span>>16]}
			if s.ValueDict {
				raw = s.valueRaw(i, span&0xffff, raw)
			}
			dst = append(dst, raw)
			continue
		}
		if r := s.ShapeTapeRefAt(i); r.Rec != nil {
			doc := s.DocAt(i)
			if len(pointer.Tokens) == 0 {
				// The empty pointer selects the root. Compact table rows recover
				// this otherwise-cold span from their validated source.
				start, end := s.shapeTapeRootSpan(doc, r)
				dst = append(dst, vibejson.RawValue{Src: doc.Src[start:end]})
				continue
			}
			ord := hint.lookup(r.Rec, key0)
			if ord < 0 {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			rest := pointer.Tokens[1:]
			if len(rest) == 0 {
				// The common single-token pointer names the value itself: its
				// span is already in hand at both entry widths, so the raw
				// slice is taken with no node to reconstitute or escape. Under
				// ValueDict a dictionary-backed value reads its interned span
				// from the shared arena instead — byte-identical.
				var start, end uint32
				if r.Narrow {
					nv := s.NarrowAt(i, r, int(ord))
					start, end = nv.Start(), nv.End()
				} else {
					e := &doc.Entries[ord]
					start, end = e.Start, e.End
				}
				raw := vibejson.RawValue{Src: doc.Src[start:end]}
				if s.ValueDict {
					raw = s.valueRaw(i, start, raw)
				}
				dst = append(dst, raw)
				continue
			}
			// Deeper tokens descend into the value. A flat value has no
			// children, so the descent resolves to absence except for an
			// array-index token error on an empty-array value.
			if r.Narrow {
				nv := s.NarrowAt(i, r, int(ord))
				if document.Kind((nv.Info&document.InfoKindMask)>>document.InfoKindShift) == document.Array {
					if _, _, err := (vibejson.Node{Src: &emptyArraySrc[0], Entry: &emptyArrayEntry}).PointerTokens(rest); err != nil {
						return dst[:mark], err
					}
				}
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			node := vibejson.Node{Src: &doc.Src[0], Entry: &doc.Entries[ord]}
			next, ok, err := node.PointerTokens(rest)
			if err != nil {
				return dst[:mark], err
			}
			if !ok {
				dst = append(dst, vibejson.RawValue{})
				continue
			}
			raw := next.Raw()
			if s.ValueDict {
				raw = s.valueRaw(i, next.Entry.Start, raw)
			}
			dst = append(dst, raw)
			continue
		}
		node, ok, err := s.DocAt(i).PointerCompiled(pointer)
		if err != nil {
			return dst[:mark], err
		}
		if !ok {
			dst = append(dst, vibejson.RawValue{})
			continue
		}
		raw := node.Raw()
		if s.ValueDict {
			raw = s.valueRaw(i, node.Entry.Start, raw)
		}
		dst = append(dst, raw)
	}
	return dst, nil
}
