package store

import (
	"runtime"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// Shape-deduplicated tapes (Segment.ShapeTapes) store flat conforming root
// objects as value-only arrays plus a proven ShapeTapeRef header. Keys live
// once in the compiled ShapeRecord after exact byte verification at ingest
// (shapeTapeConforms); non-flat, empty, or duplicate-key roots stay classic.
// Documents ending within ShapeNarrowMaxEnd pack 8-byte ShapeNarrowValues
// into Segment.narrow; wider roots keep 16-byte value entries. Doc(i) widens
// and caches the classic tape on demand.

// A ShapeTapeRef is the per-document header of a shape-deduplicated tape:
// the proven shape, the root object's source span, the entry width with the
// narrow array's slab position, and whether the original build enriched key
// hashes (so widening reproduces the exact classic tape). The zero ref (nil
// rec) marks a classic document.
type ShapeTapeRef struct {
	Rec      *ShapeRecord
	Start    uint32 // root object's first source byte, per-document coordinates
	End      uint32 // one past the root's closing brace
	off      uint32 // Narrow only: first value entry in the set's Narrow slab
	Narrow   bool   // value entries are 8-byte shapeNarrowValues in the slab
	enriched bool   // the classic tape carried key-hash enrichment
}

// ShapeNarrowMaxEnd is the widest root span the narrow width can address:
// every stored offset is bounded by the root's end, so one comparison against
// it decides a document's entry width. The boundary is exact — a root ending
// at offset 65535 packs, one ending at 65536 does not.
const ShapeNarrowMaxEnd = 1<<16 - 1

// A ShapeNarrowValue is one 8-byte value entry of a narrow shape tape: the
// value's document-coordinate span packed into one word and the classic
// entry's info word verbatim. The info word is stored whole rather than just
// its live top six bits (kind and flags; the count bits are zero by the
// flatness proof) so kind tests written against classic entries — the typed
// extractors' masked integer probe — run on it unchanged, and widening is
// two shifts and a constant.
type ShapeNarrowValue struct {
	Span uint32 // start | end<<16, offsets within the document's source
	Info uint32 // the classic value entry's packed Info word, verbatim
}

// Start returns the value's start offset within the document's source bytes.
func (n ShapeNarrowValue) Start() uint32 { return n.Span & 0xFFFF }

// End returns the value's end offset within the document's source bytes.
func (n ShapeNarrowValue) End() uint32 { return n.Span >> 16 }

// widen reconstitutes the classic 16-byte entry this value was packed from,
// bit-identical by the dedup invariants: next is 1 for every single-entry
// value and the Info word was stored verbatim.
func (n ShapeNarrowValue) widen() vibejson.IndexEntry {
	return vibejson.IndexEntry{Start: n.Span & 0xFFFF, End: n.Span >> 16, Next: 1, Info: n.Info}
}

// ShapeTapeRefAt returns document i's dedup header, or the zero ref for a
// classic document and for sets where the mode never stored one. The refs
// slice is either empty or aligned with docs (commitDoc's invariant), so the
// single bounds test covers both.
func (s *Segment) ShapeTapeRefAt(i int) ShapeTapeRef {
	m := s.mappedDocs
	if m != nil {
		row := s.mappedBase + uint64(i)
		if m.compactRefs != nil {
			r := &m.compactRefs[row]
			kind := r.kind
			if kind == persistDocClassic || storeOwnedDocIsTemplate(kind) {
				runtime.KeepAlive(m)
				return ShapeTapeRef{}
			}
			ref := ShapeTapeRef{
				Rec:      s.mappedShapes[r.meta],
				Narrow:   kind == persistDocNarrow || storeOwnedDocIsNarrow(kind),
				enriched: r.flags&1 != 0,
			}
			runtime.KeepAlive(m)
			return ref
		}
		_, _, _, start, end, shapeID, kind, enriched := m.docRef(row)
		if shapeID == storeMappedNoShape || storeOwnedDocIsTemplate(kind) {
			runtime.KeepAlive(m)
			return ShapeTapeRef{}
		}
		ref := ShapeTapeRef{
			Rec: s.mappedShapes[shapeID], Start: start, End: end,
			Narrow: kind == persistDocNarrow || storeOwnedDocIsNarrow(kind), enriched: enriched,
		}
		runtime.KeepAlive(m)
		return ref
	}
	if uint(i) < uint(len(s.tapeRefs)) {
		return s.tapeRefs[i]
	}
	return ShapeTapeRef{}
}

// shapeTapeRootSpan supplies the cold root coordinates omitted by compact
// Builder row refs. Ordinary field scans never call it; empty-pointer
// gathers, classic-tape widening, and checkpoint expansion recover the exact
// trimmed parser span from validated source when needed.
func (s *Segment) shapeTapeRootSpan(doc vibejson.Index, ref ShapeTapeRef) (uint32, uint32) {
	if ref.End == 0 && s.mappedDocs != nil && s.mappedDocs.compactRefs != nil {
		return storeRootSpan(doc.Src)
	}
	return ref.Start, ref.End
}

// commitDoc appends one successfully built document and its dedup header,
// padding the refs slice with zero refs for any earlier classic-only prefix
// so the alignment invariant holds: tapeRefs is empty until the first dedup
// document and exactly docs-aligned after. It returns the new ordinal.
func (s *Segment) commitDoc(index vibejson.Index, ref ShapeTapeRef) int {
	if ref.Rec != nil || s.tapeRefs != nil {
		for len(s.tapeRefs) < len(s.docs) {
			s.tapeRefs = append(s.tapeRefs, ShapeTapeRef{})
		}
		s.tapeRefs = append(s.tapeRefs, ref)
	}
	s.docs = append(s.docs, index)
	ord := len(s.docs) - 1
	if s.Postings {
		// The document is committed and its ordinal live; a narrow shape tape's
		// values are already in s.narrow, so the postings read the stored form.
		s.indexPostings(ord, index, ref)
	}
	if s.ValueDict {
		// The value dictionary's ingest hook, alongside shape compaction and the
		// postings: it interns the just-committed document's repeated value spans
		// and records its splice header (segment_valuedict.go). It runs after the
		// document is stored so it can walk the document's classic tape —
		// synthesized transiently for a shape-taped document, so shape and value
		// dedup compose without either re-buying the other's storage. It records
		// separate splice entries and does not mutate the committed tape, so the
		// postings above read the same value content either way.
		s.valueDictAppend(ord, ref)
	}
	return ord
}

// shapeTapeConforms is the single exact-key proof for every route that turns a
// classic flat-object tape into a compact shape tape. Resolve's fingerprint is
// routing only; this byte comparison is the authorization boundary that makes
// positional compact reads collision-safe.
func shapeTapeConforms(index vibejson.Index, rec *ShapeRecord) bool {
	entries := index.Entries
	if rec == nil || len(entries) != 2*len(rec.Fields)+1 {
		return false
	}
	for m := range rec.Fields {
		key := &entries[2*m+1]
		if !bytesEqualString(index.Src[key.Start+1:key.End-1], rec.Fields[m].raw) {
			return false
		}
	}
	return true
}

// appendNarrowShapeValues packs the value entries of one proven flat classic
// tape into s's narrow slab and returns their first offset.
func (s *Segment) appendNarrowShapeValues(entries []vibejson.IndexEntry, count int) uint32 {
	off := uint32(len(s.narrow))
	for m := range count {
		value := &entries[2*m+2]
		s.narrow = append(s.narrow, ShapeNarrowValue{
			Span: value.Start | value.End<<16,
			Info: value.Info,
		})
	}
	return off
}

// shapeTapeCompact converts a just-built, still-uncommitted classic tape to
// its shape-deduplicated form when the document qualifies, compacting the
// value entries to the front of index.entries in place and returning the
// shrunk index with its header ref. A document that does not qualify — the
// mode is off, the root is not a flat non-empty object, the layout is
// unresolved under the cache's sighting rules, the shape has duplicate
// decoded names, or any key byte-mismatches the compiled spelling — returns
// unchanged with the zero ref and is committed classic.
//
// The key comparison loop is the ingest-time conformance proof discussed in
// the file comment: it is the last moment the key bytes exist on a tape, and
// only an exact match lets them be dropped. Its cost is one short memcmp per
// member over source bytes the build just wrote, and the in-place value
// moves copy from strictly later entries (2m+2 > m), so the compaction needs
// no scratch.
// tryCompactShapeTape converts a flat-object classic tape into a shape-taped
// representation. When copyValues is false it compacts value entries in place
// (clearing Entries to nil on narrow tapes); when true it leaves the input
// tape unmodified for copy-on-write chunk reuse.
func (s *Segment) tryCompactShapeTape(index vibejson.Index, copyValues bool) (vibejson.Index, ShapeTapeRef, bool) {
	entries := index.Entries
	if len(entries) == 0 {
		return index, ShapeTapeRef{}, false
	}
	root := &entries[0]
	count := int(root.Count())
	if root.Kind() != document.Object || count == 0 {
		return index, ShapeTapeRef{}, false
	}
	cache := s.shapes
	if !copyValues {
		cache = s.ensureShapeCache()
	}
	shape, ok := cache.Resolve(nodeFromEntries(index.Src, entries))
	if !ok || shape.rec.dupKeys || !shapeTapeConforms(index, shape.rec) {
		return index, ShapeTapeRef{}, false
	}
	ref := ShapeTapeRef{
		Rec:      shape.rec,
		Start:    root.Start,
		End:      root.End,
		enriched: root.KeysHashed(),
	}
	if root.End <= ShapeNarrowMaxEnd && !s.wideValueTapes &&
		uint64(len(s.narrow))+uint64(count) <= uint64(^uint32(0)) {
		ref.Narrow = true
		ref.off = s.appendNarrowShapeValues(entries, count)
		if copyValues {
			return vibejson.Index{Src: index.Src}, ref, true
		}
		index.Entries = nil
		return index, ref, true
	}
	if copyValues {
		values := make([]vibejson.IndexEntry, count)
		for m := range values {
			values[m] = entries[2*m+2]
		}
		return vibejson.Index{Src: index.Src, Entries: values}, ref, true
	}
	for m := range count {
		entries[m] = entries[2*m+2]
	}
	index.Entries = entries[:count:count]
	return index, ref, true
}

func (s *Segment) shapeTapeCompact(index vibejson.Index) (vibejson.Index, ShapeTapeRef) {
	if !s.ShapeTapes {
		return index, ShapeTapeRef{}
	}
	out, ref, ok := s.tryCompactShapeTape(index, false)
	if !ok {
		return index, ShapeTapeRef{}
	}
	return out, ref
}

// widenShapeTape materializes document i's classic Index from its
// shape-deduplicated form, caching the synthesized tape for the segment's
// lifetime so repeated Doc calls return stable handles. The lock makes Doc
// safe for concurrent readers once appending stops, matching the classic
// contract; classic documents never take it.
// segmentWidenedCache memoizes widened classic tapes by document ordinal
// without Go maps, pairing a storeIDSet with a parallel slice of entries.
type segmentWidenedCache struct {
	storeIDSet
	items [][]vibejson.IndexEntry
}

func (c *segmentWidenedCache) len() int {
	if c == nil {
		return 0
	}
	return len(c.items)
}

func (c *segmentWidenedCache) reset() {
	if c == nil {
		return
	}
	clear(c.items)
	c.items = c.items[:0]
	c.ids = c.ids[:0]
	clear(c.slots)
}

func (c *segmentWidenedCache) get(doc int) ([]vibejson.IndexEntry, bool) {
	if c == nil {
		return nil, false
	}
	idx := c.find(uint32(doc))
	if idx < 0 {
		return nil, false
	}
	return c.items[idx], true
}

func (c *segmentWidenedCache) put(doc int, entries []vibejson.IndexEntry) {
	id := uint32(doc)
	if idx := c.find(id); idx >= 0 {
		c.items[idx] = entries
		return
	}
	c.add(id)
	c.items = append(c.items, entries)
}

func (s *Segment) widenShapeTape(i int, r ShapeTapeRef) vibejson.Index {
	s.widenMu.Lock()
	defer s.widenMu.Unlock()
	if entries, ok := s.widened.get(i); ok {
		return vibejson.Index{Src: s.DocAt(i).Src, Entries: entries}
	}
	index := vibejson.Index{Src: s.DocAt(i).Src, Entries: s.synthShapeTape(i, r)}
	if r.enriched {
		enrichKeyHashes(&index)
	}
	if s.widened == nil {
		s.widened = &segmentWidenedCache{}
	}
	s.widened.put(i, index.Entries)
	return index
}

// synthShapeTape rebuilds document i's classic entries from its value array
// and shape. Value entries copy verbatim — a narrow document's are widened
// first, which the packing's invariants make exact — and each key entry's
// span is recovered by scanning backward from its value's first byte across
// the colon and any whitespace to the closing quote: the spelling's length
// is compiled in the shape, and ingest proved the document's bytes match it,
// so the recovered span is exact, escapes included. The result is
// bit-identical to the tape classic mode would have stored (enrichment,
// applied by the caller, included), which the differential suite pins.
func (s *Segment) synthShapeTape(i int, r ShapeTapeRef) []vibejson.IndexEntry {
	doc := s.DocAt(i)
	r.Start, r.End = s.shapeTapeRootSpan(doc, r)
	values := doc.Entries
	src := doc.Src
	fields := r.Rec.Fields
	entries := make([]vibejson.IndexEntry, 2*len(fields)+1)
	entries[0] = vibejson.IndexEntry{
		Start: r.Start,
		End:   r.End,
		Next:  uint32(len(entries)),
		Info:  document.PackInfo(uint32(len(fields)), document.Object, 0),
	}
	for m := range fields {
		if r.Narrow {
			entries[2*m+2] = s.NarrowAt(i, r, m).widen()
		} else {
			entries[2*m+2] = values[m]
		}
		keyEnd := keyEndBeforeColon(src, entries[2*m+2].Start)
		f := &fields[m]
		entries[2*m+1] = vibejson.IndexEntry{
			Start: keyEnd - uint32(len(f.raw)) - 2,
			End:   keyEnd,
			Next:  1,
			Info:  f.info,
		}
	}
	return entries
}

// shapeTapeHintSlots sizes the inline ordinal cache below. Four slots cover
// the round-robin interleavings real batch loaders emit: the competitive
// corpora cycle up to four shapes document by document, which a two-slot
// cache thrashes end to end. The miss path is one table probe, so wider mixes
// stay cheap even when they are not cached.
const shapeTapeHintSlots = 4

// A shapeTapeHint memoizes one query's ordinal in the most recently seen
// shapes, the dedup counterpart of fieldScan's inline cache: a document
// whose shape is resident costs at most four pointer compares, and only a
// genuinely new shape pays the name table probe, evicting round-robin.
// Ordinal -1 records that the shape lacks the field — exact, not a
// heuristic, because dedup storage was proven at ingest. The zero hint
// matches nothing.
type shapeTapeHint struct {
	recs [shapeTapeHintSlots]*ShapeRecord
	ords [shapeTapeHintSlots]int32
	next uint8 // next slot to evict, advanced round-robin
}

// lookup returns the query's value ordinal in rec, or -1 when rec's shape
// lacks the field. key must carry the query's precomputed lookup hash.
func (h *shapeTapeHint) lookup(rec *ShapeRecord, key vibejson.CompiledKey) int32 {
	for i := range h.recs {
		if h.recs[i] == rec {
			return h.ords[i]
		}
	}
	ord := int32(-1)
	if o, ok := rec.fieldOrd(key.Key, key.Hash); ok {
		ord = int32(o)
	}
	i := h.next
	h.next = (i + 1) % shapeTapeHintSlots
	h.recs[i], h.ords[i] = rec, ord
	return ord
}

// SegmentStats reports the segment's tape storage composition, the accounting
// behind the space model: a classic document holds 2N+1 sixteen-byte tape
// entries for N members, a shape-taped one holds N value entries — sixteen
// bytes each in the wide form, eight in the narrow — plus one header ref,
// and each distinct shape stores its key spellings once. Stats never widens
// a document (unlike summing Doc(i).Len()), so measuring a segment's storage
// does not change it.
type SegmentStats struct {
	// Docs is the number of stored documents; ShapeTaped of them are held
	// in shape-deduplicated form, and NarrowTaped of those in the narrow
	// (8-byte-entry) width — documents whose root span fits 16-bit offsets.
	Docs        int
	ShapeTaped  int
	NarrowTaped int
	// TapeEntries counts the 16-byte entries of classic tapes, ValueEntries
	// those of wide shape-taped value arrays, and NarrowValueEntries the
	// 8-byte entries of narrow ones. Together they are the segment's entry
	// storage; the classic equivalent of a shape-taped document would have
	// cost 2N+1 sixteen-byte entries against its N of either width.
	TapeEntries        int64
	ValueEntries       int64
	NarrowValueEntries int64
	// Shapes is the number of layouts the segment's internal cache has
	// compiled. Widened counts documents whose classic tape Doc
	// re-materialized on demand.
	Shapes  int
	Widened int
	// Under ValueDict, the value dictionary's composition (segment_valuedict.go):
	// DictValues distinct value spans held once cost DictBytes in the shared
	// arena; DictSplices later occurrences reference them, standing in for
	// DictSplicedBytes of repeated source. DictSavedBytes is the modeled net
	// space a compacting store recovers — the spliced source it drops, less the
	// four-byte references it keeps and the arena it adds. The live segment retains
	// the source (every value stays directly addressable), so DictSavedBytes is
	// the at-rest space model the dictionary enables, not a live reduction.
	// Every field is zero when ValueDict is off.
	DictValues       int
	DictSplices      int64
	DictBytes        int64
	DictSplicedBytes int64
	DictSavedBytes   int64
}

// Stats summarizes the segment's tape storage. It costs one pass over the
// document table and reads nothing through Doc, so it is safe to call for
// accounting at any point between appends.
func (s *Segment) Stats() SegmentStats {
	// A sealed chunk's ingest cache is released, so Shapes counts the
	// compiled records only while the segment is still filling; per-row
	// shape identity remains available through ShapeTapeRefAt.
	shapes := 0
	if s.shapes != nil {
		shapes = len(s.shapes.shapes)
	}
	st := SegmentStats{Docs: s.Len(), Shapes: shapes}
	for i := 0; i < s.Len(); i++ {
		switch r := s.ShapeTapeRefAt(i); {
		case r.Rec == nil:
			st.TapeEntries += int64(len(s.DocAt(i).Entries))
		case r.Narrow:
			st.ShapeTaped++
			st.NarrowTaped++
			st.NarrowValueEntries += int64(len(r.Rec.Fields))
		default:
			st.ShapeTaped++
			st.ValueEntries += int64(len(s.DocAt(i).Entries))
		}
	}
	s.widenMu.Lock()
	st.Widened = s.widened.len()
	s.widenMu.Unlock()
	if s.ValueDict {
		s.fillValueDictStats(&st)
	}
	return st
}
