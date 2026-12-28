package store

import (
	"bytes"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func (s *Segment) initForChunk(
	options StateOptions,
	postings bool,
) {
	*s = Segment{
		Options:    options.IndexOptions,
		ShapeTapes: options.ShapeTapes,
		Postings:   postings,
		ValueDict:  options.ValueDict,
		// A table carries unchanged document sources directly into the next
		// immutable chunk. Exact first source chunks prevent a short document
		// from pinning stream-sized spare capacity for its whole live tenure.
		arenaMinSrc:     1,
		arenaMinEntries: 16,
		dropEmptySpill:  true,
	}
	// ShapeCache's default arenas amortize compilation across an unbounded
	// Segment. A table chunk is capped at 64 documents and is rebuilt by copy;
	// exact minima prevent one page-local shape from pinning bulk-sized field,
	// table, record, and spelling slabs. The compiler and read representation
	// stay identical, so this policy change has no query-path branch.
	// The cache exists only while ShapeTapes ingest can resolve against it:
	// reads use each row's Rec pointer, and sealIngest releases the cache, so
	// a non-shape chunk carries no 248-byte idle cache in its Chunk struct.
	if options.ShapeTapes {
		s.shapes = &ShapeCache{}
		s.shapes.arenaMinRecords = 1
		s.shapes.arenaMinFields = 1
		s.shapes.arenaMinSlots = 1
		s.shapes.arenaMinBytes = 1
	}
}

// prepareSegment seeds the shape cache only with surviving rows.
// Template tapes and narrow values use chunk-local offsets, so reserve
// storage for them even when the source bytes are shared with old.
func (c *Chunk) prepareSegment(options StateOptions, postings bool, old *Chunk, replace uint64) {
	docs := &c.Docs
	docs.initForChunk(options, postings)
	count := bits.OnesCount64(c.Live)
	c.Count = uint8(count)
	docs.docs = make([]vibejson.Index, 0, count)
	if old == nil {
		return
	}
	hasTemplates := old.Docs.mappedDocs != nil && len(old.Docs.mappedDocs.templates) != 0
	if !hasTemplates && !options.ShapeTapes {
		return
	}

	var entryCap, narrowCap int
	shaped := false
	for left := c.Live & old.Live &^ replace; left != 0; left &= left - 1 {
		ord := int(old.Ord[bits.TrailingZeros64(left)])
		if hasTemplates {
			if template, ok := old.Docs.TemplateAt(ord); ok {
				entryCap += len(template.Index.Entries)
				continue
			}
		}
		if options.ShapeTapes {
			ref := old.Docs.ShapeTapeRefAt(ord)
			shaped = shaped || ref.Rec != nil
			if ref.Narrow {
				narrowCap += len(ref.Rec.Fields)
			}
			docs.shapes.seedRecord(ref.Rec)
		}
	}
	if options.ShapeTapes {
		// Estimate replacement widths from their old rows. A template has
		// no shape ref. New slots use the previous average width.
		for left := replace & old.Live; left != 0; left &= left - 1 {
			ord := int(old.Ord[bits.TrailingZeros64(left)])
			if ref := old.Docs.ShapeTapeRefAt(ord); ref.Narrow {
				narrowCap += len(ref.Rec.Fields)
			}
		}
		if added := replace &^ old.Live; added != 0 && old.Count != 0 {
			narrowCap += bits.OnesCount64(added) * (old.Docs.narrowLen() / int(old.Count))
		}
	}
	if count > 1 && shaped {
		docs.tapeRefs = make([]ShapeTapeRef, 0, count)
	}
	if narrowCap != 0 {
		docs.narrow = make([]ShapeNarrowValue, 0, narrowCap)
	}
	if entryCap != 0 {
		docs.entryChunk = make([]vibejson.IndexEntry, 0, entryCap)
	}
}

// appendDocFrom carries one validated immutable document into a new dense
// Segment without copying its source or rebuilding its structural tape. Narrow
// shape values are the sole set-relative storage: copy them into the new slab
// and rewrite the private offset before commit. commitDoc then rebuilds any
// enabled chunk-local postings or value dictionary against the new ordinal.
func (s *Segment) appendDocFrom(old *Segment, oldOrd int) int {
	if template, ok := old.TemplateAt(oldOrd); ok {
		used := len(s.entryChunk)
		s.entryChunk = old.synthStoreTemplate(oldOrd, template, s.entryChunk)
		index := vibejson.Index{Src: old.DocAt(oldOrd).Src, Entries: s.entryChunk[used:]}
		return s.commitDoc(index, ShapeTapeRef{})
	}
	index := old.DocAt(oldOrd)
	ref := old.ShapeTapeRefAt(oldOrd)
	promoted := false
	if ref.Rec == nil && s.ShapeTapes {
		index, ref, promoted = s.copyShapeTape(index)
	}
	if ref.Narrow && !promoted {
		n := uint32(len(ref.Rec.Fields))
		oldRef := ref
		ref.off = uint32(len(s.narrow))
		for i := range n {
			s.narrow = append(s.narrow, old.NarrowAt(oldOrd, oldRef, int(i)))
		}
	}
	return s.commitDoc(index, ref)
}

// copyShapeTape promotes one reused classic flat object into the new
// chunk's compact representation without modifying its immutable old tape.
// Resolve preserves the ordinary repeat-sighting economics, and the exact key
// comparison preserves shapeTapeCompact's collision-proof trust boundary.
func (s *Segment) copyShapeTape(index vibejson.Index) (vibejson.Index, ShapeTapeRef, bool) {
	entries := index.Entries
	if len(entries) == 0 {
		return index, ShapeTapeRef{}, false
	}
	root := &entries[0]
	count := int(root.Count())
	if root.Kind() != document.Object || count == 0 {
		return index, ShapeTapeRef{}, false
	}
	shape, ok := s.shapes.Resolve(nodeFromEntries(index.Src, entries))
	if !ok || shape.rec.dupKeys {
		return index, ShapeTapeRef{}, false
	}
	rec := shape.rec
	if !shapeTapeConforms(index, rec) {
		return index, ShapeTapeRef{}, false
	}
	ref := ShapeTapeRef{
		Rec:      rec,
		Start:    root.Start,
		End:      root.End,
		enriched: root.KeysHashed(),
	}
	if root.End <= ShapeNarrowMaxEnd && !s.wideValueTapes &&
		uint64(len(s.narrow))+uint64(count) <= uint64(^uint32(0)) {
		ref.Narrow = true
		ref.off = s.appendNarrowShapeValues(entries, count)
		return vibejson.Index{Src: index.Src}, ref, true
	}
	values := make([]vibejson.IndexEntry, count)
	for m := range values {
		values[m] = entries[2*m+2]
	}
	return vibejson.Index{Src: index.Src, Entries: values}, ref, true
}

// populateKeys copies the live keys into one owned arena. Replacement
// keys come from either a single write or the batch entries for this stage.
// A value-only edit can borrow the entire immutable heap directory.
func (c *Chunk) populateKeys(old *Chunk, replace uint64, key []byte, stage *heapChunkStage, batch *WriteBatch) {
	var oldLive uint64
	if old != nil {
		oldLive = old.Live
		if old.keySpans != nil && c.Live == oldLive {
			unchanged := stage != nil && !stage.keysChanged
			if stage == nil {
				unchanged = replace == 0 || bytes.Equal(old.KeyBytes(bits.TrailingZeros64(replace)), key)
			}
			if unchanged {
				c.keySpans, c.keyBytes = old.keySpans, old.keyBytes
				return
			}
		}
	}

	total := len(key)
	if stage != nil {
		for left := replace; left != 0; left &= left - 1 {
			slot := bits.TrailingZeros64(left)
			total += batch.entries[stage.slotEntry[slot]].keyLength
		}
	}
	for left := c.Live &^ replace; left != 0; left &= left - 1 {
		total += len(old.KeyBytes(bits.TrailingZeros64(left)))
	}

	// Spans are addressed by physical slot, including just-removed slots.
	spans := make([]chunkKeySpan, bits.Len64(c.Live|oldLive))
	data := make([]byte, total)
	pos := 0
	for left := c.Live; left != 0; left &= left - 1 {
		slot := bits.TrailingZeros64(left)
		k := key
		if replace&(uint64(1)<<uint(slot)) == 0 {
			k = old.KeyBytes(slot)
		} else if stage != nil {
			k = batch.keyBytes(batch.entries[stage.slotEntry[slot]])
		}
		spans[slot] = chunkKeySpan{off: uint32(pos), len: uint32(len(k))}
		pos += copy(data[pos:], k)
	}
	c.keySpans, c.keyBytes = spans, data
}

// buildStoreChunk rebuilds a chunk with at most one new document. live is
// the post-edit mask. A zero replace mask carries every live row from old.
func buildStoreChunk(
	options StateOptions, schema *Schema, postings bool,
	old *Chunk, live, replace uint64, key []byte, src []byte,
	scratch *[]vibejson.IndexEntry,
) (*Chunk, error) {
	if live == 0 {
		return nil, nil
	}
	chunk := &Chunk{Live: live}
	chunk.prepareSegment(options, postings, old, replace)
	chunk.Docs.singleAppend = true
	replaceSlot := bits.TrailingZeros64(replace) // 64 for a delete
	for left := live; left != 0; left &= left - 1 {
		slot := bits.TrailingZeros64(left)
		var ord int
		if slot == replaceSlot {
			var err error
			ord, err = chunk.Docs.appendSingleWithScratch(src, schema, scratch)
			if err != nil {
				return nil, err
			}
		} else {
			ord = chunk.Docs.appendDocFrom(&old.Docs, int(old.Ord[slot]))
		}
		chunk.Ord[slot] = uint8(ord)
	}
	chunk.populateKeys(old, replace, key, nil, nil)
	chunk.Docs.sealIngest()
	return chunk, nil
}
