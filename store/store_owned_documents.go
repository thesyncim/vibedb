package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// compactDocuments moves a completed builder's exact source bytes and
// pointer-free structural arrays into one owned external block. Chunks retain
// only packed row ordinals into one descriptor owner and one shared immutable
// shape table; no source, Index, shape-ref, or narrow-value object remains per
// document on the Go heap.
func (b *Builder) compactDocuments(state *State) error {
	if b.count == 0 {
		return nil
	}
	var templates []DocumentTemplate
	var rowLayouts storeRowLayoutBuf
	var dataBytes int
	var layout storeOwnedDocRefLayout
	var err error
	// Value-dictionary references are source offsets and compose with templates.
	// Wildcard postings still verify their classic remainder through Root, so
	// those builds retain classic nested tapes until that verifier is native.
	if !b.options.Postings {
		templates, rowLayouts, dataBytes, layout, err = buildStoreDocumentTemplatesWithLayout(state.Chunks, b.count, len(b.shapes))
	} else {
		dataBytes, layout, err = storeOwnedDocumentDataBytes(state.Chunks, len(b.shapes))
	}
	defer rowLayouts.release()
	if err != nil {
		return err
	}
	owned, err := newStoreOwnedDocuments(b.count, dataBytes, layout)
	if err != nil {
		return fmt.Errorf("vibedb: compact Builder documents: %w", err)
	}

	data := owned.sourceBlock.Bytes()
	position, rowBase := 0, uint64(0)
	valid := true
	state.Chunks.Each(func(_ uint32, chunk *Chunk) bool {
		docs := &chunk.Docs
		narrow := 0
		for i := 0; i < docs.Len(); i++ {
			index := docs.DocAt(i)
			ref := docs.ShapeTapeRefAt(i)
			rowIndex := int(rowBase) + i
			var rl storeOwnedRowLayout
			if rowLayouts.len() != 0 {
				rl = rowLayouts.get(rowIndex)
			}
			narrowKind, narrowWidth := uint8(0), uint64(0)
			if rowLayouts.len() != 0 {
				narrowKind = rl.kind()
				if ref.Narrow {
					narrowWidth = storeOwnedNarrowStorageWidth(narrowKind)
				}
			} else {
				narrowKind, narrowWidth = docs.ownedNarrowStorage(i, ref)
			}
			rootStart, rootEnd := ref.Start, ref.End
			templateID, templated := uint32(0), false
			if rowLayouts.len() != 0 {
				templateID, templated = rl.template()
			}
			start := position
			position += copy(data[position:], index.Src)
			kind, count, shapeID := uint8(persistDocClassic), len(index.Entries), storeMappedNoShape
			switch {
			case templated:
				kind = rl.kind()
				shapeID = templateID
				rootStart, rootEnd = index.Entries[0].Start, index.Entries[0].End
				position = writeTemplateRow(data, position, kind, &templates[templateID], index.Entries)
			case ref.Rec == nil:
				position = writeOwnedEntries(data, position, kind, index.Entries)
			case ref.Narrow:
				kind, count = narrowKind, len(ref.Rec.Fields)
				id, ok := b.shapeIdx.find(b.shapes, ref.Rec)
				if !ok {
					valid = false
					return false
				}
				shapeID = id
				nextPos, ok := writeNarrowRow(data, position, kind, int(narrowWidth), count, docs, i, ref)
				if !ok {
					valid = false
					return false
				}
				position = nextPos
				narrow += count
			default:
				kind = persistDocWide
				id, ok := b.shapeIdx.find(b.shapes, ref.Rec)
				if !ok {
					valid = false
					return false
				}
				shapeID = id
				position = writeOwnedEntries(data, position, kind, index.Entries)
			}
			owned.setRef(rowBase+uint64(i), storeMappedDocRef{
				sourceOff: uint64(start), srcLen: uint32(len(index.Src)),
				entryCount: uint32(count), start: rootStart, end: rootEnd,
				shapeID: shapeID, kind: kind, enriched: ref.enriched,
			})
		}
		docs.docs = nil
		docs.srcChunk = nil
		docs.entryChunk = nil
		// The arena free lists go with the arenas they recycle: this segment's
		// documents now live in the owned block, and nothing will ever build
		// into it again.
		docs.pools = nil
		docs.scratch = nil
		docs.tapeRefs = nil
		docs.narrow = nil
		docs.shapes = nil
		docs.widened = nil
		docs.source = data
		docs.mappedDocs = owned
		docs.mappedShapes = b.shapes
		docs.mappedBase = rowBase
		docs.mappedCount = int32(chunk.Count)
		docs.mappedNarrow = int32(narrow)
		rowBase += uint64(chunk.Count)
		return true
	})
	if !valid || position != len(data) || rowBase != uint64(b.count) {
		owned.release()
		return errors.New("vibedb: Builder compact document invariant")
	}
	state.mappedDocs = owned
	owned.templates = templates
	owned.shapes = b.shapes
	return nil
}

type storeOwnedDocRefLayout uint8

const (
	storeOwnedDocRefGeneral storeOwnedDocRefLayout = iota
	storeOwnedDocRefWide
	storeOwnedDocRefCompact
)

func newStoreOwnedDocuments(count, dataBytes int, layout storeOwnedDocRefLayout) (*storeMappedDocs, error) {
	owned, err := newStoreMappedDocsWithLayout(count, layout)
	if err != nil {
		return nil, err
	}
	block, err := storemem.Allocate(dataBytes)
	if err != nil {
		owned.release()
		return nil, err
	}
	owned.sourceBlock = block
	return owned, nil
}

type storeDocRefLayoutTracker struct {
	canWide    bool
	canCompact bool
}

func newStoreDocRefLayoutTracker(shapeCount int) storeDocRefLayoutTracker {
	if shapeCount < 0 || shapeCount >= int(storeOwnedNoShape) {
		return storeDocRefLayoutTracker{}
	}
	return storeDocRefLayoutTracker{canWide: true, canCompact: true}
}

func (t *storeDocRefLayoutTracker) observe(index vibejson.Index, ref ShapeTapeRef) {
	if !t.canWide {
		return
	}
	if ref.Rec != nil && (ref.Start > ShapeNarrowMaxEnd || ref.End > ShapeNarrowMaxEnd) {
		t.canWide = false
		t.canCompact = false
		return
	}
	if t.canCompact && (uint64(len(index.Src)) > uint64(^uint32(0)) || len(index.Entries) > int(^uint16(0))) {
		t.canCompact = false
	}
}

func (t storeDocRefLayoutTracker) layout() storeOwnedDocRefLayout {
	if t.canCompact {
		return storeOwnedDocRefCompact
	}
	if t.canWide {
		return storeOwnedDocRefWide
	}
	return storeOwnedDocRefGeneral
}

func storeOwnedDocumentDataBytes(chunks storeChunkVector, shapeCount int) (int, storeOwnedDocRefLayout, error) {
	var total uint64
	valid := true
	tracker := newStoreDocRefLayoutTracker(shapeCount)
	chunks.Each(func(_ uint32, chunk *Chunk) bool {
		for i := 0; i < chunk.Docs.Len(); i++ {
			index := chunk.Docs.DocAt(i)
			ref := chunk.Docs.ShapeTapeRefAt(i)
			tracker.observe(index, ref)
			narrowKind, narrowWidth := chunk.Docs.ownedNarrowStorage(i, ref)
			var ok bool
			total, ok = storeOwnedDocumentEnd(total, index, ref, narrowKind, narrowWidth)
			if !ok {
				valid = false
				return false
			}
		}
		return true
	})
	if !valid {
		return 0, storeOwnedDocRefGeneral, ErrCheckpointTooLarge
	}
	return int(total), tracker.layout(), nil
}

func writeTemplateRow(data []byte, position int, kind uint8, template *DocumentTemplate, entries []vibejson.IndexEntry) int {
	position = int(storeMappedTapeOffset(uint64(position), kind))
	width := int(storeOwnedTemplateSpanWidth(kind))
	for ordinal := range entries {
		spanIndex := template.spanIndex[ordinal]
		if spanIndex == ^uint16(0) {
			continue
		}
		entry := &entries[ordinal]
		off := position + int(spanIndex)*width
		switch kind {
		case storeOwnedDocTemplate8:
			data[off], data[off+1] = byte(entry.Start), byte(entry.End)
		case storeOwnedDocTemplateLength8:
			binary.LittleEndian.PutUint16(data[off:off+2], uint16(entry.Start))
			data[off+2] = byte(entry.End - entry.Start)
		default:
			binary.LittleEndian.PutUint32(data[off:off+storeOwnedTemplateSpanLen], entry.Start|entry.End<<16)
		}
	}
	return int(persistAlign8(uint64(position + int(template.spanCount)*width)))
}

func writeNarrowRow(data []byte, position int, kind uint8, width, count int, docs *Segment, i int, ref ShapeTapeRef) (int, bool) {
	position = int(storeMappedTapeOffset(uint64(position), kind))
	for ordinal := range count {
		value := docs.NarrowAt(i, ref, ordinal)
		if value.Info&document.InfoCountMask != 0 || value.Info>>document.InfoKindShift > uint32(^uint8(0)) {
			return 0, false
		}
		off := position + ordinal*width
		info := byte(value.Info >> document.InfoKindShift)
		start, end := value.Span&0xffff, value.Span>>16
		switch kind {
		case storeOwnedDocNarrow8:
			data[off], data[off+1], data[off+2] = byte(start), byte(end), info
		case storeOwnedDocNarrow9:
			packed := start | (end-start)<<9 | uint32(info)<<17
			data[off], data[off+1], data[off+2] = byte(packed), byte(packed>>8), byte(packed>>16)
		case storeOwnedDocNarrowLength8:
			binary.LittleEndian.PutUint16(data[off:off+2], uint16(start))
			data[off+2], data[off+3] = byte(end-start), info
		default:
			binary.LittleEndian.PutUint32(data[off:off+4], value.Span)
			data[off+4] = info
		}
	}
	return position + count*width, true
}

func writeOwnedEntries(data []byte, position int, kind uint8, entries []vibejson.IndexEntry) int {
	position = int(storeMappedTapeOffset(uint64(position), kind))
	copyStoreOwnedEntries(data[position:], entries)
	return position + len(entries)*int(unsafe.Sizeof(vibejson.IndexEntry{}))
}

func copyStoreOwnedEntries(dst []byte, entries []vibejson.IndexEntry) {
	if len(entries) == 0 {
		return
	}
	_ = dst[len(entries)*16-1]
	for i, e := range entries {
		b := dst[i*16 : i*16+16]
		binary.LittleEndian.PutUint32(b[0:4], e.Start)
		binary.LittleEndian.PutUint32(b[4:8], e.End)
		binary.LittleEndian.PutUint32(b[8:12], e.Next)
		binary.LittleEndian.PutUint32(b[12:16], e.Info)
	}
}
