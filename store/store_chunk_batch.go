package store

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// buildStoreChunkMulti applies a coalesced set of edits to one chunk.
// Single replacements and delete-only batches use the point-write path.
func buildStoreChunkMulti(
	options StateOptions, schema *Schema, postings bool,
	stage *heapChunkStage, batch *WriteBatch, scratch *[]vibejson.IndexEntry,
) (*Chunk, error) {
	old, live, replace := stage.old, stage.live, stage.replace
	if live == 0 {
		return nil, nil
	}
	if replace == 0 {
		return buildStoreChunk(options, nil, postings, old, live, 0, "", nil, scratch)
	}
	if replace&(replace-1) == 0 {
		entry := batch.entries[stage.slotEntry[bits.TrailingZeros64(replace)]]
		return buildStoreChunk(options, schema, postings, old, live, replace, batch.keyView(entry), batch.value(entry), scratch)
	}

	totalSrcBytes := 0
	for bitsLeft := replace; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
		slot := bits.TrailingZeros64(bitsLeft)
		totalSrcBytes += batch.entries[stage.slotEntry[slot]].valueLength
	}

	if options.ShapeTapes {
		chunk := &Chunk{Live: live}
		prepareStoreSegment(chunk, options, postings, old, replace)
		if totalSrcBytes > 0 {
			chunk.Docs.srcChunk = make([]byte, 0, totalSrcBytes)
		}
		for bitsLeft := live; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
			slot := bits.TrailingZeros64(bitsLeft)
			var ord int
			if replace&(uint64(1)<<uint(slot)) != 0 {
				src := batch.value(batch.entries[stage.slotEntry[slot]])
				var err error
				ord, err = chunk.Docs.appendDoc(src, schema)
				if err != nil {
					return nil, err
				}
			} else {
				ord = appendStoreDoc(&chunk.Docs, &old.Docs, int(old.Ord[slot]))
			}
			chunk.Ord[slot] = uint8(ord)
		}
		populateChunkKeys(chunk, old, replace, "", stage, batch)
		chunk.Docs.sealIngest()
		return chunk, nil
	}

	// Non-ShapeTapes fast path: copy all replaced payloads into one exact
	// source slab, parse and schema-validate every replaced document into
	// scratch, then allocate one exact entry slab and commit every row once.
	srcSlab := make([]byte, totalSrcBytes)
	var srcStart, srcEnd [MaxChunkDocuments]int
	srcPos := 0
	for bitsLeft := replace; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
		slot := bits.TrailingZeros64(bitsLeft)
		val := batch.value(batch.entries[stage.slotEntry[slot]])
		srcStart[slot] = srcPos
		srcPos += copy(srcSlab[srcPos:], val)
		srcEnd[slot] = srcPos
	}

	buf := (*scratch)[:0]
	if cap(buf) == 0 {
		buf = make([]vibejson.IndexEntry, 0, singleAppendTapeDefaultCap)
	}
	var entryStart, entryEnd [MaxChunkDocuments]int
	used := 0
	for bitsLeft := replace; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
		slot := bits.TrailingZeros64(bitsLeft)
		src := srcSlab[srcStart[slot]:srcEnd[slot]:srcEnd[slot]]
		free := buf[used:]
		index, err := vibejson.BuildIndexOptions(src, free, options.IndexOptions)
		if errors.Is(err, document.ErrIndexFull) {
			need := used + len(src) + 2
			if cap(buf) < need {
				nextCap := max(need, cap(buf)*2)
				grown := make([]vibejson.IndexEntry, used, nextCap)
				copy(grown, buf[:used])
				buf = grown
			}
			free = buf[used:]
			index, err = vibejson.BuildIndexOptions(src, free, options.IndexOptions)
		}
		if err == nil && schema != nil {
			err = schema.ValidateIndex(index)
		}
		if err != nil {
			if cap(buf) <= singleAppendTapeMaxCap {
				*scratch = buf[:0]
			}
			return nil, err
		}
		n := len(index.Entries)
		entryStart[slot] = used
		if n > 0 {
			if cap(buf)-used >= n && &index.Entries[0] == &buf[:used+1][used] {
				buf = buf[:used+n]
			} else {
				buf = append(buf, index.Entries...)
			}
		}
		used += n
		entryEnd[slot] = used
	}

	templateEntries := 0
	if old != nil && old.Docs.mappedDocs != nil && len(old.Docs.mappedDocs.templates) != 0 {
		for bitsLeft := live &^ replace; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
			slot := bits.TrailingZeros64(bitsLeft)
			if template, ok := old.Docs.TemplateAt(int(old.Ord[slot])); ok {
				templateEntries += len(template.Index.Entries)
			}
		}
	}

	chunk := &Chunk{Live: live}
	initChunkSegment(&chunk.Docs, options, postings)
	chunk.Docs.singleAppend = true
	chunk.Docs.docs = make([]vibejson.Index, 0, bits.OnesCount64(live))
	var entrySlab []vibejson.IndexEntry
	if used+templateEntries > 0 {
		entrySlab = make([]vibejson.IndexEntry, used, used+templateEntries)
		copy(entrySlab, buf[:used])
		if templateEntries > 0 {
			chunk.Docs.entryChunk = entrySlab
		}
	}
	if cap(buf) <= singleAppendTapeMaxCap {
		*scratch = buf[:0]
	}

	for bitsLeft := live; bitsLeft != 0; bitsLeft &= bitsLeft - 1 {
		slot := bits.TrailingZeros64(bitsLeft)
		var ord int
		if replace&(uint64(1)<<uint(slot)) != 0 {
			src := srcSlab[srcStart[slot]:srcEnd[slot]:srcEnd[slot]]
			entries := entrySlab[entryStart[slot]:entryEnd[slot]:entryEnd[slot]]
			ord = chunk.Docs.commitDoc(vibejson.Index{Src: src, Entries: entries}, ShapeTapeRef{})
		} else {
			ord = appendStoreDoc(&chunk.Docs, &old.Docs, int(old.Ord[slot]))
		}
		chunk.Ord[slot] = uint8(ord)
		chunk.Count++
	}
	populateChunkKeys(chunk, old, replace, "", stage, batch)
	chunk.Docs.sealIngest()
	return chunk, nil
}
