package store

import (
	"bytes"
	"encoding/binary"
	"math"
	"unsafe"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/keyhash"
)

// DocumentTemplate interns one exactly verified structural tape for a
// repeated, possibly nested JSON layout. Per-row storage keeps only compact
// source spans. The representative source is private and is used solely to
// run the ordinary, battle-tested compiled-pointer resolver once per template
// encountered by a batch; returned values always borrow the queried row.
type DocumentTemplate struct {
	Index     vibejson.Index
	spanIndex []uint16
	spanCount uint16
}

const (
	storeDocumentTemplateNone  = ^uint32(0)
	storeDocumentCandidateNone = ^uint16(0)
	// Template discovery is deliberately bounded. A hostile stream of unique
	// layouts must not turn bulk construction into one map/object per row.
	storeDocumentTemplateLimit = 4096
)

// storeOwnedRowLayout is the builder's transient write plan for one row. The
// high nibble is the packed tape kind. The low 28 bits hold template ID + 1;
// zero means the row is not templated. One zero-filled array therefore covers
// classic, shaped, and templated rows without a separate width table or
// sentinel initialization pass.
type storeOwnedRowLayout uint32

const storeOwnedRowTemplateMask = 1<<28 - 1

func storeMakeOwnedRowLayout(kind uint8, templateID uint32, template bool) storeOwnedRowLayout {
	id := uint32(0)
	if template {
		id = templateID + 1
	}
	return storeOwnedRowLayout(uint32(kind)<<28 | id)
}

func (l storeOwnedRowLayout) kind() uint8 { return uint8(l >> 28) }

func (l storeOwnedRowLayout) template() (uint32, bool) {
	id := uint32(l) & storeOwnedRowTemplateMask
	return id - 1, id != 0
}

type storeDocumentTemplateCandidate struct {
	index    vibejson.Index
	hash     uint64
	saving   uint64
	firstRow int
	template uint32
	next     uint16
}

func storeDocumentTemplateEligible(index vibejson.Index) bool {
	if len(index.Src) > ShapeNarrowMaxEnd || len(index.Entries) == 0 || len(index.Entries) > ShapeNarrowMaxEnd {
		return false
	}
	for i := range index.Entries {
		if index.Entries[i].Start > ShapeNarrowMaxEnd || index.Entries[i].End > ShapeNarrowMaxEnd {
			return false
		}
	}
	return true
}

// storeDocumentTemplateHash is only a routing fingerprint. Admission always
// calls storeDocumentTemplateEqual, including exact key spelling comparison.
func storeMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func storeDocumentTemplateHash(index vibejson.Index) uint64 {
	h := uint64(0x9e3779b97f4a7c15) ^ uint64(len(index.Entries))*0xbf58476d1ce4e5b9
	for i := range index.Entries {
		e := &index.Entries[i]
		h ^= uint64(e.Info)*0x94d049bb133111eb + uint64(e.Next)
		h = h<<27 | h>>(64-27)
		if e.Flags()&document.TapeFlagKey == 0 {
			continue
		}
		h ^= uint64(keyhash.Bytes(index.Src[e.Start:e.End])) * 0x9e3779b97f4a7c15
		h = h<<31 | h>>(64-31)
	}
	return storeMix64(h)
}

func storeDocumentTemplateEqual(a, b vibejson.Index) bool {
	if len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Entries {
		ae, be := &a.Entries[i], &b.Entries[i]
		if ae.Info != be.Info || ae.Next != be.Next {
			return false
		}
		if ae.Flags()&document.TapeFlagKey != 0 &&
			!bytes.Equal(a.Src[ae.Start:ae.End], b.Src[be.Start:be.End]) {
			return false
		}
	}
	return true
}

// storeRowLayoutBuf holds transient per-row layout plans backed by storeSlabBuf.
type storeRowLayoutBuf struct {
	storeSlabBuf[storeOwnedRowLayout]
}

func newStoreRowLayoutBuf(count int) storeRowLayoutBuf {
	return storeRowLayoutBuf{newStoreSlabBuf[storeOwnedRowLayout](count, 4, true)}
}

func (b storeRowLayoutBuf) get(i int) storeOwnedRowLayout {
	if buf := b.slab.Bytes(); buf != nil {
		return storeOwnedRowLayout(binary.LittleEndian.Uint32(buf[i*4 : i*4+4]))
	}
	return b.heap[i]
}

func (b storeRowLayoutBuf) set(i int, v storeOwnedRowLayout) {
	if buf := b.slab.Bytes(); buf != nil {
		binary.LittleEndian.PutUint32(buf[i*4:i*4+4], uint32(v))
		return
	}
	b.heap[i] = v
}

func newStoreDocumentTemplate(index vibejson.Index) DocumentTemplate {
	src := bytes.Clone(index.Src)
	entries := make([]vibejson.IndexEntry, len(index.Entries))
	copy(entries, index.Entries)
	spanIndex := make([]uint16, len(entries))
	spanCount := uint16(0)
	for i := range entries {
		if i == 0 || entries[i].Flags()&document.TapeFlagKey != 0 {
			spanIndex[i] = ^uint16(0)
			continue
		}
		spanIndex[i] = spanCount
		spanCount++
	}
	return DocumentTemplate{
		Index: vibejson.Index{Src: src, Entries: entries}, spanIndex: spanIndex, spanCount: spanCount,
	}
}

type templateBuilder struct {
	layouts    storeRowLayoutBuf
	buckets    []uint16
	candidates []storeDocumentTemplateCandidate
	templates  []DocumentTemplate
	recent     [4]uint16
	recentNext int
	total      uint64
}

func (tb *templateBuilder) remember(id uint16) {
	tb.recent[tb.recentNext] = id
	tb.recentNext = (tb.recentNext + 1) & (len(tb.recent) - 1)
}

func (tb *templateBuilder) admit(candidateID uint16, index vibejson.Index, row int) (rowTplKind uint8, rowTplWidth uint64, rowTplSpans int, ok bool) {
	candidate := &tb.candidates[candidateID]
	if !storeDocumentTemplateEqual(candidate.index, index) {
		return 0, 0, 0, false
	}
	if candidate.template == storeDocumentTemplateNone {
		tb.total -= candidate.saving
		candidate.template = uint32(len(tb.templates))
		tb.templates = append(tb.templates, newStoreDocumentTemplate(candidate.index))
		kind, _, _ := storeDocumentTemplateMetrics(candidate.index)
		tb.layouts.set(candidate.firstRow, storeMakeOwnedRowLayout(kind, candidate.template, true))
	}
	rowTplKind, rowTplWidth, rowTplSpans = storeDocumentTemplateMetrics(index)
	tb.layouts.set(row, storeMakeOwnedRowLayout(rowTplKind, candidate.template, true))
	tb.remember(candidateID)
	return rowTplKind, rowTplWidth, rowTplSpans, true
}

// buildStoreDocumentTemplates performs repeat-sighting admission over the
// completed builder. layouts is temporary construction memory and is
// discarded before publication. First sightings remain classic unless an
// exactly equal second layout promotes both rows. Classic and template rows
// both end aligned to eight bytes, so promotion cannot change the alignment of
// intervening rows; the asserted saving is an exact multiple of eight.
func buildStoreDocumentTemplates(chunks storeChunkVector, count int) ([]DocumentTemplate, storeRowLayoutBuf, int, error) {
	templates, layouts, total, _, err := buildStoreDocumentTemplatesWithLayout(chunks, count, -1)
	return templates, layouts, total, err
}

func buildStoreDocumentTemplatesWithLayout(chunks storeChunkVector, count, shapeCount int) ([]DocumentTemplate, storeRowLayoutBuf, int, storeOwnedDocRefLayout, error) {
	tb := templateBuilder{
		layouts:    newStoreRowLayoutBuf(count),
		buckets:    make([]uint16, 128),
		candidates: make([]storeDocumentTemplateCandidate, 0, 64),
		templates:  make([]DocumentTemplate, 0, 16),
		recent:     [4]uint16{storeDocumentCandidateNone, storeDocumentCandidateNone, storeDocumentCandidateNone, storeDocumentCandidateNone},
	}
	tracker := newStoreDocRefLayoutTracker(shapeCount)
	row := 0
	valid := true
	chunks.Each(func(_ uint32, chunk *Chunk) bool {
		for i := 0; i < chunk.Docs.Len(); i++ {
			index := chunk.Docs.DocAt(i)
			ref := chunk.Docs.ShapeTapeRefAt(i)
			tracker.observe(index, ref)
			narrowKind, narrowWidth := chunk.Docs.ownedNarrowStorage(i, ref)
			if ref.Narrow {
				tb.layouts.set(row, storeMakeOwnedRowLayout(narrowKind, 0, false))
			}
			if ref.Rec != nil || !storeDocumentTemplateEligible(index) {
				var ok bool
				tb.total, ok = storeOwnedDocumentEnd(tb.total, index, ref, narrowKind, narrowWidth)
				if !ok {
					valid = false
					return false
				}
				row++
				continue
			}
			var rowTplKind uint8
			var rowTplWidth uint64
			var rowTplSpans int
			matched := false
			for _, candidateID := range tb.recent {
				if candidateID == storeDocumentCandidateNone {
					continue
				}
				if k, w, sp, ok := tb.admit(candidateID, index, row); ok {
					rowTplKind, rowTplWidth, rowTplSpans, matched = k, w, sp, true
					break
				}
			}
			if !matched {
				hash := storeDocumentTemplateHash(index)
				slot := int(hash & uint64(len(tb.buckets)-1))
				for head := tb.buckets[slot]; head != 0; {
					candidateID := head - 1
					if tb.candidates[candidateID].hash == hash {
						if k, w, sp, ok := tb.admit(candidateID, index, row); ok {
							rowTplKind, rowTplWidth, rowTplSpans, matched = k, w, sp, true
							break
						}
					}
					head = tb.candidates[candidateID].next
					if head == storeDocumentCandidateNone {
						break
					}
					head++
				}
				if !matched && len(tb.candidates) < storeDocumentTemplateLimit {
					classicEnd, ok := storeOwnedDocumentEnd(tb.total, index, ref, narrowKind, narrowWidth)
					if !ok {
						valid = false
						return false
					}
					rowTplKind, rowTplWidth, rowTplSpans = storeDocumentTemplateMetrics(index)
					templateEnd, ok := storeOwnedTemplateDocumentEnd(tb.total, index, rowTplKind, rowTplWidth, rowTplSpans)
					if !ok || templateEnd > classicEnd || (classicEnd-templateEnd)&7 != 0 {
						valid = false
						return false
					}
					if len(tb.candidates)*2 >= len(tb.buckets) {
						newBuckets := make([]uint16, len(tb.buckets)*2)
						mask := uint64(len(newBuckets) - 1)
						for ci := range tb.candidates {
							ns := int(tb.candidates[ci].hash & mask)
							tb.candidates[ci].next = storeDocumentCandidateNone
							if prev := newBuckets[ns]; prev != 0 {
								tb.candidates[ci].next = prev - 1
							}
							newBuckets[ns] = uint16(ci) + 1
						}
						tb.buckets, slot = newBuckets, int(hash&mask)
					}
					candidateID := uint16(len(tb.candidates))
					next := storeDocumentCandidateNone
					if prev := tb.buckets[slot]; prev != 0 {
						next = prev - 1
					}
					tb.candidates = append(tb.candidates, storeDocumentTemplateCandidate{
						index: index, hash: hash, firstRow: row, template: storeDocumentTemplateNone,
						saving: classicEnd - templateEnd, next: next,
					})
					tb.buckets[slot] = candidateID + 1
					tb.remember(candidateID)
					tb.total = classicEnd
				}
			}
			if matched {
				var ok bool
				tb.total, ok = storeOwnedTemplateDocumentEnd(tb.total, index, rowTplKind, rowTplWidth, rowTplSpans)
				if !ok {
					valid = false
					return false
				}
			} else if len(tb.candidates) >= storeDocumentTemplateLimit {
				// The row that fills the bounded catalog was already counted
				// above. Later unrecognized rows still need their classic size.
				last := len(tb.candidates) - 1
				if last < 0 || tb.candidates[last].firstRow != row {
					var ok bool
					tb.total, ok = storeOwnedDocumentEnd(tb.total, index, ref, narrowKind, narrowWidth)
					if !ok {
						valid = false
						return false
					}
				}
			}
			row++
		}
		return true
	})
	if !valid || tb.total > uint64(math.MaxInt) {
		tb.layouts.release()
		return nil, storeRowLayoutBuf{}, 0, storeOwnedDocRefGeneral, ErrCheckpointTooLarge
	}
	return tb.templates, tb.layouts, int(tb.total), tracker.layout(), nil
}

func storeOwnedDocumentEnd(start uint64, index vibejson.Index, ref ShapeTapeRef, narrowKind uint8, narrowWidth uint64) (uint64, bool) {
	if uint64(len(index.Src)) > uint64(math.MaxInt)-start {
		return 0, false
	}
	end := start + uint64(len(index.Src))
	kind := uint8(persistDocClassic)
	count, width := len(index.Entries), uint64(unsafe.Sizeof(vibejson.IndexEntry{}))
	switch {
	case ref.Narrow:
		kind, count, width = narrowKind, len(ref.Rec.Fields), narrowWidth
	case ref.Rec != nil:
		kind = persistDocWide
	}
	return storeOwnedPayloadEnd(end, kind, width, count, false)
}

func storeOwnedPayloadEnd(srcEnd uint64, kind uint8, width uint64, count int, alignEnd bool) (uint64, bool) {
	end := storeMappedTapeOffset(srcEnd, kind)
	if width != 0 && uint64(count) > uint64(math.MaxInt)/width {
		return 0, false
	}
	nbytes := uint64(count) * width
	if end > uint64(math.MaxInt) || nbytes > uint64(math.MaxInt)-end {
		return 0, false
	}
	end += nbytes
	if alignEnd {
		end = persistAlign8(end)
	}
	return end, end <= uint64(math.MaxInt)
}

func storeOwnedTemplateDocumentEnd(start uint64, index vibejson.Index, kind uint8, width uint64, count int) (uint64, bool) {
	if uint64(len(index.Src)) > uint64(math.MaxInt)-start {
		return 0, false
	}
	return storeOwnedPayloadEnd(start+uint64(len(index.Src)), kind, width, count, true)
}

// ownedNarrowStorage selects a scalar-tape width for one flat shape row.
// The five-byte form is the universal fallback. Short documents use two
// one-byte coordinates; longer documents use a one-byte length only when
// every scalar span proves it fits.
func (s *Segment) ownedNarrowStorage(row int, ref ShapeTapeRef) (uint8, uint64) {
	if !ref.Narrow {
		return storeOwnedDocNarrow, storeOwnedNarrowValueLen
	}
	if ref.End <= uint32(^uint8(0)) {
		return storeOwnedDocNarrow8, storeOwnedNarrow8ValueLen
	}
	packed9 := ref.End <= 0x1ff
	for ordinal := range ref.Rec.Fields {
		value := s.NarrowAt(row, ref, ordinal)
		start, end := value.Span&0xffff, value.Span>>16
		if end-start > uint32(^uint8(0)) || value.Info>>document.InfoKindShift > 0x7f {
			return storeOwnedDocNarrow, storeOwnedNarrowValueLen
		}
		packed9 = packed9 && start <= 0x1ff
	}
	if packed9 {
		return storeOwnedDocNarrow9, storeOwnedNarrow9ValueLen
	}
	return storeOwnedDocNarrowLength8, storeOwnedNarrowLength8ValueLen
}

func storeOwnedNarrowStorageWidth(kind uint8) uint64 {
	switch kind {
	case storeOwnedDocNarrow8, storeOwnedDocNarrow9:
		return 3
	case storeOwnedDocNarrowLength8:
		return storeOwnedNarrowLength8ValueLen
	default:
		return storeOwnedNarrowValueLen
	}
}

// storeDocumentTemplateMetrics selects the narrowest span encoding for one
// row and counts non-key descendant spans in a single pass over index.Entries.
// The root span lives in the row descriptor, so only non-key descendants
// participate. The choice is per row; one template may serve mixed document
// sizes without widening its small rows.
func storeDocumentTemplateMetrics(index vibejson.Index) (uint8, uint64, int) {
	shortSrc := len(index.Src) <= int(^uint8(0))
	wideSpan := false
	count := 0
	for i := 1; i < len(index.Entries); i++ {
		entry := &index.Entries[i]
		if entry.Flags()&document.TapeFlagKey == 0 {
			count++
			if !shortSrc && !wideSpan && entry.End-entry.Start > uint32(^uint8(0)) {
				wideSpan = true
			}
		}
	}
	if shortSrc {
		return storeOwnedDocTemplate8, storeOwnedTemplate8SpanLen, count
	}
	if wideSpan {
		return storeOwnedDocTemplate, storeOwnedTemplateSpanLen, count
	}
	return storeOwnedDocTemplateLength8, storeOwnedTemplateLength8SpanLen, count
}
