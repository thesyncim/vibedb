package store

import (
	"encoding/binary"
	"runtime"
	"unsafe"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// Template reads decode one row's spans against an immutable structural
// tape. Batch paths retain compact spans; only the general Index API widens
// and caches a classic tape.

// TemplateAt returns the shared structural template for row i, or false when
// the row is not template-encoded (heap-built rows and non-template mapped rows
// never are). The returned template is immutable and borrowed from mapped
// state; the caller must not retain it past this segment generation.
func (s *Segment) TemplateAt(i int) (*DocumentTemplate, bool) {
	m := s.mappedDocs
	if m == nil {
		return nil, false
	}
	if m.compactRefs == nil {
		return s.templateAtSlow(m, i)
	}
	r := &m.compactRefs[s.mappedBase+uint64(i)]
	kind, meta := r.kind, r.meta
	if kind < storeOwnedDocTemplate || kind > storeOwnedDocTemplateLength8 || int(meta) >= len(m.templates) {
		runtime.KeepAlive(m)
		return nil, false
	}
	template := m.templates[meta]
	runtime.KeepAlive(m)
	return template, true
}

func (s *Segment) templateAtSlow(m *storeMappedDocs, i int) (*DocumentTemplate, bool) {
	index := s.mappedBase + uint64(i)
	var kind uint8
	var shapeID uint32
	if m.ownedRefs != nil {
		r := &m.ownedRefs[index]
		kind, shapeID = r.kind, uint32(r.shapeID)
	} else {
		r := &m.refs[index]
		kind, shapeID = r.kind, r.shapeID
	}
	if !storeOwnedDocIsTemplate(kind) || int(shapeID) >= len(m.templates) {
		runtime.KeepAlive(m)
		return nil, false
	}
	template := m.templates[shapeID]
	runtime.KeepAlive(m)
	return template, true
}

// TemplateSpan returns one field's source coordinates for a templated row,
// packed as start | end<<16 into the row's original document bytes. Ordinal 0
// is the whole-document root span; higher ordinals index template fields. It
// lets a batch reader locate a field without widening the row to a classic tape.
func (s *Segment) TemplateSpan(i int, template *DocumentTemplate, ordinal int) uint32 {
	index := s.mappedBase + uint64(i)
	if ordinal == 0 {
		start, end := storeRootSpan(s.RawAt(i))
		return start | end<<16
	}
	var sourceOff uint64
	var srcLen uint32
	var kind uint8
	if s.mappedDocs.compactRefs != nil {
		r := &s.mappedDocs.compactRefs[index]
		sourceOff, srcLen, kind = r.sourceOff, r.srcLen, r.kind
	} else if s.mappedDocs.ownedRefs != nil {
		r := &s.mappedDocs.ownedRefs[index]
		sourceOff, srcLen, kind = r.sourceOff, r.srcLen, r.kind
	} else {
		r := &s.mappedDocs.refs[index]
		sourceOff, srcLen, kind = r.sourceOff, r.srcLen, r.kind
	}
	spanIndex := template.spanIndex[ordinal]
	if spanIndex == ^uint16(0) {
		return 0
	}
	base := storeMappedCompactTapeOffset(sourceOff + uint64(srcLen))
	var span uint32
	switch kind {
	case storeOwnedDocTemplate8:
		off := base + uint64(spanIndex)*storeOwnedTemplate8SpanLen
		span = uint32(s.source[off]) | uint32(s.source[off+1])<<16
	case storeOwnedDocTemplateLength8:
		off := base + uint64(spanIndex)*storeOwnedTemplateLength8SpanLen
		start := uint32(binary.LittleEndian.Uint16(s.source[off : off+2]))
		span = start | (start+uint32(s.source[off+2]))<<16
	default:
		off := base + uint64(spanIndex)*storeOwnedTemplateSpanLen
		span = binary.LittleEndian.Uint32(s.source[off : off+storeOwnedTemplateSpanLen])
	}
	runtime.KeepAlive(s.mappedDocs)
	return span
}

// templateRowMeta extracts sourceOff, srcLen, and kind for mapped row i in one
// descriptor load. Callers must keep s.mappedDocs alive past the last read of
// s.source derived from these offsets.
func (s *Segment) templateRowMeta(i int) (sourceOff uint64, srcLen uint32, kind uint8) {
	m := s.mappedDocs
	index := s.mappedBase + uint64(i)
	if m.compactRefs != nil {
		r := &m.compactRefs[index]
		return r.sourceOff, r.srcLen, r.kind
	}
	return s.templateRowMetaSlow(m, index)
}

//go:noinline
func (s *Segment) templateRowMetaSlow(m *storeMappedDocs, index uint64) (sourceOff uint64, srcLen uint32, kind uint8) {
	if m.ownedRefs != nil {
		r := &m.ownedRefs[index]
		return r.sourceOff, r.srcLen, r.kind
	}
	r := &m.refs[index]
	return r.sourceOff, r.srcLen, r.kind
}

// templateRowSpanRaw reads a single templated row's source slice and field span
// in one descriptor load and one KeepAlive, avoiding the redundant per-row
// descriptor lookups that calling TemplateSpan followed by DocAt incurs.
func (s *Segment) templateRowSpanRaw(i int, template *DocumentTemplate, ordinal int) (src []byte, span uint32) {
	m := s.mappedDocs
	index := s.mappedBase + uint64(i)
	var sourceOff uint64
	var srcLen uint32
	var kind uint8
	if m.compactRefs != nil {
		r := &m.compactRefs[index]
		sourceOff, srcLen, kind = r.sourceOff, r.srcLen, r.kind
	} else {
		sourceOff, srcLen, kind = s.templateRowMetaSlow(m, index)
	}
	srcEnd := sourceOff + uint64(srcLen)
	source := s.source
	src = source[sourceOff:srcEnd:srcEnd]
	if ordinal == 0 {
		start, end := storeRootSpan(src)
		runtime.KeepAlive(m)
		return src, start | end<<16
	}
	spanIndex := template.spanIndex[ordinal]
	if spanIndex == ^uint16(0) {
		runtime.KeepAlive(m)
		return src, 0
	}
	base := (srcEnd + 1) &^ 1
	switch kind {
	case storeOwnedDocTemplate8:
		off := base + uint64(spanIndex)*storeOwnedTemplate8SpanLen
		_ = source[off+1]
		span = uint32(source[off]) | uint32(source[off+1])<<16
	case storeOwnedDocTemplateLength8:
		off := base + uint64(spanIndex)*storeOwnedTemplateLength8SpanLen
		_ = source[off+2]
		start := uint32(source[off]) | uint32(source[off+1])<<8
		span = start | (start+uint32(source[off+2]))<<16
	default:
		off := base + uint64(spanIndex)*storeOwnedTemplateSpanLen
		span = binary.LittleEndian.Uint32(source[off : off+storeOwnedTemplateSpanLen])
	}
	runtime.KeepAlive(m)
	return src, span
}

func (s *Segment) synthStoreTemplate(i int, template *DocumentTemplate, dst []vibejson.IndexEntry) []vibejson.IndexEntry {
	entries := template.Index.Entries
	dst = append(dst, entries...)
	base := len(dst) - len(entries)
	out := dst[base:]

	sourceOff, srcLen, kind := s.templateRowMeta(i)
	srcEnd := sourceOff + uint64(srcLen)
	src := s.source[sourceOff:srcEnd:srcEnd]
	rootStart, rootEnd := storeRootSpan(src)
	out[0].Start, out[0].End = rootStart, rootEnd

	tape := s.source[storeMappedCompactTapeOffset(srcEnd):]
	spanIdx := template.spanIndex
	switch kind {
	case storeOwnedDocTemplate8:
		for ordinal := 1; ordinal < len(entries); ordinal++ {
			si := spanIdx[ordinal]
			if si == ^uint16(0) {
				continue
			}
			off := uint64(si) * storeOwnedTemplate8SpanLen
			out[ordinal].Start = uint32(tape[off])
			out[ordinal].End = uint32(tape[off+1])
		}
	case storeOwnedDocTemplateLength8:
		for ordinal := 1; ordinal < len(entries); ordinal++ {
			si := spanIdx[ordinal]
			if si == ^uint16(0) {
				continue
			}
			off := uint64(si) * storeOwnedTemplateLength8SpanLen
			start := uint32(binary.LittleEndian.Uint16(tape[off : off+2]))
			out[ordinal].Start = start
			out[ordinal].End = start + uint32(tape[off+2])
		}
	default:
		for ordinal := 1; ordinal < len(entries); ordinal++ {
			si := spanIdx[ordinal]
			if si == ^uint16(0) {
				continue
			}
			off := uint64(si) * storeOwnedTemplateSpanLen
			span := binary.LittleEndian.Uint32(tape[off : off+storeOwnedTemplateSpanLen])
			out[ordinal].Start = span & 0xffff
			out[ordinal].End = span >> 16
		}
	}

	for ordinal := 1; ordinal < len(entries); ordinal++ {
		entry := &out[ordinal]
		if entry.Flags()&document.TapeFlagKey == 0 {
			continue
		}
		j := int(out[ordinal+1].Start) - 1
		for j >= 0 && isJSONWhitespace(src[j]) {
			j--
		}
		j--
		for j >= 0 && isJSONWhitespace(src[j]) {
			j--
		}
		end := uint32(j) + 1
		representative := &entries[ordinal]
		entry.Start = end - (representative.End - representative.Start)
		entry.End = end
	}
	runtime.KeepAlive(s.mappedDocs)
	return dst
}

func (s *Segment) widenStoreTemplate(i int, template *DocumentTemplate) vibejson.Index {
	s.widenMu.Lock()
	defer s.widenMu.Unlock()
	if entries, ok := s.widened[i]; ok {
		return vibejson.Index{Src: s.DocAt(i).Src, Entries: entries}
	}
	entries := s.synthStoreTemplate(i, template, make([]vibejson.IndexEntry, 0, len(template.Index.Entries)))
	if s.widened == nil {
		s.widened = make(map[int][]vibejson.IndexEntry)
	}
	s.widened[i] = entries
	return vibejson.Index{Src: s.DocAt(i).Src, Entries: entries}
}

type storeTemplatePointerHint struct {
	template *DocumentTemplate
	ordinal  int
	ok       bool
	err      error
}

type storeTemplateFieldHint struct {
	template *DocumentTemplate
	ordinal  int32
}

func (h *storeTemplateFieldHint) lookup(template *DocumentTemplate, key vibejson.CompiledKey) int {
	if h.template == template {
		return int(h.ordinal)
	}
	node, ok := template.Index.Root().GetCompiled(key)
	ordinal := -1
	if ok {
		base := unsafe.Pointer(unsafe.SliceData(template.Index.Entries))
		delta := uintptr(unsafe.Pointer(node.Entry)) - uintptr(base)
		candidate := int(delta / unsafe.Sizeof(vibejson.IndexEntry{}))
		if candidate >= 0 && candidate < len(template.Index.Entries) {
			ordinal = candidate
		}
	}
	h.template, h.ordinal = template, int32(ordinal)
	return ordinal
}

func (h *storeTemplatePointerHint) resolve(template *DocumentTemplate, pointer vibejson.CompiledPointer) (int, bool, error) {
	if h.template == template {
		return h.ordinal, h.ok, h.err
	}
	node, ok, err := template.Index.PointerCompiled(pointer)
	ordinal := 0
	if ok {
		base := unsafe.Pointer(unsafe.SliceData(template.Index.Entries))
		delta := uintptr(unsafe.Pointer(node.Entry)) - uintptr(base)
		ordinal = int(delta / unsafe.Sizeof(vibejson.IndexEntry{}))
		if ordinal < 0 || ordinal >= len(template.Index.Entries) {
			ok = false
		}
	}
	h.template, h.ordinal, h.ok, h.err = template, ordinal, ok, err
	return ordinal, ok, err
}
