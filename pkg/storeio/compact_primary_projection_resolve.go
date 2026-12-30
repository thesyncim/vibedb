package storeio

import (
	"bytes"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

type compactProjectionVCCState struct {
	shape int
	count int
	valid bool
	refs  [vccMaxRefHoles]compactStreamView
}

func (s *compactProjectionVCCState) ensure(v *CompactPrimaryStripeView, shape int) bool {
	if s.shape == shape {
		return s.valid
	}
	s.shape = shape
	s.valid = false
	s.count = 0
	if !v.hasVCC1() {
		return false
	}
	entry, ok := v.shapeEntry(shape)
	if !ok {
		return false
	}
	s.valid = loadVCC1RefStreams(entry, v.rows, &s.refs, &s.count)
	return s.valid
}

func canonicalIntOrBorrowedField(entry []byte) UnifiedProjectionField {
	if integer, canonical := CanonicalIntValue(entry); canonical {
		return UnifiedProjectionField{
			Integer: integer,
			Kind:    UnifiedProjectionFieldInteger,
		}
	}
	return UnifiedProjectionField{
		JSON: entry,
		Kind: UnifiedProjectionFieldBorrowedJSON,
	}
}

func (v *CompactPrimaryStripeView) projectionVCCFieldAt(
	shape int,
	view *compactStreamView,
	row int,
	vcc *compactProjectionVCCState,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if vcc == nil || !vcc.ensure(v, shape) {
		return valueScratch, false
	}
	switch view.kind {
	case compactStreamCrossDelta:
		val, isDate, ok := view.decodeCrossDeltaValueAt(&vcc.refs, vcc.count, row)
		if !ok {
			return valueScratch, false
		}
		if !isDate {
			*field = UnifiedProjectionField{
				Integer: val,
				Kind:    UnifiedProjectionFieldInteger,
			}
			return valueScratch, true
		}
		if cap(valueScratch)-len(valueScratch) < 12 {
			return valueScratch, false
		}
		start := len(valueScratch)
		valueScratch = appendCompactDate(valueScratch, int32(val))
		*field = UnifiedProjectionField{
			JSON: valueScratch[start:],
			Kind: UnifiedProjectionFieldJSON,
		}
		return valueScratch, true
	case compactStreamCrossFD:
		bID, ok := view.decodeCrossFDValueIDAt(&vcc.refs, vcc.count, row)
		if !ok {
			return valueScratch, false
		}
		entry, ok := view.dictionaryEntry(bID)
		if !ok {
			return valueScratch, false
		}
		*field = canonicalIntOrBorrowedField(entry)
		return valueScratch, true
	default:
		return valueScratch, false
	}
}

// projectionFieldAt resolves one selected stream row. Native integers
// and dictionary entries bypass both formatting and projection scratch. The
// remaining codecs retain the existing bounded render path, including the
// restart peak admission that protects earlier fields in the same callback.
func (v *compactStreamView) projectionFieldAt(
	row int, valueScratch []byte,
	field *UnifiedProjectionField, state *compactProjectionSequentialState,
) (scratch []byte, ok bool) {
	if v == nil || field == nil || row < 0 || row >= v.count {
		return valueScratch, false
	}
	if value, native := v.projectionIntegerValue(row, state); native {
		*field = UnifiedProjectionField{
			Integer: value,
			Kind:    UnifiedProjectionFieldInteger,
		}
		return valueScratch, true
	}
	if value, dictionary := v.projectionDictionaryEntry(row); dictionary {
		*field = canonicalIntOrBorrowedField(value)
		return valueScratch, true
	}
	if v.kind == compactStreamPrefixInt || v.kind == compactStreamRankAffine {
		return v.projectionPrefixFieldAt(
			row, valueScratch, field, state,
		)
	}
	required, peak, bounded := v.projectionValueLen(row)
	if !bounded || peak > cap(valueScratch)-len(valueScratch) {
		return valueScratch, false
	}
	start := len(valueScratch)
	beforeCap := cap(valueScratch)
	valueScratch, bounded = v.appendValue(valueScratch, row)
	if !bounded || cap(valueScratch) != beforeCap ||
		len(valueScratch)-start != required {
		return valueScratch, false
	}
	*field = UnifiedProjectionField{
		JSON: valueScratch[start:],
		Kind: UnifiedProjectionFieldJSON,
	}
	return valueScratch, true
}

// compactProjectionStreamAt resolves one scalar hole in a compact shape.
// CompactPrimaryStripe admission has already validated the enclosing stream;
// this helper repeats only the bounded stream walk needed to reach the hole.
func compactProjectionStreamAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	if hole < 0 || hole >= entry.template.holes {
		return compactStreamView{}, false
	}
	streamRaw := entry.streamRaw
	for at := 0; at < hole; at++ {
		encLen, okLen := compactStreamEncodedLen(streamRaw)
		if !okLen {
			return compactStreamView{}, false
		}
		streamRaw = streamRaw[encLen:]
	}
	stream, admitted := admittedCompactStreamWithDict(streamRaw, entry.dict)
	if !admitted || !stream.matchesShapeRows(entry.rows, leafRows) {
		return compactStreamView{}, false
	}
	return stream, true
}

// prepareProjectionShape resolves all requested paths and records their
// compact streams before a row callback can publish a result. A path must name
// exactly one scalar hole in every admitted shape. Container paths decline so
// the generic executor remains authoritative for structure semantics; absent
// paths are retained as explicit missing fields and require no stream.
func (v *CompactPrimaryStripeView) prepareProjectionShape(
	shape int,
	resolvers []UnifiedHoleResolver,
	meta *UnifiedProjectionShapeWorkspace,
	streams []UnifiedProjectionStreamWorkspace,
	keyScratch []byte,
) bool {
	if v == nil || meta == nil || shape < 0 || shape >= v.shapeCount ||
		len(streams) < len(resolvers) {
		return false
	}
	if v.isUnionShape(shape) {
		return v.prepareUnionProjectionShape(shape, resolvers, meta, streams, keyScratch)
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || entry.rows < 0 {
		meta.unsupported = true
		return false
	}
	meta.rows = entry.rows
	meta.start = 0
	meta.unsupported = false
	meta.union = false
	meta.raw = false
	if entry.template.holes == 1 && len(entry.template.static) == 0 {
		stream, ok := compactProjectionStreamAt(entry, 0, v.rows)
		if !ok {
			meta.unsupported = true
			return false
		}
		meta.raw = true
		for field := range resolvers {
			if resolvers[field].SegmentCount() == 0 {
				meta.unsupported = true
				return false
			}
			streams[field].hole = 0
			streams[field].view = stream
			streams[field].state = compactProjectionSequentialState{next: -1}
		}
		return true
	}
	var skeleton [1024]byte
	var tape [128]vibejson.IndexEntry
	filled, index, ok := buildBoundedTemplateIndex(entry.template, keyScratch, skeleton[:], tape[:])
	if !ok {
		meta.unsupported = true
		return false
	}
	if !resolveCompactProjectionFieldsLast(
		filled, index, resolvers, keyScratch, streams,
	) {
		meta.unsupported = true
		return false
	}
	for field := range resolvers {
		hole := streams[field].hole
		if hole == UnifiedHoleAbsent {
			streams[field].view = compactStreamView{}
			continue
		}
		if hole < 0 {
			// Keep the shape usable for a filter prefix. A container is only
			// unsupported when this field is actually consumed; output-only
			// containers must not force rejected rows through reconstruction.
			streams[field].view = compactStreamView{}
			continue
		}
		stream, ok := compactProjectionStreamAt(entry, hole, v.rows)
		if !ok {
			// A malformed/unsupported stream is handled at the first field
			// access, where the match lane can still use an already-decoded
			// prefix and the cursor can hand one raw row to its fallback.
			streams[field].hole = UnifiedHoleContainer
			streams[field].view = compactStreamView{}
			continue
		}
		streams[field].view = stream
	}
	return true
}

func buildBoundedTemplateIndex(
	entry compactPrimaryTemplateView,
	keyScratch, skeleton []byte,
	tape []vibejson.IndexEntry,
) ([]byte, vibejson.Index, bool) {
	filled, index, ok := compactProjectionTemplateIndex(entry, skeleton, tape)
	if !ok {
		return nil, vibejson.Index{}, false
	}
	for _, e := range index.Entries {
		if e.Flags()&document.TapeFlagEscaped != 0 && uint64(e.End-e.Start) > uint64(cap(keyScratch)) {
			return nil, vibejson.Index{}, false
		}
	}
	return filled, index, true
}

// Projection admission must not grow the reusable filter when a later
// snapshot contains a wider template. Use fixed stack arenas and the existing
// path walker; shapes exceeding either arena use the generic reader.
func resolveProjectionTemplate(resolver *UnifiedHoleResolver, entry compactPrimaryTemplateView, keyScratch []byte) int {
	var skeleton [1024]byte
	var tape [128]vibejson.IndexEntry
	filled, index, ok := buildBoundedTemplateIndex(entry, keyScratch, skeleton[:], tape[:])
	if !ok {
		return UnifiedHoleContainer
	}
	_, result, matched, ok := resolveWalkLastWithScratch(
		resolver, filled, index.Entries, 0, 0, 0, keyScratch[:0],
	)
	if !ok || !matched {
		return UnifiedHoleAbsent
	}
	return result
}

func resolveWalkLastWithScratch(
	r *UnifiedHoleResolver,
	src []byte, entries []vibejson.IndexEntry, i, seg, hole int,
	keyScratch []byte,
) (nextHole, result int, matched, ok bool) {
	if r == nil || i < 0 || i >= len(entries) {
		return hole, UnifiedHoleAbsent, false, false
	}
	e := &entries[i]
	kind := e.Kind()
	if kind != document.Array && kind != document.Object {
		if e.Next != 1 {
			return hole, UnifiedHoleAbsent, false, false
		}
		if seg == r.SegmentCount() {
			return hole + 1, hole, true, true
		}
		return hole + 1, UnifiedHoleAbsent, true, true
	}
	if seg == r.SegmentCount() {
		count, ok := compactProjectionSubtreeHoles(entries, i)
		if !ok {
			return hole, UnifiedHoleAbsent, false, false
		}
		return hole + count, UnifiedHoleContainer, true, true
	}
	switch kind {
	case document.Array:
		count := int(e.Count())
		target := r.SegmentIndex(seg)
		if target < 0 || target >= count {
			n, ok := compactProjectionSubtreeHoles(entries, i)
			if !ok {
				return hole, UnifiedHoleAbsent, false, false
			}
			return hole + n, UnifiedHoleAbsent, true, true
		}
		child := i + 1
		var resultValue int
		for m := 0; m < count; m++ {
			if child < 0 || child >= len(entries) {
				return hole, UnifiedHoleAbsent, false, false
			}
			value := child
			if m == target {
				next, candidate, found, childOK := resolveWalkLastWithScratch(
					r, src, entries, value, seg+1, hole, keyScratch,
				)
				if !childOK || !found {
					return hole, UnifiedHoleAbsent, false, false
				}
				hole, resultValue = next, candidate
			} else {
				n, childOK := compactProjectionSubtreeHoles(entries, value)
				if !childOK {
					return hole, UnifiedHoleAbsent, false, false
				}
				hole += n
			}
			step := int(entries[value].Next)
			if step <= 0 || step > len(entries)-value {
				return hole, UnifiedHoleAbsent, false, false
			}
			child = value + step
		}
		return hole, resultValue, true, true
	case document.Object:
		count := int(e.Count())
		child := i + 1
		foundKey := false
		resultValue := UnifiedHoleAbsent
		targetSeg := r.Segment(seg)
		for range count {
			if child < 0 || child+1 >= len(entries) {
				return hole, UnifiedHoleAbsent, false, false
			}
			key := &entries[child]
			value := child + 1
			if key.Flags()&document.TapeFlagKey == 0 {
				return hole, UnifiedHoleAbsent, false, false
			}
			keyBytes, keyOK := compactProjectionKeyBytes(src, key, keyScratch)
			if !keyOK {
				return hole, UnifiedHoleAbsent, false, false
			}
			if bytes.Equal(keyBytes, targetSeg) {
				next, candidate, found, childOK := resolveWalkLastWithScratch(
					r, src, entries, value, seg+1, hole, keyScratch,
				)
				if !childOK || !found {
					return hole, UnifiedHoleAbsent, false, false
				}
				hole, resultValue, foundKey = next, candidate, true
			} else {
				n, childOK := compactProjectionSubtreeHoles(entries, value)
				if !childOK {
					return hole, UnifiedHoleAbsent, false, false
				}
				hole += n
			}
			step := int(entries[value].Next)
			if step <= 0 || step > len(entries)-value {
				return hole, UnifiedHoleAbsent, false, false
			}
			child = value + step
		}
		if !foundKey {
			resultValue = UnifiedHoleAbsent
		}
		return hole, resultValue, true, true
	}
	return hole, UnifiedHoleAbsent, false, false
}

// compactProjectionTemplateIndex fills one compact shape's holes with null
// and builds a single bounded tape. Callers keep skeleton and tape storage on
// their stack or in caller-owned workspace, so this helper performs no heap
// growth while preparing a shape.
func compactProjectionTemplateIndex(
	entry compactPrimaryTemplateView,
	skeleton []byte,
	tape []vibejson.IndexEntry,
) (filled []byte, index vibejson.Index, ok bool) {
	if entry.holes < 0 || len(entry.static) == 0 || len(entry.static) > len(skeleton) ||
		entry.holes > (len(skeleton)-len(entry.static))/4 ||
		entry.holes >= len(entry.ends)/4 {
		return nil, vibejson.Index{}, false
	}
	filled = skeleton[:0]
	previous := 0
	for segment := 0; segment <= entry.holes; segment++ {
		end := int(readUint32(entry.ends[segment*4:]))
		if end < previous || end > len(entry.static) {
			return nil, vibejson.Index{}, false
		}
		if segment > 0 {
			filled = append(filled, "null"...)
		}
		filled = append(filled, entry.static[previous:end]...)
		previous = end
	}
	index, err := vibejson.BuildIndex(filled, tape)
	if err != nil {
		return nil, vibejson.Index{}, false
	}
	return filled, index, true
}

// resolveCompactProjectionFieldsLast resolves every selected path against
// one already-built shape tape. Top-level paths use one object-member walk,
// which both shares duplicate-key comparisons and computes every selected
// hole ordinal from the same running count. Nested paths use the same tape and
// the SQL-LAST walker independently; they still avoid rebuilding the shape
// skeleton and index once per field.
func resolveCompactProjectionFieldsLast(
	src []byte,
	index vibejson.Index,
	resolvers []UnifiedHoleResolver,
	keyScratch []byte,
	streams []UnifiedProjectionStreamWorkspace,
) bool {
	if len(resolvers) == 0 || len(streams) < len(resolvers) ||
		len(index.Entries) == 0 {
		return false
	}
	for field := range resolvers {
		streams[field].hole = UnifiedHoleAbsent
		streams[field].view = compactStreamView{}
		streams[field].state = compactProjectionSequentialState{next: -1}
	}
	allTopLevel := true
	for field := range resolvers {
		if _, ok := resolvers[field].TopLevelSegment(); !ok {
			allTopLevel = false
			break
		}
	}
	if allTopLevel {
		return resolveCompactProjectionTopLevelLast(
			src, index.Entries, resolvers, keyScratch, streams,
		)
	}
	for field := range resolvers {
		_, result, matched, ok := resolveWalkLastWithScratch(
			&resolvers[field], src, index.Entries, 0, 0, 0, keyScratch[:0],
		)
		if !ok || !matched {
			return false
		}
		streams[field].hole = result
	}
	return true
}

// resolveCompactProjectionTopLevelLast handles the common flat-object case
// with one pass over object members. It overwrites a field on each matching
// member, so a duplicate container, scalar, or explicit null follows the
// query resolver's last-member semantics. Unselected subtrees are skipped by
// their validated hole counts rather than recursively parsed per field.
func resolveCompactProjectionTopLevelLast(
	src []byte,
	entries []vibejson.IndexEntry,
	resolvers []UnifiedHoleResolver,
	keyScratch []byte,
	streams []UnifiedProjectionStreamWorkspace,
) bool {
	if len(entries) == 0 || entries[0].Kind() != document.Object {
		return false
	}
	root := &entries[0]
	child := 1
	hole := 0
	for range int(root.Count()) {
		if child < 0 || child+1 >= len(entries) {
			return false
		}
		key := &entries[child]
		value := child + 1
		if key.Flags()&document.TapeFlagKey == 0 {
			return false
		}
		keyBytes, ok := compactProjectionKeyBytes(src, key, keyScratch)
		if !ok {
			return false
		}
		valueHoles, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			return false
		}
		candidate := hole
		if entries[value].Kind() == document.Array ||
			entries[value].Kind() == document.Object {
			candidate = UnifiedHoleContainer
		}
		for field := range resolvers {
			name, nameOK := resolvers[field].TopLevelSegment()
			if nameOK && bytes.Equal(keyBytes, name) {
				streams[field].hole = candidate
			}
		}
		hole += valueHoles
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return false
		}
		child = value + step
	}
	return true
}

// compactProjectionKeyBytes returns one borrowed decoded key spelling for the
// shared top-level walk. The key scratch is caller-owned and bounded; escaped
// keys that cannot fit decline before vibejson is asked to append into it.
func compactProjectionKeyBytes(
	src []byte,
	key *vibejson.IndexEntry,
	scratch []byte,
) ([]byte, bool) {
	if key == nil || key.Start >= key.End || uint64(key.End) > uint64(len(src)) {
		return nil, false
	}
	raw := src[key.Start:key.End]
	if key.Flags()&document.TapeFlagEscaped == 0 {
		if len(raw) < 2 {
			return nil, false
		}
		return raw[1 : len(raw)-1], true
	}
	if len(raw) > cap(scratch) {
		return nil, false
	}
	scratch = scratch[:0]
	node := vibejson.Node{Src: &src[0], Entry: key}
	scratch, _ = node.AppendText(scratch)
	return scratch, true
}

// VisitResolvedProjection visits selected scalar fields in physical row order.
// Values are appended to valueScratch and are valid only until visit returns.
// A positive limit stops before any later row is inspected; zero is an empty
// successful result and a negative limit means scan all rows.
func (v *CompactPrimaryStripeView) VisitResolvedProjection(
	resolvers []UnifiedHoleResolver,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	limit int,
	visit func(row int, fields []UnifiedProjectionField) error,
) (supported, stopped bool, scratch []byte, err error) {
	if v == nil || len(resolvers) == 0 || len(fields) < len(resolvers) ||
		len(shapeSeen) < v.shapeCount || len(shapeWork) < v.shapeCount ||
		len(streamWork) < v.shapeCount*len(resolvers) || visit == nil {
		return false, false, valueScratch, nil
	}
	if limit == 0 || v.rows == 0 {
		return true, limit == 0, valueScratch, nil
	}
	clear(shapeSeen[:v.shapeCount])
	clear(shapeWork[:v.shapeCount])
	clear(streamWork[:v.shapeCount*len(resolvers)])
	vcc := compactProjectionVCCState{shape: -1}
	for row := 0; row < v.rows; row++ {
		if limit > 0 && row >= limit {
			return true, true, valueScratch, nil
		}
		if v.IsOverflow(row) {
			return false, false, valueScratch, nil
		}
		shape := v.rowShape(row)
		if shape < 0 || shape >= v.shapeCount {
			return false, false, valueScratch, nil
		}
		sw := &shapeWork[shape]
		if !sw.prepared {
			base := shape * len(resolvers)
			sw.prepared = true
			if !v.prepareProjectionShape(
				shape, resolvers, sw,
				streamWork[base:base+len(resolvers)], valueScratch,
			) {
				sw.unsupported = true
				return false, false, valueScratch, nil
			}
		}
		if sw.unsupported {
			return false, false, valueScratch, nil
		}
		ordinal := v.shapeOrdinal(row, shape)
		if ordinal < 0 || ordinal >= sw.rows {
			return false, false, valueScratch, nil
		}
		numFields := len(resolvers)
		base := shape * numFields
		rowStreams := streamWork[base : base+numFields]
		valueScratch = valueScratch[:0]
		for field := range resolvers {
			var ok bool
			valueScratch, ok = v.decodeProjectionField(
				sw, shape, row, ordinal, &resolvers[field],
				&rowStreams[field], &vcc, valueScratch, &fields[field],
			)
			if !ok {
				return false, false, valueScratch, nil
			}
		}
		if err := visit(row, fields[:len(resolvers)]); err != nil {
			return false, false, valueScratch, err
		}
		shapeSeen[shape]++
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		if shapeSeen[shape] > shapeWork[shape].rows {
			return false, false, valueScratch, nil
		}
	}
	return true, false, valueScratch, nil
}
