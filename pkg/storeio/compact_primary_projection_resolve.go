package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibejson"
)

type compactProjectionVCCState = compactprimary.ProjectionVCCState

func (e compactPrimaryShapeView) toCodec() compactprimary.ShapeView {
	return compactprimary.ShapeView{
		Rows: e.rows,
		Template: compactprimary.TemplateView{
			Raw:    e.template.raw,
			Holes:  e.template.holes,
			Ends:   e.template.ends,
			Static: e.template.static,
		},
		StreamRaw: e.streamRaw,
		Dict:      e.dict.rawTableDict(),
	}
}

func (t compactPrimaryTemplateView) toCodec() compactprimary.TemplateView {
	return compactprimary.TemplateView{
		Raw:    t.raw,
		Holes:  t.holes,
		Ends:   t.ends,
		Static: t.static,
	}
}

func (v *CompactPrimaryStripeView) projectionVCCFieldAt(
	shape int,
	view *compactstream.View,
	row int,
	vcc *compactProjectionVCCState,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if vcc == nil {
		return valueScratch, false
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || !vcc.Ensure(shape, entry.toCodec(), v.rows, v.hasVCC1()) {
		return valueScratch, false
	}
	return compactprimary.ProjectionVCCFieldAt(view, row, vcc, valueScratch, field)
}

// compactProjectionStreamAt resolves one scalar hole in a compact shape.
func compactProjectionStreamAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	stream, ok := compactprimary.ProjectionStreamAt(entry.toCodec(), hole, leafRows)
	if !ok {
		return compactStreamView{}, false
	}
	return compactStreamViewFromCodec(stream, entry.dict), true
}

// prepareProjectionShape resolves all requested paths and records their
// compact streams before a row callback can publish a result.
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
		meta.Unsupported = true
		return false
	}
	meta.Rows = entry.rows
	meta.Start = 0
	meta.Unsupported = false
	meta.Union = false
	meta.Raw = false
	if entry.template.holes == 1 && len(entry.template.static) == 0 {
		stream, ok := compactprimary.ProjectionStreamAt(entry.toCodec(), 0, v.rows)
		if !ok {
			meta.Unsupported = true
			return false
		}
		meta.Raw = true
		for field := range resolvers {
			if resolvers[field].SegmentCount() == 0 {
				meta.Unsupported = true
				return false
			}
			streams[field].Hole = 0
			streams[field].View = stream
			streams[field].State = compactProjectionSequentialState{Next: -1}
		}
		return true
	}
	var skeleton [1024]byte
	var tape [128]vibejson.IndexEntry
	filled, index, ok := primaryleaf.BuildBoundedTemplateIndex(entry.template.toCodec(), keyScratch, skeleton[:], tape[:])
	if !ok {
		meta.Unsupported = true
		return false
	}
	if !primaryleaf.ResolveCompactProjectionFieldsLast(filled, index, resolvers, keyScratch, streams) {
		meta.Unsupported = true
		return false
	}
	for field := range resolvers {
		hole := streams[field].Hole
		if hole == UnifiedHoleAbsent || hole < 0 {
			streams[field].View = compactstream.View{}
			continue
		}
		stream, ok := compactprimary.ProjectionStreamAt(entry.toCodec(), hole, v.rows)
		if !ok {
			streams[field].Hole = UnifiedHoleContainer
			streams[field].View = compactstream.View{}
			continue
		}
		streams[field].View = stream
	}
	return true
}

func resolveProjectionTemplate(resolver *UnifiedHoleResolver, entry compactPrimaryTemplateView, keyScratch []byte) int {
	return resolver.ResolveProjectionTemplate(entry.toCodec(), keyScratch)
}

func compactProjectionTemplateIndex(
	entry compactPrimaryTemplateView,
	skeleton []byte,
	tape []vibejson.IndexEntry,
) (filled []byte, index vibejson.Index, ok bool) {
	return compactprimary.CompactProjectionTemplateIndex(entry.toCodec(), skeleton, tape)
}

func compactProjectionKeyBytes(
	src []byte,
	key *vibejson.IndexEntry,
	scratch []byte,
) ([]byte, bool) {
	return compactprimary.CompactProjectionKeyBytes(src, key, scratch)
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
	vcc := compactProjectionVCCState{Shape: -1}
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
		if !sw.Prepared {
			base := shape * len(resolvers)
			sw.Prepared = true
			if !v.prepareProjectionShape(
				shape, resolvers, sw,
				streamWork[base:base+len(resolvers)], valueScratch,
			) {
				sw.Unsupported = true
				return false, false, valueScratch, nil
			}
		}
		if sw.Unsupported {
			return false, false, valueScratch, nil
		}
		ordinal := v.shapeOrdinal(row, shape)
		if ordinal < 0 || ordinal >= sw.Rows {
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
		if shapeSeen[shape] > shapeWork[shape].Rows {
			return false, false, valueScratch, nil
		}
	}
	return true, false, valueScratch, nil
}
