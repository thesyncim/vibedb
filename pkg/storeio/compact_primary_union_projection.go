package storeio

import (
	"github.com/thesyncim/vibecodec/compactprimary"
)

// loadUnion projects top-level scalar columns directly from a single-shape
// sparse union stripe without reconstructing JSON rows or decoding unused
// columns. Absent fields are represented by a zero bit in ColumnBlock.Present,
// distinct from a stored JSON null (bit 1 with value "null").
func (w *ColumnBlockWorkspace) loadUnion(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int,
) bool {
	u, ok := leaf.unionShapeEntry(0)
	if !ok || end > u.rows {
		return false
	}
	fields := len(resolvers)
	w.blocks = columnGrow(w.blocks, fields)
	if cap(w.columns) < fields {
		next := make([]columnBlockScratch, fields)
		copy(next, w.columns[:cap(w.columns)])
		w.columns = next
	}
	w.columns = w.columns[:fields]
	dict := leaf.dict.rawTableDict()

	for i := range fields {
		if len(resolvers[i].segments) != 1 {
			return false
		}
		target := resolvers[i].segment(0)
		var loc compactprimary.UnionColumnLocator
		loc, _, ok = compactprimary.LocateUnionColumn(&u.inner, dict, target, w.keys[:0])
		if !ok {
			return false
		}
		dst := &w.columns[i]
		if !loc.Found {
			if !u.hasKV {
				w.blocks[i] = ColumnBlock{Kind: ColumnBlockMissing}
				continue
			}
			kv, valid := compactprimary.OpenUnionKVWithDict(loc.AfterStreamsRaw, u.rows, dict)
			if !valid {
				return false
			}
			var nulls []uint64
			var denseCount int
			var missing bool
			dst.data, dst.unionSpans, nulls, _, denseCount, missing, ok = compactprimary.ProjectUnionKVColumn(
				&kv, u.rows, start, end, target, w.keys[:0], dst.data, dst.unionSpans, dst.nulls,
			)
			if !ok {
				return false
			}
			copyUnionSpans(dst)
			if nulls != nil {
				dst.nulls = nulls
			}
			w.blocks[i] = finishUnionBlock(dst, nulls, denseCount, missing)
			continue
		}
		var nulls []uint64
		var denseCount int
		var missing bool
		dst.data, dst.unionSpans, nulls, denseCount, missing, ok = compactprimary.ProjectUnionColumnDense(
			&u.inner, &loc, start, end, dst.data, dst.unionSpans, dst.nulls,
		)
		if !ok {
			return false
		}
		copyUnionSpans(dst)
		if nulls != nil {
			dst.nulls = nulls
		}
		w.blocks[i] = finishUnionBlock(dst, nulls, denseCount, missing)
	}
	return true
}

func copyUnionSpans(dst *columnBlockScratch) {
	dst.spans = columnGrow(dst.spans, len(dst.unionSpans))
	for i, s := range dst.unionSpans {
		dst.spans[i] = ColumnSpan{Start: s.Start, End: s.End}
	}
}

func finishUnionBlock(dst *columnBlockScratch, nulls []uint64, denseCount int, missing bool) ColumnBlock {
	if missing || denseCount == 0 {
		return ColumnBlock{Kind: ColumnBlockMissing}
	}
	return ColumnBlock{Kind: ColumnBlockJSON, Nulls: nulls, Count: denseCount, Data: dst.data, Spans: dst.spans}
}

// prepareUnionProjectionShape resolves requested RFC 6901 paths against a
// union shape's dense columns without reconstructing JSON rows.
// stream.hole encodes: UnifiedHoleAbsent (missing across all union rows),
// UnifiedHoleContainer (unsupported / KV-bag fallback), 0 (always-present
// dense column), or varIdx+1 (variable dense column with presence bit varIdx).
func (v *CompactPrimaryStripeView) prepareUnionProjectionShape(
	shape int,
	resolvers []UnifiedHoleResolver,
	meta *UnifiedProjectionShapeWorkspace,
	streams []UnifiedProjectionStreamWorkspace,
	keyScratch []byte,
) bool {
	u, ok := v.unionShapeEntry(shape)
	if !ok || u.rows < 0 || len(resolvers) == 0 || len(streams) < len(resolvers) {
		meta.unsupported = true
		return false
	}
	meta.rows = u.rows
	meta.start = 0
	meta.unsupported = false
	meta.union = true
	meta.raw = false

	var segStack [16][]byte
	var specStack [16]compactprimary.UnionProjectionFieldSpec
	var firstSegs [][]byte
	var specs []compactprimary.UnionProjectionFieldSpec
	if len(resolvers) <= len(segStack) {
		firstSegs = segStack[:len(resolvers)]
		specs = specStack[:len(resolvers)]
	} else {
		firstSegs = make([][]byte, len(resolvers))
		specs = make([]compactprimary.UnionProjectionFieldSpec, len(resolvers))
	}
	for field := range resolvers {
		if len(resolvers[field].segments) == 0 {
			meta.unsupported = true
			return false
		}
		firstSegs[field] = resolvers[field].segment(0)
	}
	if _, ok = compactprimary.PrepareUnionProjectionColumns(&u.inner, v.dict.rawTableDict(), firstSegs, specs, keyScratch[:0]); !ok {
		meta.unsupported = true
		return false
	}
	for field := range resolvers {
		streams[field].hole = specs[field].Hole
		if specs[field].Hole >= 0 {
			streams[field].view = compactStreamViewFromCodec(specs[field].Stream, v.dict)
		} else {
			streams[field].view = compactStreamView{}
		}
		streams[field].state = compactProjectionSequentialState{next: -1}
	}
	return true
}

func (v *CompactPrimaryStripeView) compactProjectionUnionFieldAt(
	shape, rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleAbsent {
		*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
		return valueScratch, true
	}
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	u, ok := v.unionShapeEntry(shape)
	if !ok || rowOrdinal < 0 || rowOrdinal >= u.rows {
		return valueScratch, false
	}
	denseOrd := rowOrdinal
	if stream.hole > 0 {
		varIdx := stream.hole - 1
		if varIdx >= u.varCols {
			return valueScratch, false
		}
		if !u.bitAt(u.rowMask(rowOrdinal), varIdx) {
			*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
			return valueScratch, true
		}
		denseOrd = u.denseOrdinal(rowOrdinal, varIdx)
	}
	start := len(valueScratch)
	if len(resolver.segments) == 1 {
		var fieldOK bool
		valueScratch, fieldOK = stream.view.projectionFieldAt(
			denseOrd, valueScratch, field, &stream.state,
		)
		if !fieldOK {
			return valueScratch[:start], false
		}
		if (field.Kind == UnifiedProjectionFieldJSON || field.Kind == UnifiedProjectionFieldBorrowedJSON) &&
			len(field.JSON) > 0 && (field.JSON[0] == '{' || field.JSON[0] == '[') {
			return valueScratch[:start], false
		}
		return valueScratch, true
	}
	return stream.view.projectCanonicalObjectField(denseOrd, resolver, 1, valueScratch, field)
}

func compactProjectionRawFieldAt(
	rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	if stream.hole == UnifiedHoleContainer || stream.hole < 0 {
		return valueScratch, false
	}
	return stream.view.projectCanonicalObjectField(rowOrdinal, resolver, 0, valueScratch, field)
}

// A union column has already consumed the first path segment. A raw
// document starts at the root. Both use the same bounded rendering buffer.
func (stream *compactStreamView) projectCanonicalObjectField(
	rowOrdinal int,
	resolver *UnifiedHoleResolver,
	firstSeg int,
	valueScratch []byte,
	field *UnifiedProjectionField,
) ([]byte, bool) {
	_, peak, bounded := stream.projectionValueLen(rowOrdinal)
	if !bounded || peak > 1024 {
		return valueScratch, false
	}
	var segStack [16][]byte
	var segs [][]byte
	if len(resolver.segments) <= len(segStack) {
		segs = segStack[:len(resolver.segments)]
	} else {
		segs = make([][]byte, len(resolver.segments))
	}
	for i := firstSeg; i < len(resolver.segments); i++ {
		segs[i] = resolver.segment(i)
	}
	cs := stream.toCodec()
	out, val, missing, ok := compactprimary.ProjectCanonicalObjectField(&cs, rowOrdinal, segs, firstSeg, valueScratch)
	if !ok {
		return valueScratch, false
	}
	if missing {
		*field = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
		return out, true
	}
	*field = UnifiedProjectionField{
		JSON: val,
		Kind: UnifiedProjectionFieldJSON,
	}
	return out, true
}
