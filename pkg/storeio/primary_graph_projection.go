package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/compactstream"
)

// ErrUnifiedProjectionFallbackUnsupported asks the cursor to decline the
// native range when a caller's bounded reconstruction scratch cannot hold a
// fallback row. It is kept separate from storage/callback errors so the query
// can retry the immutable range through its generic reader.
var ErrUnifiedProjectionFallbackUnsupported = errors.New(
	"storeio: bounded projection fallback unsupported",
)

// UnifiedProjectionFilter is reusable state for a set of direct scalar paths.
// Resolvers are kept separate from per-leaf stream views so the filter can be
// reused across a warmed execution without retaining page-backed bytes.
type UnifiedProjectionFilter struct {
	resolvers []UnifiedHoleResolver
}

// NewUnifiedProjectionFilter builds a direct scalar projection filter. Paths
// are RFC 6901 pointers; each resolver owns a copy of its path.
func NewUnifiedProjectionFilter(paths [][]byte) (*UnifiedProjectionFilter, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("%w: empty unified projection", ErrInvalidWrite)
	}
	f := &UnifiedProjectionFilter{
		resolvers: make([]UnifiedHoleResolver, len(paths)),
	}
	for i, path := range paths {
		if err := f.resolvers[i].SetPath(path); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// UnifiedProjectionProgress reports rows delivered by a successful projected
// scan. A declined or failed scan resets it to zero.
type UnifiedProjectionProgress struct {
	Scanned       int
	Matched       int
	NativeMatched int
}

// VisitProjected walks the cursor's bounded primary range in lexical order,
// decoding only the selected scalar fields. Values borrow the supplied value
// scratch until visit returns. A positive limit stops before later rows; a
// negative limit scans the complete range.
func (c *PrimaryGraphCursor) VisitProjected(
	f *UnifiedProjectionFilter,
	progress *UnifiedProjectionProgress,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	limit int,
	visit func(row uint64, fields []UnifiedProjectionField) error,
) (supported, stopped bool, scratch []byte, err error) {
	fieldCount := 0
	if f != nil {
		fieldCount = len(f.resolvers)
	}
	return c.VisitProjectedMatch(
		f, progress, fieldCount, shapeSeen, shapeWork, streamWork,
		fields, valueScratch, limit, nil, visit, nil,
	)
}

// VisitProjectedMatch walks one bounded range with a filter prefix. The prefix
// is decoded for every row and passed to match; the remaining fields are decoded
// only when match accepts the row. A row that cannot be answered by the compact
// scalar streams is reconstructed through the same cursor and handed to
// fallback, which lets the caller preserve progress without rescanning the
// prefix. fallback receives either inline JSON or an overflow reference (never
// both) and reports whether the row was accepted after its generic recheck.
func (c *PrimaryGraphCursor) VisitProjectedMatch(
	f *UnifiedProjectionFilter,
	progress *UnifiedProjectionProgress,
	filterCount int,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	limit int,
	match func(row uint64, fields []UnifiedProjectionField) (bool, error),
	visit func(row uint64, fields []UnifiedProjectionField) error,
	fallback func(row uint64, raw []byte, overflow PageRef) (bool, error),
) (supported, stopped bool, scratch []byte, err error) {
	return c.VisitProjectedMatchWithReserve(
		f, progress, filterCount, shapeSeen, shapeWork, streamWork,
		fields, valueScratch, limit, match, visit, fallback, nil, nil,
	)
}

func (v *CompactPrimaryStripeView) decodeProjectionField(
	meta *UnifiedProjectionShapeWorkspace,
	shape, row, rowOrdinal int,
	resolver *UnifiedHoleResolver,
	stream *UnifiedProjectionStreamWorkspace,
	vcc *compactProjectionVCCState,
	valueScratch []byte,
	out *UnifiedProjectionField,
) ([]byte, bool) {
	switch {
	case meta.Union:
		return v.compactProjectionUnionFieldAt(shape, rowOrdinal, resolver, stream, valueScratch, out)
	case meta.Raw:
		return compactProjectionRawFieldAt(rowOrdinal, resolver, stream, valueScratch, out)
	case stream.Hole == UnifiedHoleAbsent:
		*out = UnifiedProjectionField{Kind: UnifiedProjectionFieldMissing}
		return valueScratch, true
	}
	coord := stream.View.ShapeCoordinate(row, rowOrdinal)
	if stream.View.Kind() == compactstream.KindCrossDelta || stream.View.Kind() == compactstream.KindCrossFD {
		return v.projectionVCCFieldAt(shape, &stream.View, coord, vcc, valueScratch, out)
	}
	return compactProjectionFieldAt(&stream.View, coord, valueScratch, out, &stream.State)
}

func (c *PrimaryGraphCursor) decodeProjectionFieldRange(f *UnifiedProjectionFilter, meta *UnifiedProjectionShapeWorkspace, shape, row, rowOrdinal, base, from, to int, streamWork []UnifiedProjectionStreamWorkspace, fields []UnifiedProjectionField, vcc *compactProjectionVCCState, valueScratch []byte) ([]byte, bool) {
	for field := from; field < to; field++ {
		var ok bool
		if valueScratch, ok = c.leaf.decodeProjectionField(meta, shape, row, rowOrdinal, &f.resolvers[field], &streamWork[base+field], vcc, valueScratch, &fields[field]); !ok {
			return valueScratch, false
		}
	}
	return valueScratch, true
}

func (c *PrimaryGraphCursor) fallbackProjectedRow(
	row int,
	ordinal uint64,
	ref PageRef,
	fallback func(row uint64, raw []byte, overflow PageRef) (bool, error),
	reserveFallback func(required int) ([]byte, error),
) (accepted, handled bool, err error) {
	if fallback == nil {
		return false, false, nil
	}
	if ref != (PageRef{}) {
		accepted, err = fallback(ordinal, nil, ref)
		if err == ErrUnifiedProjectionFallbackUnsupported {
			return false, false, nil
		}
		return accepted, true, err
	}
	required, ok := c.leaf.valueLength(row)
	if !ok {
		return false, false, nil
	}
	if required > cap(c.spliceScratch) {
		if reserveFallback == nil {
			return false, false, nil
		}
		buffer, reserveErr := reserveFallback(required)
		if reserveErr != nil {
			return false, false, reserveErr
		}
		if cap(buffer) < required {
			return false, false, ErrUnifiedProjectionFallbackUnsupported
		}
		c.spliceScratch = buffer[:0]
	}
	dst := c.spliceScratch[:0:cap(c.spliceScratch)]
	dst, ok = c.leaf.AppendValue(dst, row)
	if !ok || len(dst) != required || cap(dst) != cap(c.spliceScratch) {
		return false, false, nil
	}
	c.spliceScratch = dst
	accepted, err = fallback(ordinal, c.spliceScratch, PageRef{})
	if err == ErrUnifiedProjectionFallbackUnsupported {
		return false, false, nil
	}
	return accepted, true, err
}

func (c *PrimaryGraphCursor) evalProjectedRow(
	f *UnifiedProjectionFilter,
	row int,
	ordinal uint64,
	shapeCount, fieldCount, filterCount int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	vcc *compactProjectionVCCState,
	valueScratch []byte,
	match func(row uint64, fields []UnifiedProjectionField) (bool, error),
	visit func(row uint64, fields []UnifiedProjectionField) error,
) (shape int, accepted, native bool, scratch []byte, err error) {
	shape = c.leaf.rowShape(row)
	if shape < 0 || shape >= shapeCount {
		return shape, false, false, valueScratch, nil
	}
	meta := &shapeWork[shape]
	base := shape * fieldCount
	if !meta.Prepared {
		meta.Prepared = true
		if !c.leaf.prepareProjectionShape(shape, f.resolvers, meta, streamWork[base:base+fieldCount], valueScratch) {
			meta.Unsupported = true
		}
	}
	if meta.Unsupported {
		return shape, false, false, valueScratch, nil
	}
	rowOrdinal := c.leaf.shapeOrdinal(row, shape)
	if rowOrdinal < 0 || rowOrdinal >= meta.Rows {
		return shape, false, false, valueScratch, nil
	}
	valueScratch = valueScratch[:0]
	var fieldOK bool
	valueScratch, fieldOK = c.decodeProjectionFieldRange(
		f, meta, shape, row, rowOrdinal, base, 0, filterCount,
		streamWork, fields, vcc, valueScratch,
	)
	if !fieldOK || len(fields) < filterCount {
		return shape, false, false, valueScratch, nil
	}
	if match == nil {
		accepted = true
	} else {
		accepted, err = match(ordinal, fields[:filterCount])
	}
	if err != nil || !accepted {
		return shape, accepted, true, valueScratch, err
	}
	valueScratch, fieldOK = c.decodeProjectionFieldRange(
		f, meta, shape, row, rowOrdinal, base, filterCount, fieldCount,
		streamWork, fields, vcc, valueScratch,
	)
	if !fieldOK {
		return shape, false, false, valueScratch, nil
	}
	err = visit(ordinal, fields[:fieldCount])
	return shape, true, true, valueScratch, err
}

// VisitProjectedMatchWithReserve is VisitProjectedMatch with one optional
// callback for lazily growing the caller-owned fallback reconstruction buffer.
func (c *PrimaryGraphCursor) VisitProjectedMatchWithReserve(
	f *UnifiedProjectionFilter,
	progress *UnifiedProjectionProgress,
	filterCount int,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	limit int,
	match func(row uint64, fields []UnifiedProjectionField) (bool, error),
	visit func(row uint64, fields []UnifiedProjectionField) error,
	fallback func(row uint64, raw []byte, overflow PageRef) (bool, error),
	reserveFallback func(required int) ([]byte, error),
	batch IntegerProjectionVisitor,
) (supported, stopped bool, scratch []byte, err error) {
	defer func() {
		clear(streamWork)
		clear(fields)
		if progress != nil && (!supported || err != nil) {
			*progress = UnifiedProjectionProgress{}
		}
	}()
	if c == nil || f == nil || progress == nil || visit == nil ||
		len(f.resolvers) == 0 || len(c.prefix) != 0 || filterCount < 0 ||
		filterCount > len(f.resolvers) ||
		(match == nil && filterCount != 0 && filterCount != len(f.resolvers)) {
		return false, false, valueScratch, nil
	}
	if c.done {
		return true, false, valueScratch, nil
	}
	if limit == 0 {
		return true, true, valueScratch, nil
	}
	fieldCount := len(f.resolvers)
	if len(shapeSeen) == 0 || len(shapeWork) == 0 ||
		len(streamWork) < fieldCount || len(fields) < fieldCount {
		return false, false, valueScratch, nil
	}

	for {
		leafLimit := c.leaf.Len()
		if len(c.upper) != 0 {
			leafLimit, err = c.upperRankFromCurrent(c.upper)
			if err != nil {
				c.Close()
				return false, false, valueScratch, err
			}
		}
		if leafLimit < c.row || leafLimit > c.leaf.Len() {
			c.Close()
			return false, false, valueScratch, ErrCommonPrimaryLeafCorrupt
		}
		shapeCount := c.leaf.ShapeCount()
		boundedShapes := shapeCount <= len(shapeSeen) && shapeCount <= len(shapeWork) &&
			(shapeCount == 0 || fieldCount <= len(streamWork)/shapeCount)
		vcc := compactProjectionVCCState{Shape: -1}
		if boundedShapes {
			clear(shapeSeen[:shapeCount])
			clear(shapeWork[:shapeCount])
			clear(streamWork[:shapeCount*fieldCount])
			// In a uniform stripe physical rank equals stream ordinal. Resolve the
			// projection once, then consume integer blocks without per-row shape lookups.
			if shapeCount == 1 && len(c.leaf.overflow) == 0 && fieldCount == 1 && match == nil && c.row < leafLimit {
				meta := &shapeWork[0]
				meta.Prepared = true
				meta.Unsupported = !c.leaf.prepareProjectionShape(0, f.resolvers, meta, streamWork[:1], valueScratch)
				stream := &streamWork[0]
				if !meta.Unsupported && !meta.Union && !meta.Raw && stream.Hole != UnifiedHoleAbsent &&
					(stream.View.Kind() == compactstream.KindDeltaPack || batch != nil && stream.View.Kind() == compactstream.KindPrefixInt) &&
					meta.Rows == c.leaf.Len() && stream.View.Count() == meta.Rows {
					valueScratch = valueScratch[:0]
					start := c.row
					cv := compactStreamViewFromCodec(stream.View, c.leaf.dict)
					stopped, err = c.visitIntegerProjection(&cv, leafLimit, limit, progress, fields[:1], visit, batch)
					shapeSeen[0] = c.row - start
					if err != nil {
						return false, false, valueScratch, err
					}
					if stopped {
						return true, true, valueScratch, nil
					}
				}
			}
		}

		for c.row < leafLimit {
			row := c.row
			ordinal := uint64(progress.Scanned)
			var accepted, handled, native bool
			shape := -1
			ref, overflow := c.leaf.OverflowRef(row)
			if boundedShapes && !overflow {
				shape, accepted, native, valueScratch, err = c.evalProjectedRow(
					f, row, ordinal, shapeCount, fieldCount, filterCount,
					shapeWork, streamWork, fields, &vcc, valueScratch, match, visit,
				)
				if !native && err == nil {
					accepted, handled, err = c.fallbackProjectedRow(row, ordinal, PageRef{}, fallback, reserveFallback)
				}
			} else {
				accepted, handled, err = c.fallbackProjectedRow(row, ordinal, ref, fallback, reserveFallback)
			}
			if err != nil {
				return false, false, valueScratch, err
			}
			if !native && !handled {
				c.Close()
				return false, false, valueScratch, nil
			}
			if boundedShapes && !overflow && shape >= 0 && shape < shapeCount {
				shapeSeen[shape]++
			}
			c.row++
			progress.Scanned++
			if accepted {
				progress.Matched++
				if !handled {
					progress.NativeMatched++
				}
				if limit > 0 && progress.Matched >= limit {
					return true, true, valueScratch, nil
				}
			}
		}
		if boundedShapes {
			for shape := 0; shape < shapeCount; shape++ {
				if shapeSeen[shape] > shapeWork[shape].Rows {
					c.Close()
					return false, false, valueScratch, nil
				}
			}
		}
		if leafLimit < c.leaf.Len() {
			c.Close()
			return true, false, valueScratch, nil
		}
		clear(streamWork)
		clear(fields)
		if err := c.advanceLeaf(); err != nil {
			c.Close()
			return false, false, valueScratch, err
		}
		if c.done {
			return true, false, valueScratch, nil
		}
	}
}

// visitResolvedProjectionRange is the leaf-local part of VisitProjected. It
// deliberately uses shapeOrdinal rather than the physical key or a rendered
// document, so a range beginning in the middle of a leaf remains aligned with
// each shape's compact stream.
func (v *CompactPrimaryStripeView) visitResolvedProjectionRange(
	start, end int,
	stopAtLimit bool,
	resolvers []UnifiedHoleResolver,
	shapeSeen []int,
	shapeWork []UnifiedProjectionShapeWorkspace,
	streamWork []UnifiedProjectionStreamWorkspace,
	fields []UnifiedProjectionField,
	valueScratch []byte,
	visit func(row int, fields []UnifiedProjectionField) error,
) (supported, stopped bool, scratch []byte, err error) {
	if v == nil || start < 0 || end < start || end > v.rows {
		return false, false, valueScratch, nil
	}
	if start == end {
		return true, stopAtLimit && end < v.rows, valueScratch, nil
	}
	if len(resolvers) == 0 || len(fields) < len(resolvers) ||
		len(shapeSeen) < v.shapeCount || len(shapeWork) < v.shapeCount ||
		len(streamWork) < v.shapeCount*len(resolvers) || visit == nil {
		return false, false, valueScratch, nil
	}
	clear(shapeSeen[:v.shapeCount])
	// Shapes are prepared on first encounter below. A leaf can carry many
	// shapes whose rows fall after the range limit; parsing and binding all of
	// them here would spend the same work the projection lane is meant to
	// avoid. Stream views are page-backed and are cleared by VisitProjected's
	// leaf transition/defer, so each leaf starts with fresh shape metadata.
	clear(shapeWork[:v.shapeCount])
	clear(streamWork[:v.shapeCount*len(resolvers)])
	vcc := compactProjectionVCCState{Shape: -1}
	for row := start; row < end; row++ {
		if v.IsOverflow(row) {
			return false, false, valueScratch, nil
		}
		shape := v.rowShape(row)
		if shape < 0 || shape >= v.shapeCount {
			return false, false, valueScratch, nil
		}
		if !shapeWork[shape].Prepared {
			base := shape * len(resolvers)
			shapeWork[shape].Prepared = true
			if !v.prepareProjectionShape(
				shape, resolvers, &shapeWork[shape],
				streamWork[base:base+len(resolvers)], valueScratch,
			) {
				shapeWork[shape].Unsupported = true
				return false, false, valueScratch, nil
			}
		}
		if shapeWork[shape].Unsupported {
			return false, false, valueScratch, nil
		}
		ordinal := v.shapeOrdinal(row, shape)
		if ordinal < 0 || ordinal >= shapeWork[shape].Rows {
			return false, false, valueScratch, nil
		}
		base := shape * len(resolvers)
		valueScratch = valueScratch[:0]
		for field := range resolvers {
			var ok bool
			valueScratch, ok = v.decodeProjectionField(
				&shapeWork[shape], shape, row, ordinal, &resolvers[field],
				&streamWork[base+field], &vcc, valueScratch, &fields[field],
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
	return true, stopAtLimit && end < v.rows, valueScratch, nil
}

// IntegerProjectionVisitor accepts a prefix of n projected integers as one
// unit. Returning false without an error requests ordinary scalar delivery.
// Passing the block by value keeps it off the heap across package boundaries.
type IntegerProjectionVisitor func(values [compactStreamRestart]int64, n int) (bool, error)

// visitIntegerProjection leaves the first undecodable row for the ordinary
// projection fallback. seed validates the full packed extent before any read.
func (c *PrimaryGraphCursor) visitIntegerProjection(v *compactStreamView, end, limit int, p *UnifiedProjectionProgress, fields []UnifiedProjectionField, visit func(uint64, []UnifiedProjectionField) error, batch IntegerProjectionVisitor) (bool, error) {
	for c.row < end {
		if limit > 0 && p.Matched >= limit {
			return true, nil
		}
		if v.kind == compactStreamPrefixInt {
			if batch == nil {
				return false, nil
			}
			first, step, ok := v.barePrefixIntegerArithmetic()
			if !ok {
				return false, nil
			}
			return c.visitLinearProjection(first, step, end, limit, p, batch)
		}
		var block compactProjectionSequentialState
		cv := v.toCodec()
		if !block.Seed(&cv, c.row) {
			return false, nil
		}
		data := v.data[block.Cursor:]
		value := block.Value
		stop := min(end, block.Next+compactStreamRestart)
		if limit > 0 && limit-p.Matched < stop-c.row {
			stop = c.row + (limit - p.Matched)
		}
		var values [compactStreamRestart]int64
		start := c.row
		for row := block.Next; row < stop; row++ {
			if row != block.Next {
				u := compactReadBits(data, (row-block.Next-1)*block.Width, block.Width)
				var ok bool
				value, ok = unifiedCheckedIntegerAdd(value, int64(u>>1)^-int64(u&1))
				if !ok {
					return false, nil
				}
			}
			if row < c.row {
				continue
			}
			if batch != nil {
				values[row-start] = value
				continue
			}
			fields[0] = UnifiedProjectionField{Kind: UnifiedProjectionFieldInteger, Integer: value}
			if err := visit(uint64(p.Scanned), fields); err != nil {
				return false, err
			}
			c.row++
			p.Scanned++
			p.Matched++
			p.NativeMatched++
			if limit > 0 && p.Matched >= limit {
				return true, nil
			}
		}
		if batch != nil {
			n := stop - start
			ok, err := batch(values, n)
			if err != nil {
				return false, err
			}
			if !ok {
				// Retry this block through the scalar callback. No row has
				// been published yet.
				batch = nil
				continue
			}
			c.row = stop
			p.Scanned += n
			p.Matched += n
			p.NativeMatched += n
			if limit > 0 && p.Matched >= limit {
				return true, nil
			}
		}
	}
	return false, nil
}

// visitLinearProjection requires the full spelling and arithmetic proof from
// barePrefixIntegerArithmetic. An unaccepted block resumes at the same row
// in the general projection loop.
func (c *PrimaryGraphCursor) visitLinearProjection(first, step int64, end, limit int, p *UnifiedProjectionProgress, batch IntegerProjectionVisitor) (bool, error) {
	for c.row < end {
		n := min(end-c.row, compactStreamRestart)
		if limit > 0 {
			n = min(n, limit-p.Matched)
		}
		var values [compactStreamRestart]int64
		for i := range n {
			values[i] = first + int64(c.row+i)*step
		}
		ok, err := batch(values, n)
		if err != nil || !ok {
			return false, err
		}
		c.row += n
		p.Scanned += n
		p.Matched += n
		p.NativeMatched += n
		if limit > 0 && p.Matched >= limit {
			return true, nil
		}
	}
	return false, nil
}
